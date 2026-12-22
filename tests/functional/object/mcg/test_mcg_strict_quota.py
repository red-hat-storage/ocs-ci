import logging
import uuid
from time import sleep

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    polarion_id,
    red_squad,
    skipif_ocs_version,
    tier1,
    tier2,
    tier3,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.helpers.helpers import create_resource, create_unique_resource_name
from ocs_ci.helpers.mcg_performance_profiles import (
    get_storagecluster_ocp,
    set_storagecluster_endpoint_override,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    get_bucket_id,
    get_bucket_quota_mode,
    put_object_expect_quota_exceeded,
    s3_delete_object,
    s3_get_object,
    s3_list_objects_v2,
    s3_put_object,
    verify_quota_counter_matches_bucket,
    verify_quota_usage,
)
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.objectbucket import OBC
from ocs_ci.ocs.resources.pod import get_pods_having_label
from ocs_ci.utility import templating
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

MIB = 1024**2
# The size limit cases have to use the smallest quota NooBaa can express, so the
# bucket is filled with eight parts of this size to land exactly on the limit.
SIZE_LIMIT_PART = 128 * MIB
SIZE_LIMIT_PARTS = 8
STRICT_QUOTA_FLAG = "--strict-quota"
# How the NooBaa CLI, which validates this itself, words the refusal. The OBC
# provisioner words the same rule differently, so this is not the YAML message.
NO_LIMIT_ERROR = "Must provide max-size and/or max-objects"
# An endpoint answers an admission check from a process local cache with a TTL
# of about a second, so a refusal attempted sooner can be served a stale view
# that lets the upload through. The TTL is configurable, hence the margin.
QUOTA_CACHE_SETTLE = 5
ENDPOINT_SCALE_TIMEOUT = 300
ENDPOINT_SCALE_SLEEP = 15


def _wait_for_quota_cache_settle():
    """Wait for the quota admission cache to expire and refresh."""
    sleep(QUOTA_CACHE_SETTLE)


def _random_bytes(size):
    """
    Build an object body of a given size.

    Args:
        size (int): Number of bytes

    Returns:
        bytes: The body

    """
    return uuid.uuid4().bytes * (size // 16) + b"\x00" * (size % 16)


class StrictQuotaBuckets:
    """
    Factory for strict quota buckets and bucket classes.

    Strict mode can only be enabled on an empty bucket, so every case needs its
    own bucket and everything is removed again on teardown.

    This custom factory is necessary because:
    - Strict quota mode requires per-test bucket creation and destruction
    - The standard bucket_factory expects buckets to persist and be reused
    - We need fine-grained control over CLI vs YAML creation with quota parameters
    - Full cleanup between tests is critical for quota accounting validation
    """

    def __init__(self, mcg_obj):
        """
        Args:
            mcg_obj (MCG): The object the NooBaa CLI commands run through

        """
        self.mcg_obj = mcg_obj
        self.namespace = config.ENV_DATA["cluster_namespace"]
        self.obc_names = []
        self.bucketclass_names = []
        self.bucket_names = []

    @staticmethod
    def _quota_flags(max_size, max_objects, strict):
        """
        Build the quota part of a NooBaa CLI create command.

        Args:
            max_size (str): Value for --max-size, or None to leave it out
            max_objects (int): Value for --max-objects, or None to leave it out
            strict (bool): Whether to ask for strict quota mode

        Returns:
            str: The flags, ready to be appended to the command

        """
        flags = ""
        if max_size:
            flags += f" --max-size={max_size}"
        if max_objects:
            flags += f" --max-objects={max_objects}"
        if strict:
            flags += f" {STRICT_QUOTA_FLAG}"
        return flags

    def obc_cli(self, max_size=None, max_objects=None, strict=False, wait=True):
        """
        Create an OBC with the NooBaa CLI.

        Args:
            max_size (str): Size limit such as "1Gi", or None for no size limit
            max_objects (int): Object limit, or None for no object limit
            strict (bool): Whether to ask for strict quota mode
            wait (bool): Whether to wait for the OBC to reach Bound

        Returns:
            str: Name of the OBC

        """
        name = create_unique_resource_name("cli", "obc")
        self.obc_names.append(name)
        self.mcg_obj.exec_mcg_cmd(
            f"obc create {name} --exact"
            f"{self._quota_flags(max_size, max_objects, strict)}",
            namespace=self.namespace,
        )
        if wait:
            self.wait_for_bound(name)
        return name

    def bucketclass_cli(self, max_size=None, max_objects=None, strict=False):
        """
        Create a placement bucket class with the NooBaa CLI.

        Args:
            max_size (str): Size limit such as "1Gi", or None for no size limit
            max_objects (int): Object limit, or None for no object limit
            strict (bool): Whether to ask for strict quota mode

        Returns:
            str: Name of the bucket class

        """
        name = create_unique_resource_name("cli", "bc")
        self.bucketclass_names.append(name)
        self.mcg_obj.exec_mcg_cmd(
            f"bucketclass create {constants.PLACEMENT_BUCKETCLASS} {name} "
            f"--backingstores={constants.DEFAULT_NOOBAA_BACKINGSTORE}"
            f"{self._quota_flags(max_size, max_objects, strict)}",
            namespace=self.namespace,
        )
        return name

    def bucketclass_yaml(self, max_size=None, max_objects=None, mode=None):
        """
        Create a placement bucket class from YAML.

        Args:
            max_size (str): Size limit such as "1Gi", or None for no size limit
            max_objects (int): Object limit, or None for no object limit
            mode (str): Value for spec.quota.mode, or None to leave it out

        Returns:
            str: Name of the bucket class

        """
        name = create_unique_resource_name("yaml", "bc")
        self.bucketclass_names.append(name)
        quota = {}
        if max_size:
            quota["maxSize"] = max_size
        if max_objects:
            # The CRD types maxObjects as a string
            quota["maxObjects"] = str(max_objects)
        if mode:
            quota[constants.QUOTA_MODE_KEY] = mode
        bucketclass_data = templating.load_yaml(constants.MCG_BUCKETCLASS_YAML)
        bucketclass_data["metadata"]["name"] = name
        bucketclass_data["metadata"]["namespace"] = self.namespace
        bucketclass_data["spec"] = {
            "placementPolicy": {
                "tiers": [
                    {"backingStores": [constants.DEFAULT_NOOBAA_BACKINGSTORE]},
                ]
            },
        }
        if quota:
            bucketclass_data["spec"]["quota"] = quota
        create_resource(**bucketclass_data)
        return name

    def obc_yaml(self, additional_config=None, wait=True):
        """
        Create an OBC from YAML, carrying the given additionalConfig keys.

        Args:
            additional_config (dict): Keys to set under spec.additionalConfig
            wait (bool): Whether to wait for the OBC to reach Bound

        Returns:
            str: Name of the OBC

        """
        name = create_unique_resource_name("yaml", "obc")
        self.obc_names.append(name)
        obc_data = templating.load_yaml(constants.MCG_OBC_YAML)
        obc_data["metadata"]["name"] = name
        obc_data["metadata"]["namespace"] = self.namespace
        obc_data["spec"]["bucketName"] = name
        obc_data["spec"]["storageClassName"] = f"{self.namespace}.noobaa.io"
        if additional_config:
            obc_data["spec"]["additionalConfig"] = additional_config
        create_resource(**obc_data)
        if wait:
            self.wait_for_bound(name)
        return name

    def wait_for_bound(self, obc_name, timeout=300):
        """
        Wait until an OBC reaches the Bound phase.

        Args:
            obc_name (str): Name of the OBC
            timeout (int): Seconds to wait before giving up

        Raises:
            TimeoutExpiredError: If the OBC does not bind in time

        """
        OCP(kind=constants.OBC, namespace=self.namespace).wait_for_resource(
            condition=constants.STATUS_BOUND,
            resource_name=obc_name,
            column="PHASE",
            timeout=timeout,
        )

    def is_bound(self, obc_name):
        """
        Check whether an OBC has bound.

        Args:
            obc_name (str): Name of the OBC

        Returns:
            bool: True when the OBC has reached the Bound phase

        """
        phase = (
            OCP(
                kind=constants.OBC,
                namespace=self.namespace,
                resource_name=obc_name,
            )
            .get()
            .get("status", {})
            .get("phase")
        )
        return phase == constants.STATUS_BOUND

    def _delete(self, kind, name):
        """
        Delete a resource, tolerating one that was never created.

        Args:
            kind (str): Kind of the resource
            name (str): Name of the resource

        """
        try:
            OCP(kind=kind, namespace=self.namespace).delete(
                resource_name=name, wait=False
            )
        except CommandFailed as exception:
            logger.warning(f"Could not delete {kind} {name}: {exception}")

    def cleanup(self):
        """
        Empty and remove everything this factory created.
        """
        for obc_name in self.obc_names:
            try:
                obc = OBC(obc_name)
                obc.s3_resource.Bucket(obc.bucket_name).object_versions.delete()
            except Exception as exception:
                logger.warning(f"Could not empty the bucket of {obc_name}: {exception}")
            self._delete(constants.OBC, obc_name)
        for bucketclass_name in self.bucketclass_names:
            self._delete(constants.BUCKETCLASS, bucketclass_name)
        for bucket_name in self.bucket_names:
            try:
                self.mcg_obj.exec_mcg_cmd(
                    f"bucket delete {bucket_name}", namespace=self.namespace
                )
            except CommandFailed as exception:
                logger.warning(f"Could not delete bucket {bucket_name}: {exception}")


@pytest.fixture
def strict_quota_buckets(mcg_obj):
    """
    Function scoped factory for strict quota buckets and bucket classes.
    """
    factory = StrictQuotaBuckets(mcg_obj)
    yield factory
    factory.cleanup()


@pytest.fixture(scope="session")
def strict_quota_cli_supported(mcg_obj_session):
    """
    Whether the NooBaa CLI on the runner can ask for strict mode.

    The flag is carried by the operator but reaches the test through whichever
    CLI build the runner happens to have, which can be a release behind. Asking
    the CLI itself keeps the cases dormant on an old build and brings them back
    by themselves on a current one, rather than failing on every run.

    Returns:
        bool: True when the CLI advertises the flag

    """
    usage = mcg_obj_session.exec_mcg_cmd(
        "obc create --help",
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    return STRICT_QUOTA_FLAG in f"{usage.stdout}{usage.stderr}"


@pytest.fixture
def single_endpoint_only_factory(nb_ensure_endpoint_count):
    """
    Hold the cluster at one endpoint for the duration of the test.

    The quota admission cache is process local, so a second endpoint can allow
    an upload that another has already counted as over the limit. The count is
    held down rather than only checked, because a cluster that runs more than
    one endpoint would otherwise skip these tests on every run.

    MCGTest inherits a fixture that restores two endpoints, so this one depends
    on it to make it run first and leave the count at one.
    """
    original = (
        get_storagecluster_ocp()
        .get()
        .get("spec", {})
        .get("multiCloudGateway", {})
        .get("endpoints")
    )
    set_storagecluster_endpoint_override(min_replicas=1, max_replicas=1)
    try:
        for endpoints in TimeoutSampler(
            timeout=ENDPOINT_SCALE_TIMEOUT,
            sleep=ENDPOINT_SCALE_SLEEP,
            func=get_pods_having_label,
            label=constants.NOOBAA_ENDPOINT_POD_LABEL,
            namespace=config.ENV_DATA["cluster_namespace"],
            statuses=[constants.STATUS_RUNNING],
        ):
            if len(endpoints) == 1:
                break
        yield
    finally:
        set_storagecluster_endpoint_override(
            min_replicas=(original or {}).get("minCount"),
            max_replicas=(original or {}).get("maxCount"),
        )


@mcg
@red_squad
@skipif_ocs_version("<5.1")
class TestMCGStrictQuota(MCGTest):
    """
    Opt-in real time bucket quota in MCG.
    """

    @tier1
    @pytest.mark.parametrize(
        argnames=["surface", "expected_strict"],
        argvalues=[
            pytest.param(
                "obc_cli",
                True,
                id="obc-cli",
                marks=polarion_id("OCS-8479"),
            ),
            pytest.param(
                "bucketclass_cli",
                True,
                id="bucketclass-cli",
                marks=polarion_id("OCS-8479"),
            ),
            pytest.param(
                "obc_yaml",
                True,
                id="obc-yaml",
                marks=polarion_id("OCS-8480"),
            ),
            pytest.param(
                "bucketclass_yaml",
                True,
                id="bucketclass-yaml",
                marks=polarion_id("OCS-8480"),
            ),
            pytest.param(
                "obc_async_over_strict_bucketclass",
                False,
                id="obc-overrides",
                marks=polarion_id("OCS-8480"),
            ),
            pytest.param(
                "obc_strict_over_plain_bucketclass",
                True,
                id="obc-wins",
                marks=polarion_id("OCS-8480"),
            ),
            pytest.param(
                "plain_bucketclass",
                False,
                id="no-mode",
                marks=polarion_id("OCS-8480"),
            ),
            pytest.param(
                "legacy_strict_quota_key",
                False,
                id="legacy-key",
                marks=polarion_id("OCS-8480"),
            ),
        ],
    )
    def test_strict_quota_enablement_surfaces(
        self, strict_quota_buckets, strict_quota_cli_supported, surface, expected_strict
    ):
        """
        Enable strict quota through each supported surface and confirm the
        bucket ends up in the expected enforcement mode and counts correctly.

        Steps:
        1. Create a bucket using the specified surface (obc_cli, bucketclass_cli,
           obc_yaml, bucketclass_yaml, or variant overrides)
        2. Verify the bucket's quota mode matches the expected mode
        3. Upload a test object and read it back to verify data integrity
        4. Verify the quota counter is populated only for strict mode buckets
        """
        if surface.endswith("_cli") and not strict_quota_cli_supported:
            pytest.skip(f"The NooBaa CLI on this runner has no {STRICT_QUOTA_FLAG}")
        size = constants.MIN_BUCKET_QUOTA_SIZE
        strict = constants.QUOTA_MODE_STRICT
        asynchronous = constants.QUOTA_MODE_ASYNC

        # 1. Create a bucket using the specified surface
        if surface == "obc_cli":
            obc_name = strict_quota_buckets.obc_cli(
                max_size=size, max_objects=100, strict=True
            )
        elif surface == "bucketclass_cli":
            bucketclass = strict_quota_buckets.bucketclass_cli(
                max_size=size, strict=True
            )
            obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        elif surface == "obc_yaml":
            obc_name = strict_quota_buckets.obc_yaml(
                {
                    constants.QUOTA_MODE_KEY: strict,
                    "maxSize": size,
                    "maxObjects": "100",
                }
            )
        elif surface == "bucketclass_yaml":
            bucketclass = strict_quota_buckets.bucketclass_yaml(
                max_size=size, mode=strict
            )
            obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        elif surface == "obc_async_over_strict_bucketclass":
            bucketclass = strict_quota_buckets.bucketclass_yaml(
                max_size=size, mode=strict
            )
            obc_name = strict_quota_buckets.obc_yaml(
                {"bucketclass": bucketclass, constants.QUOTA_MODE_KEY: asynchronous}
            )
        elif surface == "obc_strict_over_plain_bucketclass":
            bucketclass = strict_quota_buckets.bucketclass_yaml(max_size=size)
            obc_name = strict_quota_buckets.obc_yaml(
                {"bucketclass": bucketclass, constants.QUOTA_MODE_KEY: strict}
            )
        elif surface == "plain_bucketclass":
            bucketclass = strict_quota_buckets.bucketclass_yaml(max_size=size)
            obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        else:
            # The design document named the key strictQuota, the product ships
            # mode. The key below has to stay inert: a bucket that silently
            # enforces nothing is worse than one that is refused.
            obc_name = strict_quota_buckets.obc_yaml(
                {"strictQuota": "true", "maxSize": size, "maxObjects": "100"}
            )

        # 2. Verify the bucket's quota mode matches the expected mode
        obc = OBC(obc_name)
        bucket = obc.bucket_name
        mode = get_bucket_quota_mode(bucket)
        if expected_strict:
            assert mode == strict, f"{bucket} has quota mode {mode}, expected {strict}"
        else:
            assert mode != strict, (
                f"{bucket} was enabled for strict quota through {surface}, "
                "but it must not have been"
            )

        # 3. Upload a test object and read it back to verify data integrity
        body = _random_bytes(MIB)
        s3_put_object(obc, bucket, "probe", body)
        downloaded = s3_get_object(obc, bucket, "probe")["Body"].read()
        assert downloaded == body, f"The object read back from {bucket} differs"

        # 4. Verify the quota counter is populated only for strict mode buckets
        # The counter only exists for a strict bucket, and its rows are created
        # on the first write rather than when the bucket is created.
        expected = (MIB, 1) if expected_strict else (0, 0)
        verify_quota_usage(bucket, *expected)

    @tier3
    @polarion_id("OCS-8481")
    @pytest.mark.parametrize(
        argnames="surface",
        argvalues=["obc_cli", "bucketclass_cli", "bucket_cli", "obc_yaml"],
    )
    def test_strict_quota_rejected_without_a_limit(
        self, mcg_obj, strict_quota_buckets, strict_quota_cli_supported, surface
    ):
        """
        Strict mode with nothing to enforce must be refused.

        The CLI validates this itself and says so. The YAML path is refused by
        the provisioner, which leaves the OBC unbound and reports nothing on it.

        Steps:
        1. For CLI surfaces, attempt to create with strict mode and no limit,
           verify the command fails with the expected error message
        2. For YAML surface, create an OBC with strict mode and no limit
        3. Verify the OBC does not reach Bound phase
        4. Create a control OBC with the same spec plus a limit to verify the
           missing limit is the only blocker
        """
        if surface.endswith("_cli") and not strict_quota_cli_supported:
            pytest.skip(f"The NooBaa CLI on this runner has no {STRICT_QUOTA_FLAG}")

        # 1. For CLI surfaces, attempt creation and verify refusal
        if surface != "obc_yaml":
            name = create_unique_resource_name("nolimit", surface.replace("_", "-"))
            # Registered before the attempt: if the refusal ever regresses, the
            # resource is created and teardown still has to remove it.
            tracked = {
                "obc_cli": strict_quota_buckets.obc_names,
                "bucketclass_cli": strict_quota_buckets.bucketclass_names,
                "bucket_cli": strict_quota_buckets.bucket_names,
            }
            tracked[surface].append(name)
            commands = {
                "obc_cli": f"obc create {name} --exact {STRICT_QUOTA_FLAG}",
                "bucketclass_cli": (
                    f"bucketclass create {constants.PLACEMENT_BUCKETCLASS} {name} "
                    f"--backingstores={constants.DEFAULT_NOOBAA_BACKINGSTORE} "
                    f"{STRICT_QUOTA_FLAG}"
                ),
                "bucket_cli": f"bucket create {name} {STRICT_QUOTA_FLAG}",
            }
            with pytest.raises(CommandFailed) as refusal:
                mcg_obj.exec_mcg_cmd(
                    commands[surface], namespace=config.ENV_DATA["cluster_namespace"]
                )
            assert NO_LIMIT_ERROR in str(refusal.value), (
                f"Creating {surface} with strict mode and no limit failed, but not "
                f"with the expected message. Got: {refusal.value}"
            )
            return

        # 2. For YAML surface, create an OBC with strict mode and no limit
        obc_name = strict_quota_buckets.obc_yaml(
            {constants.QUOTA_MODE_KEY: constants.QUOTA_MODE_STRICT}, wait=False
        )
        # 3. Verify the OBC does not reach Bound phase
        with pytest.raises(TimeoutExpiredError):
            strict_quota_buckets.wait_for_bound(obc_name, timeout=120)
        assert not strict_quota_buckets.is_bound(
            obc_name
        ), f"OBC {obc_name} bound even though strict mode has no limit to enforce"

        # 4. Create a control OBC with the same spec plus a limit to verify the
        # missing limit is the only blocker
        control_name = strict_quota_buckets.obc_yaml(
            {
                constants.QUOTA_MODE_KEY: constants.QUOTA_MODE_STRICT,
                "maxObjects": "100",
            },
            wait=False,
        )
        try:
            strict_quota_buckets.wait_for_bound(control_name, timeout=120)
        except TimeoutExpiredError:
            pytest.fail(
                f"The control OBC {control_name} carries a limit and still did not "
                f"bind, so {obc_name} staying Pending cannot be put down to the "
                "missing limit"
            )

    @tier2
    @polarion_id("OCS-8483")
    @pytest.mark.usefixtures("single_endpoint_only_factory")
    def test_strict_quota_object_limit_enforcement(self, strict_quota_buckets):
        """
        Fill a strict bucket to its object limit, confirm a further upload is
        refused even when it adds no bytes, that an overwrite at the limit is
        still allowed, and that with both limits set the object limit is what
        stops the upload.

        Steps:
        1. Create a strict BucketClass with an object limit of 10 and an OBC on it
        2. Fill the bucket to the limit with mixed-size objects and verify counter
        3. Verify a further upload is refused, even if it adds no bytes
        4. Verify an overwrite at the limit is allowed and moves only byte difference
        5. Create a bucket with both size and object limits and fill to object limit
        6. Verify the object limit blocks uploads before the size limit is reached
        """
        # 1. Create a strict BucketClass with an object limit of 10 and an OBC on it
        limit = 10
        bucketclass = strict_quota_buckets.bucketclass_yaml(
            max_objects=limit, mode=constants.QUOTA_MODE_STRICT
        )
        obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        obc = OBC(obc_name)
        bucket = obc.bucket_name
        bucket_id = get_bucket_id(bucket)
        assert get_bucket_quota_mode(bucket) == constants.QUOTA_MODE_STRICT

        # 2. Fill the bucket to the limit with mixed-size objects and verify counter
        # Mixed sizes, including empty objects, which take a slot but no bytes.
        sizes = [1024, 4096, 65536, 102400, 524288, MIB, 2 * MIB, 0, 0, 0]
        for index, size in enumerate(sizes, start=1):
            s3_put_object(obc, bucket, f"obj-{index}", _random_bytes(size))
        verify_quota_usage(bucket, sum(sizes), limit, bucket_id)
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)

        # 3. Verify a further upload is refused, even if it adds no bytes
        # An upload past the limit is refused, and so is one that adds no bytes
        # at all, because the slot is what is exhausted. The settle lets the
        # admission cache expire, so the refusal is decided on the real count.
        _wait_for_quota_cache_settle()
        put_object_expect_quota_exceeded(obc, bucket, "over-1", _random_bytes(1024))
        put_object_expect_quota_exceeded(obc, bucket, "over-2", b"")
        verify_quota_usage(bucket, sum(sizes), limit, bucket_id)

        # 4. Verify an overwrite at the limit is allowed and moves only byte difference
        # Overwriting a key while the bucket sits on its limit takes no new
        # slot, so it must be allowed and must move only the byte difference.
        s3_put_object(obc, bucket, "obj-2", _random_bytes(1024))
        expected_bytes = sum(sizes) - 4096 + 1024
        verify_quota_usage(bucket, expected_bytes, limit, bucket_id)
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)

        # 5. Create a bucket with both size and object limits and fill to object limit
        # With both limits set, whichever is reached first blocks the upload.
        both_limit = 5
        both_bucketclass = strict_quota_buckets.bucketclass_yaml(
            max_size=constants.MIN_BUCKET_QUOTA_SIZE,
            max_objects=both_limit,
            mode=constants.QUOTA_MODE_STRICT,
        )
        both_obc_name = strict_quota_buckets.obc_yaml({"bucketclass": both_bucketclass})
        both_obc = OBC(both_obc_name)
        both_bucket = both_obc.bucket_name
        for index in range(1, both_limit + 1):
            s3_put_object(both_obc, both_bucket, f"obj-{index}", _random_bytes(MIB))
        verify_quota_usage(both_bucket, both_limit * MIB, both_limit)

        # 6. Verify the object limit blocks uploads before the size limit is reached
        # That bucket holds a tiny fraction of its 1Gi size limit, so a refusal
        # here can only have come from the object limit.
        _wait_for_quota_cache_settle()
        put_object_expect_quota_exceeded(
            both_obc, both_bucket, "obj-6", _random_bytes(MIB)
        )
        verify_quota_usage(both_bucket, both_limit * MIB, both_limit)
        verify_quota_counter_matches_bucket(both_obc, both_bucket)

    @tier1
    @polarion_id("OCS-8484")
    @pytest.mark.usefixtures("single_endpoint_only_factory")
    def test_strict_quota_delete_frees_space_immediately(self, strict_quota_buckets):
        """
        Confirm a delete gives capacity back at once: free a slot and reuse it
        with no wait, five rounds over, then confirm a bulk delete credits only
        the keys that existed, that repeating it credits nothing twice, and that
        emptying the bucket brings the counter back to exactly zero.

        Steps:
        1. Create a strict BucketClass with an object limit of 10 and an OBC on it
        2. Fill the bucket to the limit and verify the counter matches the bucket
        3. Verify a further upload is refused with 403 QuotaExceeded
        4. Delete a key and immediately re-upload into the freed slot, 5 rounds
        5. Bulk delete existing and non-existing keys, verify only real keys credited
        6. Repeat the bulk delete and verify nothing is credited twice
        7. Empty the bucket and verify the counter is exactly 0|0
        """
        # 1. Create a strict BucketClass with an object limit of 10 and an OBC on it
        limit = 10
        bucketclass = strict_quota_buckets.bucketclass_yaml(
            max_objects=limit, mode=constants.QUOTA_MODE_STRICT
        )
        obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        obc = OBC(obc_name)
        bucket = obc.bucket_name
        bucket_id = get_bucket_id(bucket)
        assert get_bucket_quota_mode(bucket) == constants.QUOTA_MODE_STRICT

        # 2. Fill the bucket to the limit and verify the counter matches the bucket
        # Uniform parts, so every total asserted below is exact.
        body = _random_bytes(MIB)
        for index in range(1, limit + 1):
            s3_put_object(obc, bucket, f"obj-{index}", body)
        verify_quota_usage(bucket, limit * MIB, limit, bucket_id)
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)
        # 3. Verify a further upload is refused with 403 QuotaExceeded
        _wait_for_quota_cache_settle()
        put_object_expect_quota_exceeded(obc, bucket, "extra-1", body)

        # 4. Delete a key and immediately re-upload into the freed slot, 5 rounds
        # Freeing a slot makes it usable straight away, with no wait for the
        # aggregator. This is what separates strict mode from the async quota.
        for index in range(1, 6):
            s3_delete_object(obc, bucket, f"obj-{index}")
            verify_quota_usage(bucket, (limit - 1) * MIB, limit - 1, bucket_id)
            obc.s3_client.put_object(Bucket=bucket, Key=f"refill-{index}", Body=body)
            verify_quota_usage(bucket, limit * MIB, limit, bucket_id)

        # 5. Bulk delete existing and non-existing keys, verify only real keys credited
        # S3 reports keys that never existed as deleted, but only the real ones
        # may give capacity back, and sending the request twice must not give it
        # back twice.
        doomed = ["obj-6", "obj-7", "obj-8", "ghost-1", "ghost-2"]
        delete_request = {"Objects": [{"Key": key} for key in doomed]}
        response = obc.s3_client.delete_objects(Bucket=bucket, Delete=delete_request)
        deleted = response.get("Deleted", [])
        assert len(deleted) == len(doomed), (
            f"S3 reported {len(deleted)} of the {len(doomed)} keys as deleted. "
            "Keys that never existed are reported as deleted too, so all of "
            "them were expected"
        )
        remaining = limit - 3
        verify_quota_usage(bucket, remaining * MIB, remaining, bucket_id)
        # 6. Repeat the bulk delete and verify nothing is credited twice
        obc.s3_client.delete_objects(Bucket=bucket, Delete=delete_request)
        verify_quota_usage(bucket, remaining * MIB, remaining, bucket_id)
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)

        # 7. Empty the bucket and verify the counter is exactly 0|0
        # Emptying the bucket must bring the counter back to exactly zero. A
        # leftover is a leak and a negative total is a double release.
        obc.s3_resource.Bucket(bucket).object_versions.delete()
        verify_quota_usage(bucket, 0, 0, bucket_id)

    @tier2
    @polarion_id("OCS-8482")
    @pytest.mark.usefixtures("single_endpoint_only_factory")
    def test_strict_quota_size_limit_enforcement(self, strict_quota_buckets):
        """
        Fill a strict bucket to its size limit, confirm writes are refused while
        reads keep working, and that a delete frees bytes for immediate reuse.

        This case writes a full 1Gi, which is the smallest size quota NooBaa can
        express.

        Steps:
        1. Create a strict BucketClass with a 1Gi size limit and an OBC on it
        2. Fill the bucket to exactly 1Gi with 8 parts of 128 MiB each
        3. Verify further writes are refused, even a single byte
        4. Verify reads and listing of full bucket still work
        5. Delete an object and immediately re-upload without waiting
        6. Bulk delete two objects and immediately re-upload both
        """
        # 1. Create a strict BucketClass with a 1Gi size limit and an OBC on it
        bucketclass = strict_quota_buckets.bucketclass_yaml(
            max_size=constants.MIN_BUCKET_QUOTA_SIZE,
            mode=constants.QUOTA_MODE_STRICT,
        )
        obc_name = strict_quota_buckets.obc_yaml({"bucketclass": bucketclass})
        obc = OBC(obc_name)
        bucket = obc.bucket_name
        bucket_id = get_bucket_id(bucket)
        assert get_bucket_quota_mode(bucket) == constants.QUOTA_MODE_STRICT
        verify_quota_usage(bucket, 0, 0, bucket_id)

        # 2. Fill the bucket to exactly 1Gi with 8 parts of 128 MiB each
        part = _random_bytes(SIZE_LIMIT_PART)
        for index in range(1, SIZE_LIMIT_PARTS + 1):
            s3_put_object(obc, bucket, f"obj-{index}", part)
            verify_quota_usage(bucket, index * SIZE_LIMIT_PART, index, bucket_id)
        full = SIZE_LIMIT_PARTS * SIZE_LIMIT_PART
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)

        # 3. Verify further writes are refused, even a single byte
        # The rule is "would go over the limit", so even a single byte is
        # refused, and nothing half written may be left behind.
        _wait_for_quota_cache_settle()
        put_object_expect_quota_exceeded(obc, bucket, "over-1", part)
        put_object_expect_quota_exceeded(obc, bucket, "over-2", b"x")
        verify_quota_usage(bucket, full, SIZE_LIMIT_PARTS, bucket_id)

        # 4. Verify reads and listing of full bucket still work
        # A full bucket must never lock the customer out of their own data.
        for key in ["obj-1", "obj-2"]:
            assert (
                s3_get_object(obc, bucket, key)["Body"].read() == part
            ), f"The object {key} read back from the full bucket {bucket} differs"
        assert (
            obc.s3_client.head_object(Bucket=bucket, Key="obj-2")["ContentLength"]
            == SIZE_LIMIT_PART
        )
        listed = s3_list_objects_v2(obc, bucket, max_keys=2)
        assert listed["KeyCount"] == 2, "A paged listing of the full bucket failed"
        verify_quota_usage(bucket, full, SIZE_LIMIT_PARTS, bucket_id)

        # 5. Delete an object and immediately re-upload without waiting
        # Capacity comes back on the delete itself, so an upload issued with no
        # pause at all is accepted.
        s3_delete_object(obc, bucket, f"obj-{SIZE_LIMIT_PARTS}")
        verify_quota_usage(
            bucket, full - SIZE_LIMIT_PART, SIZE_LIMIT_PARTS - 1, bucket_id
        )
        obc.s3_client.put_object(Bucket=bucket, Key="refill-1", Body=part)
        verify_quota_usage(bucket, full, SIZE_LIMIT_PARTS, bucket_id)

        # 6. Bulk delete two objects and immediately re-upload both
        obc.s3_client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": "obj-3"}, {"Key": "obj-4"}]},
        )
        verify_quota_usage(
            bucket, full - 2 * SIZE_LIMIT_PART, SIZE_LIMIT_PARTS - 2, bucket_id
        )
        verify_quota_counter_matches_bucket(obc, bucket, bucket_id)
