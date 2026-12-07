import base64
import json
import logging
import tempfile
from abc import ABC, abstractmethod

import boto3
import botocore

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import get_current_test_marks
from ocs_ci.helpers.helpers import (
    create_resource,
    create_unique_resource_name,
    storagecluster_independent_check,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    delete_all_objects_in_batches,
    retrieve_verification_mode,
)
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    NotFoundError,
    TimeoutExpiredError,
    UnhealthyBucket,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.mcg_replication_policy import McgReplicationPolicy
from ocs_ci.ocs.resources.rgw import RGW
from ocs_ci.ocs.utils import oc_get_all_obc_names
from ocs_ci.utility import templating, version
from ocs_ci.utility.utils import TimeoutSampler, mask_secrets
from time import sleep

logger = logging.getLogger(__name__)


class BucketNotEmptyDueToRetention(Exception):
    """
    Exception raised when a bucket cannot be deleted because it contains
    objects with active COMPLIANCE retention or legal holds.
    This is expected behavior for Object Lock buckets and should skip
    the deletion verification step to avoid unnecessary timeout delays.
    """

    pass


class OBC(object):
    """
    Wrapper class for Object Bucket Claim credentials
    """

    (
        s3_resource,
        s3_endpoint,
        obc_name,
        ob_name,
        bucket_name,
        obc_account,
        access_key_id,
        access_key,
        namespace,
    ) = (None,) * 9

    def __init__(self, obc_name):
        """
        Initializer function

        Args:
            obc_name (str): Name of the Object Bucket Claim
        """
        self.obc_name = obc_name
        self.namespace = config.ENV_DATA["cluster_namespace"]
        obc_resource = OCP(
            namespace=self.namespace,
            kind="ObjectBucketClaim",
            resource_name=self.obc_name,
        ).get()
        obn_str = (
            constants.OBJECTBUCKETNAME_46ANDBELOW
            if version.get_semantic_ocs_version_from_config() < version.VERSION_4_7
            else constants.OBJECTBUCKETNAME_47ANDABOVE
        )
        self.ob_name = obc_resource.get("spec").get(obn_str)
        self.bucket_name = obc_resource.get("spec").get("bucketName")

        # Get ConfigMap early to check for bucket_name if not set in spec
        obc_configmap = OCP(
            namespace=self.namespace, kind="ConfigMap", resource_name=self.obc_name
        ).get()
        obc_configmap_data = obc_configmap.get("data")

        # For remote OBC on client clusters, bucket_name may not be in spec
        # In that case, retrieve it from the ConfigMap
        if not self.bucket_name:
            self.bucket_name = obc_configmap_data.get("BUCKET_NAME")
            logger.info(
                f"Bucket name not found in spec, retrieved from ConfigMap: {self.bucket_name}"
            )

        ob_obj = OCP(
            namespace=self.namespace, kind="ObjectBucket", resource_name=self.ob_name
        ).get()
        self.obc_account = ob_obj.get("spec").get("additionalState").get("account")
        self.obc_arn = ob_obj.get("spec").get("additionalState").get("arn")

        secret_obc_obj = OCP(
            kind="secret", namespace=self.namespace, resource_name=self.obc_name
        ).get()

        obc_provisioner = (
            obc_resource.get("metadata").get("labels").get("bucket-provisioner")
        )

        self.region = obc_configmap_data.get("BUCKET_REGION")

        self.access_key_id = base64.b64decode(
            secret_obc_obj.get("data").get("AWS_ACCESS_KEY_ID")
        ).decode("utf-8")
        self.access_key = base64.b64decode(
            secret_obc_obj.get("data").get("AWS_SECRET_ACCESS_KEY")
        ).decode("utf-8")

        if "noobaa" in obc_provisioner:
            get_noobaa = OCP(kind="noobaa", namespace=self.namespace).get()
            self.s3_internal_endpoint = (
                get_noobaa.get("items")[0]
                .get("status")
                .get("services")
                .get("serviceS3")
                .get("internalDNS")[0]
            )
            self.s3_external_endpoint = (
                get_noobaa.get("items")[0]
                .get("status")
                .get("services")
                .get("serviceS3")
                .get("externalDNS")[0]
            )

        elif "rook" in obc_provisioner:
            scheme = (
                "https" if obc_configmap_data.get("BUCKET_PORT") == "443" else "http"
            )
            host = obc_configmap_data.get("BUCKET_HOST")
            port = obc_configmap_data.get("BUCKET_PORT")
            self.s3_internal_endpoint = f"{scheme}://{host}:{port}"
            self.s3_external_endpoint, _, _ = RGW().get_credentials(
                constants.CEPH_OBJECTSTOREUSER_SECRET
            )

        self.s3_resource = boto3.resource(
            "s3",
            verify=retrieve_verification_mode(),
            endpoint_url=self.s3_external_endpoint,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.access_key,
        )
        self.s3_client = self.s3_resource.meta.client

    @property
    def id_for_policy_principal(self):
        """
        Returns the ID for the OBC account to be used in bucket policies,
        based on the OCS version.

        Returns:
            str: The ID for the OBC account to be used in bucket policies.
        """
        ocs_version = version.get_semantic_ocs_version_from_config()
        return self.obc_arn if ocs_version >= version.VERSION_4_21 else self.obc_account


class ObjectBucket(ABC):
    """
    Base abstract class for MCG buckets

    """

    mcg, name = (None,) * 2
    _verify_s3_listing = True  # Set to False in subclasses to skip S3 bucket check

    def __init__(
        self,
        name,
        mcg=None,
        rgw=None,
        bucketclass=None,
        replication_policy=None,
        quota=None,
        *args,
        **kwargs,
    ):
        """
        Constructor of an MCG bucket

        """
        self.name = name
        self.mcg = mcg
        self.rgw = rgw
        self.bucketclass = bucketclass
        self.replication_policy = self.__parse_replication_policy(replication_policy)
        self.cluster_context = config.cluster_ctx.MULTICLUSTER.get("multicluster_index")

        self.quota = quota
        self.namespace = config.ENV_DATA["cluster_namespace"]
        logger.info(f"Creating bucket: {self.name}")

    def __hash__(self):
        return hash(self.name)

    def __eq__(self, other):
        if isinstance(other, str):
            return self.name == other
        elif isinstance(other, ObjectBucket):
            return self.name == other.name

    def __parse_replication_policy(self, replication_policy):
        if isinstance(replication_policy, McgReplicationPolicy):
            replication_policy = replication_policy.to_dict()

        elif replication_policy is None:
            replication_policy = None

        else:
            replication_policy = {
                "rules": [
                    {
                        "rule_id": replication_policy[0],
                        "destination_bucket": replication_policy[1],
                        "filter": {
                            "prefix": (
                                replication_policy[2]
                                if replication_policy[2] is not None
                                else ""
                            )
                        },
                    }
                ]
            }

        return replication_policy

    def delete(self, verify=True):
        """
        Super method that first logs the bucket deletion and then calls
        the appropriate implementation

        """
        logger.info(f"Deleting bucket: {self.name}")
        # switch to a context where the resource was created
        original_context = None
        if (
            config.cluster_ctx.MULTICLUSTER.get("multicluster_index")
            != self.cluster_context
        ):
            original_context = config.cluster_ctx.MULTICLUSTER.get("multicluster_index")
            config.switch_ctx(self.cluster_context)
        try:
            self.internal_delete()
        except NotFoundError:
            logger.warning(f"{self.name} was not found, or already deleted.")
        except BucketNotEmptyDueToRetention:
            logger.info(
                f"Skipping deletion verification for {self.name} - "
                f"bucket has COMPLIANCE objects or legal holds that cannot be deleted"
            )
            verify = False
        except TimeoutError:
            logger.warning(f"{self.name} deletion timed out. Verifying deletion.")
            verify = True
        if verify:
            # Increase the timeout to 15 minutes if the test is tier4
            timeout = 180
            if any("tier4" in mark for mark in get_current_test_marks()):
                timeout = 900
            self.verify_deletion(timeout)
        if original_context:
            config.switch_ctx(original_context)

    @property
    def status(self):
        """
        A method that first logs the bucket's status and then calls
        the appropriate implementation

        """
        status_var = self.internal_status
        logger.info(f"{self.name} status is {status_var}")
        return status_var

    def verify_deletion(self, timeout=180, interval=5):
        """
        Super method used for logging the deletion verification
        process and then calls the appropriate implementatation

        """
        logger.info(f"Verifying deletion of {self.name}")

        try:
            for del_check in TimeoutSampler(
                timeout, interval, self.internal_verify_deletion
            ):
                if del_check:
                    logger.info(f"{self.name} was deleted successfully")
                    break
                else:
                    logger.info(f"{self.name} still exists. Retrying...")
        except TimeoutExpiredError:
            msg = f"{self.name} was not deleted within {timeout} seconds."
            logger.error(msg)
            raise TimeoutExpiredError(msg) from None

    def verify_health(self, timeout=800, interval=5, **kwargs):
        """
        Health verification function that tries to verify
        the a bucket's health by using its appropriate internal_verify_health
        function until a given time limit is reached

        Args:
            timeout (int): Timeout for the check, in seconds
            interval (int): Interval to wait between checks, in seconds

        """
        logger.info(f"Waiting for {self.name} to be healthy")
        try:
            for health_check in TimeoutSampler(
                timeout, interval, self.internal_verify_health
            ):
                if not health_check:
                    logger.info(f"{self.name} is unhealthy. Rechecking.")
                elif (
                    self._verify_s3_listing
                    and self.mcg
                    and not self.mcg.s3_verify_bucket_exists(self.name)
                ):
                    logger.info(
                        f"{self.name} is healthy, but not found in S3. Rechecking."
                    )
                else:
                    logger.info(f"{self.name} is healthy")
                    break
        except TimeoutExpiredError:
            logger.error(
                f"{self.name} did not reach a healthy state within {timeout} seconds."
            )
            obc_obj = OCP(kind="obc", namespace=self.namespace, resource_name=self.name)
            obc_yaml = obc_obj.get()
            obc_description = obc_obj.describe(resource_name=self.name)
            raise UnhealthyBucket(
                f"{self.name} did not reach a healthy state within {timeout} seconds.\n"
                f"OBC YAML:\n{json.dumps(obc_yaml, indent=2)}\n\n"
                f"OBC description:\n{obc_description}"
            )

    """
    The following methods are abstract, internal methods.
    The reason for the "internal" naming scheme/design is in order to allow each inheriting class
    to implement its appropriate methods using the necessary APIs and logics, while still
    sharing a common entry point.
    For example - the way to check MCGS3Bucket's status is by using RPC, while MCGCLIBucket's status
    has to be checked via the MCG CLI tool. However, we would like both to output the status in a
    consistent manner, without having to log/print the status each time.
    Thus, the internal_status methods only return the status message, and the general status method
    logs it and returns it further if needed.
    """

    @abstractmethod
    def internal_delete(self):
        """
        Abstract internal deletion method

        """
        raise NotImplementedError()

    @abstractmethod
    def internal_status(self):
        """
        Abstract status method

        """
        raise NotImplementedError()

    @abstractmethod
    def internal_verify_health(self):
        """
        Abstract health verification method

        """
        raise NotImplementedError()

    @abstractmethod
    def internal_verify_deletion(self):
        """
        Abstract deletion verification method

        """
        raise NotImplementedError()


class MCGCLIBucket(ObjectBucket):
    """
    Implementation of an MCG bucket using the NooBaa CLI
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        bc = f" --bucketclass {self.bucketclass.name}" if self.bucketclass else ""
        quota = f" --max-size {self.quota}" if self.quota else ""
        with tempfile.NamedTemporaryFile(
            delete=True, mode="wb", buffering=0
        ) as replication_policy_file:
            replication_policy_file.write(
                json.dumps(self.replication_policy).encode("utf-8")
            )
            replication_policy = (
                f" --replication-policy {replication_policy_file.name}"
                if self.replication_policy
                else ""
            )

            self.mcg.exec_mcg_cmd(
                f"obc create --exact {self.name}{bc}{quota}{replication_policy}"
            )

    def internal_delete(self):
        """
        Deletes the bucket using the NooBaa CLI

        Raises:
            NotFoundError: In case the OBC was not found

        """
        try:
            result = self.mcg.exec_mcg_cmd(f"obc delete {self.name}")
            if (
                "deleting" not in result.stderr.lower()
                and self.name not in result.stderr.lower()
            ):
                raise NotFoundError(result)
        except CommandFailed as e:
            result = self.mcg.exec_mcg_cmd(f"obc delete {self.name}", ignore_error=True)
            if f'Not Found: ObjectBucketClaim "{self.name}"' in str(
                result.stderr
            ) and "does not exist" in str(result.stderr):
                raise NotFoundError(e)

    @property
    def internal_status(self):
        """
        Returns the OBC status as printed by the NB CLI

        Returns:
            str: OBC status

        """
        status = self.mcg.exec_mcg_cmd(f"obc status {self.name}")
        censored_status = self._censor_status(status.stdout)
        return censored_status

    def _censor_status(self, status_str):
        """
        Omit or mask sensitive data from the status string

        Args:
            status_str (str): The status string

        Return:
            str: The censored status string

        """
        # Remove the alias s3 command from the status string since
        # it contains sensitive data which isn't relevant
        censored_status = "\n".join(
            [line for line in status_str.split("\n") if "alias s3" not in line]
        )

        # Mask any additional sensitive data based on the MCG class member
        if self.mcg:
            censored_status = mask_secrets(
                censored_status, secrets=self.mcg.data_to_mask
            )

        return censored_status

    def internal_verify_health(self):
        """
        Verifies that the bucket is healthy using the CLI

        Returns:
            bool: True if the bucket is healthy, False otherwise

        """
        return all(
            healthy_mark in self.status.replace(" ", "")
            for healthy_mark in [
                constants.HEALTHY_OB_CLI_MODE,
                constants.HEALTHY_OBC_CLI_PHASE,
            ]
        )

    def internal_verify_deletion(self):
        return self.name not in self.mcg.cli_get_all_bucket_names()


class MCGS3Bucket(ObjectBucket):
    """
    Implementation of an MCG bucket using the S3 API
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if "s3resource" in kwargs:
            self.s3resource = kwargs["s3resource"]
        else:
            self.s3resource = self.mcg.s3_resource
        self.s3client = self.mcg.s3_client

        object_lock = kwargs.pop("object_lock", False)

        try:
            if object_lock:
                logger.info(f"Creating bucket {self.name} with Object Lock enabled")
                self.s3client.create_bucket(
                    Bucket=self.name, ObjectLockEnabledForBucket=True
                )
            else:
                self.s3resource.create_bucket(Bucket=self.name)
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] == "BucketAlreadyOwnedByYou":
                logger.info(f"Bucket {self.name} already exists")
            raise e

    def internal_delete(self):
        """
        Deletes the bucket using the S3 API

        Raises:
            NotFoundError: In case the bucket was not found
        """
        try:
            response = self.s3client.get_bucket_versioning(Bucket=self.name)
            logger.info(response)
            if "Status" in response and response["Status"] == "Enabled":
                # Check if bucket has Object Lock enabled
                has_object_lock = False
                try:
                    lock_config = self.s3client.get_object_lock_configuration(
                        Bucket=self.name
                    )
                    has_object_lock = (
                        lock_config.get("ObjectLockConfiguration", {}).get(
                            "ObjectLockEnabled"
                        )
                        == "Enabled"
                    )
                    if has_object_lock:
                        logger.info(
                            f"Bucket {self.name} has Object Lock enabled, using bypass for GOVERNANCE objects"
                        )
                except botocore.exceptions.ClientError as e:
                    if (
                        e.response["Error"]["Code"]
                        != "ObjectLockConfigurationNotFoundError"
                    ):
                        logger.warning(f"Error checking Object Lock configuration: {e}")

                # Use paginator to handle buckets with >1000 versions
                paginator = self.s3client.get_paginator("list_object_versions")
                page_iterator = paginator.paginate(Bucket=self.name)

                if has_object_lock:
                    # For Object Lock buckets:
                    # 1. Try to delete each version with BypassGovernanceRetention=True
                    # 2. GOVERNANCE objects → deleted successfully
                    # 3. COMPLIANCE/Legal Hold → fails, create delete marker instead
                    retention_protected_keys = (
                        set()
                    )  # Track COMPLIANCE/legal hold objects
                    other_failed_keys = set()  # Track failures from other errors

                    for page in page_iterator:
                        for obj_version in page.get("Versions", []):
                            version_id = obj_version["VersionId"]
                            key = obj_version["Key"]
                            try:
                                # Attempt to delete with bypass (works for GOVERNANCE)
                                self.s3client.delete_object(
                                    Bucket=self.name,
                                    Key=key,
                                    VersionId=version_id,
                                    BypassGovernanceRetention=True,
                                )
                                logger.debug(
                                    f"Deleted GOVERNANCE object {key} (version {version_id})"
                                )
                            except botocore.exceptions.ClientError as e:
                                error_code = e.response["Error"]["Code"]
                                if error_code == "AccessDenied":
                                    # COMPLIANCE retention or legal hold - cannot delete by version
                                    logger.debug(
                                        f"Cannot delete {key} (version {version_id}) - "
                                        f"COMPLIANCE retention or legal hold. Will create delete marker."
                                    )
                                    retention_protected_keys.add(key)
                                else:
                                    # Other errors (network, permissions, etc.) - track separately
                                    logger.warning(
                                        f"Unexpected error deleting {key} (version {version_id}): {e}"
                                    )
                                    other_failed_keys.add(key)

                    # Create delete markers for retention-protected objects only
                    if retention_protected_keys:
                        logger.info(
                            f"Creating delete markers for {len(retention_protected_keys)} "
                            f"COMPLIANCE/protected objects"
                        )
                        for key in retention_protected_keys:
                            try:
                                self.s3client.delete_object(Bucket=self.name, Key=key)
                                logger.debug(f"Created delete marker for {key}")
                            except botocore.exceptions.ClientError as e:
                                logger.warning(
                                    f"Cannot create delete marker for {key}: {e}"
                                )
                else:
                    # For regular versioned buckets: delete by version
                    for page in page_iterator:
                        # Delete object versions from this page
                        for obj_version in page.get("Versions", []):
                            try:
                                self.s3client.delete_object(
                                    Bucket=self.name,
                                    Key=obj_version["Key"],
                                    VersionId=obj_version["VersionId"],
                                )
                            except botocore.exceptions.ClientError as e:
                                logger.warning(
                                    f"Cannot delete {obj_version['Key']} (version {obj_version['VersionId']}): {e}"
                                )

                        # Delete delete markers from this page
                        for marker in page.get("DeleteMarkers", []):
                            try:
                                self.s3client.delete_object(
                                    Bucket=self.name,
                                    Key=marker["Key"],
                                    VersionId=marker["VersionId"],
                                )
                            except botocore.exceptions.ClientError as e:
                                logger.warning(
                                    f"Cannot delete marker for {marker['Key']}: {e}"
                                )
            else:
                delete_all_objects_in_batches(
                    s3_resource=self.s3resource, bucket_name=self.name
                )
            if any("scale" in mark for mark in get_current_test_marks()):
                sleep(1800)

            try:
                self.s3resource.Bucket(self.name).delete()
                logger.info(f"Bucket {self.name} deleted successfully")
            except botocore.exceptions.ClientError as delete_err:
                if delete_err.response["Error"]["Code"] == "BucketNotEmpty":
                    # Only treat as retention-related if we actually found retention-protected objects
                    if has_object_lock and retention_protected_keys:
                        logger.warning(
                            f"Bucket {self.name} not empty - {len(retention_protected_keys)} "
                            f"COMPLIANCE objects or legal holds remain. "
                            f"This is expected for Object Lock buckets with active retention. "
                            f"Bucket will be cleaned up when retention expires."
                        )
                        # Raise custom exception to skip verification step (saves 180s timeout)
                        raise BucketNotEmptyDueToRetention(
                            f"Bucket {self.name} has {len(retention_protected_keys)} "
                            f"protected objects with active retention"
                        )
                    else:
                        # BucketNotEmpty for other reasons - propagate the error
                        logger.error(
                            f"Bucket {self.name} deletion failed: BucketNotEmpty "
                            f"(not due to retention - check logs for deletion errors)"
                        )
                        raise
                else:
                    raise

        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchBucket":
                logger.info(f"Bucket {self.name} doesn't exist")
                raise NotFoundError(e)
            else:
                raise e

    @property
    def internal_status(self):
        """
        Returns the OBC mode as shown in the NB UI and retrieved via RPC

        Returns:
            str: The bucket's mode

        """
        return self.mcg.get_bucket_info(self.name).get("mode")

    def internal_verify_health(self):
        """
        Verifies that the bucket is healthy by checking its mode

        Returns:
            bool: True if the bucket is healthy, False otherwise

        """
        return self.status == constants.HEALTHY_OB

    def internal_verify_deletion(self):
        return self.name not in self.mcg.s3_get_all_bucket_names()


class OCBucket(ObjectBucket):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def internal_delete(self, verify=True):
        """
        Deletes the bucket using the OC CLI

        Raises:
            NotFoundError: In case the OBC was not found
        """
        try:
            OCP(kind="obc", namespace=self.namespace).delete(resource_name=self.name)
        except CommandFailed as e:
            if "NotFound" or "not found" in str(e):
                raise NotFoundError(e)

    @property
    def internal_status(self):
        """
        Returns the OBC's phase

        Returns:
            str: OBC phase

        """
        return OCP(kind="obc", namespace=self.namespace, resource_name=self.name).get()[
            "status"
        ]["phase"]

    def internal_verify_health(self):
        """
        Verifies that the bucket is healthy by checking its phase

        Returns:
            bool: True if the bucket is healthy, False otherwise

        """
        return self.status == constants.HEALTHY_OBC

    def internal_verify_deletion(self):
        return self.name not in oc_get_all_obc_names()


class MCGOCBucket(OCBucket):
    """
    Implementation of an MCG bucket using the OC CLI
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        obc_data = templating.load_yaml(constants.MCG_OBC_YAML)
        if self.name is None:
            self.name = create_unique_resource_name("oc", "obc")
        obc_data["metadata"]["name"] = self.name
        obc_data["spec"]["bucketName"] = self.name
        obc_data["spec"]["storageClassName"] = f"{self.namespace}.noobaa.io"
        obc_data["metadata"]["namespace"] = self.namespace
        if self.bucketclass or self.replication_policy:
            obc_data.setdefault("spec", {}).setdefault("additionalConfig", {})
        if self.bucketclass:
            obc_data["spec"]["additionalConfig"].setdefault(
                "bucketclass", self.bucketclass.name
            )
        if self.replication_policy:
            obc_data["spec"]["additionalConfig"].setdefault(
                "replicationPolicy", json.dumps(self.replication_policy)
            )
        create_resource(**obc_data)


class VectorOCBucket(OCBucket):
    """
    Implementation of an MCG Vector bucket using the OC CLI
    """

    _verify_s3_listing = False  # Skip S3 bucket existence check for vector buckets

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        obc_data = templating.load_yaml(constants.VECTOR_OBC_YAML)
        if self.name is None:
            self.name = create_unique_resource_name("vector-oc", "obc")
        obc_data["metadata"]["name"] = self.name
        obc_data["spec"]["bucketName"] = self.name
        obc_data["spec"]["storageClassName"] = f"{self.namespace}.noobaa.io"
        obc_data["metadata"]["namespace"] = self.namespace

        # Ensure additionalConfig exists
        obc_data.setdefault("spec", {}).setdefault("additionalConfig", {})

        # Always set bucketType to vector
        obc_data["spec"]["additionalConfig"]["bucketType"] = "vector"

        # Add bucketclass if specified
        if self.bucketclass:
            obc_data["spec"]["additionalConfig"]["bucketclass"] = self.bucketclass.name

        create_resource(**obc_data)


class RGWOCBucket(OCBucket):
    """
    Implementation of an RGW bucket using the S3 API
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        obc_data = templating.load_yaml(constants.MCG_OBC_YAML)
        if self.name is None:
            self.name = create_unique_resource_name("oc", "obc")
        obc_data["metadata"]["name"] = self.name
        obc_data["spec"]["bucketName"] = self.name
        if self.quota:
            obc_data["spec"]["additionalConfig"] = self.quota
        if storagecluster_independent_check():
            obc_data["spec"][
                "storageClassName"
            ] = constants.DEFAULT_EXTERNAL_MODE_STORAGECLASS_RGW
        else:
            obc_data["spec"]["storageClassName"] = constants.DEFAULT_STORAGECLASS_RGW
        obc_data["metadata"]["namespace"] = self.namespace
        create_resource(**obc_data)


class MCGNamespaceBucket(ObjectBucket):
    """
    Implementation of an MCG bucket using the S3 API
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.read_ns_resources = kwargs.get("read_ns_resources")
        self.write_ns_resource = kwargs.get("write_ns_resource")
        self.mcg.send_rpc_query(
            "bucket_api",
            "create_bucket",
            {
                "name": self.name,
                "namespace": {
                    "write_resource": self.write_ns_resource,
                    "read_resources": self.read_ns_resources,
                },
            },
        )

    def internal_delete(self):
        """
        Deletes the bucket using the S3 API
        """
        self.mcg.send_rpc_query("bucket_api", "delete_bucket", {"name": self.name})

    @property
    def internal_status(self):
        """
        Returns the OBC mode as shown in the NB UI and retrieved via RPC

        Returns:
            str: The bucket's mode

        """
        return self.mcg.get_bucket_info(self.name).get("mode")

    def internal_verify_health(self):
        """
        Verifies that the bucket is healthy by checking its mode

        Returns:
            bool: True if the bucket is healthy, False otherwise

        """
        # Retrieve the NooBaa system information
        system_state = self.mcg.read_system()

        # Retrieve the correct namespace bucket info
        match_buckets = [
            ns_bucket
            for ns_bucket in system_state.get("buckets")
            if ns_bucket.get("name") == self.name
        ]
        if not match_buckets:
            return False
        ns_properties = match_buckets[0].get("namespace")
        actual_read_resources = ns_properties.get("read_resources")
        actual_write_resource = ns_properties.get("write_resource")

        expected_read_resources = self.read_ns_resources
        if isinstance(self.read_ns_resources[0], dict):
            actual_read_resources = [
                (r["resource"], r["path"]) for r in actual_read_resources
            ]
            expected_read_resources = [
                (r["resource"], r["path"]) for r in self.read_ns_resources
            ]

        return set(actual_read_resources) == set(expected_read_resources) and set(
            actual_write_resource
        ) == set(self.write_ns_resource)

    def internal_verify_deletion(self):
        # Retrieve the NooBaa system information
        system_state = self.mcg.read_system()

        # Retrieve the correct namespace bucket info
        match_buckets = [
            ns_bucket
            for ns_bucket in system_state.get("buckets")
            if ns_bucket.get("name") == self.name
        ]
        return len(match_buckets) == 0


BUCKET_MAP = {
    "s3": MCGS3Bucket,
    "oc": MCGOCBucket,
    "cli": MCGCLIBucket,
    "rgw-oc": RGWOCBucket,
    "mcg-namespace": MCGNamespaceBucket,
    "vector-oc": VectorOCBucket,
}


def wait_for_obc_phase(obc_name, namespace, phase, timeout=300):
    """
    Wait for ObjectBucketClaim to reach specified phase.

    This is a generic helper for waiting on OBC phase transitions, particularly
    useful for client cluster scenarios where OCP.wait_for_phase() doesn't work
    due to ObjectBucketClaim not having _has_phase=True.

    Args:
        obc_name (str): Name of the ObjectBucketClaim
        namespace (str): Namespace containing the OBC
        phase (str): Desired phase (e.g., "Bound")
        timeout (int): Timeout in seconds (default: 300)

    Raises:
        TimeoutExpiredError: If OBC doesn't reach desired phase within timeout

    Example:
        >>> from ocs_ci.ocs.resources.objectbucket import wait_for_obc_phase
        >>> from ocs_ci.ocs import constants
        >>> wait_for_obc_phase("my-obc", "openshift-storage", constants.STATUS_BOUND)

    """
    logger.info(f"Waiting for OBC '{obc_name}' to reach phase '{phase}'")
    obc_obj = OCP(kind="ObjectBucketClaim", namespace=namespace, resource_name=obc_name)

    def _check_phase():
        """Check if OBC has reached the desired phase."""
        try:
            obc_data = obc_obj.get()
            current_phase = obc_data.get("status", {}).get("phase")
            logger.debug(f"OBC {obc_name} current phase: {current_phase}")
            return current_phase == phase
        except Exception as e:
            logger.warning(f"Error checking OBC phase: {e}")
            return False

    sample = TimeoutSampler(timeout=timeout, sleep=10, func=_check_phase)
    if not sample.wait_for_func_status(result=True):
        raise TimeoutExpiredError(
            f"OBC '{obc_name}' did not reach phase '{phase}' within {timeout} seconds"
        )

    logger.info(f"OBC '{obc_name}' reached phase '{phase}'")


def get_s3_credentials_from_obc(obc_name, namespace):
    """
    Extract S3 credentials from ObjectBucketClaim Secret and ConfigMap.

    This helper extracts all necessary information to create an S3 client
    from an OBC's associated Secret and ConfigMap resources.

    Args:
        obc_name (str): Name of the ObjectBucketClaim
        namespace (str): Namespace containing the OBC

    Returns:
        dict: Dictionary containing S3 connection details:
            - bucket_name (str): Name of the S3 bucket
            - endpoint (str): S3 endpoint URL
            - access_key_id (str): AWS access key ID
            - secret_access_key (str): AWS secret access key
            - region (str): AWS region (if available)

    Raises:
        AssertionError: If bucket name is not found in ConfigMap

    Example:
        >>> from ocs_ci.ocs.resources.objectbucket import get_s3_credentials_from_obc
        >>> import boto3
        >>> creds = get_s3_credentials_from_obc("my-obc", "openshift-storage")
        >>> s3_client = boto3.client(
        ...     "s3",
        ...     aws_access_key_id=creds["access_key_id"],
        ...     aws_secret_access_key=creds["secret_access_key"],
        ...     endpoint_url=f"https://{creds['endpoint']}",
        ...     verify=False
        ... )

    """
    logger.info(
        "Extracting S3 credentials from OBC '%s' in namespace '%s'", obc_name, namespace
    )

    configmap_obj = OCP(kind=constants.CONFIGMAP, namespace=namespace)
    secret_obj = OCP(kind=constants.SECRET, namespace=namespace)

    configmap_data = configmap_obj.get(resource_name=obc_name)
    secret_data = secret_obj.get(resource_name=obc_name)

    bucket_name = configmap_data["data"].get("BUCKET_NAME")
    endpoint = configmap_data["data"]["BUCKET_HOST"]
    access_key_id = base64.b64decode(secret_data["data"]["AWS_ACCESS_KEY_ID"]).decode(
        "utf-8"
    )
    secret_access_key = base64.b64decode(
        secret_data["data"]["AWS_SECRET_ACCESS_KEY"]
    ).decode("utf-8")

    # Region is optional
    region = configmap_data["data"].get("BUCKET_REGION")

    assert bucket_name, f"Bucket name not found in ConfigMap for OBC {obc_name}"

    logger.info(
        "Retrieved credentials for bucket '%s' at endpoint '%s'", bucket_name, endpoint
    )

    return {
        "bucket_name": bucket_name,
        "endpoint": endpoint,
        "access_key_id": access_key_id,
        "secret_access_key": secret_access_key,
        "region": region,
    }
