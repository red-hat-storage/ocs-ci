import logging
from ocs_ci.ocs import constants
from ocs_ci.ocs.resources.backingstore import BackingStore
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError

from ocs_ci.framework import config
from ocs_ci.ocs.ocp import OCP
from ocs_ci.helpers.helpers import create_unique_resource_name

log = logging.getLogger(__name__)


class BucketClass:
    """
    A class that represents BucketClass objects

    """

    def __init__(
        self,
        name,
        backingstores,
        namespacestores,
        placement_policy,
        replication_policy,
        namespace_policy,
        archive_policy=None,
    ):
        self.name = name
        self.backingstores = backingstores
        self.namespacestores = namespacestores
        self.placement_policy = placement_policy
        self.replication_policy = replication_policy
        self.namespace_policy = namespace_policy
        self.archive_policy = archive_policy

    # TODO: verify health of bucketclass

    def delete(self):
        log.info(f"Cleaning up bucket class {self.name}")

        OCP(namespace=config.ENV_DATA["cluster_namespace"]).exec_oc_cmd(
            command=f"delete bucketclass {self.name}", out_yaml_format=False
        )

        log.info(f"Verifying whether bucket class {self.name} exists after deletion")
        # Todo: implement deletion assertion


def bucket_class_factory(
    request,
    mcg_obj,
    backingstore_factory,
    namespace_store_factory,
    cluster_context=config.RunWithProviderConfigContextIfAvailable,
):
    """
    Create a bucket class factory. Calling this fixture creates a new custom bucket class.
    For a custom backingstore(s), provide the 'backingstore_dict' parameter.

    Args:
        request (object): Pytest built-in fixture
        mcg_obj (MCG): An MCG object containing the MCG S3 connection credentials
        backingstore_factory: Factory for backing store creation
        cluster_context (object): context object in which the bucket will be created.
            Default is provider context.

    """
    interfaces = ["oc", "cli"]
    created_bucket_classes = []

    def _create_bucket_class(bucket_class_dict):
        """
        Creates and deletes all bucket classes that were created as part of the test

        Args:
            bucket_class_dict (dict): Dictionary containing the description of the bucket class.
                Possible keys and values are:
                - interface (str): The interface to use for creation of buckets.
                    OC | CLI

                - placement_policy (str): The Placement policy for this bucket class.
                    Spread | Mirror

                - backingstore_dict (dict): A dictionary compatible with the backing store factory
                  requirements. (Described in backingstore.py, under _create_backingstore)

                - replication_policy (tuple): A tuple representing the replication policy
                  to be added to the bucketclass, containing the following fields,
                  in this particular order:
                    - rule_id (str): A rule ID / name
                    - destination_bucket (str): The name of the bucket to replicate all objects to
                    - prefix (str, optional): A prefix to limit replication only to objects beginning
                      with the chosen prefix.

                - namespace_policy_dict (dict):  A dictionary compatible with the namespace store factory.
                Needs to contain the following keys and values:
                    - type (str): Single | Multi | Cache
                    - namespacestore_dict (dict): Identical format to backingstore_dict, contains
                      data that's forwarded to cloud_uls_factory.
                    - namespacestores (list): If namespacestores list is provided instead of
                      namespacestore_dict then NamespaceStore instances provided in the list are
                      used. First NamespaceStore is used as write resource. All of them are used
                      as read resources.
                      for cache bucket a required field of ttl (int), the behavior for this field is
                      after the amount of ms has passed noobaa will go to the underlying storage and
                      check if the etag of the file has changed.
                      **Very important** ttl field is in ms not seconds!!

                - archive_policy (str): The name of an existing archive NamespaceStore
                  to use as the deepArchiveResource. Supported only with the 'oc' and
                  'cli' interfaces, and on the 'cli' interface only over backingstores.

                - archive_nss_dict (dict): A namespace store factory dictionary used to
                  create the archive NamespaceStore. The created store's name becomes the
                  archive_policy. For the archive platform, each entry is a tuple of
                  (amount, target_bucket, account_name). Supported only with the 'oc'
                  and 'cli' interfaces. The archive NamespaceStore is created using the
                  same interface as the bucketclass.

        Returns:
            BucketClass: A Bucket Class object.

        """
        with cluster_context():
            if "interface" in bucket_class_dict:
                interface = bucket_class_dict["interface"]
                if interface.lower() not in interfaces:
                    raise RuntimeError(
                        f"Invalid interface type received: {interface}. "
                        f'available types: {", ".join(interfaces)}'
                    )
            else:
                interface = "OC"

            if "timeout" in bucket_class_dict:
                timeout = bucket_class_dict["timeout"]
            else:
                timeout = 600

            namespace_policy = {}
            backingstores = None
            namespacestores = None
            placement_policy = None
            vector_policy = None

            archive_policy = bucket_class_dict.get("archive_policy")

            if "vector_policy" in bucket_class_dict and interface.lower() != "oc":
                raise RuntimeError(
                    f"vector_policy is supported only with 'oc' interface, got: {interface}"
                )

            if (
                archive_policy or "archive_nss_dict" in bucket_class_dict
            ) and interface.lower() not in ("oc", "cli"):
                raise RuntimeError(
                    "archive_policy and archive_nss_dict are supported only with "
                    f"the 'oc' and 'cli' interfaces, got: {interface}"
                )

            if "archive_nss_dict" in bucket_class_dict:
                archive_nss = namespace_store_factory(
                    interface, bucket_class_dict["archive_nss_dict"]
                )
                archive_policy = archive_nss[0].name

            if "vector_policy" in bucket_class_dict:
                # Vector policy for vector buckets
                vector_policy = {
                    "resource": bucket_class_dict["vector_policy"]["resource"],
                    "vectorDBType": bucket_class_dict["vector_policy"].get(
                        "vector_db_type", "lance"
                    ),
                }
            elif "namespace_policy_dict" in bucket_class_dict:
                if "namespacestore_dict" in bucket_class_dict["namespace_policy_dict"]:
                    nss_dict = bucket_class_dict["namespace_policy_dict"][
                        "namespacestore_dict"
                    ]
                    namespacestores = namespace_store_factory(interface, nss_dict)
                    namespace_policy["type"] = bucket_class_dict[
                        "namespace_policy_dict"
                    ]["type"]
                    if namespace_policy["type"] == "Cache":
                        namespace_policy["cache"] = {
                            "hubResource": namespacestores[0].name,
                            "caching": {
                                "ttl": bucket_class_dict["namespace_policy_dict"]["ttl"]
                            },
                        }
                    else:
                        namespace_policy["read_resources"] = [
                            nss.name for nss in namespacestores
                        ]
                        namespace_policy["write_resource"] = namespacestores[0].name
                elif "namespacestores" in bucket_class_dict["namespace_policy_dict"]:
                    namespacestores = bucket_class_dict["namespace_policy_dict"][
                        "namespacestores"
                    ]
                    namespace_policy["type"] = bucket_class_dict[
                        "namespace_policy_dict"
                    ]["type"]
                    if namespace_policy["type"] == "Cache":
                        namespace_policy["cache"] = {
                            "hubResource": namespacestores[0].name,
                            "caching": {
                                "ttl": bucket_class_dict["namespace_policy_dict"]["ttl"]
                            },
                        }
                    else:
                        namespace_policy["read_resources"] = [
                            nss.name for nss in namespacestores
                        ]
                        namespace_policy["write_resource"] = namespacestores[0].name

            elif "backingstores" in bucket_class_dict:
                backingstores = bucket_class_dict["backingstores"]
            elif "backingstore_dict" in bucket_class_dict:
                try:
                    backingstores = [
                        backingstore
                        for backingstore in backingstore_factory(
                            interface,
                            bucket_class_dict["backingstore_dict"],
                            timeout=timeout,
                        )
                    ]
                except TimeoutExpiredError:
                    log.info(f"Backingstore was not created after {timeout} secs")
                    raise
            else:
                # Reference the pre-existing default backingstore by name only.
                # Its real type is platform-dependent (pv-pool on bare metal, a
                # cloud type such as ibm-cos/aws-s3 otherwise), so pass None
                # rather than fabricating a possibly-wrong type.
                backingstores = [
                    BackingStore(
                        constants.DEFAULT_NOOBAA_BACKINGSTORE,
                        method="oc",
                        type=None,
                    )
                ]

            if "placement_policy" in bucket_class_dict:
                placement_policy = bucket_class_dict["placement_policy"]
            else:
                placement_policy = "Spread"

            if "replication_policy" in bucket_class_dict:
                replication_policy_tuple = bucket_class_dict["replication_policy"]
                replication_policy = [
                    {
                        "rule_id": replication_policy_tuple[0],
                        "destination_bucket": replication_policy_tuple[1],
                        "filter": {
                            "prefix": (
                                replication_policy_tuple[2]
                                if replication_policy_tuple[2] is not None
                                else ""
                            )
                        },
                    }
                ]
            else:
                replication_policy = None

            bucket_class_name = create_unique_resource_name(
                resource_description="bucketclass", resource_type=interface.lower()
            )
            if interface.lower() == "oc":
                mcg_obj.oc_create_bucketclass(
                    bucket_class_name,
                    backingstores,
                    placement_policy,
                    namespace_policy,
                    replication_policy,
                    vector_policy,
                    archive_policy,
                )
            elif interface.lower() == "cli" and backingstores:
                mcg_obj.cli_create_bucketclass_over_backingstores(
                    bucket_class_name,
                    backingstores,
                    placement_policy,
                    replication_policy,
                    archive_policy,
                )
            else:
                mcg_obj.cli_create_bucketclass_over_namespacestores(
                    bucket_class_name, namespacestores, namespace_policy
                )

            bucket_class_object = BucketClass(
                bucket_class_name,
                backingstores,
                namespacestores,
                placement_policy,
                replication_policy,
                namespace_policy,
                archive_policy,
            )
            created_bucket_classes.append(bucket_class_object)
        return bucket_class_object

    def bucket_class_cleanup():
        with cluster_context():
            for bucket_class in created_bucket_classes:
                try:
                    bucket_class.delete()
                except CommandFailed as e:
                    if "NotFound" in str(e):
                        log.warning(
                            f"{bucket_class.name} could not be found in cleanup"
                        )
                    else:
                        raise

    request.addfinalizer(bucket_class_cleanup)

    return _create_bucket_class
