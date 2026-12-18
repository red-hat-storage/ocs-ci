import base64
import logging

from ocs_ci.framework import config
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs import constants
from ocs_ci.helpers.helpers import (
    create_resource,
    storagecluster_independent_check,
)
from ocs_ci.utility import templating

logger = logging.getLogger(__name__)


class RGW(object):
    """
    Wrapper class for interaction with a cluster's RGW service
    """

    def __init__(self, namespace=None):
        self.namespace = (
            namespace if namespace else config.ENV_DATA["cluster_namespace"]
        )

        if storagecluster_independent_check():
            sc_name = constants.DEFAULT_EXTERNAL_MODE_STORAGECLASS_RGW
        else:
            sc_name = constants.DEFAULT_STORAGECLASS_RGW

        self.storageclass = OCP(
            kind="storageclass", namespace=namespace, resource_name=sc_name
        )
        self.s3_internal_endpoint = self.get_s3_internal_endpoint()
        self.region = self.storageclass.get().get("parameters").get("region")
        # Todo: Implement retrieval in cases where CephObjectStoreUser is available
        self.key_id = None
        self.secret_key = None
        self.s3_resource = None

    def get_external_mode_endpoint(self):
        """
        Get the S3 endpoint of an external mode RGW from the CephObjectStore status

        Returns:
            str: The external RGW S3 endpoint

        """
        cephobjectstore = OCP(
            kind=constants.CEPHOBJECTSTORE,
            namespace=self.namespace,
            resource_name=constants.RGW_ROUTE_EXTERNAL_MODE,
        ).get()
        endpoints = cephobjectstore["status"]["endpoints"]
        if config.EXTERNAL_MODE.get("rgw_secure"):
            return endpoints["secure"][0]
        return endpoints["insecure"][0]

    def get_s3_internal_endpoint(self):
        """
        Get the S3 endpoint that in-cluster consumers, such as MCG backingstores
        and namespacestores, should use to reach the RGW.

        In external mode the RGW runs outside of the cluster, so the endpoint is
        taken from the CephObjectStore status. In internal mode it is built from
        the RGW service, preferring the secure port when the service exposes one.

        Returns:
            str: The in-cluster RGW S3 endpoint

        """
        if storagecluster_independent_check():
            return self.get_external_mode_endpoint()

        rgw_service = OCP(
            kind=constants.SERVICE,
            namespace=self.namespace,
            resource_name=constants.RGW_SERVICE_INTERNAL_MODE,
        ).get()
        ports = {port["name"]: port["port"] for port in rgw_service["spec"]["ports"]}
        scheme = "https" if "https" in ports else "http"
        return (
            f"{scheme}://{constants.RGW_SERVICE_INTERNAL_MODE}."
            f"{self.namespace}.svc:{ports[scheme]}"
        )

    def get_credentials(self, secret_name=constants.NOOBAA_OBJECTSTOREUSER_SECRET):
        """
        Get Endpoint, Access key and Secret key from OCS secret. Endpoint is
        taken from rgw exposed service. Use rgw_endpoint fixture in test to get
        it exposed.

        Args:
            secret_name (str): Name of secret to be used
                for getting RGW credentials

        Returns:
            tuple: Endpoint, Access key, Secret key

        """
        secret_ocp_obj = OCP(kind=constants.SECRET, namespace=self.namespace)

        if storagecluster_independent_check():
            secret_name = constants.EXTERNAL_MODE_NOOBAA_OBJECTSTOREUSER_SECRET
            endpoint = self.get_external_mode_endpoint()

        else:
            route_ocp_obj = OCP(
                kind=constants.ROUTE, namespace=config.ENV_DATA["cluster_namespace"]
            )
            endpoint = route_ocp_obj.get(
                resource_name=constants.RGW_ROUTE_INTERNAL_MODE
            )
            endpoint = f"http://{endpoint['status']['ingress'][0]['host']}"

        creds_secret_obj = secret_ocp_obj.get(secret_name)
        access_key = base64.b64decode(
            creds_secret_obj.get("data").get("AccessKey")
        ).decode("utf-8")
        secret_key = base64.b64decode(
            creds_secret_obj.get("data").get("SecretKey")
        ).decode("utf-8")
        return endpoint, access_key, secret_key


def create_ec_cephobjectstore():
    """
    Create an erasure-coded CephObjectStore with a replicated metadata pool
    and an erasure-coded data pool, then create the corresponding bucket
    StorageClass.

    Erasure coding parameters are read from config.DEPLOYMENT:
        ec_data_chunks (int): number of data chunks, k value (default: 2)
        ec_coding_chunks (int): number of coding chunks, m value (default: 1)
        ec_failure_domain (str): failure domain (default: "host")
    """
    # K + M must be changed to 4+2 whenever it is possible.
    # 2 + 1 is not officially supported due to poor data redundancy
    k = config.DEPLOYMENT.get("ec_data_chunks", 2)
    m = config.DEPLOYMENT.get("ec_coding_chunks", 1)
    fd = config.DEPLOYMENT.get("ec_failure_domain", "host")
    namespace = config.ENV_DATA["cluster_namespace"]
    os_name = constants.CEPHOBJECTSTORE_NAME_EC
    sc_name = constants.DEFAULT_STORAGECLASS_RGW_EC

    logger.info(
        f"Creating EC CephObjectStore '{os_name}' with k={k}, m={m}, "
        f"failureDomain={fd}"
    )

    os_data = templating.load_yaml(constants.EC_CEPHOBJECTSTORE_YAML)
    os_data["metadata"]["name"] = os_name
    os_data["metadata"]["namespace"] = namespace
    os_data["spec"]["dataPool"]["failureDomain"] = fd
    os_data["spec"]["dataPool"]["erasureCoded"]["dataChunks"] = k
    os_data["spec"]["dataPool"]["erasureCoded"]["codingChunks"] = m

    os_obj = create_resource(**os_data)
    logger.info(f"Waiting for EC CephObjectStore '{os_name}' to reach Ready phase")
    os_obj.ocp.wait_for_resource(
        condition=constants.STATUS_READY,
        resource_name=os_name,
        column="PHASE",
        timeout=600,
    )

    logger.info(f"Creating bucket StorageClass '{sc_name}' for EC CephObjectStore")

    sc_data = templating.load_yaml(constants.EC_STORAGECLASS_RGW_YAML)
    sc_data["metadata"]["name"] = sc_name
    sc_data["parameters"]["objectStoreName"] = os_name
    sc_data["parameters"]["objectStoreNamespace"] = namespace

    create_resource(**sc_data)
    logger.info(
        f"EC CephObjectStore '{os_name}' and StorageClass '{sc_name}' created successfully"
    )
