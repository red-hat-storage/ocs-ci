from copy import deepcopy
import logging
import tempfile

from ocs_ci.deployment.encryption import add_in_transit_encryption_to_cluster_data
from ocs_ci.deployment.helpers import storage_class
from ocs_ci.deployment.helpers.mcg_helpers import mcg_only_deployment
from ocs_ci.framework import config, merge_dict
from ocs_ci.framework.logger_helper import log_step
from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants, defaults, ocp
from ocs_ci.ocs.exceptions import UnsupportedFeatureError
from ocs_ci.ocs.node import get_node_objs
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.storage_cluster import setup_ceph_debug
from ocs_ci.utility import kms as KMS, pgsql, templating, version
from ocs_ci.utility.networking import add_data_replication_separation_to_cluster_data
from ocs_ci.utility.utils import get_az_count, run_cmd


logger = logging.getLogger(__name__)


def apply_ceph_cluster_mon_count(cluster_data, mon_count):
    """
    Set managedResources.cephCluster.monCount when mon_count is 5.

    Args:
        cluster_data (dict): StorageCluster CR data
        mon_count (int | None): Desired mon count from DEPLOYMENT.mon_count

    Returns:
        dict: Updated cluster_data

    """
    if mon_count == 5:
        cluster_data["spec"].setdefault("managedResources", {}).setdefault(
            "cephCluster", {}
        )["monCount"] = 5
        logger.info("Setting StorageCluster managedResources.cephCluster.monCount=5")
    return cluster_data


class StorageClusterSetup(object):
    """
    Performs the setup of the StorageCluster for Data Foundation deployments
    """

    def __init__(self):
        """
        Args:
            deployment (Deployment): The deployment object

        """
        self.platform = config.ENV_DATA["platform"]
        self.namespace = config.ENV_DATA["cluster_namespace"]
        self.ocs_version = version.get_semantic_ocs_version_from_config()
        self.ocp_version = version.get_semantic_ocp_version_from_config()
        self.arbiter_deployment = config.DEPLOYMENT.get("arbiter_deployment")
        self.local_storage = config.DEPLOYMENT.get("local_storage")
        self.managed_ibmcloud = (
            config.ENV_DATA.get("platform") == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA.get("deployment_type") == "managed"
        )
        self.create_public_net = config.ENV_DATA.get("multus_create_public_net")
        self.create_cluster_net = config.ENV_DATA.get("multus_create_cluster_net")

    def setup_storage_cluster(self):
        # create custom storage class for StorageCluster CR if necessary
        if config.ENV_DATA.get("custom_storage_class_path") is not None:
            config.ENV_DATA["storage_class"] = storage_class.create_custom_storageclass(
                config.ENV_DATA.get("custom_storage_class_path")
            )

        # Set rook log level
        helpers.set_rook_log_level()

        # creating StorageCluster
        if config.DEPLOYMENT.get("kms_deployment"):
            kms = KMS.get_kms_deployment()
            kms.deploy()

        if config.ENV_DATA["mcg_only_deployment"]:
            mcg_only_deployment()
            return

        log_step("Setup StorageCluster preferences before applying CR")
        cluster_data = templating.load_yaml(constants.STORAGE_CLUSTER_YAML)
        # Figure out all the OCS modules enabled/disabled
        # CLI parameter --disable-components takes the precedence over
        # anything which comes from config file
        if config.ENV_DATA.get("disable_components"):
            for component in config.ENV_DATA["disable_components"]:
                config.COMPONENTS[f"disable_{component}"] = True
                logger.warning(f"disabling: {component}")

        if config.DEPLOYMENT.get("host_network"):
            logger.info("Using host network for ODF operator")
            cluster_data["spec"]["network"] = {"hostNetwork": True}

        if config.ENV_DATA.get("odf_provider_mode_deployment", False):
            cluster_data["spec"]["providerAPIServerServiceType"] = "NodePort"

        if config.DEPLOYMENT.get("provider_api_server_service_type"):
            cluster_data["spec"]["providerAPIServerServiceType"] = (
                config.DEPLOYMENT.get("provider_api_server_service_type")
            )

        # Update cluster_data with respective component enable/disable
        for key in config.COMPONENTS.keys():
            comp_name = constants.OCS_COMPONENTS_MAP[key.split("_")[1]]
            if config.COMPONENTS[key]:
                if "noobaa" in key:
                    merge_dict(
                        cluster_data,
                        {
                            "spec": {
                                "multiCloudGateway": {"reconcileStrategy": "ignore"}
                            }
                        },
                    )
                else:
                    merge_dict(
                        cluster_data,
                        {
                            "spec": {
                                "managedResources": {
                                    f"{comp_name}": {"reconcileStrategy": "ignore"}
                                }
                            }
                        },
                    )

        device_class = config.ENV_DATA.get("device_class")
        if self.arbiter_deployment:
            from ocs_ci.deployment.deployment import get_arbiter_location

            cluster_data["spec"]["arbiter"] = {}
            cluster_data["spec"]["nodeTopologies"] = {}
            cluster_data["spec"]["arbiter"]["enable"] = True
            cluster_data["spec"]["nodeTopologies"][
                "arbiterLocation"
            ] = get_arbiter_location()
            cluster_data["spec"]["storageDeviceSets"][0]["replica"] = 4

        cluster_data["metadata"]["name"] = config.ENV_DATA["storage_cluster_name"]
        cluster_data["metadata"]["namespace"] = self.namespace

        deviceset_data = cluster_data["spec"]["storageDeviceSets"][0]
        device_size = int(config.ENV_DATA.get("device_size", defaults.DEVICE_SIZE))
        if device_class:
            deviceset_data["deviceClass"] = device_class

        logger.debug(
            "Flexible scaling is available from version 4.7 on LSO cluster with less than 3 zones"
        )
        zone_num = get_az_count()
        if (
            self.local_storage
            and self.ocs_version >= version.VERSION_4_7
            and zone_num < 3
            and not config.DEPLOYMENT.get("arbiter_deployment")
            and self.platform not in constants.HCI_PROVIDER_CLIENT_PLATFORMS
            and self.platform != constants.FYRE_PLATFORM
        ):
            cluster_data["spec"]["flexibleScaling"] = True
            # https://bugzilla.redhat.com/show_bug.cgi?id=1921023
            cluster_data["spec"]["storageDeviceSets"][0]["count"] = (
                config.DEPLOYMENT.get("ocs_operator_nodes_to_label", 3)
            )
            cluster_data["spec"]["storageDeviceSets"][0]["replica"] = 1
        elif (
            self.platform.lower() == constants.FYRE_PLATFORM
            or self.platform in constants.HCI_PROVIDER_CLIENT_PLATFORMS
        ):
            from ocs_ci.deployment.helpers.baremetal_disk_helpers import (
                disks_available_to_cleanup,
            )

            nodes_obj = OCP(
                kind=constants.NODE,
                selector=f"{constants.OPERATOR_NODE_LABEL}",
            )
            nodes_data = nodes_obj.get()["items"]
            node_names = [nodes["metadata"]["name"] for nodes in nodes_data]

            no_of_worker_nodes = len(node_names)
            number_of_disks_available_total = 0
            # count number of disks available on all labeled nodes and divide to number of nodes
            for node in node_names:
                node_obj_list = get_node_objs([node])
                number_of_disks_available_total += len(
                    disks_available_to_cleanup(node_obj_list.pop())
                )

            number_of_disks_available = int(
                number_of_disks_available_total / no_of_worker_nodes
            )
            # with this approach of datermining the number of nodes we assume worker nodes number of disks is equal
            # to master nodes number of disks, in case when config.ENV_DATA.get("mark_masters_schedulable") == True,
            # and we labeled master nodes to serve as a storage nodes
            cluster_data["spec"]["storageDeviceSets"][0][
                "count"
            ] = number_of_disks_available
            cluster_data["spec"]["storageDeviceSets"][0]["replica"] = no_of_worker_nodes
            cluster_data["spec"]["flexibleScaling"] = True

        # set size of request for storage
        if self.platform.lower() in [
            constants.BAREMETAL_PLATFORM,
            constants.HCI_BAREMETAL,
        ]:
            pv_size_list = helpers.get_pv_size(
                storageclass=constants.DEFAULT_STORAGECLASS_LSO
            )
            pv_size_list.sort()
            if pv_size_list:
                deviceset_data["dataPVCTemplate"]["spec"]["resources"]["requests"][
                    "storage"
                ] = f"{pv_size_list[0]}"
            else:
                deviceset_data["dataPVCTemplate"]["spec"]["resources"]["requests"][
                    "storage"
                ] = f"{device_size}Gi"
        else:
            deviceset_data["dataPVCTemplate"]["spec"]["resources"]["requests"][
                "storage"
            ] = f"{device_size}Gi"

        # set storage class to OCS default on current platform
        if not config.ENV_DATA.get("storage_class"):
            resolved_sc = storage_class.get_storageclass()
            if resolved_sc:
                logger.info(
                    f"No storage_class in config, resolved from platform: {resolved_sc}"
                )
                config.ENV_DATA["storage_class"] = resolved_sc
        if config.ENV_DATA.get("storage_class"):
            deviceset_data["dataPVCTemplate"]["spec"]["storageClassName"] = (
                config.ENV_DATA["storage_class"]
            )

        # StorageCluster tweaks for LSO
        if self.local_storage:
            cluster_data["spec"]["manageNodes"] = False
            cluster_data["spec"]["monDataDirHostPath"] = "/var/lib/rook"
            deviceset_data["name"] = constants.DEFAULT_DEVICESET_LSO_PVC_NAME
            deviceset_data["portable"] = False
            deviceset_data["dataPVCTemplate"]["spec"][
                "storageClassName"
            ] = constants.DEFAULT_STORAGECLASS_LSO
            lso_type = config.DEPLOYMENT.get("type")
            if (
                self.platform.lower() == constants.AWS_PLATFORM
                and not lso_type == constants.AWS_EBS
            ):
                # AWS LSO instance types (e.g. i3en) provide 2 local disks per node.
                # When flexibleScaling collapsed replica to 1 above, "count" means
                # the total OSD count (not per-node), so it must be scaled by the
                # number of storage nodes to avoid under-provisioning OSDs.
                # https://bugzilla.redhat.com/show_bug.cgi?id=1921023
                disks_per_node = 2
                if deviceset_data.get("replica") == 1:
                    nodes_obj = OCP(
                        kind=constants.NODE,
                        selector=f"{constants.OPERATOR_NODE_LABEL}",
                    )
                    number_of_storage_nodes = len(nodes_obj.get()["items"])
                    deviceset_data["count"] = disks_per_node * number_of_storage_nodes
                else:
                    deviceset_data["count"] = disks_per_node
            # setting resource limits for AWS i3
            # https://access.redhat.com/documentation/en-us/red_hat_openshift_container_storage/4.6/html-single/deploying_openshift_container_storage_using_amazon_web_services/index#creating-openshift-container-storage-cluster-on-amazon-ec2_local-storage
            if (
                self.ocs_version >= version.VERSION_4_5
                and config.ENV_DATA.get("worker_instance_type")
                == constants.AWS_LSO_WORKER_INSTANCE
            ):
                deviceset_data["resources"] = {
                    "limits": {"cpu": 2, "memory": "5Gi"},
                    "requests": {"cpu": 1, "memory": "5Gi"},
                }
            if (self.ocp_version >= version.VERSION_4_6) and (
                self.ocs_version >= version.VERSION_4_6
            ):
                cluster_data["metadata"]["annotations"] = {
                    "cluster.ocs.openshift.io/local-devices": "true"
                }
            count = config.DEPLOYMENT.get("local_storage_storagedeviceset_count")
            if count is not None:
                deviceset_data["count"] = count

        # Allow lower instance requests and limits for OCS deployment
        # The resources we need to change can be found here:
        # https://github.com/openshift/ocs-operator/blob/release-4.5/pkg/deploy-manager/storagecluster.go#L88-L116
        if config.DEPLOYMENT.get("allow_lower_instance_requirements"):
            none_resources = {"Requests": None, "Limits": None}
            deviceset_data["resources"] = deepcopy(none_resources)
            resources = [
                "mon",
                "mds",
                "rgw",
                "mgr",
                "noobaa-core",
                "noobaa-db",
            ]
            if self.ocs_version >= version.VERSION_4_5:
                resources.append("noobaa-endpoint")
            cluster_data["spec"]["resources"] = {
                resource: deepcopy(none_resources) for resource in resources
            }
            if self.ocs_version >= version.VERSION_4_5:
                cluster_data["spec"]["resources"]["noobaa-endpoint"] = {
                    "limits": {"cpu": 1, "memory": "500Mi"},
                    "requests": {"cpu": 1, "memory": "500Mi"},
                }
        else:
            platform = config.ENV_DATA.get("platform", "").lower()
            if self.local_storage and platform == "aws":
                resources = {
                    "mds": {
                        "limits": {"cpu": 3, "memory": "8Gi"},
                        "requests": {"cpu": 1, "memory": "8Gi"},
                    }
                }
                if self.ocs_version < version.VERSION_4_5:
                    resources["noobaa-core"] = {
                        "limits": {"cpu": 2, "memory": "8Gi"},
                        "requests": {"cpu": 1, "memory": "8Gi"},
                    }
                    resources["noobaa-db"] = {
                        "limits": {"cpu": 2, "memory": "8Gi"},
                        "requests": {"cpu": 1, "memory": "8Gi"},
                    }
                cluster_data["spec"]["resources"] = resources

        # Disable NFS when cluster resources are insufficient
        from ocs_ci.utility.nfs_utils import check_cluster_resources_for_nfs

        if not check_cluster_resources_for_nfs():
            logger.info(
                "Disabling NFS because cluster resources are insufficient "
                "(based on actual node CPU/memory measurement)"
            )
            cluster_data["spec"]["nfs"] = {"enable": False}

        # Enable host network if enabled in config (this require all the
        # rules to be enabled on underlaying platform).
        if config.DEPLOYMENT.get("host_network"):
            cluster_data["spec"]["hostNetwork"] = True
            logger.info("Host network is enabled")
            # follow the rule in bug DFBUGS-2324. UI adds this value by default if the ["spec"]["hostNetwork"] = True
            # this prevents crashes on rgw installation
            cluster_data["spec"].setdefault("managedResources", {}).setdefault(
                "cephObjectStores", {}
            )["hostNetwork"] = False

        cluster_data["spec"]["storageDeviceSets"] = [deviceset_data]
        if (
            config.DEPLOYMENT.get("deploy_multiple_device_classes")
            and self.local_storage
            and self.platform == constants.VSPHERE_PLATFORM
        ):
            second_device_class = constants.DEFAULT_STORAGECLASS_LSO + "-1"
            logger.info(
                "Adding second device set '%s' to the StorageCluster",
                second_device_class,
            )
            second_device_type = config.ENV_DATA.get(
                "second_device_type", defaults.DEVICE_TYPE
            )
            second_device_size = config.ENV_DATA.get("second_device_size")
            # "1" is the minimum valid PVC request size; LSO ignores the actual
            # value since local PVs are pre-provisioned with a fixed disk size.
            storage = f"{second_device_size}Gi" if second_device_size else "1"
            deviceset_data_2 = deepcopy(deviceset_data)
            deviceset_data_2["name"] = second_device_class
            deviceset_data_2["deviceClass"] = second_device_class
            deviceset_data_2["deviceType"] = second_device_type
            deviceset_data_2["dataPVCTemplate"]["spec"]["resources"]["requests"][
                "storage"
            ] = storage
            cluster_data["spec"]["storageDeviceSets"].append(deviceset_data_2)

        if config.DEPLOYMENT.get("partitioned_disk_on_workers", False):
            pv_size_list = helpers.get_pv_size(
                storageclass=constants.DEFAULT_STORAGECLASS_LSO + "-part"
            )
            pv_size_list.sort()
            deviceset_data_part = deepcopy(deviceset_data)
            deviceset_data_part["name"] = (
                constants.DEFAULT_DEVICESET_LSO_PVC_NAME + "-part"
            )
            if config.ENV_DATA.get("storage_class"):
                deviceset_data_part["dataPVCTemplate"]["spec"]["storageClassName"] = (
                    config.ENV_DATA["storage_class"] + "-part"
                )
            elif deviceset_data_part["dataPVCTemplate"]["spec"]["storageClassName"]:
                deviceset_data_part["dataPVCTemplate"]["spec"]["storageClassName"] = (
                    deviceset_data_part["dataPVCTemplate"]["spec"]["storageClassName"]
                    + "-part"
                )
            deviceset_data_part["dataPVCTemplate"]["spec"]["resources"]["requests"][
                "storage"
            ] = f"{pv_size_list[0]}"
            deviceset_data_part["primaryAffinity"] = config.DEPLOYMENT.get(
                "partitioned_disk_primary_affinity", "0.0"
            )
            cluster_data["spec"]["storageDeviceSets"].append(deviceset_data_part)

        if self.managed_ibmcloud:
            mon_pvc_template = {
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "20Gi"}},
                    "storageClassName": config.ENV_DATA["storage_class"],
                    "volumeMode": "Filesystem",
                }
            }
            cluster_data["spec"]["monPVCTemplate"] = mon_pvc_template
            # Need to check if it's needed for ibm cloud to set manageNodes
            cluster_data["spec"]["manageNodes"] = False

        if config.ENV_DATA.get("encryption_at_rest"):
            if self.ocs_version < version.VERSION_4_6:
                error_message = "Encryption at REST can be enabled only on OCS >= 4.6!"
                logger.error(error_message)
                raise UnsupportedFeatureError(error_message)
            logger.info("Enabling encryption at REST!")
            cluster_data["spec"]["encryption"] = {
                "enable": True,
            }
            if self.ocs_version >= version.VERSION_4_10:
                cluster_data["spec"]["encryption"] = {
                    "clusterWide": True,
                }
            if config.DEPLOYMENT.get("kms_deployment"):
                cluster_data["spec"]["encryption"]["kms"] = {
                    "enable": True,
                }
            if config.DEPLOYMENT.get("sc_encryption"):
                if not config.DEPLOYMENT.get("kms_deployment"):
                    raise UnsupportedFeatureError(
                        "StorageClass encryption can be enabled only when KMS is enabled!"
                    )
                cluster_data["spec"]["encryption"]["storageClass"] = True

        managed_resources = cluster_data["spec"].setdefault("managedResources", {})
        if config.DEPLOYMENT.get("ceph_debug"):
            setup_ceph_debug()
            managed_resources.setdefault("cephConfig", {}).update(
                {"reconcileStrategy": "ignore"}
            )
        if config.ENV_DATA.get("is_multus_enabled"):
            public_net_name = config.ENV_DATA["multus_public_net_name"]
            public_net_namespace = config.ENV_DATA["multus_public_net_namespace"]
            cluster_net_name = config.ENV_DATA["multus_cluster_net_name"]
            cluster_net_namespace = config.ENV_DATA["multus_cluster_net_namespace"]
            selector_data = {}
            if self.create_public_net:
                public_selector_data = {
                    "public": f"{public_net_namespace}/{public_net_name}"
                }
                selector_data.update(public_selector_data)
            if self.create_cluster_net:
                cluster_selector_data = {
                    "cluster": f"{cluster_net_namespace}/{cluster_net_name}"
                }
                selector_data.update(cluster_selector_data)
            cluster_data["spec"]["network"] = {
                "provider": "multus",
                "selectors": selector_data,
            }

        # Enable in-transit encryption.
        cluster_data = add_in_transit_encryption_to_cluster_data(cluster_data)

        # Enable data replication separation
        cluster_data = add_data_replication_separation_to_cluster_data(cluster_data)

        # Enable NVMe-oF (NVMe over Fabrics) gateway
        if config.DEPLOYMENT.get("nvmeof_enable"):
            gateway_instances = config.DEPLOYMENT.get("nvmeof_gateway_instances")
            logger.info(
                "Enabling NVMe-oF on StorageCluster with %s gateway instances",
                gateway_instances,
            )
            cluster_data["spec"]["nvmeof"] = {
                "enable": config.DEPLOYMENT.get("nvmeof_enable"),
                "gatewayInstances": gateway_instances,
            }

        # Erasure Coding: configure EC as default pool type
        if config.DEPLOYMENT.get("ec_default_pools"):
            k = config.DEPLOYMENT.get("ec_data_chunks", 2)
            m = config.DEPLOYMENT.get("ec_coding_chunks", 1)
            fd = config.DEPLOYMENT.get("ec_failure_domain", "host")
            logger.info(
                f"Configuring EC default pools: k={k}, m={m}, " f"failureDomain={fd}"
            )

            # Re-capture managed_resources from the current cluster_data — the two
            # calls above (add_in_transit_encryption_to_cluster_data,
            # add_data_replication_separation_to_cluster_data) may have returned a
            # new dict, making the managed_resources reference captured at line 381
            # point to the old one.
            ec_managed_resources = cluster_data["spec"].setdefault(
                "managedResources", {}
            )

            ec_managed_resources.setdefault("cephBlockPools", {}).update(
                {
                    "poolSpec": {
                        "failureDomain": fd,
                        "erasureCoded": {"dataChunks": k, "codingChunks": m},
                    },
                    "erasureCodedMetadataPool": "replicated-metadata-pool",
                }
            )

            ec_fs_pool_name = "fserasurecoded"
            ec_managed_resources.setdefault("cephFilesystems", {}).update(
                {
                    "additionalDataPools": [
                        {
                            "name": ec_fs_pool_name,
                            "erasureCoded": {"dataChunks": k, "codingChunks": m},
                        }
                    ],
                    "defaultStorageClassDataPoolName": ec_fs_pool_name,
                }
            )

            ec_managed_resources.setdefault("cephObjectStores", {}).update(
                {
                    "dataPoolSpec": {
                        "failureDomain": fd,
                        "erasureCoded": {"dataChunks": k, "codingChunks": m},
                    },
                }
            )

        # Use Custom Storageclass Names
        if config.ENV_DATA.get("custom_default_storageclass_names"):
            storageclassnames = config.ENV_DATA.get("storageclassnames")

            keys_to_update = [
                constants.OCS_COMPONENTS_MAP["cephfs"],
                constants.OCS_COMPONENTS_MAP["rgw"],
                constants.OCS_COMPONENTS_MAP["blockpools"],
                constants.OCS_COMPONENTS_MAP["cephnonresilentpools"],
            ]

            cluster_data.setdefault("spec", {}).setdefault("managedResources", {})

            for key in keys_to_update:
                if storageclassnames.get(key):
                    cluster_data["spec"]["managedResources"][key] = {
                        "storageClassName": storageclassnames[key]
                    }

            if cluster_data["spec"].get("nfs"):
                cluster_data["spec"]["nfs"] = {
                    "storageClassName": storageclassnames["nfs"]
                }

            if cluster_data["spec"].get("encryption"):
                cluster_data["spec"]["encryption"] = {
                    "storageClassName": storageclassnames["encryption"]
                }
        performance_profile = config.ENV_DATA.get("performance_profile")
        if performance_profile:
            cluster_data["spec"]["resourceProfile"] = performance_profile
        # Bluestore-rdr for RDR greenfield deployments: 4.14 onwards until 4.17
        if (
            (
                version.VERSION_4_14
                <= version.get_semantic_ocs_version_from_config()
                <= version.VERSION_4_17
            )
            and config.multicluster
            and (config.MULTICLUSTER.get("multicluster_mode") == "regional-dr")
            and config.ENV_DATA.get("rdr_osd_deployment_mode")
            == constants.RDR_OSD_MODE_GREENFIELD
        ):
            rdr_bluestore_annotation = {
                "ocs.openshift.io/clusterIsDisasterRecoveryTarget": "true"
            }
            merge_dict(
                cluster_data, {"metadata": {"annotations": rdr_bluestore_annotation}}
            )
        if config.ENV_DATA.get("noobaa_external_pgsql"):
            log_step(
                "Creating external pgsql DB for NooBaa and correct StorageCluster data"
            )
            pgsql_data = config.AUTH["pgsql"]
            user = pgsql_data["username"]
            password = pgsql_data["password"]
            host = pgsql_data["host"]
            port = pgsql_data["port"]
            pgsql_manager = pgsql.PgsqlManager(
                username=user,
                password=password,
                host=host,
                port=port,
            )
            cluster_name = config.ENV_DATA["cluster_name"]
            db_name = f"nbcore_{cluster_name.replace('-', '_')}"
            pgsql_manager.create_database(
                db_name=db_name, extra_params="WITH LC_COLLATE = 'C' TEMPLATE template0"
            )
            create_external_pgsql_secret()
            merge_dict(
                cluster_data,
                {
                    "spec": {
                        "multiCloudGateway": {
                            "externalPgConfig": {
                                "pgSecretName": constants.NOOBAA_POSTGRES_SECRET
                            }
                        }
                    }
                },
            )
            config.ENV_DATA["noobaa_db_backup_enabled"] = False
        # Add NooBaa DB backup configuration if enabled
        if config.ENV_DATA.get("noobaa_db_backup_enabled"):
            log_step("Adding NooBaa DB backup configuration to StorageCluster")
            db_schedule_map = {
                "daily": "0 0 * * *",
                "Weekly": "0 0 * * 0",
                "Monthly": "0 0 1 * *",
            }
            schedule_cron_interval = db_schedule_map[
                config.ENV_DATA.get("noobaa_db_backup_schedule", "daily")
            ]
            max_snapshots = config.ENV_DATA.get("noobaa_db_backup_max_snapshots", 5)
            snapshot_class = config.ENV_DATA.get(
                "noobaa_db_backup_snapshot_class",
                constants.DEFAULT_VOLUMESNAPSHOTCLASS_RBD,
            )
            merge_dict(
                cluster_data,
                {
                    "spec": {
                        "multiCloudGateway": {
                            "dbBackup": {
                                "schedule": schedule_cron_interval,
                                "volumeSnapshot": {
                                    "maxSnapshots": max_snapshots,
                                    "volumeSnapshotClass": snapshot_class,
                                },
                            },
                        }
                    }
                },
            )
            logger.info(
                f"NooBaa DB backup configuration added to StorageCluster: "
                f"schedule={schedule_cron_interval}, "
                f"maxSnapshots={max_snapshots}, "
                f"volumeSnapshotClass={snapshot_class}"
            )
        # To be able to verify: https://bugzilla.redhat.com/show_bug.cgi?id=2276694
        wait_timeout_for_healthy_osd_in_minutes = config.ENV_DATA.get(
            "wait_timeout_for_healthy_osd_in_minutes"
        )
        # For testing: https://issues.redhat.com/browse/RHSTOR-5929
        ceph_threshold_backfill_full_ratio = config.ENV_DATA.get(
            "ceph_threshold_backfill_full_ratio"
        )
        ceph_threshold_full_ratio = config.ENV_DATA.get("ceph_threshold_full_ratio")
        ceph_threshold_near_full_ratio = config.ENV_DATA.get(
            "ceph_threshold_near_full_ratio"
        )

        osd_maintenance_timeout = config.ENV_DATA.get("osd_maintenance_timeout")

        # For testing: https://issues.redhat.com/browse/RHSTOR-5758
        skip_upgrade_checks = config.ENV_DATA.get("skip_upgrade_checks")
        continue_upgrade_after_checks_even_if_not_healthy = config.ENV_DATA.get(
            "continue_upgrade_after_checks_even_if_not_healthy"
        )
        upgrade_osd_requires_healthy_pgs = config.ENV_DATA.get(
            "upgrade_osd_requires_healthy_pgs"
        )
        wipe_devices_from_other_clusters = config.ENV_DATA.get(
            "wipe_devices_from_other_clusters", False
        )

        set_managed_resources_ceph_cluster = (
            wait_timeout_for_healthy_osd_in_minutes
            or ceph_threshold_backfill_full_ratio
            or ceph_threshold_full_ratio
            or ceph_threshold_near_full_ratio
            or osd_maintenance_timeout
            or skip_upgrade_checks is not None
            or continue_upgrade_after_checks_even_if_not_healthy is not None
            or upgrade_osd_requires_healthy_pgs is not None
            or wipe_devices_from_other_clusters
        )
        if set_managed_resources_ceph_cluster:
            cluster_data.setdefault("spec", {}).setdefault(
                "managedResources", {}
            ).setdefault("cephCluster", {})
            managed_resources_ceph_cluster = cluster_data["spec"]["managedResources"][
                "cephCluster"
            ]
            if wait_timeout_for_healthy_osd_in_minutes:
                managed_resources_ceph_cluster["waitTimeoutForHealthyOSDInMinutes"] = (
                    wait_timeout_for_healthy_osd_in_minutes
                )
            if ceph_threshold_backfill_full_ratio:
                managed_resources_ceph_cluster["backfillFullRatio"] = (
                    ceph_threshold_backfill_full_ratio
                )
            if ceph_threshold_full_ratio:
                managed_resources_ceph_cluster["fullRatio"] = ceph_threshold_full_ratio
            if ceph_threshold_near_full_ratio:
                managed_resources_ceph_cluster["nearFullRatio"] = (
                    ceph_threshold_near_full_ratio
                )

            if osd_maintenance_timeout:
                managed_resources_ceph_cluster["osdMaintenanceTimeout"] = (
                    osd_maintenance_timeout
                )

            if skip_upgrade_checks is not None:
                managed_resources_ceph_cluster["skipUpgradeChecks"] = (
                    skip_upgrade_checks
                )

            if continue_upgrade_after_checks_even_if_not_healthy is not None:
                managed_resources_ceph_cluster[
                    "continueUpgradeAfterChecksEvenIfNotHealthy"
                ] = continue_upgrade_after_checks_even_if_not_healthy

            if upgrade_osd_requires_healthy_pgs is not None:
                managed_resources_ceph_cluster["upgradeOSDRequiresHealthyPGs"] = (
                    upgrade_osd_requires_healthy_pgs
                )
            # Flag to enable wiping devices that were used by other Ceph clusters
            if wipe_devices_from_other_clusters:
                logger.info(
                    "Enabling cleanupPolicy.wipeDevicesFromOtherClusters on CephCluster"
                )
                cp = managed_resources_ceph_cluster.setdefault("cleanupPolicy", {})
                cp["wipeDevicesFromOtherClusters"] = True

        # Lazy import avoids circular import with deployment.Deployment
        from ocs_ci.deployment.deployment import get_expected_mon_count

        cluster_data = apply_ceph_cluster_mon_count(
            cluster_data, get_expected_mon_count()
        )
        storage_cluster_override = config.DEPLOYMENT.get("storage_cluster_override", {})
        if storage_cluster_override:
            logger.info(
                f"Override storage cluster data with: {storage_cluster_override}"
            )
            merge_dict(cluster_data, storage_cluster_override)
        cluster_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="cluster_storage", delete=False
        )
        templating.dump_data_to_temp_yaml(cluster_data, cluster_data_yaml.name)

        log_step("Create StorageCluster CR")
        storage_cluster_obj = ocp.OCP(
            kind=constants.STORAGECLUSTER,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        is_storagecluster = storage_cluster_obj.is_exist(
            resource_name=constants.DEFAULT_STORAGE_CLUSTER
        )

        if config.ENV_DATA.get("odf_provider_mode_deployment", False):
            if not is_storagecluster:
                run_cmd(f"oc create -f {cluster_data_yaml.name}", timeout=1200)
            else:
                logger.info(
                    f"StorageCluster {constants.DEFAULT_STORAGE_CLUSTER} already exists, skipping creation."
                )
        else:
            run_cmd(f"oc create -f {cluster_data_yaml.name}", timeout=1200)


def create_external_pgsql_secret():
    """
    Creates secret for external PgSQL to be used by Noobaa
    """
    secret_data = templating.load_yaml(constants.EXTERNAL_PGSQL_NOOBAA_SECRET_YAML)
    secret_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    pgsql_data = config.AUTH["pgsql"]
    user = pgsql_data["username"]
    password = pgsql_data["password"]
    host = pgsql_data["host"]
    port = pgsql_data["port"]
    cluster_name = config.ENV_DATA["cluster_name"].replace("-", "_")
    secret_data["stringData"][
        "db_url"
    ] = f"postgres://{user}:{password}@{host}:{port}/nbcore_{cluster_name}"

    secret_data_yaml = tempfile.NamedTemporaryFile(
        mode="w+", prefix="external_pgsql_noobaa_secret", delete=False
    )
    templating.dump_data_to_temp_yaml(secret_data, secret_data_yaml.name)
    logger.info("Creating external PgSQL Noobaa secret")
    run_cmd(f"oc create -f {secret_data_yaml.name}")
