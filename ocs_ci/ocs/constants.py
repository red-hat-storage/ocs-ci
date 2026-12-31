"""
Constants module.

This module contains any values that are widely used across the framework,
utilities, or tests that will predominantly remain unchanged.

In the event values here have to be changed it should be under careful review
and with consideration of the entire project.

"""

import os

# Logging
LOG_FORMAT = "%(asctime)s - %(threadName)s - %(name)s - %(levelname)s - %(message)s"

# Directories
TOP_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CONF_DIR = os.path.join(TOP_DIR, "conf")
DEPLOYMENT_CONF_DIR = os.path.join(CONF_DIR, "deployment")
FUSION_CONF_DIR = os.path.join(DEPLOYMENT_CONF_DIR, "fusion_hci_pc")
FRAMEWORK_CONF_DIR = os.path.join(TOP_DIR, "ocs_ci", "framework", "conf")
OCP_VERSION_CONF_DIR = os.path.join(FRAMEWORK_CONF_DIR, "ocp_version")
OCS_VERSION_CONF_DIR = os.path.join(FRAMEWORK_CONF_DIR, "ocs_version")
FDF_VERSION_CONF_DIR = os.path.join(FRAMEWORK_CONF_DIR, "fdf_version")
TEMPLATE_DIR = os.path.join(TOP_DIR, "ocs_ci", "templates")
TEMPLATE_CLEANUP_DIR = os.path.join(TEMPLATE_DIR, "cleanup")
REPO_DIR = os.path.join(TOP_DIR, "ocs_ci", "repos")
EXTERNAL_DIR = os.path.join(TOP_DIR, "external")
TEMPLATE_DEPLOYMENT_DIR = os.path.join(TEMPLATE_DIR, "ocs-deployment")
TEMPLATE_DEPLOYMENT_DIR_OCP = os.path.join(TEMPLATE_DIR, "ocp-deployment")
TEMPLATE_DEPLOYMENT_DIR_CERT_MANAGER = os.path.join(TEMPLATE_DIR, "cert-manager")
TEMPLATE_DEPLOYMENT_DIR_FUSION = os.path.join(TEMPLATE_DIR, "fusion")
TEMPLATE_DEPLOYMENT_DIR_LVMO = os.path.join(TEMPLATE_DIR, "lvmo-deployment")
TEMPLATE_MULTICLUSTER_DIR = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "multicluster")
TEMPLATE_DEPLOYMENT_DIR_CNV = os.path.join(TEMPLATE_DIR, "cnv-deployment")
TEMPLATE_DEPLOYMENT_DIR_MCE = os.path.join(TEMPLATE_DIR, "mce-deployment")
TEMPLATE_DEPLOYMENT_DIR_METALLB = os.path.join(TEMPLATE_DIR, "metallb-deployment")
TEMPLATE_DEPLOYMENT_DIR_NMSTATE = os.path.join(TEMPLATE_DIR, "nmstate-deployment")
TEMPLATE_DEPLOYMENT_DIR_INF = os.path.join(
    TEMPLATE_DIR, "ingress-node-firewall-deployment"
)
TEMPLATE_DEPLOYMENT_DIR_TNF = os.path.join(TEMPLATE_DIR, "tnf-deployment")
TEMPLATE_CEPH_DIR = os.path.join(TEMPLATE_DIR, "ceph")
TEMPLATE_CSI_DIR = os.path.join(TEMPLATE_DIR, "CSI")
TEMPLATE_CSI_LVM_DIR = os.path.join(TEMPLATE_CSI_DIR, "lvm")
TEMPLATE_CSI_RBD_DIR = os.path.join(TEMPLATE_CSI_DIR, "rbd")
TEMPLATE_CSI_FS_DIR = os.path.join(TEMPLATE_CSI_DIR, "cephfs")
TEMPLATE_CSI_ADDONS_DIR = os.path.join(TEMPLATE_CSI_DIR, "addons")
TEMPLATE_PV_PVC_DIR = os.path.join(TEMPLATE_DIR, "pv_pvc")
TEMPLATE_SECURITY_DIR = os.path.join(TEMPLATE_DIR, "security")
TEMPLATE_APP_POD_DIR = os.path.join(TEMPLATE_DIR, "app-pods")
TEMPLATE_WORKLOAD_DIR = os.path.join(TEMPLATE_DIR, "workloads")
TEMPLATE_FIO_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "fio")
TEMPLATE_SMALLFILE_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "smallfile")
TEMPLATE_PGSQL_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "pgsql")
TEMPLATE_JENKINS_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "jenkins")
TEMPLATE_PGSQL_SERVER_DIR = os.path.join(TEMPLATE_PGSQL_DIR, "server")
TEMPLATE_COUCHBASE_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "couchbase")
TEMPLATE_COUCHBASE_SERVER_DIR = os.path.join(TEMPLATE_COUCHBASE_DIR, "server")
TEMPLATE_COUCHBASE_PILLOWFIGHT_DIR = os.path.join(TEMPLATE_COUCHBASE_DIR, "pillowfight")
TEMPLATE_CEPHFS_STRESS_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "cephfs_stress")
TEMPLATE_MCG_DIR = os.path.join(TEMPLATE_DIR, "mcg")
TEMPLATE_BLOCK_NB_EGRESS_NETWORK_POLICY = os.path.join(
    TEMPLATE_MCG_DIR, "block_egress_network_policy.yaml"
)
TEMPLATE_RGW_DIR = os.path.join(TEMPLATE_DIR, "rgw")
TEMPLATE_AMQ_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "amq")
TEMPLATE_OPENSHIFT_INFRA_DIR = os.path.join(TEMPLATE_DIR, "openshift-infra/")
TEMPLATE_HSBENCH_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "hsbench")
TEMPLATE_WARP_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "warp")
TEMPLATE_BDI_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "bdi")
TEMPLATE_OSD_SCALE_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "osd_scale")
TEMPLATE_CONFIGURE_PVC_MONITORING_POD = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "monitoring/"
)
TEMPLATE_DEPLOYMENT_LOGGING = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "logging-deployment"
)
TEMPLATE_DEPLOYMENT_EO = os.path.join(
    TEMPLATE_DEPLOYMENT_LOGGING, "elasticsearch_operator"
)
TEMPLATE_DEPLOYMENT_LO = os.path.join(TEMPLATE_DEPLOYMENT_LOGGING, "lokistack_operator")
TEMPLATE_DEPLOYMENT_CO = os.path.join(
    TEMPLATE_DEPLOYMENT_LOGGING, "clusterobservability_operator"
)
TEMPLATE_DEPLOYMENT_CLO = os.path.join(
    TEMPLATE_DEPLOYMENT_LOGGING, "clusterlogging_operator"
)
TEMPLATE_AUTHENTICATION_DIR = os.path.join(TEMPLATE_DIR, "authentication")
KREW_INSTALL_DIR = os.path.join(TEMPLATE_DIR, "krew_plugin")
TEMPLATE_CNV_VM_WORKLOAD_DIR = os.path.join(TEMPLATE_DIR, "cnv-vm-workload")
TEMPLATE_CBT_DIR = os.path.join(TEMPLATE_DIR, "cbt")
DATA_DIR = os.getenv("OCSCI_DATA_DIR") or os.path.join(TOP_DIR, "data")
ROOK_REPO_DIR = os.path.join(DATA_DIR, "rook")
ROOK_EXAMPLES_DIR = os.path.join(
    ROOK_REPO_DIR, "cluster", "examples", "kubernetes", "ceph"
)
ROOK_CSI_RBD_DIR = os.path.join(ROOK_EXAMPLES_DIR, "csi", "rbd")
ROOK_CSI_CEPHFS_DIR = os.path.join(ROOK_EXAMPLES_DIR, "csi", "cephfs")
CLEANUP_YAML = "cleanup.yaml.j2"
MANIFESTS_DIR = "manifests"
PROVIDER_CLIENT_DEPLOYMENT_DIR = os.path.join(
    TEMPLATE_DIR, "provider-client-deployment"
)
RESILIENCY_DIR = os.path.join(TOP_DIR, "ocs_ci", "resiliency")

# OCP Deployment constants
CHRONY_TEMPLATE = os.path.join(
    TEMPLATE_DIR, "ocp-deployment", "99-role-chrony-configuration.yaml"
)
HUGE_PAGES_TEMPLATE = os.path.join(TEMPLATE_DIR, "ocp-deployment", "huge_pages.yaml")
NAMESPACE_TEMPLATE = os.path.join(TEMPLATE_DIR, "ocp-deployment", "namespace.yaml")
BUSYBOX_TEMPLATE = os.path.join(TEMPLATE_DIR, "ocp-deployment", "busybox.yaml")
UBI8_TEMPLATE = os.path.join(TEMPLATE_DIR, "app-deployments", "ubi8-simple.yaml")
NETWORK_POLICY_PROVIDER_TO_CLIENT_TEMPLATE = os.path.join(
    TEMPLATE_DIR, "ocs-deployment", "provider-mode", "network_policy_provider_mode.yaml"
)
AI_NETWORK_CONFIG_TEMPLATE = os.path.join(
    "ocp-deployment", "ai-host-network-config.yaml.j2"
)
MULTIPLE_DEVICECLASSES_DIR = os.path.join(TEMPLATE_DIR, "multiple-deviceclasses")
AUTO_SCALING_DIR = os.path.join(TEMPLATE_DIR, "storage-auto-scaling")
PARTITIONED_DISK_MC = os.path.join(
    TEMPLATE_DIR, "ocp-deployment", "98-osd-partition-worker.yaml"
)
OCP_MULTI_ARCH_IMAGE = "quay.io/openshift-release-dev/ocp-release"
OCP_MULTI_ARCH_QUAY_API_URL = (
    "https://quay.io/api/v1/repository/openshift-release-dev/ocp-release/tag/"
)

# Statuses
STATUS_READY = "Ready"
STATUS_PROGRESSING = "Progressing"
PEER_READY = "Peer ready"
STATUS_PEERED = "Peered"
STATUS_PENDING = "Pending"
STATUS_CONTAINER_CREATING = "ContainerCreating"
STATUS_AVAILABLE = "Available"
STATUS_RUNNING = "Running"
STATUS_TERMINATING = "Terminating"
STATUS_CLBO = "CrashLoopBackOff"
STATUS_BOUND = "Bound"
STATUS_RELEASED = "Released"
STATUS_COMPLETED = "Completed"
STATUS_ERROR = "Error"
STATUS_READYTOUSE = "READYTOUSE"
STATUS_FAILED = "Failed"
STATUS_FAILEDOVER = "FailedOver"
STATUS_RELOCATED = "Relocated"
STATUS_RELOCATING = "Relocating"
STATUS_DELETING = "Deleting"
STATUS_CONTAINER_STATUS_UNKNOWN = "ContainerStatusUnknown"
STATUS_WAITFORUSERTOCLEANUP = "WaitOnUserToCleanUp"
STATUS_CLEANING_UP = "Cleaning Up"
STATUS_POWERON = "ON"
STATUS_POWEROFF = "OFF"
STATUS_STOPPED = "stopped"
STATUS_STOPPING = "stopping"
STATUS_REPLACING = "Replacing"
STATUS_SUCCEED = "Succeeded"
STATUS_ACTIVE = "Active"
STATUS_REJECTED = "Rejected"

# NooBaa statuses
BS_AUTH_FAILED = "AUTH_FAILED"
BS_OPTIMAL = "OPTIMAL"
BS_REJECTED = "REJECTED"
BS_STORAGE_NOT_EXIST = "STORAGE_NOT_EXIST"
HEALTHY_OB = "OPTIMAL"
HEALTHY_OBC = STATUS_BOUND
HEALTHY_OBC_CLI_PHASE = "Phase:Bound"
HEALTHY_OB_CLI_MODE = "Mode:OPTIMAL"
HEALTHY_PV_BS = ["OPTIMAL", "LOW_CAPACITY"]

# NooBaa bucket modes, reported in the bucket_mode label of the
# NooBaaBucketErrorState and NooBaaNamespaceBucketErrorState alerts
BUCKET_MODE_EXCEEDING_QUOTA = "EXCEEDING_QUOTA"
BUCKET_MODE_NOT_ENOUGH_HEALTHY_RESOURCES = "NOT_ENOUGH_HEALTHY_RESOURCES"

# Storage-Auto-Scaler statuses
NOT_STARTED = "NotStarted"
IN_PROGRES = "InProgress"
SUCCEEDED = STATUS_SUCCEED

# check health
CEPH_HEALTH_WARN = "HEALTH_WARN"
CEPH_HEALTH_ERROR = "HEALTH_ERR"
CEPH_HEALTH_OK = "HEALTH_OK"

# noobaa-core config.js parameters
CONFIG_JS_PREFIX = "CONFIG_JS_"
BUCKET_REPLICATOR_DELAY_PARAM = CONFIG_JS_PREFIX + "BUCKET_REPLICATOR_DELAY"
BUCKET_LOG_REPLICATOR_DELAY_PARAM = CONFIG_JS_PREFIX + "BUCKET_LOG_REPLICATOR_DELAY"
LIFECYCLE_INTERVAL_PARAM = CONFIG_JS_PREFIX + "LIFECYCLE_INTERVAL"
LIFECYCLE_SCHED_MINUTES = CONFIG_JS_PREFIX + "LIFECYCLE_SCHEDULE_MIN"
BUCKET_LOG_UPLOADER_DELAY_PARAM = CONFIG_JS_PREFIX + "BUCKET_LOG_UPLOADER_DELAY"
STS_DEFAULT_SESSION_TOKEN_EXPIRY_MS = (
    CONFIG_JS_PREFIX + "STS_DEFAULT_SESSION_TOKEN_EXPIRY_MS"
)
MIN_CHUNK_AGE_FOR_DEDUP = CONFIG_JS_PREFIX + "MIN_CHUNK_AGE_FOR_DEDUP"
LIFECYCLE_BATCH_SIZE_PARAM = CONFIG_JS_PREFIX + "LIFECYCLE_BATCH_SIZE"
DB_CLEANER_INTERVAL = CONFIG_JS_PREFIX + "DB_CLEANER_CYCLE"
DB_CLEANER_MAX_TOTAL_DOCS = CONFIG_JS_PREFIX + "DB_CLEANER_MAX_TOTAL_DOCS"
OBJECT_RECLAIMER_INTERVAL = CONFIG_JS_PREFIX + "OBJECT_RECLAIMER_EMPTY_DELAY"
SCRUBBER_INTERVAL = CONFIG_JS_PREFIX + "SCRUBBER_RESTART_DELAY"
NSFS_GLACIER_ENABLED = CONFIG_JS_PREFIX + "NSFS_GLACIER_ENABLED"
ARCHIVE_TARGET_BUCKET_CHECK_ENABLED = (
    CONFIG_JS_PREFIX + "ARCHIVE_TARGET_BUCKET_CHECK_ENABLED"
)
RESTORE_WORKER_EMPTY_DELAY = CONFIG_JS_PREFIX + "RESTORE_WORKER_EMPTY_DELAY"
RESTORE_WORKER_INACTIVE_DELAY = CONFIG_JS_PREFIX + "RESTORE_WORKER_INACTIVE_DELAY"


# Resources / Kinds
CEPHFILESYSTEM = "CephFileSystem"
CEPHCLIENT = "CephClient"
CEPHBLOCKPOOL = "CephBlockPool"
CEPHBLOCKPOOLRADOSNS = "cephblockpoolradosnamespaces"
CEPHBLOCKPOOL_THICK = "CephBlockPoolThick"
CEPHBLOCKPOOL_SC = "ocs-storagecluster-ceph-rbd"
CEPH_NVMEOF_SC = "ocs-storagecluster-ceph-nvmeof"
CEPHNVMEOFGATEWAY = "CephNVMeOFGateway"
# Condition the ocs-operator reports on the StorageCluster for the outcome of
# its last reconcile
CONDITION_RECONCILE_COMPLETE = "ReconcileComplete"
CEPHFILESYSTEM_SC = "ocs-storagecluster-cephfs"
CEPHFILESYSTEM_SC_SELINUX = "ocs-storagecluster-cephfs-selinux-relabel"
CEPHOBJECTSTORE = "CephObjectStore"
LVM_SC = "lvms-vg1"
NOOBAA_SC = "openshift-storage.noobaa.io"
ROSA_NOOBAA_SC = "odf-storage.noobaa.io"
LOCALSTORAGE_SC = "localblock"
DEPLOYMENT = "Deployment"
STORAGECLASS = "StorageClass"
DEVICECLASS = "deviceClass"
STORAGESYSTEM = "StorageSystem"
STORAGECLUSTERPEER = "StorageClusterPeer"
PV = "PersistentVolume"
PVC = "PersistentVolumeClaim"
OBC = "ObjectBucketClaim"
POD = "Pod"
ROUTE = "Route"
SERVICE = "Service"
DAEMONSET = "DaemonSet"
CEPHOBJECTSTORE = "cephobjectstore"
NODE = "Node"
DEPLOYMENTCONFIG = "deploymentconfig"
CONFIG = "Config"
CONFIGMAP = "ConfigMap"
EVENT = "Event"
MACHINESETS = "machinesets"
STORAGECLUSTER = "storagecluster"
CLUSTER_OPERATOR = "ClusterOperator"
CRONJOB = "CronJob"
MONITORING = "monitoring"
CLUSTER_SERVICE_VERSION = "csv"
JOB = "job"
OAUTH = "OAuth"
LOCAL_VOLUME = "localvolume"
PROXY = "Proxy"
MACHINECONFIGPOOL = "MachineConfigPool"
VOLUMESNAPSHOTCLASS = "VolumeSnapshotClass"
VOLUMEGROUPSNAPSHOTCLASS = "VolumeGroupSnapshotClass"
VOLUMEGROUPSNAPSHOT = "VolumeGroupSnapshot"
VOLUMEGROUPSNAPSHOTCONTENT = "VolumeGroupSnapshotContent"
VOLUME_GROUP_SNAPSHOT_API_VERSION_V1 = "groupsnapshot.storage.k8s.io/v1"
HPA = "horizontalpodautoscaler"
VOLUMESNAPSHOTCONTENT = "VolumeSnapshotContent"
POD_DISRUPTION_BUDGET = "PodDisruptionBudget"
STATEFULSET = "StatefulSet"
LEASE = "leases.coordination.k8s.io"
BACKINGSTORE = "Backingstore"
NAMESPACESTORE = "Namespacestore"
BUCKETCLASS = "Bucketclass"
DRPC = "DRPlacementControl"
DRCLUSTER = "DRCluster"
DRCLUSTERCONFIG = "DRClusterConfig"
DRPOLICY = "DRPolicy"
DR_TOPOLOGY_PAGE_TABS = (
    "Overview",
    "Topology",
    "Policies",
    "Protected applications",
)
DR_TOPOLOGY_SIDEBAR_APPLICATIONS_TAB = "Applications"
DR_TOPOLOGY_SIDEBAR_DETAILS_TAB = "Details"
DR_TOPOLOGY_SIDEBAR_APPLICATION_DETAILS_TAB = "Application Details"
DR_TOPOLOGY_SEARCH_FILTER_CLUSTER_NAME = "Cluster name"
DR_TOPOLOGY_SEARCH_FILTER_POLICY = "Policy"
DR_TOPOLOGY_SEARCH_FILTER_APPLICATION = "Application name"
DR_TOPOLOGY_DRPC_READY_STATUS = "Ready"
DR_TOPOLOGY_DRPC_HEALTHY_STATUS = "healthy"
ACTION_FENCE = "Fenced"
ACTION_UNFENCE = "Unfenced"
CEPHFILESYSTEMSUBVOLUMEGROUP = "cephfilesystemsubvolumegroup"
CATSRC = "catsrc"
VOLUME_REPLICATION = "VolumeReplication"
VOLUME_REPLICATION_GROUP = "VolumeReplicationGroup"
VOLUME_GROUP_REPLICATION = "VolumeGroupReplication"
VOLUME_GROUP_REPLICATION_CLASS = "VolumeGroupReplicationClass"
RECLAIMSPACECRONJOB = "reclaimspacecronjob"
RECLAIMSPACEJOBS = "reclaimspacejobs"
LVMCLUSTER = "odf-lvmcluster"
LVMSCLUSTER = "lvmscluster"
# Deprecated in favour of StorageClaim starting from 4.16
STORAGECLASSCLAIM = "StorageClassClaim"
# Deprecated and data moved to StorageClient starting from 4.19
STORAGECLAIM = "StorageClaim"
STORAGECONSUMER = "StorageConsumer"
STORAGECONSUMER_NAME_PREFIX = "consumer-"
MACHINEHEALTHCHECK = "machinehealthcheck"
STORAGECLIENT = "StorageClient"
STORAGECLIENTS = "storageclients.ocs.openshift.io"
MANAGED_FUSION_OFFERING = "ManagedFusionOffering"
CEPH_CLUSTER = "CephCluster"
CEPHNFS = "CephNFS"
CEPHNVMEOFGATEWAY = "CephNVMeOFGateway"
CEPHRBDMIRROR = "CephRBDMirror"
CEPHOBJECTSTOREUSER = "CephObjectStoreUser"
NOOBAA_KIND = "NooBaa"
EXTERNAL_CEPHCLUSTER_NAME = "ocs-external-storagecluster-cephcluster"
EXTERNAL_RGW_SC_NAME = "ocs-external-storagecluster-ceph-rgw"
EXTERNAL_VIRT_SC_NAME = "ocs-external-storagecluster-ceph-rbd-virtualization"
CEPH_CLUSTER_NAME = "ocs-storagecluster-cephcluster"
REPLICA1_STORAGECLASS = "ocs-storagecluster-ceph-non-resilient-rbd"
DEFAULT_EXTERNAL_MODE_STORAGECLASS_NON_RESILIENT_RBD = (
    "ocs-external-storagecluster-ceph-non-resilient-rbd"
)
ENDPOINTS = "Endpoints"
WEBHOOK = "ValidatingWebhookConfiguration"
ROOK_CEPH_WEBHOOK = "rook-ceph-webhook"
REPLICATION_SOURCE = "ReplicationSource"
REPLICATIONDESTINATION = "ReplicationDestination"
REPLICATION_GROUP_SOURCE = "ReplicationGroupSource"
REPLICATION_GROUP_DESTINATION = "ReplicationGroupDestination"
IP_ADDRESS_POOL = "IPAddressPool"
L2_ADVERTISEMENT = "L2Advertisement"
METALLB_INSTANCE = "MetalLB"
NETWORK_ATTACHMENT_DEFINITION = "NetworkAttachmentDefinition"
NETWORK_POLICY = "NetworkPolicy"

ODF_CSV_PREFIXES_FOR_NETWORK_POLICY_RBAC = [
    "odf-operator",
    "ocs-operator",
    "mcg-operator",
    "rook-ceph-operator",
    "cephcsi-operator",
]

ODF_OPERATOR_SA_FOR_NETWORK_POLICY = {
    "rook-ceph-operator": "rook-ceph-system",
    "cephcsi-operator": "ceph-csi-controller-manager",
    "mcg-operator": "noobaa",
    "ocs-operator": "ocs-operator",
    "odf-operator": "odf-operator-controller-manager",
}

NETWORK_POLICY_REQUIRED_VERBS = {"create"}
NETWORK_POLICY_REQUIRED_UPDATE_VERBS = {"update", "patch"}

DAEMONSET = "DaemonSet"
INGRESSCONTROLLER = "ingresscontroller"
PROVISIONING = "Provisioning"
AGENT_SERVICE_CONFIG = "AgentServiceConfig"
INFRA_ENV = "InfraEnv"
DEFALUT_DEVICE_CLASS = "ssd"
VM = "vm"
HOSTED_CLUSTERS = "hostedclusters"
HOSTED_CLUSTERS_CRD_NAME = "hostedclusters.hypershift.openshift.io"
HOSTED_CONTROL_PLANE_CRD_NAME = "hostedcontrolplanes.hypershift.openshift.io"
OPERATOR_KIND = "Operator"
DRIVER = "Driver"
IMAGECONTENTSOURCEPOLICY_KIND = "ImageContentSourcePolicy"
IMAGEDIGESTMIRRORSET = "imagedigestmirrorsets.config.openshift.io"
NOOBAA_ACCOUNT = "NoobaaAccount"
EXTERNAL_CLUSTER_SCRIPT_CONFIG = "rook-ceph-external-cluster-script-config"
ENCRYPTIONKEYROTATIONCRONJOB = "encryptionkeyrotationcronjobs.csiaddons.openshift.io"
ENCRYPTIONKEYROTATIONJOB = "encryptionkeyrotationjobs.csiaddons.openshift.io"
RECLAIMSPACE_SCHEDULE_ANNOTATION = "reclaimspace.csiaddons.openshift.io/schedule"
KEYROTATION_SCHEDULE_ANNOTATION = "keyrotation.csiaddons.openshift.io/schedule"
VOLUME_HEALTH_ANNOTATION_PREFIX = "csiaddons.openshift.io/volumehealth."
DEFAULT_CEPH_DEVICECLASS = "defaultCephDeviceClass"
CRD_KIND = "CustomResourceDefinition"
# ClientProfileSpec defines the desired state of Ceph CSI
# configuration for volumes and snapshots configured to use
# this profile
CLIENT_PROFILE = "ClientProfile"
OCS_OPERATOR_CONFIG_MAP = "ocs-operator-config"
SERVICE_TYPE_NODEPORT = "NodePort"
SERVICE_TYPE_CLUSTERIP = "ClusterIP"
CLUSTERMANAGEMENTADDON = "ClusterManagementAddOn"
NETWORK_FENCE_CLASS = "NetworkFenceClass"
NETWORK_FENCE = "NetworkFence"
STORAGE_AUTO_SCALER = "StorageAutoScaler"
INTERNAL_STORAGE_CONSUMER_NAME = "internal"
CEPH_DRIVER_CSI = "drivers.csi.ceph.io"
ADDONDEPLOYMENTCONFIG = "AddOnDeploymentConfig"
TRIGGER_AUTHENTICATION = "TriggerAuthentication"
SCALED_OBJECT = "ScaledObject"
ADDONDEPLOYMENTCONFIG_ADDON_NS_CONFIG_NAME = "addon-ns-config"
ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG = "hypershift-addon-deploy-config"
SUBMARINERCONFIG = "SubmarinerConfig"

# Provisioners
AWS_EFS_PROVISIONER = "openshift.org/aws-efs"
ROLE = "Role"
ROLEBINDING = "Rolebinding"
SUBSCRIPTION = "Subscription"
UIPLUGIN = "UIPlugin"
SUBSCRIPTION_COREOS = "subscriptions.operators.coreos.com"
SUBSCRIPTION_CLUSTER_MANAGEMENT = "subscriptions.apps.open-cluster-management.io"
NAMESPACES = "Namespaces"
LOKISTACK = "LokiStack"
CLUSTER_LOGGING = "ClusterLogging"
CLUSTER_LOG_FORWADER = "ClusterLogForwarder"
OPERATOR_GROUP = "OperatorGroup"
SERVICE_ACCOUNT = "Serviceaccount"
SCC = "SecurityContextConstraints"
PRIVILEGED = "privileged"
ANYUID = "anyuid"

# SCC annotation keys (RHSTOR-8757)
SCC_REQUIRED_ANNOTATION = "openshift.io/required-scc"
SCC_ADMISSION_ANNOTATION = "openshift.io/scc"

# SCC names used by ODF components
SCC_RESTRICTED_V2 = "restricted-v2"
SCC_HOSTNETWORK_V2 = "hostnetwork-v2"
SCC_NONROOT_V2 = "nonroot-v2"
SCC_ROOK_CEPH = "rook-ceph"
SCC_NOOBAA_CORE = "noobaa-core"
SCC_NOOBAA_ENDPOINT = "noobaa-endpoint"
SCC_NOOBAA_AGENT = "noobaa-agent"
SCC_CEPH_CSI_OP = "ceph-csi-op-scc"
SCC_ODF_BLACKBOX = "odf-blackbox-scc"

OCSINITIALIZATION = "OCSInitialization"
OCSINIT = "ocsinit"
SUBSCRIPTION_WITH_ACM = "Subscription.operators.coreos.com"

# Other
AWSCLI_NAMESPACE = "awscli"
AWSCLI_DEFAULT_MAX_ATTEMPTS = 4
SECRET = "Secret"
TEST = "test"
NAMESPACE = "Namespace"
IGNORE_SC_GP2 = "gp2"
GP3_CSI = "gp3-csi"
GP3 = "gp3"
IGNORE_SC_FLEX = "rook-ceph-block"
TEST_FILES_BUCKET = "ocsci-test-files"
ROOK_REPOSITORY = "https://github.com/rook/rook.git"
OPENSHIFT_STORAGE_NAMESPACE = "openshift-storage"
VOLSYNC_SYSTEM_NAMESPACE = "volsync-system"
OPENSHIFT_NAMESPACE = "openshift"
OPENSHIFT_STORAGE_CLIENT_NAMESPACE = "openshift-storage"
OPENSHIFT_STORAGE_EXTENDED_NAMESPACE = "openshift-storage-extended"
OPENSHIFT_INGRESS_OPERATOR_NAMESPACE = "openshift-ingress-operator"
MANAGED_FUSION_NAMESPACE = "managed-fusion"
OPENSHIFT_MACHINE_API_NAMESPACE = "openshift-machine-api"
OPENSHIFT_API_CLUSTER_OPERATOR = "kube-apiserver"
OPENSHIFT_LOGGING_NAMESPACE = "openshift-logging"
OPENSHIFT_OPERATORS_REDHAT_NAMESPACE = "openshift-operators-redhat"
OPENSHIFT_CLUSTER_OBSERVABILITY_OPERATOR = "openshift-cluster-observability-operator"
OPENSHIFT_IMAGE_REGISTRY_NAMESPACE = "openshift-image-registry"
OPENSHIFT_IMAGE_REGISTRY_DEPLOYMENT = "image-registry"
OPENSHIFT_IMAGE_SELECTOR = "docker-registry=default"
OPENSHIFT_INGRESS_NAMESPACE = "openshift-ingress"
OPENSHIFT_MONITORING_NAMESPACE = "openshift-monitoring"
CLUSTERS_NAMESPACE = "clusters"
OPENSHIFT_MACHINE_CONFIG_OPERATOR_NAMESPACE = "openshift-machine-config-operator"
MASTER_MACHINE = "master"
WORKER_MACHINE = "worker"
BOOTSTRAP_MACHINE = "bootstrap"
INFRA_MACHINE = "infra"
MOUNT_POINT = "/var/lib/www/html"
TOLERATION_KEY = "node.ocs.openshift.io/storage"
CLUSTERLOGGING_SUBSCRIPTION = "cluster-logging"
CLUSTER_OBSERVABILITY_SUBSCRIPTION = "cluster-observability-operator"
ELASTICSEARCH_SUBSCRIPTION = "elasticsearch-operator"
LOKISTACK_SUBSCRIPTION = "loki-operator"
OBJECT_BUCKET_CLAIM = "loki-bucket-rgw"
LOKISTACK_SEC = "logging-loki-s3"
CLUSTER_OBSERVABILITY_OPERATOR = "cluster-observability-operator"
START = "START"
END = "END"
LEAK_LIMIT = 100 * 1024 * 1024  # 100 MB
RAM = "rss"
VIRT = "vms"

ODF_NETWORK_FENCE_CLASS = "odf-networkfenceclass"
CSI_ADDONS_NODE_KIND = "CSIAddonsNode"

# cluster types
MS_CONSUMER_TYPE = "consumer"
MS_PROVIDER_TYPE = "provider"
NON_MS_CLUSTER_TYPE = "non_ms"

# HCI cluster types
# Generally HCI_CLIENT is used for hosted cluster as client cluster and EXT_CLIENT for non hosted client cluster
HCI_CLIENT = "hci_client"
EXT_CLIENT = "ext_client"
HCI_PROVIDER = "provider"
# hosted cluster types
HOSTED_CLUSTER_KUBEVIRT = "kubevirt"
HOSTED_CLUSTER_AGENT = "agent"
NON_HOSTED_CLUSTER = "non_hosted"

PROVIDER_MODE_OCS_DEPLOYMENT_PATH = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "provider-mode"
)
PROVIDER_MODE_CATALOGSOURCE = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "ocs-catalogsource.yaml"
)
PROVIDER_MODE_OPERATORGROUP = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "operator_group.yaml"
)
PROVIDER_MODE_SUBSCRIPTION = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "ocs_client_operator_subscription.yaml"
)
PROVIDER_MODE_STORAGE_CLIENT = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_client.yaml"
)
PROVIDER_MODE_STORAGE_CLASS_CLAIM_CEPHFS = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_class_claim_cephfs.yaml"
)
PROVIDER_MODE_STORAGE_CLASS_CLAIM_RBD = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_class_claim_rbd.yaml"
)
CLIENT_PROFILE_PATH = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "client_profile.yaml"
)

MACHINE_CONFIG_YAML = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH,
    "machineconfig_to_enable_nested_virtualization.yaml",
)
STORAGE_PROFILE_YAML = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_profiles.yaml"
)
STORAGE_CLASS_CLAIM_YAML = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_class_claims.yaml"
)
STORAGE_CLASS_CLAIM_UPDATED_YAML = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_class_claims_updated.yaml"
)
STORAGE_CLIENT_SUBSCRIPTION_YAML = os.path.join(
    PROVIDER_CLIENT_DEPLOYMENT_DIR, "storage_client_subscription.yaml"
)
NATIVE_STORAGE_CLIENT_YAML = os.path.join(
    PROVIDER_CLIENT_DEPLOYMENT_DIR, "native_storage_client.yaml"
)
STORAGE_CONSUMER_YAML = os.path.join(
    PROVIDER_MODE_OCS_DEPLOYMENT_PATH, "storage_consumer.yaml"
)


PROVIDER_CLUSTER_RESOURCE_KINDS = [
    "cephblockpoolradosnamespaces",
    "cephblockpoolradosnamespace",
    "cephblockpools",
    "cephblockpool",
    "cephclients",
    "cephclient",
    "cephclusters",
    "cephcluster",
    "cephfilesystems",
    "cephfilesystem",
    "cephfilesystemsubvolumegroups",
    "cephfilesystemsubvolumegroup",
    "cephobjectstores",
    "cephobjectstore",
    "cephobjectstoreusers",
    "cephobjectstoreuser",
    "localvolumediscoveries",
    "localvolumediscovery",
    "localvolumediscoveryresults",
    "localvolumediscoveryresult",
    "localvolumes",
    "localvolume",
    "localvolumesets",
    "localvolumeset",
    "storageclusters",
    "storagecluster",
    "storageconsumers",
    "storageconsumer",
    "storageprofiles",
    "storageprofile",
    "storagerequests",
    "storagerequest",
    "storagesystems",
    "storagesystem",
]
PROVIDER_SUBSCRIPTION = "subs"

# DNS policy
DNSPOLICY_CLUSTERFIRSTWITHHOSTNET = "ClusterFirstWithHostNet"

# duties for fixtures to create hosted clusters and manipulate configurations
DUTY_USE_EXISTING_HOSTED_CLUSTERS_FORCE_PUSH_CONFIG = (
    "use_existing_hosted_clusters_force_push_configs"
)
DUTY_USE_EXISTING_HOSTED_CLUSTERS_PUSH_MISSING_CONFIG = (
    "use_existing_hosted_clusters_push_missing_configs"
)
DUTY_CREATE_HOSTED_CLUSTER_PUSH_CONFIG = "create_hosted_cluster_push_config"


OCS_CLIENT_OPERATOR_CONTROLLER_MANAGER_PREFIX = "ocs-client-operator-controller-manager"
OCS_CLIENT_OPERATOR_CONSOLE = "ocs-client-operator-console"
STORAGE_CLIENT_NAME = "ocs-storagecluster"

OCP_QE_MISC_REPO = "https://gitlab.cee.redhat.com/aosqe/flexy-templates.git"
CRITICAL_ERRORS = ["core dumped", "oom_reaper"]
must_gather_pod_label = "app=must-gather"
drain_canary_pod_label = "app=rook-ceph-drain-canary"
OCS_MONKEY_REPOSITORY = "https://github.com/red-hat-storage/ocs-monkey.git"

# AMQ
AMQ_NAMESPACE = "myproject"
KAFKA_ENDPOINT = f"my-cluster-kafka-bootstrap.{AMQ_NAMESPACE}.svc.cluster.local:9092"
KAFKA_OPERATOR = "https://github.com/strimzi/strimzi-kafka-operator"
RGW_KAFKA_NOTIFY = "https://github.com/sagihirshfeld/notify/"
OCS_WORKLOADS = "https://github.com/red-hat-storage/ocs-workloads"
CODESPEED_URL = "http://10.0.78.167:8000/"
KAFKA_PODS_LABEL = "strimzi.io/pool-name=broker"
KAFKA_KIND_LABEL = "strimzi.io/kind=Kafka"

# ODF monitoring tool
ODF_MONITORING_TOOL_REPO = "https://github.com/red-hat-storage/odf-monitoring-tools.git"

OCS_OPERATOR_REPO = "https://github.com/red-hat-storage/ocs-operator.git"
CEPH_UPSTREAM_REPO = "https://github.com/ceph/ceph.git"

UPI_INSTALL_SCRIPT = "upi_on_aws-install.sh"

DEFAULT_CLUSTERNAME = DEFAULT_STORAGE_CLUSTER = "ocs-storagecluster"
DEFAULT_CLUSTERNAME_EXTERNAL_MODE = "ocs-external-storagecluster"
DEFAULT_BLOCKPOOL = f"{DEFAULT_CLUSTERNAME}-cephblockpool"
METADATA_POOL = f"{DEFAULT_CLUSTERNAME}-cephfilesystem-metadata"
DATA_POOL = f"{DEFAULT_CLUSTERNAME}-cephfilesystem-data0"
DEFAULT_ROUTE_CRT = "router-certs-default"
DEFAULT_NAMESPACE = "default"
IMAGE_REGISTRY_RESOURCE_NAME = "cluster"
IMAGE_REGISTRY_CONFIG = "configs.imageregistry.operator.openshift.io/cluster"
DEFAULT_NOOBAA_BACKINGSTORE = "noobaa-default-backing-store"
DEFAULT_NOOBAA_BUCKETCLASS = "noobaa-default-bucket-class"
DEFAULT_MCG_BUCKET_LOGS_PVC = "noobaa-bucket-logging-pvc"
DEFAULT_MCG_BUCKET_NOTIFS_PVC = "noobaa-bucket-notifications-pvc"
CUSTOM_MCG_LABEL = "custom=mcg-label"
NOOBAA_RESOURCE_NAME = "noobaa"
NOOBAA_KIND = "NooBaa"
NOOBAA_DB_PVC_NAME = "noobaa-db-pg-cluster-1"
NOOBAA_INITIALIZING_REASON = "NoobaaInitializing"
NOOBAA_HEALTH_CHECK_DELAY = 30
CEPH_CONDITION_REASONS = (
    "CephClusterNotReady",
    "CephClusterHealthNotOK",
    "CephClusterCreating",
    "CephClusterUpdating",
)
MIN_PV_BACKINGSTORE_SIZE_IN_GB = 17
JENKINS_BUILD = "jax-rs-build"
JENKINS_BUILD_COMPLETE = "Complete"
RIPSAW_DROP_CACHE = os.path.join(TEMPLATE_FIO_DIR, "drop_cache_pod.yaml")
OCP_QE_DEVICEPATH_REPO = "https://github.com/anubhav-here/device-by-id-ocp.git"
SCHEDULERS_CONFIG = "schedulers.config.openshift.io/cluster"
CONSOLE_CONFIG = "console.v1.operator.openshift.io/cluster"

# Default pools
DEFAULT_CEPHBLOCKPOOL = "ocs-storagecluster-cephblockpool"
DEFAULT_CEPHFS_DATA_POOL = "ocs-storagecluster-cephfilesystem-data0"

# Default StorageClass
DEFAULT_STORAGECLASS_CEPHFS = f"{DEFAULT_CLUSTERNAME}-cephfs"
DEFAULT_STORAGECLASS_RBD = f"{DEFAULT_CLUSTERNAME}-ceph-rbd"
DEFAULT_STORAGECLASS_RGW = f"{DEFAULT_CLUSTERNAME}-ceph-rgw"
DEFAULT_STORAGECLASS_VIRTUALIZATION = f"{DEFAULT_CLUSTERNAME}-ceph-rbd-virtualization"
DEFAULT_STORAGECLASS_RBD_THICK = f"{DEFAULT_CLUSTERNAME}-ceph-rbd-thick"
DEFAULT_OCS_STORAGECLASS = "default-ocs-storage-class"
# Default storage class for LSO deployments. While each platform specific
# subclass can redefine it, there is a well established platform
# independent default value (based on OCS Installation guide), and it's
# redefinition is not necessary in normal cases.
DEFAULT_STORAGECLASS_LSO = "localblock"

THIN_CSI_STORAGECLASS = "thin-csi"

# Azure Performance Plus StorageClass (used for both Standard SSD and Premium SSD)
AZURE_PERFORMANCE_PLUS_STORAGECLASS = "ocs-disk-perfplus-sc"

# Azure Performance Plus disk types (CSI skuName)
AZURE_PERFORMANCE_PLUS_DISK_TYPE_STANDARD_SSD = "StandardSSD_LRS"
AZURE_PERFORMANCE_PLUS_DISK_TYPE_PREMIUM_SSD = "Premium_LRS"

# Independent mode default StorageClasses
DEFAULT_EXTERNAL_MODE_STORAGECLASS_RGW = f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-ceph-rgw"

# Default StorageClass for External-mode
DEFAULT_EXTERNAL_MODE_STORAGECLASS_CEPHFS = (
    f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-cephfs"
)
DEFAULT_EXTERNAL_MODE_STORAGECLASS_RBD = f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-ceph-rbd"
DEFAULT_EXTERNAL_MODE_STORAGECLASS_RBD_THICK = (
    f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-ceph-rbd-thick"
)
DEFAULT_EXTERNAL_MODE_STORAGECLASS_RBD_NAMESPACE_PREFIX = (
    f"{DEFAULT_EXTERNAL_MODE_STORAGECLASS_RBD}-rados-namespace"
)

# Label on RBD/CephFS StorageClasses (all deployment types; provider/consumer model).
OCS_EXTERNAL_STORAGECLASS_LABEL = "storageclass.ocs.openshift.io/is-external"
OCS_EXTERNAL_STORAGECLASS_LABEL_VALUE = "true"

# Default StorageClass for Provider-mode
DEFAULT_STORAGECLASS_CLIENT_CEPHFS = f"{STORAGE_CLIENT_NAME}-cephfs"
DEFAULT_STORAGECLASS_CLIENT_RBD = f"{STORAGE_CLIENT_NAME}-ceph-rbd"

# Default VolumeSnapshotClass
DEFAULT_VOLUMESNAPSHOTCLASS_CEPHFS = f"{DEFAULT_CLUSTERNAME}-cephfsplugin-snapclass"
DEFAULT_VOLUMESNAPSHOTCLASS_RBD = f"{DEFAULT_CLUSTERNAME}-rbdplugin-snapclass"
DEFAULT_VOLUMESNAPSHOTCLASS_LVM = "odf-lvm-vg1"
DEFAULT_VOLUMESNAPSHOTCLASS_LVMS = "lvms-vg1"
DEFAULT_EXTERNAL_MODE_VOLUMESNAPSHOTCLASS_CEPHFS = (
    f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-cephfsplugin-snapclass"
)
DEFAULT_EXTERNAL_MODE_VOLUMESNAPSHOTCLASS_RBD = (
    f"{DEFAULT_CLUSTERNAME_EXTERNAL_MODE}-rbdplugin-snapclass"
)
DEFAULT_VOLUMESNAPSHOTCLASS_CEPHFS_MS_PC = f"{DEFAULT_CLUSTERNAME}-cephfs"
DEFAULT_VOLUMESNAPSHOTCLASS_RBD_MS_PC = f"{DEFAULT_CLUSTERNAME}-ceph-rbd"
DEFAULT_VOLUMEGROUPSNAPSHOTCLASS = "ocs-storagecluster-cephfs-groupsnapclass"
DEFAULT_VOLUMEGROUPSNAPSHOTCLASS_CEPHFS = DEFAULT_VOLUMEGROUPSNAPSHOTCLASS
DEFAULT_VOLUMEGROUPSNAPSHOTCLASS_RBD = "ocs-storagecluster-ceph-rbd-groupsnapclass"
DEFAULT_VOLUMEGROUPSNAPSHOTCLASS_NFS = "ocs-storagecluster-nfs-groupsnapclass"

# CephFS subvolume metrics UI (RHSTOR-7679)
CEPHFS_SUBVOLUME_METRICS_CARD_TITLE = "Current top 10 subvolumes on all clusters"
CEPHFS_SUBVOLUME_POPOVER_TEXT = (
    "Use subvolumes to find pods with poor performing workloads"
)
CEPHFS_SUBVOLUME_DEFAULT_METRIC = "Total IOPS"
CEPHFS_SUBVOLUME_METRIC_LATENCY = "Total Latency"
CEPHFS_SUBVOLUME_METRIC_THROUGHPUT = "Total Throughput"
CEPHFS_SUBVOLUME_MAX_TOP_10_ROWS = 10
CEPHFS_SUBVOLUME_TOP_10_WORKLOAD_COUNT = 12
CEPHFS_SUBVOLUME_METRIC_EXPECTED_UNITS = {
    CEPHFS_SUBVOLUME_DEFAULT_METRIC: "IOPS",
    CEPHFS_SUBVOLUME_METRIC_LATENCY: "ms",
    CEPHFS_SUBVOLUME_METRIC_THROUGHPUT: "Bps",
}

# hyperconverged defaults
HYPERCONVERGED_NAMESPACE = "kubevirt-hyperconverged"
TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED = os.path.join(
    TEMPLATE_DIR, "hyperconverged-deployment"
)
HYPERCONVERGED_NAMESPACE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED, "hyperconverged_namespace.yaml"
)
HYPERCONVERGED_OPERATOR_GROUP_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED, "hyperconverged_operator_group.yaml"
)
HYPERCONVERGED_OPERATOR_GROUP_NAME = "hyperconverged-operator-group"
HYPERCONVERGED_CATALOGSOURCE = "hyperconverged-catalogsource"
HYPERVERGED_CATALOGSOURCE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED, "hyperconverged-catsrc.yaml"
)
HYPERCONVERGED_SUBSCRIPTION = "community-kubevirt-hyperconverged"
HYPERCONVERGED_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED, "hyperconverged_subscription.yaml"
)
HYPERCONVERGED_KIND = "HyperConverged"
HYPERCONVERGED_NAME = "kubevirt-hyperconverged"
HYPERCONVERGED_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_HYPERCONVERGED, "hyperconverged.yaml"
)
HYPERCONVERGED_CRD = "hyperconvergeds.hco.kubevirt.io"
MACHINESET_KIND = "machinesets.machine.openshift.io"

# CNV deployment constants
CNV_NAMESPACE = "openshift-cnv"
CNV_QUAY_NIGHTLY_IMAGE = "quay.io/openshift-cnv/nightly-catalog"
HYPERCONVERGED = "HyperConverged"
KUBEVIRT_HCO_PREFIX = "kubevirt-hyperconverged-operator"
KUBEVIRT_HYPERCONVERGED = "kubevirt-hyperconverged"
CNV_OPERATORNAME = "kubevirt-hyperconverged.openshift-cnv"
CNV_SELECTOR = f"operators.coreos.com/{CNV_OPERATORNAME}"
HCP_REGISTRY = "quay.io/hypershift/hypershift-operator"
HCP_REPOSITORY = "https://github.com/openshift/hypershift.git"
AVAILABILITY_POLICY_HA = "HighlyAvailable"
AVAILABILITY_POLICY_SINGLE = "SingleReplica"
AVAILABILITY_POLICY_DUAL = "DualReplica"
AVAILABILITY_POLICIES = [
    AVAILABILITY_POLICY_SINGLE,
    AVAILABILITY_POLICY_HA,
    AVAILABILITY_POLICY_DUAL,
]

# Two-Node Fencing (TNF) / Two-Node Cluster Constants
TNF_CONTROL_PLANE_TOPOLOGY = "DualReplica"
TNF_DRBD_PORT = 7794
TNF_DRBD_RESOURCE_NAME = "r0"
TNF_DRBD_CONF_PATH = "/etc/drbd.conf"
TNF_DRBD_DIR_PATH = "/etc/drbd.d"
TNF_DRBD_CONFIGURE_CM = "drbd-configure"
TNF_DRBD_SETUP_SCRIPT_CM = "rook-ceph-drbd-setup-script"
TNF_KMM_NAMESPACE = "openshift-kmm"
TNF_LOCALBLOCK_SC = "localblock"

# TNF Hypervisor (AWS EC2 bare-metal for dev-scripts)
TNF_HYPERVISOR_DEFAULT_INSTANCE_TYPE = "c5n.metal"
TNF_HYPERVISOR_DEFAULT_SSH_USER = "ec2-user"
TNF_HYPERVISOR_SSH_TIMEOUT = 600
TNF_DEV_SCRIPTS_REPO = "https://github.com/openshift-metal3/dev-scripts.git"
TNF_DEV_SCRIPTS_BRANCH = "master"
TNF_DEV_SCRIPTS_DIR = "/root/dev-scripts"
TNF_DEV_SCRIPTS_OCP_DIR = "/root/dev-scripts/ocp"
TNF_DEV_SCRIPTS_TIMEOUT = 7200
TNF_HYPERVISOR_VPC_CIDR = "10.192.0.0/16"
TNF_HYPERVISOR_SUBNET_CIDR = "10.192.10.0/24"
TNF_HYPERVISOR_SG_NAME_PREFIX = "tnf-hypervisor-sg"
TNF_HYPERVISOR_SG_PORTS = [
    {"port": 22, "protocol": "tcp", "description": "SSH"},
    {"port": 80, "protocol": "tcp", "description": "HTTP"},
    {"port": 443, "protocol": "tcp", "description": "HTTPS"},
    {"port": 5353, "protocol": "tcp", "description": "mDNS"},
    {"port": 5678, "protocol": "tcp", "description": "dev-scripts"},
    {"port": 6443, "protocol": "tcp", "description": "OCP API"},
    {"port": 8080, "protocol": "tcp", "description": "HTTP alt"},
    {"port": 8213, "protocol": "tcp", "description": "Squid proxy"},
    {"port": 9090, "protocol": "tcp", "description": "Cockpit"},
    {
        "port": 30000,
        "protocol": "tcp",
        "to_port": 32767,
        "description": "NodePort TCP range",
    },
    {
        "port": 30000,
        "protocol": "udp",
        "to_port": 32767,
        "description": "NodePort UDP range",
    },
]

DISABLE_DEFAULT_SOURCES = True
AUTO_REPAIR = True

# CNV VM constants
VIRTUAL_MACHINE = "VirtualMachine"
VIRTUAL_MACHINE_INSTANCE = "VirtualMachineInstance"
VM_RUNNING = "Running"
CNV_VM_STOPPED = "Stopped"
VM_PAUSED = "Paused"
DEFAULT_CNV_CEPH_RBD_SC = "ocs-storagecluster-ceph-rbd-virtualization"
VOLUME_IMPORT_SOURCE = "VolumeImportSource"
VM_VOLUME_PVC = "PVC"
VM_VOLUME_DV = "DV"
VM_VOLUME_DVT = "DVT"
VM_DATAVOLUME = "DataVolume"

# CNV VM source images:
CNV_FEDORA_SOURCE = "docker://quay.io/containerdisks/fedora:latest"
CNV_CENTOS_SOURCE = "docker://quay.io/containerdisks/centos-stream:9"
CNV_RHEL_SOURCE = "docker://registry.redhat.io/rhel9/rhel-guest-image"

# Virtctl constants
VIRTCTL = "virtctl"
VIRTCTL_CLI_DOWNLOADS = f"{VIRTCTL}-clidownloads-kubevirt-hyperconverged"
CONSOLECLIDOWNLOAD = "ConsoleCLIDownload"
AMD_64 = "amd64"


# encoded value of 'admin'
ADMIN_USER = "admin"
GB = 1024**3
GB2KB = 1024**2
GB2MB = 1024

# Reclaim Policy
RECLAIM_POLICY_RETAIN = "Retain"
RECLAIM_POLICY_DELETE = "Delete"

# Access Mode
ACCESS_MODE_RWO = "ReadWriteOnce"
ACCESS_MODE_ROX = "ReadOnlyMany"
ACCESS_MODE_RWX = "ReadWriteMany"
ACCESS_MODE_RWOP = "ReadWriteOncePod"

# Pod names
NB_DB_NAME_46_AND_BELOW = "noobaa-db-0"
NB_DB_NAME_47_AND_ABOVE = "noobaa-db-pg-0"
REPORT_STATUS_TO_PROVIDER_POD = "report-status-to-provider-"
ROOK_CEPH_OSD_PREPARE = "rook-ceph-osd-prepare"
STATUS_REPORTER = "status-reporter"

# Pod label
MON_APP_LABEL = "app=rook-ceph-mon"
FLOATING_MON_APP_LABEL = "app=rook-ceph-floating-mon"
MDS_APP_LABEL = "app=rook-ceph-mds"
CRASHCOLLECTOR_APP_LABEL = "app=rook-ceph-crashcollector"
TOOL_APP_LABEL = "app=rook-ceph-tools"
MGR_APP_LABEL = "app=rook-ceph-mgr"
OSD_APP_LABEL = "app=rook-ceph-osd"
OSD_PREPARE_APP_LABEL = "app=rook-ceph-osd-prepare"
RGW_APP_LABEL = "app=rook-ceph-rgw"
NVMEOF_APP_LABEL = "app=rook-ceph-nvmeof"
# Number of gateway instances the operator deploys when NVMe-oF is enabled on
# the StorageCluster without an explicit spec.nvmeof.gatewayInstances
NVMEOF_DEFAULT_GATEWAY_INSTANCES = 2
# Smallest number of instances the CephNVMeOFGateway CRD accepts. The
# StorageCluster schema does not enforce it, so a smaller
# spec.nvmeof.gatewayInstances is admitted but cannot be reconciled into the
# gateway CR, which makes the ocs-operator report a reconcile failure.
NVMEOF_MIN_GATEWAY_INSTANCES = 1
# Map performance profile component name to pod label selector for Ceph daemons
CEPH_DAEMON_LABEL_BY_COMPONENT = {
    "mgr": MGR_APP_LABEL,
    "mon": MON_APP_LABEL,
    "osd": OSD_APP_LABEL,
    "mds": MDS_APP_LABEL,
    "rgw": RGW_APP_LABEL,
}
# CephX authentication key rotation (Rook CephCluster spec.security.cephx)
CEPHX_KEY_IDENTIFIER_ANNOTATION = "cephx-key-identifier"
CEPHX_STATUS_ANNOTATION = "cephx-status"
OSD_CEPHX_INIT_CONTAINER_NAMES = ("cephx-keyring-update",)
OSD_STORE_LABEL = "osd-store"
OSD_CEPHX_INIT_SUCCESS_LOG = "got latest cephx key for OSD successfully"
OSD_CEPHX_GET_OR_CREATE_LOG = "auth get-or-create"
OSD_ENCRYPTED_LABEL = "encrypted"
OSD_LOCKBOX_AUTH_PREFIX = "client.osd-lockbox."
OSD_ACTIVATE_INIT_CONTAINER = "activate"
OSD_ENCRYPTION_OPEN_INIT_CONTAINER = "encryption-open"
# encryption-open prints one of these when the LUKS device is usable.
OSD_ENCRYPTION_DEVICE_OPENED_LOGS = (
    "already opened",
    "Opening encrypted device",
)
OSD_LOCKBOX_INIT_SUCCESS_LOG = "got latest cephx lockbox key for OSD successfully"
# Same get-or-create token as OSD cephx init; alias kept for lockbox call sites.
OSD_LOCKBOX_GET_OR_CREATE_LOG = OSD_CEPHX_GET_OR_CREATE_LOG
OSD_LOCKBOX_OPERATOR_LOG = "rotating osd-lockbox cephx key of encrypted OSD"
ROOK_OSD_UUID_ENV = "ROOK_OSD_UUID"
CEPHX_BOOTSTRAP_AUTH_PREFIX = "client.bootstrap-"
CEPHX_BOOTSTRAP_KEYS_TO_CLEANUP = (
    "client.bootstrap-mds",
    "client.bootstrap-mgr",
    "client.bootstrap-rbd",
    "client.bootstrap-rbd-mirror",
    "client.bootstrap-rgw",
    "client.bootstrap-osd",
)
CEPHX_BOOTSTRAP_NON_OSD_KEYS = tuple(
    key for key in CEPHX_BOOTSTRAP_KEYS_TO_CLEANUP if key != "client.bootstrap-osd"
)
CEPHX_BOOTSTRAP_DELETED_OPERATOR_LOG = "successfully deleted"
CEPHX_BOOTSTRAP_OPERATOR_LOG_TOKEN = "bootstrap key"
CEPHX_BOOTSTRAP_DELETION_WARNING_PATTERNS = (
    "failed to delete bootstrap",
    "error deleting bootstrap",
    "bootstrap key deletion failed",
)
CEPHX_LOCKBOX_ROTATION_FAILURE_LOG_PATTERNS = (
    "failed to rotate cephx lockbox",
    "failed auth rotate osd-lockbox",
    "could not",
    "connection refused",
    "no route to host",
    "timed out",
)
CEPHX_DEFAULT_ALLOWED_CIPHERS = ("aes", "aes256k")
CEPHX_CUSTOM_ALLOWED_CIPHERS = ("aes256k",)
# Scrape-port discovery prefers Service port https-main (kube-rbac-proxy →
# exporter). https-self is process metrics only. Fallbacks cover modern
# (8443) and legacy secure-serving (9443) layouts when discovery fails.
OCS_METRICS_EXPORTER_HTTPS_MAIN_PORT_NAME = "https-main"
OCS_METRICS_EXPORTER_HTTPS_SELF_PORT_NAME = "https-self"
OCS_METRICS_EXPORTER_PORT = 8443
OCS_METRICS_EXPORTER_LEGACY_PORT = 9443
OCS_METRICS_EXPORTER_METRICS_PATH = "/metrics"
OCS_METRICS_EXPORTER_CONTAINER = "ocs-metrics-exporter"
AUTH_BAD_KEY_LOG = "AUTH_BAD_KEY"
OCS_METRICS_EXPORTER_METRIC_PREFIXES = ("ocs_storagecluster", "ceph_")
CEPHX_CUSTOM_KEY_TYPE = "aes256k"
CEPHX_INSECURE_SERVICE_KEY_TYPE_WARN = "AUTH_INSECURE_SERVICE_KEY_TYPE"
CEPHX_AUTH_ROTATE_KEY_TYPE_OPERATOR_LOG = "--key-type"
# Substrings that indicate actual CephX auth rotation activity.
# Do not use broad phrases like "cephx key rotation" — they also match
# enablement logs such as "enabling cephx key rotation because the cluster
# is not upgrading" and false-fail idempotency checks.
CEPHX_KEY_ROTATION_OPERATOR_LOG_PATTERNS = (
    "auth rotate",
    "rotating cephx",
    "rotating ceph auth key",
)
CEPHX_MON_AUTH_ROTATION_LOG_PATTERN = r'rotating ceph auth key.*"mon\.'
CEPHX_MON_SECRET_UPDATE_LOG = "updating mon secret"
CEPHX_MON_AUTH_GET_LOG_PATTERN = r"auth get mon"
MANAGED_MONS_KEYRING_SECRET = "rook-ceph-mons-keyring"  # pragma: allowlist secret
CEPHX_ROTATION_QUORUM_ERROR_PATTERNS = (
    "quorum",
    "cannot rotate",
    "not in quorum",
    "mon quorum",
)
CEPHX_OSD_ROTATION_DEFERRED_PATTERNS = (
    "not clean",
    "not healthy",
    "skipping osd",
    "waiting for pgs",
    "deferring osd rotation",
    "osd rotation deferred",
)
CEPHX_OSD_AUTH_ROTATION_LOG_PATTERN = r'rotating ceph auth key.*"osd\.'
CEPHX_OSD_KEY_ROTATION_LOG_PATTERNS = (
    'rotating ceph auth key "osd.',
    "auth rotate osd.",
)
CEPHX_RECONCILE_FAILURE_PATTERNS = (
    "failed to rotate",
    "error rotating",
    "reconcile failed",
)
# OSD-auth-delete inject: match the OSD rotate failure, not generic admin rotate
# restart noise or normal Progressing reconcile messages.
CEPHX_OSD_AUTH_ROTATION_FAILURE_PATTERNS = (
    "failed to rotate cephx key for osd",
    "failed auth rotate osd.",
)
ROOK_CEPHX_KEYROTATION_DAEMONS = ("mon", "mgr", "osd", "mds")
CEPHCLUSTER_CEPHX_KEYROTATION_STATUS_ENTITIES = ("mon", "mgr", "osd")
ROOK_CEPHX_KEYROTATION_DAEMON_LABELS = {
    daemon: CEPH_DAEMON_LABEL_BY_COMPONENT[daemon]
    for daemon in ROOK_CEPHX_KEYROTATION_DAEMONS
}
EXPORTER_APP_LABEL = "app=rook-ceph-exporter"
OPERATOR_LABEL = "app=rook-ceph-operator"
ODF_CONSOLE = "app=odf-console"
CSI_CEPHFSPLUGIN_PROVISIONER_LABEL = "app=csi-cephfsplugin-provisioner"
CSI_RBDPLUGIN_PROVISIONER_LABEL = "app=csi-rbdplugin-provisioner"
CSI_CEPHFSPLUGIN_LABEL = "app=csi-cephfsplugin"
CSI_RBDPLUGIN_LABEL = "app=csi-rbdplugin"
CSI_CEPHFSPLUGIN_PROVISIONER_LABEL_419 = (
    "app=openshift-storage.cephfs.csi.ceph.com-ctrlplugin"
)
CSI_RBDPLUGIN_PROVISIONER_LABEL_419 = (
    "app=openshift-storage.rbd.csi.ceph.com-ctrlplugin"
)
CSI_CEPHFSPLUGIN_LABEL_419 = "app=openshift-storage.cephfs.csi.ceph.com-nodeplugin"
CSI_RBDPLUGIN_LABEL_419 = "app=openshift-storage.rbd.csi.ceph.com-nodeplugin"
# ODF 4.20+ CSI Addon pod labels - these pods contain the csi-addons containers
CSI_RBD_ADDON_NODEPLUGIN_LABEL_420 = (
    "app=openshift-storage.rbd.csi.ceph.com-nodeplugin-csi-addons"
)
CSI_CEPHFS_ADDON_NODEPLUGIN_LABEL_420 = (
    "app=openshift-storage.cephfs.csi.ceph.com-nodeplugin-csi-addons"
)
OCS_OPERATOR_LABEL = "name=ocs-operator"
ODF_OPERATOR_CONTROL_MANAGER_LABEL = "app.kubernetes.io/name=odf-operator"
ROOK_CEPH_DRAIN_CANARY = "rook-ceph-drain-canary"
LOCAL_STORAGE_OPERATOR_LABEL = "name=local-storage-operator"
UX_BACKEND_APP_LABEL = "app=ux-backend-server"
MACINE_CONFIG_CONTROLLER_LABEL = "k8s-app=machine-config-controller"
NOOBAA_APP_LABEL = "app=noobaa"
NOOBAA_CORE_POD_LABEL = "noobaa-core=noobaa"
NOOBAA_BG_WORKERS_POD_LABEL = "noobaa-bg-workers=noobaa"
NOOBAA_OPERATOR_POD_LABEL = "noobaa-operator=deployment"
NOOBAA_DB_LABEL_46_AND_UNDER = "noobaa-db=noobaa"
NOOBAA_DB_LABEL_47_AND_ABOVE = "noobaa-db=postgres"
NOOBAA_DB_LABEL_419_AND_ABOVE = "cnpg.io/cluster=noobaa-db-pg-cluster"
NOOBAA_ENDPOINT_POD_LABEL = "noobaa-s3=noobaa"
NOOBAA_DEFAULT_BACKINGSTORE_LABEL = "pool=noobaa-default-backing-store"
NOOBAA_CNPG_POD_LABEL = "app.kubernetes.io/name=cloudnative-pg"
NOOBAA_PROMETHEUS_ADAPTER_LABEL = "app.kubernetes.io/name=prometheus-adapter"
ROOK_CEPH_DETECT_VERSION_LABEL = "app=rook-ceph-detect-version"
CEPH_FILE_CONTROLLER_DETECT_VERSION_LABEL = "app=ceph-file-controller-detect-version"
VOLSYNC_LABEL = "app.kubernetes.io/name=volsync"
CONTROLLER_DETECT_VERSION_NAME = "controller-detect-version"
OSD_KEY_ROTATION_POD_NAME = "rook-ceph-osd-key-rotation"
ROOK_CEPH_DETECT_VERSION_POD_NAME = "rook-ceph-detect-version"
CEPH_OBJECT_CONTROLLER_DETECT_VERSION_LABEL = (
    "app=ceph-object-controller-detect-version"
)
CSI_ADDONS_CONTROLLER_MANAGER_LABEL = "app.kubernetes.io/name=csi-addons"
# CSI-Addons sidecar gRPC. TLS only when the sidecar is started with
# --enable-auth. Ports differ by plugin: RBD ctrlplugin 9070, RBD/CephFS
# nodeplugin 9071, CephFS ctrlplugin 9080.
CSI_ADDONS_GRPC_PORT = 9070
CSI_ADDONS_NODEPLUGIN_GRPC_PORT = 9071
CSI_ADDONS_CEPHFS_CTRLPLUGIN_GRPC_PORT = 9080
CEPH_CSI_CONTROLLER_MANAGER_LABEL = "control-plane=ceph-csi-op-controller-manager"
OCS_CLIENT_OPERATOR_LABEL = "app=ocs-client-operator"
DEFAULT_DEVICESET_PVC_NAME = "ocs-deviceset"
DEFAULT_DEVICESET_LSO_PVC_NAME = "ocs-deviceset-localblock"
DEFAULT_MON_PVC_NAME = "rook-ceph-mon"
OSD_PVC_GENERIC_LABEL = "ceph.rook.io/DeviceSet"
CEPH_ROOK_IO_PVC_LABEL = "ceph.rook.io/pvc"
ROOK_CEPH_MON_PVC_LABEL = "pvc_name"
PGSQL_APP_LABEL = "app=postgres"
HOSTNAME_LABEL = "kubernetes.io/hostname"
OCS_METRICS_EXPORTER = "app.kubernetes.io/name=ocs-metrics-exporter"
CSI_SNAPSHOT_METADATA = "app=csi-snapshot-metadata"
CSI_SNAPSHOT_METADATA_NAME_SUBSTRING = "snapshot-metadata"
CSI_SNAPSHOT_METADATA_PORT = 50051
# ocs-client-operator HTTPS listeners (controller-runtime). Metrics is bound
# with --metrics-bind-address=:8443; webhook default flag is --webhook-port=7443.
# Do not confuse these with ocs-metrics-exporter 8443/9443.
OCS_CLIENT_OPERATOR_METRICS_PORT = 8443
OCS_CLIENT_OPERATOR_WEBHOOK_PORT = 7443
MANAGED_PROMETHEUS_LABEL = "prometheus=managed-ocs-prometheus"
MANAGED_ALERTMANAGER_LABEL = "alertmanager=managed-ocs-alertmanager"
MANAGED_CONTROLLER_LABEL = "control-plane=controller-manager"
S3CLI_LABEL = "app=s3cli"
PROVIDER_SERVER_LABEL = "app=ocsProviderApiServer"
PROMETHEUS_OPERATOR_LABEL = "app.kubernetes.io/name=prometheus-operator"
MUST_GATHER_HELPER_LABEL = "must-gather-helper-pod="
MANAGED_FUSION_ALERTMANAGER_LABEL = "alertmanager=managed-fusion-alertmanager"
MANAGED_FUSION_AWS_DATA_GATHER = "name=aws-data-gather"
MANAGED_FUSION_PROMETHEUS_LABEL = "prometheus=managed-fusion-prometheus"
UX_BACKEND_SERVER_LABEL = "app=ux-backend-server"
CEPHFS_NODEPLUGIN_LABEL = "app=openshift-storage.cephfs.csi.ceph.com-nodeplugin"
RBD_NODEPLUGIN_LABEL = "app=openshift-storage.rbd.csi.ceph.com-nodeplugin"
CEPHFS_CTRLPLUGIN_LABEL = "app=openshift-storage.cephfs.csi.ceph.com-ctrlplugin"
RBD_CTRLPLUGIN_LABEL = "app=openshift-storage.rbd.csi.ceph.com-ctrlplugin"
PROMETHEUS_POD_LABEL = "app.kubernetes.io/name=prometheus"
ROOK_OPERATOR_PODS = "app.kubernetes.io/created-by=rook-ceph-operator"
ODF_EXTERNAL_SNAPSHOTTER = "app.kubernetes.io/name=odf-external-snapshotter-operator"
OPENSHIFT_CLUSTER_STORAGE_OPERATOR_NAMESPACE = "openshift-cluster-storage-operator"
CSI_SNAPSHOT_CONTROLLER_LABEL = "app=csi-snapshot-controller"

# Noobaa Deployments and Statefulsets
NOOBAA_OPERATOR_DEPLOYMENT = "noobaa-operator"
NOOBAA_ENDPOINT_DEPLOYMENT = "noobaa-endpoint"
NOOBAA_DB_STATEFULSET = "noobaa-db-pg"
NOOBAA_DB_POD = "noobaa-db-pg-0"
NOOBAA_CORE_STATEFULSET = "noobaa-core"
NOOBAA_BG_WORKERS_STATEFULSET = "noobaa-bg-workers"
NOOBAA_CORE_POD = "noobaa-core-0"
# Container names inside the NooBaa / CNPG pods
NOOBAA_BG_WORKERS_CONTAINER = "bg-workers"
NOOBAA_CORE_CONTAINER = "core"
NOOBAA_DB_POSTGRES_CONTAINER = "postgres"

# Noobaa db secret
NOOBAA_DB_SECRET = "noobaa-db-pg-cluster-app"
# CNPG (CloudNativePG) metadata DB that NooBaa is wired to.
# (Cluster kind/name/health-phase constants are defined further below:
#  CNPG_CLUSTER_KIND, NB_DB_CNPG_CLUSTER_NAME, NB_DB_CNPG_HEALTHY_STATUS.)
NOOBAA_DB_RW_SERVICE = "noobaa-db-pg-cluster-rw"
NOOBAA_DB_NAME = "nbcore"

# --- NooBaa background workers (noobaa-bg-workers pod) ---------------------
# The scheduler logs "Registering <name> bg worker" for every worker it
# registers at startup (noobaa-core src/util/background_scheduler.js
# register_bg_worker). The registration line is a deterministic,
# run-frequency-independent proof that a worker is wired into the bg-workers
# process - unlike a runtime line, which only appears when the worker happens
# to fire. The names below are the exact worker names registered in
# src/server/bg_workers.js.
#
# Always-registered workers (also verified running on a live cluster, so their
# registration is guaranteed). Matched case-insensitively.
NOOBAA_BG_WORKERS_REGISTERED_EXPECTED = {
    "md_aggregator",
    "scrubber",
    "mirror_writer",
    "bucket_reclaimer",
    "object_reclaimer",
    "lifecycle_reclaimer",
    "tier_ttf_worker",
    "tier_spillover_worker",
    "db_cleaner",
    "agent_blocks_reclaimer",
    "restore_worker",
    "cluster_heartbeat_writer",
    "replication scanner",
    "log replication scanner",
    "Bucket Log Uploader",
    "system_server_stats_aggregator",
}
# Workers bg_workers.js only registers when a matching workload/config exists
# (namespacestores, dedup, notifications, etc.). Reported, not asserted.
NOOBAA_BG_WORKERS_REGISTERED_CONDITIONAL = {
    "namespace_monitor",
    "usage_aggregator",
    "dedup_indexer",
    "agent_blocks_verifier",
    "lifecycle",
    "statistics_collector",
    "key rotator",
    "tiering_ttl_worker",
    "Notificator",
    "message_queue_cleaner",
}
# Matches the scheduler's per-worker registration line; group 1 is the name.
NOOBAA_WORKER_REGISTRATION_REGEX = r"Registering (.+?) bg worker"
# Matches a worker log line of ANY kind (registration or runtime). Used to
# prove that ZERO workers run or register inside the noobaa-core pods after
# the bg-workers split.
NOOBAA_ANY_WORKER_LOG_REGEX = (
    r"Registering .+? bg worker"
    r"|core\.server\.bg_services\.[a-z_]+::"
    r"|CONSOLE:: Tiering(TTF|Spillback)Worker"
    r"|core\.server\.system_services\.stats_aggregator"
)
# Runtime log module names for the bucket-replication background workers. From
# ODF 5.1 these run in the noobaa-bg-workers pod, not noobaa-core:
#   replication_scanner      - object (push) replication
#   log_replication_scanner  - log-based replication / deletion sync
NOOBAA_REPLICATION_RUNTIME_WORKERS = (
    "replication_scanner",
    "log_replication_scanner",
)
NOOBAA_REPLICATION_LOG_REGEX = (
    r"core\.server\.bg_services\.("
    + "|".join(NOOBAA_REPLICATION_RUNTIME_WORKERS)
    + r")::"
)
NOOBAA_S3_SERVING_CERT = "noobaa-s3-serving-cert"

# Noobaa metrics secret
NOOBAA_METRICS_AUTH_SECRET = "noobaa-metrics-auth-secret"

# NooBaa DB CNPG
NB_DB_PRIMARY_POD_LABEL = "cnpg.io/instanceRole=primary"
NB_DB_SECONDARY_POD_LABEL = "cnpg.io/instanceRole=replica"
CNPG_POD_ROLE_INSTANCE_LABEL = "cnpg.io/podRole=instance"
CNPG_CLUSTER_KIND = "cluster.postgresql.cnpg.noobaa.io"
NB_DB_CNPG_CLUSTER_NAME = "noobaa-db-pg-cluster"
NB_DB_CNPG_HEALTHY_STATUS = "Cluster in healthy state"
NB_DB_CNPG_APP_SECRET = "noobaa-db-pg-cluster-app"
CNPG_READ_ONLY_HOST = "noobaa-db-pg-cluster-ro"
CNPG_READ_WRITE_HOST = "noobaa-db-pg-cluster-rw"

# NooBaa DB CNPG TLS secrets (auto-generated by the CNPG operator).
# The CA secret is Opaque (holds ca.crt/ca.key) while the server and
# replication (client) secrets are kubernetes.io/tls (hold tls.crt/tls.key).
NB_DB_CNPG_CA_SECRET = "noobaa-db-pg-cluster-ca"
NB_DB_CNPG_SERVER_SECRET = "noobaa-db-pg-cluster-server"
NB_DB_CNPG_REPLICATION_SECRET = "noobaa-db-pg-cluster-replication"
TLS_SECRET_TYPE = "kubernetes.io/tls"
OPAQUE_SECRET_TYPE = "Opaque"
# Map of each expected CNPG cert secret to its expected type and required keys
NB_DB_CNPG_TLS_SECRETS = {
    NB_DB_CNPG_CA_SECRET: {"type": OPAQUE_SECRET_TYPE, "keys": ["ca.crt", "ca.key"]},
    NB_DB_CNPG_SERVER_SECRET: {
        "type": TLS_SECRET_TYPE,
        "keys": ["tls.crt", "tls.key"],
    },
    NB_DB_CNPG_REPLICATION_SECRET: {
        "type": TLS_SECRET_TYPE,
        "keys": ["tls.crt", "tls.key"],
    },
}

# NooBaa core env flags that enable PostgreSQL TLS for the CNPG DB
POSTGRES_SSL_REQUIRED_ENV = "POSTGRES_SSL_REQUIRED"
POSTGRES_SSL_UNAUTHORIZED_ENV = "POSTGRES_SSL_UNAUTHORIZED"

# Auth Yaml
OCSCI_DATA_BUCKET = "ocs-ci-data"
AUTHYAML = "auth.yaml"
GOOGLE_CREDS_JSON_PATH = os.path.join(DATA_DIR, "google_creds.json")

# OBJ File representing serialized data
NODE_OBJ_FILE = "node_file.objs"
NODE_FILE = "nodes.objs"
INSTANCE_FILE = "instances.objs"

# Ceph keyring template
CEPH_KEYRING = "ceph-keyring.j2"

# YAML paths
TOOL_POD_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "toolbox_pod.yaml")

CEPHFILESYSTEM_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "CephFileSystem.yaml")

CEPHBLOCKPOOL_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "cephblockpool.yaml")
CEPHBLOCKPOOL_EC_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "cephblockpool_ec.yaml")

VSPHERE_THICK_STORAGECLASS_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "vsphere_storageclass_thick.yaml"
)

CSI_RBD_STORAGECLASS_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "storageclass.yaml")

ROOK_CSI_RBD_STORAGECLASS_YAML = os.path.join(ROOK_CSI_RBD_DIR, "storageclass.yaml")

CSI_RBD_PVC_CLONE_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "pvc-clone.yaml")

CSI_CEPHFS_STORAGECLASS_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "storageclass.yaml")

CSI_CEPHFS_PVC_CLONE_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "pvc-clone.yaml")

CSI_LVM_STORAGECLASS_YAML_4_11 = os.path.join(
    TEMPLATE_CSI_LVM_DIR, "storageclass_4_11.yaml"
)
CSI_LVM_STORAGECLASS_YAML = os.path.join(TEMPLATE_CSI_LVM_DIR, "storageclass.yaml")

ROOK_CSI_CEPHFS_STORAGECLASS_YAML = os.path.join(
    ROOK_CSI_CEPHFS_DIR, "storageclass.yaml"
)

WFFC_VOLUMEBINDINGMODE = "WaitForFirstConsumer"

IMMEDIATE_VOLUMEBINDINGMODE = "Immediate"

SCC_YAML = os.path.join(TEMPLATE_SECURITY_DIR, "scc.yaml")

CSI_PVC_YAML = os.path.join(TEMPLATE_PV_PVC_DIR, "PersistentVolumeClaim.yaml")

MCG_OBC_YAML = os.path.join(TEMPLATE_MCG_DIR, "ObjectBucketClaim.yaml")

VECTOR_OBC_YAML = os.path.join(TEMPLATE_MCG_DIR, "VectorObjectBucketClaim.yaml")

RGW_OBC_YAML = os.path.join(TEMPLATE_MCG_DIR, "ObjectBucketClaim-RGW.yaml")

CEPHOBJECTSTORE_USER_YAML = os.path.join(TEMPLATE_RGW_DIR, "cephobjectstoreuser.yaml")
EC_CEPHOBJECTSTORE_YAML = os.path.join(TEMPLATE_RGW_DIR, "ec_cephobjectstore.yaml")
EC_STORAGECLASS_RGW_YAML = os.path.join(TEMPLATE_RGW_DIR, "ec_storageclass_rgw.yaml")

MCG_AWS_CREDS_YAML = os.path.join(TEMPLATE_MCG_DIR, "AwsCreds.yaml")

MCG_BACKINGSTORE_SECRET_YAML = os.path.join(TEMPLATE_MCG_DIR, "BackingStoreSecret.yaml")

MCG_BACKINGSTORE_YAML = os.path.join(TEMPLATE_MCG_DIR, "BackingStore.yaml")

MCG_NAMESPACESTORE_YAML = os.path.join(TEMPLATE_MCG_DIR, "NamespaceStore.yaml")

PV_BACKINGSTORE_YAML = os.path.join(TEMPLATE_MCG_DIR, "PVBackingStore.yaml")

MCG_BUCKETCLASS_YAML = os.path.join(TEMPLATE_MCG_DIR, "BucketClass.yaml")

NSFS_RESTORE_XATTR_SCRIPT = os.path.join(TEMPLATE_MCG_DIR, "nsfs_restore_xattr.py")

AWS_BUCKET_LOG_TEMPLATE = os.path.join(TEMPLATE_MCG_DIR, "aws-bucket-log-template")

CSI_RBD_POD_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "pod.yaml")

CSI_RBD_RAW_BLOCK_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "raw_block_pod.yaml")

CSI_CEPHFS_POD_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "pod.yaml")
CSI_RBD_SECRET_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "secret.yaml")

CSI_CEPHFS_SECRET_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "secret.yaml")

CSI_CEPHFS_PVC_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "pvc.yaml")

CSI_CEPHFS_PVC_RESTORE_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "pvc-restore.yaml")

CSI_LVM_PVC_RESTORE_YAML = os.path.join(TEMPLATE_CSI_LVM_DIR, "restore-pvc.yaml")

CSI_CEPHFS_SNAPSHOT_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "snapshot.yaml")

CSI_LVM_SNAPSHOT_YAML = os.path.join(TEMPLATE_CSI_LVM_DIR, "volume-snapshot.yaml")

CSI_LVMS_SNAPSHOT_YAML = os.path.join(TEMPLATE_CSI_LVM_DIR, "volume-snapshot-lvms.yaml")

CSI_CEPHFS_SNAPSHOTCLASS_YAML = os.path.join(TEMPLATE_CSI_FS_DIR, "snapshotclass.yaml")

CSI_RBD_PVC_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "pvc.yaml")

CSI_RBD_PVC_RESTORE_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "pvc-restore.yaml")

CSI_RBD_SNAPSHOT_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "snapshot.yaml")

CSI_RBD_SNAPSHOTCLASS_YAML = os.path.join(TEMPLATE_CSI_RBD_DIR, "snapshotclass.yaml")

CSI_VOLUMEGROUPSNAPSHOT_YAML = os.path.join(
    TEMPLATE_CSI_DIR, "volumegroupsnapshot.yaml"
)

CONFIGURE_PVC_ON_MONITORING_POD = os.path.join(
    TEMPLATE_CONFIGURE_PVC_MONITORING_POD, "configuring_pvc.yaml"
)

FIO_CR_YAML = os.path.join(TEMPLATE_FIO_DIR, "benchmark_fio.yaml")

PGSQL_SERVICE_YAML = os.path.join(TEMPLATE_PGSQL_SERVER_DIR, "Service.yaml")

PGSQL_CONFIGMAP_YAML = os.path.join(TEMPLATE_PGSQL_SERVER_DIR, "ConfigMap.yaml")

PGSQL_STATEFULSET_YAML = os.path.join(TEMPLATE_PGSQL_SERVER_DIR, "StatefulSet.yaml")

PGSQL_BENCHMARK_YAML = os.path.join(TEMPLATE_PGSQL_DIR, "PGSQL_Benchmark.yaml")

JENKINS_BUILDCONFIG_YAML = os.path.join(TEMPLATE_JENKINS_DIR, "buildconfig.yaml")

SMALLFILE_BENCHMARK_YAML = os.path.join(TEMPLATE_SMALLFILE_DIR, "SmallFile.yaml")

CEPHFS_STRESS_POD_YAML = os.path.join(
    TEMPLATE_CEPHFS_STRESS_DIR, "cephfs_stress_pod.yaml"
)

CEPHFS_STRESS_JOB_YAML = os.path.join(
    TEMPLATE_CEPHFS_STRESS_DIR, "cephfs_stress_job.yaml"
)

OSD_SCALE_BENCHMARK_YAML = os.path.join(
    TEMPLATE_OSD_SCALE_DIR, "osd_scale_benchmark.yaml"
)

COUCHBASE_OPERATOR_GROUP_YAML = os.path.join(
    TEMPLATE_COUCHBASE_SERVER_DIR, "cb-operatorgroup.yaml"
)

COUCHBASE_OPERATOR_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_COUCHBASE_SERVER_DIR, "cb-subscription.yaml"
)

COUCHBASE_WORKER_SECRET = os.path.join(
    TEMPLATE_COUCHBASE_SERVER_DIR, "couchbase-worker-secret.yaml"
)

COUCHBASE_WORKER_EXAMPLE = os.path.join(
    TEMPLATE_COUCHBASE_SERVER_DIR, "couchbase-worker.yaml"
)

COUCHBASE_DATA_BUCKET = os.path.join(
    TEMPLATE_COUCHBASE_SERVER_DIR, "couchbase-data-bucket.yaml"
)

COUCHBASE_PILLOWFIGHT = os.path.join(
    TEMPLATE_COUCHBASE_PILLOWFIGHT_DIR, "basic-pillowfight.yaml"
)

COUCHBASE_OPERATOR = "couchbase-operator-namespace"

KAFKADROP_YAML = os.path.join(TEMPLATE_AMQ_DIR, "kafkadrop.yaml")

HELLO_WORLD_PRODUCER_YAML = os.path.join(TEMPLATE_AMQ_DIR, "hello-world-producer.yaml")

HELLO_WORLD_CONSUMER_YAML = os.path.join(TEMPLATE_AMQ_DIR, "hello-world-consumer.yaml")

AMQ_RBAC_YAML = os.path.join(TEMPLATE_AMQ_DIR, "rbac.yaml")

AMQ_BENCHMARK_POD_YAML = os.path.join(TEMPLATE_AMQ_DIR, "benchmark")

AMQ_BENCHMARK_VALUE_YAML = os.path.join(AMQ_BENCHMARK_POD_YAML, "values.yaml")

AMQ_DRIVER_KAFKA_YAML = os.path.join(TEMPLATE_AMQ_DIR, "driver-kafka.yaml")

AMQ_WORKLOAD_YAML = os.path.join(TEMPLATE_AMQ_DIR, "amq_workload.yaml")

AMQ_SIMPLE_WORKLOAD_YAML = os.path.join(TEMPLATE_AMQ_DIR, "amq_simple_workload.yaml")

KAFKA_ENDPOINT = f"my-cluster-kafka-bootstrap.{AMQ_NAMESPACE}.svc.cluster.local:9092"

NGINX_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "nginx.yaml")

PERF_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "performance.yaml")

PERF_BLOCK_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "performance_block.yaml")

EPHEMERAL_RBD_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "ephemeral_rbd.yaml")

EPHEMERAL_FS_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "ephemeral_fs.yaml")

HSBENCH_OBJ_YAML = os.path.join(TEMPLATE_HSBENCH_DIR, "hsbench_obj.yaml")

WARP_OBJ_YAML = os.path.join(TEMPLATE_WARP_DIR, "warp_obj.yaml")

WARP_SERVICE_YAML = os.path.join(TEMPLATE_WARP_DIR, "warp_service.yaml")

IBM_BDI_SCC_WORKLOAD_YAML = os.path.join(TEMPLATE_BDI_DIR, "ibm_bdi_scc.yaml")

TILLER_YAML = os.path.join(TEMPLATE_BDI_DIR, "temp_tiller.yaml")

IBM_BDI_CONFIGURE_WORKLOAD_YAML = os.path.join(
    TEMPLATE_BDI_DIR, "configure-workload.yaml"
)

IBM_BDI_DATA_LOAD_WORKLOAD_YAML = os.path.join(TEMPLATE_BDI_DIR, "data-load-job.yaml")

IBM_BDI_RUN_WORKLOAD_YAML = os.path.join(TEMPLATE_BDI_DIR, "run-workload.yaml")

SCALECLI_SERVICE_CA_YAML = os.path.join(
    TEMPLATE_MCG_DIR, "scale-cli-service-ca-configmap.yaml"
)

SCALECLI_POD_YAML = os.path.join(TEMPLATE_MCG_DIR, "scalecli_pod.yaml")

STRESS_CLI_SERVICE_CA_YAML = os.path.join(
    TEMPLATE_MCG_DIR, "stress-cli-service-ca-configmap.yaml"
)

AWSCLI_SERVICE_CA_YAML = os.path.join(
    TEMPLATE_MCG_DIR, "aws-cli-service-ca-configmap.yaml"
)

AWSCLI_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "awscli.yaml")

AWSCLI_MULTIARCH_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "awscli_multiarch.yaml")

S3CLI_MULTIARCH_STS_YAML = os.path.join(TEMPLATE_MCG_DIR, "s3cli-sts.yaml")

S3CLI_STS_NAME = "s3cli"

STRESS_CLI_STS_YAML = os.path.join(TEMPLATE_MCG_DIR, "stress-cli-sts.yaml")

JAVA_SDK_S3_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "java_sdk_s3_pod.yaml")

JAVA_SRC_CODE_PATH = os.path.join(TEMPLATE_MCG_DIR, "java/s3test")

NSFS_INTERFACE_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "ubi8.yaml")

SERVICE_ACCOUNT_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "service_account.yaml")

SERVICE_ACCOUNT_TOKEN_SECRET = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "serviceaccount_token_secret.yaml"
)

SIMPLE_APP_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "simple-app.yaml")

NFS_APP_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "nfs_test_app.yaml")

FEDORA_DC_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "fedora_dc.yaml")

FEDORA_DEPLOY_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "fedora_deployment.yaml")

PERF_DC_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "performance_dc.yaml")

PERF_DEPLOY_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "performance_deployment.yaml")


FEDORA_SERVICE_CA_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "fedoraServiceCA.yaml")

FEDORA_WITH_LINUXTAR_FILES_YAML = os.path.join(
    TEMPLATE_APP_POD_DIR, "fedora_with_linuxtar_files.yaml"
)

RHEL_7_7_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "rhel-7_7.yaml")
RHEL_8_7_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "rhel-8_7.yaml")

GOLANG_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "golang.yaml")

WARP_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "warp.yaml")

CSI_RBD_RECLAIM_SPACE_JOB_YAML = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "reclaimspacejob.yaml"
)

CSI_RBD_RECLAIM_SPACE_CRONJOB_YAML = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "reclaimspacecronjob.yaml"
)

PRIORITY_CLASS_YAML = os.path.join(TEMPLATE_CSI_ADDONS_DIR, "priorityclass.yaml")

OC_MIRROR_IMAGESET_CONFIG = os.path.join(
    TEMPLATE_DIR, "ocp-deployment", "oc-mirror-imageset-config.yaml"
)
OC_MIRROR_IMAGESET_CONFIG_V2 = os.path.join(
    TEMPLATE_DIR, "ocp-deployment", "oc-mirror-imageset-config-v2.yaml"
)
OC_INGRESS_CERT_YAML = os.path.join(TEMPLATE_DIR, "ocp-deployment", "ingress_cert.yaml")

CSI_CEPHFS_ROX_POD_YAML = os.path.join(TEMPLATE_APP_POD_DIR, "csi-cephfs-rox.yaml")

# Openshift-logging lokistack operator deployment yamls
LOKI_OPERATOR_SUB_YAML = os.path.join(TEMPLATE_DEPLOYMENT_LO, "lo-sub.yaml")
LOKI_OPERATOR_OBC_YAML = os.path.join(TEMPLATE_DEPLOYMENT_LO, "lo-obc.yaml")
LOKI_OPERATOR_SECRET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_LO, "lo-sec.yaml")
LOKISTACK_YAML = os.path.join(TEMPLATE_DEPLOYMENT_LO, "lo-lokistack.yaml")
CLF_YAML = os.path.join(TEMPLATE_DEPLOYMENT_LO, "clf-cr.yaml")

# Openshift-cluster-observability-operator deployment yamls
CO_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CO, "co-namespace.yaml")
CO_OG_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CO, "co-og.yaml")
CO_SUB_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CO, "co-sub.yaml")
CO_UI_PLUGIN_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CO, "co-ui-plugin.yaml")

EO_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_EO, "eo-project.yaml")
EO_OG_YAML = os.path.join(TEMPLATE_DEPLOYMENT_EO, "eo-og.yaml")

OLM_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "deploy-with-olm.yaml")
CERT_MANAGER_NS_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_CERT_MANAGER, "namespace_opg_cert_manager.yaml"
)
FUSION_NS_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_FUSION, "namespace.yaml")

CATALOG_SOURCE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "catalog-source.yaml")
FUSION_CATALOG_SOURCE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_FUSION, "catalog-source.yaml"
)

OCS_SECRET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "ocs-secret.yaml")

STAGE_IMAGE_DIGEST_MIRROR_SET_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "stage_image_digest_mirror_set.yaml"
)
STAGE_TAG_MIRROR_SET_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "stage_image_tag_mirror_set.yaml"
)

SUBSCRIPTION_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "subscription.yaml")
FUSION_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_FUSION, "subscription.yaml"
)

SUBSCRIPTION_ODF_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "subscription_odf.yaml")

SUBSCRIPTION_CERT_MANAGER_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_CERT_MANAGER, "subscription_cert_manager.yaml"
)

STORAGE_CLUSTER_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "storage-cluster.yaml")

STORAGE_SYSTEM_ODF_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "storagesystem_odf.yaml"
)
STORAGE_SYSTEM_ODF_EXTERNAL = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "storagesystem_odf_external.yaml"
)


MULTI_STORAGECLUSTER_EXTERNAL_NAMESPACE = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multi-storagecluster-external-namespace.yaml"
)

EXTERNAL_STORAGE_CLUSTER_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "external-storage-cluster.yaml"
)

EXTERNAL_CLUSTER_SECRET_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "external-cluster-secret.yaml"
)

EXTERNAL_PGSQL_NOOBAA_SECRET_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "external-pgsql-noobaa-secret.yaml"
)

HTPASSWD_IDP_YAML = os.path.join(TEMPLATE_AUTHENTICATION_DIR, "htpasswd_provider.yaml")
NOOBAA_ODF_UI_CLUSTERROLE_YAML = os.path.join(
    TEMPLATE_AUTHENTICATION_DIR, "noobaa_odf_ui_clusterrole.yaml"
)
NOOBAA_ODF_UI_CLUSTERROLEBINDING_YAML = os.path.join(
    TEMPLATE_AUTHENTICATION_DIR, "noobaa_odf_ui_clusterrolebinding.yaml"
)

IBM_COS_SECRET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "ibm-cloud-secret.yaml")
OCS_OPERATOR_CSV_YAML = "ocs-operator.clusterserviceversion.yaml"

TEMPLATE_IMAGE_CONTENT_SOURCE_POLICY_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "imageContentSourcePolicy-template.yaml"
)

# CNV deployment yamls
CNV_CATALOG_SOURCE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_CNV, "catalog-source.yaml"
)

CNV_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_CNV, "namespace.yaml")

CNV_OPERATORGROUP_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_CNV, "operatorgroup.yaml")

CNV_SUBSCRIPTION_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_CNV, "subscription.yaml")

CNV_HYPERCONVERGED_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_CNV, "hyperconverged.yaml"
)

CNV_VM_SECRET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_CNV, "vm-secret.yaml")

# CNV VM workload yamls
CNV_VM_SOURCE_YAML = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "source.yaml")
CNV_VM_PVC_YAML = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "pvc.yaml")
CNV_VM_DV_YAML = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "dv.yaml")
CNV_VM_DV_CLONE_YAML = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "clone_dv.yaml")
CNV_VM_DV_CLUSTER_ROLE_YAML = os.path.join(
    TEMPLATE_CNV_VM_WORKLOAD_DIR, "dv_cluster_role.yaml"
)
CNV_VM_DV_ROLE_BIND_YAML = os.path.join(
    TEMPLATE_CNV_VM_WORKLOAD_DIR, "dv_role_binding.yaml"
)
CNV_VM_TEMPLATE_YAML = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "vm.yaml")
CNV_VM_WORKLOADS = os.path.join(TEMPLATE_CNV_VM_WORKLOAD_DIR, "cnv_vm_workload.yaml")

METALLB = "metallb-operator"
METALLB_CONTROLLER_MANAGER_PREFIX = "metallb-operator-controller-manager"
METALLB_WEBHOOK_PREFIX = "metallb-operator-webhook-server"
METALLB_DEFAULT_NAMESPACE = "metallb-system"
METALLB_OPERATOR_NAME = "metallb-operator"
METALLB_KIND = "MetalLB"
METALLB_OPERATOR_GROUP_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_METALLB, "operator-group.yaml"
)
METALLB_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_METALLB, "subscription.yaml"
)
METALLB_INSTANCE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_METALLB, "metallb-instance.yaml"
)
METALLB_IPADDRESSPOOL_PATH = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_METALLB, "ipaddresspool.yaml"
)
METALLB_L2_ADVERTISEMENT_PATH = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_METALLB, "l2advertisement.yaml"
)

# optional operators
QE_APP_REGISTRY_SOURCE = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_OCP, "qe-app-registry-catalog-source.yaml"
)
QE_APP_REGISTRY_CATALOG_SOURCE_NAME = "qe-app-registry"

# NMState deployment
NMSTATE_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_NMSTATE, "namespace.yaml")
NMSTATE_OPERATORGROUP_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_NMSTATE, "operatorgroup.yaml"
)
NMSTATE_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_NMSTATE, "subscription.yaml"
)
NMSTATE_INSTANCE_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_NMSTATE, "nmstate_instance.yaml"
)
NMSTATE_NAMESPACE = "openshift-nmstate"
NMSTATE_OPERATOR = NMSTATE_CSV_NAME = "kubernetes-nmstate-operator"

# Multus Networks
MULTUS_PUBLIC_NET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "multus-public-net.yaml")
MULTUS_CLUSTER_NET_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multus-cluster-net.yaml"
)
NODE_NETWORK_CONFIGURATION_POLICY = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "node_network_configuration_policy.yaml"
)

MULTUS_PUBLIC_NET_IPV6_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multus-public-net-ipv6.yaml"
)
MULTUS_CLUSTER_NET_IPV6_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multus-cluster-net-ipv6.yaml"
)
NODE_NETWORK_CONFIGURATION_POLICY_IPV6 = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "node_network_configuration_policy_ipv6.yaml"
)

# VLAN-based Multus Networks (without shim interfaces)
NODE_NETWORK_CONFIGURATION_POLICY_VLAN = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "node_network_configuration_policy_vlan.yaml"
)
NODE_NETWORK_CONFIGURATION_POLICY_VLAN_DUAL = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "node_network_configuration_policy_vlan_dual.yaml"
)
MULTUS_PUBLIC_NET_VLAN_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multus-public-net-vlan.yaml"
)
MULTUS_CLUSTER_NET_VLAN_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "multus-cluster-net-vlan.yaml"
)


NETWORK_ATTACHEMENT_DEFINITION = "network-attachment-definitions.k8s.cni.cncf.io"
VSPHERE_MULTUS_INTERFACE = "ens224"

# Openshift-logging clusterlogging operator deployment yamls
CL_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CLO, "cl-namespace.yaml")
CL_OG_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CLO, "cl-og.yaml")
CL_SUB_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CLO, "cl-sub.yaml")
CL_INSTANCE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_CLO, "instance.yaml")

# Workload-io yamls
FIO_IO_PARAMS_YAML = os.path.join(TEMPLATE_FIO_DIR, "workload_io.yaml")
FIO_IO_RW_PARAMS_YAML = os.path.join(TEMPLATE_FIO_DIR, "workload_io_rw.yaml")
FIO_IO_FILLUP_PARAMS_YAML = os.path.join(TEMPLATE_FIO_DIR, "workload_io_fillup.yaml")
FIO_DC_YAML = os.path.join(TEMPLATE_FIO_DIR, "fio_dc.yaml")
FIO_DEPLOYMENT_YAML = os.path.join(TEMPLATE_FIO_DIR, "fedora_deployment.yaml")

# fio configuration files
FIO_S3 = os.path.join(TEMPLATE_FIO_DIR, "config_s3.fio")

# Openshift infra yamls:
RSYNC_POD_YAML = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "rsync-pod.yaml")
MACHINESET_YAML = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "machine-set.yaml")
MACHINESET_YAML_AZURE = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "machineset-azure.yaml"
)
MACHINESET_YAML_RHV = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "machineset-rhv.yaml")
MACHINESET_YAML_VMWARE = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "machineset-vmware.yaml"
)
MACHINESET_YAML_IBM_CLOUD = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "machineset-ibm-cloud.yaml"
)
PODS_PER_NODE_COUNT_YAML = os.path.join(
    TEMPLATE_OPENSHIFT_INFRA_DIR, "max-pods-per-node.yaml"
)

ANSIBLE_INVENTORY_YAML = os.path.join("ocp-deployment", "inventory.yaml.j2")

# External vault kms yamls
EXTERNAL_VAULT_TEMPLATES = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "vault")
EXTERNAL_VAULT_CA_CERT = os.path.join(
    EXTERNAL_VAULT_TEMPLATES, "ocs-kms-ca-secret.yaml"
)
EXTERNAL_VAULT_CLIENT_CERT = os.path.join(
    EXTERNAL_VAULT_TEMPLATES, "ocs-kms-client-cert.yaml"
)
EXTERNAL_VAULT_CLIENT_KEY = os.path.join(
    EXTERNAL_VAULT_TEMPLATES, "ocs-kms-client-key.yaml"
)
EXTERNAL_VAULT_KMS_TOKEN = os.path.join(EXTERNAL_VAULT_TEMPLATES, "ocs-kms-token.yaml")
EXTERNAL_VAULT_KMS_CONNECTION_DETAILS = os.path.join(
    EXTERNAL_VAULT_TEMPLATES, "ocs-kms-connection-details.yaml"
)
EXTERNAL_VAULT_CSI_KMS_TOKEN = os.path.join(TEMPLATE_CSI_RBD_DIR, "csi-kms-secret.yaml")
EXTERNAL_VAULT_CSI_KMS_CONNECTION_DETAILS = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "csi-kms-connection-details.yaml"
)
RBD_CSI_VAULT_TOKEN_REVIEWER = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "rbd-csi-vault-token-reviewer.yaml"
)
RBD_CSI_VAULT_TENANT_SA = os.path.join(TEMPLATE_CSI_RBD_DIR, "tenant-sa.yaml")
RBD_CSI_VAULT_TENANT_CONFIGMAP = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "tenant-vault-configmap.yaml"
)
CEPH_CONFIG_DEBUG_LOG_LEVEL_CONFIGMAP = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "ceph-debug-log-level-configmap.yaml"
)
# External hpcs kms yamls
EXTERNAL_HPCS_TEMPLATES = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "hpcs")
EXTERNAL_HPCS_KMS_CONNECTION_DETAILS = os.path.join(
    EXTERNAL_HPCS_TEMPLATES, "ocs-kms-connection-details.yaml"
)
EXTERNAL_HPCS_CSI_KMS_CONNECTION_DETAILS = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "csi-kms-connection-details-hpcs.yaml"
)
EXTERNAL_IBM_KP_KMS_SECRET = os.path.join(
    EXTERNAL_HPCS_TEMPLATES, "ibm-kp-kms-secret.yaml"
)

# KMIP KMS yamls
KMIP_KMS_TEMPLATES = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "kmip")
KMIP_OCS_KMS_CONNECTION_DETAILS = os.path.join(
    KMIP_KMS_TEMPLATES, "ocs-kms-connection-details.yaml"
)
KMIP_CSI_KMS_CONNECTION_DETAILS = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "csi-kms-connection-details-kmip.yaml"
)
KMIP_OCS_KMS_SECRET = os.path.join(KMIP_KMS_TEMPLATES, "thales-kmip-ocs-secret.yaml")
KMIP_CSI_KMS_SECRET = os.path.join(TEMPLATE_CSI_RBD_DIR, "thales-kmip-csi-secret.yaml")

# Azure KV KMS yamls
AZURE_KV_PROVIDER_NAME = "azure-kv"
AZURE_KV_CSI_CONNECTION_DETAILS = "csi-kms-connection-details"
AZURE_KV_CONNECTION_DETAILS_RESOURCE = "ocs-kms-connection-details"
AZURE_KV_TEMPLATES = os.path.join(TEMPLATE_OPENSHIFT_INFRA_DIR, "azurekv")
AZURE_OCS_KMS_CONNECTION_DETAILS = os.path.join(
    AZURE_KV_TEMPLATES, "ocs-kms-connection-details.yaml"
)
AZURE_CSI_KMS_CONNECTION_DETAILS = os.path.join(
    TEMPLATE_CSI_RBD_DIR, "csi-kms-connection-details-azurekv.yaml"
)
AZURE_CLIENT_SECRETS = os.path.join(AZURE_KV_TEMPLATES, "azure-client-secrets.yaml")


# Multicluster related yamls
ODF_MULTICLUSTER_ORCHESTRATOR = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "odf_multicluster_orchestrator.yaml"
)
ODF_ORCHESTRATOR_OPERATOR_GROUP = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "odf_orchestrator_operatorgroup.yaml"
)
MIRROR_PEER_RDR = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "mirror_peer_rdr.yaml")
MIRROR_PEER_MDR = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "mirror_peer_mdr.yaml")

VOLUME_REPLICATION_CLASS = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "volume_replication_class.yaml"
)
OPENSHIFT_DR_CLUSTER_OPERATOR = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "openshift_dr_cluster_operator.yaml"
)
OPENSHIFT_DR_HUB_OPERATOR = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "openshift_dr_hub_operator.yaml"
)
OPENSHIFT_DR_SYSTEM_NAMESPACE_YAML = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "openshift_dr_system.yaml"
)
OPENSHIFT_DR_SYSTEM_OPERATORGROUP = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "openshift_dr_system_operatorgroup.yaml"
)
ACM_DPA = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "dpa_acm.yaml")
DR_SERVICE_EXPORTER = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "service_exporter.yaml")
DR_POLICY_ACM_HUB = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "dr_policy_acm_hub.yaml")
ODR_S3_SECRET_YAML = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "odr_s3_secret.yaml")
OPENSHIFT_DR_SYSTEM_NAMESPACE = "openshift-dr-system"
DR_AWS_S3_PROFILE_YAML = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "dr_aws_s3_profile.yaml"
)
DR_RAMEN_HUB_OPERATOR_CONFIG = "ramen-hub-operator-config"
DR_RAMEN_CLUSTER_OPERATOR_CONFIG = "ramen-dr-cluster-operator-config"
RAMEN_UPSTREAM_IMAGE = "quay.io/ramendr/ramen-operator:canary"
ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER = "odfmo-controller-manager"
DR_RESTORE_YAML = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "restore.yaml")
RDR_MODE = "regional-dr"
MDR_MODE = "metro-dr"
MDR_DR_POLICY = "odr-policy-mdr"
RDR_DR_POLICY_IBM_CLOUD_MANAGED = "odr-policy-10m"
RESTIC_OR_NODE_AGENT_POD_COUNT = 3
VELERO_POD_COUNT = 1
MDR_DPA = "dpa-1"
MULTICLUSTER_ENGINE = "multiclusterengine"
BACKUP_SCHEDULE_YAML = os.path.join(TEMPLATE_MULTICLUSTER_DIR, "backupschedule.yaml")
KLUSTERLET_CONFIG_YAML = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "klusterlet_config.yaml"
)
KLUSTERLET_CONFIG_MCE_IMPORT_YAML = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "klusterlet_config_mce_import.yaml"
)
MDR_BACKUP_SCHEDULE_RESOURCE = "schedule-acm"
ACM_POLICY_COMPLIANT = "Compliant"
ACM_POLICY_NONCOMPLIANT = "NonCompliant"
ACM_POLICY = "policies.policy.open-cluster-management.io"
ACM_POLICY_BACKUP_RESTORE = "backup-restore-enabled"

# DR constants
SUBMARINER_DOWNLOAD_URL = "https://get.submariner.io"
DR_DEFAULT_NAMESPACE = "openshift-dr-systems"
TOKEN_EXCHANGE_AGENT_LABEL = "app=token-exchange-agent"
RBD_MIRROR_APP_LABEL = "app=rook-ceph-rbd-mirror"
RBD_MIRRORING_STORAGECLUSTER_PATCH = (
    "-n openshift-storage --type json --patch  "
    "'[{ 'op': 'replace', 'path': '/spec/mirroring', 'value': {'enabled': true} }]'"
)
RBD_MIRRORING_ENABLED_QUERY = (
    "-o=jsonpath='{.items[?"
    "(@.metadata.ownerReferences[*].kind=='StorageCluster')].spec.mirroring.enabled}'"
)
RBD_SIDECAR_PATCH_CMD = (
    ' \'[{ "op": "add", "path": "/data/CSI_ENABLE_OMAP_GENERATOR", "value": "true" },'
    '{ "op": "add", "path": "/data/CSI_ENABLE_VOLUME_REPLICATION", "value": "true" }]\''
)
RBD_SIDECAR_COUNT = 18
RBD_SIDECAR_COUNT_4_12 = 14
RBD_SIDECAR_COUNT_4_17 = 16
DR_S3_SECRET_NAME_PREFIX = "odr-s3secret"
DR_WORKLOAD_REPO_BASE_DIR = "ocs-workloads"
DR_RAMEN_CONFIG_MANAGER_KEY = "ramen_manager_config.yaml"
DRPOLICY_STATUS = "Validated"
DRPOLICY_SUCCESS_REASONS = frozenset({"Succeeded", "Validated"})
RDR_REPLICATION_POLICY = "async"
RAMEN_DR_CLUSTER_OPERATOR_APP_LABEL = "app=ramen-dr-cluster"
RDR_OSD_MODE_GREENFIELD = "greenfield"
RDR_OSD_MODE_BROWNFIELD = "brownfield"
RDR_VOLSYNC_CEPHFILESYSTEM_SC = "ocs-storagecluster-cephfs-vrg"
RDR_CUSTOM_RBD_POOL = "rdr-test-storage-pool"
CUSTOM_CEPHFS_POOL = "rdr-test-cephfs-storage-pool"
RDR_CUSTOM_RBD_STORAGECLASS = "rbd-cnv-custom-sc"
CUSTOM_CEPHFS_STORAGECLASS = "cephfs-custom-sc"
RDR_CUSTOM_RBD_DR_POLICY = "custom-pool-dr-policy"

# Ramen DR labels on StorageClass
RAMEN_GROUP_REPLICATION_ID_LABEL = "ramendr.openshift.io/groupreplicationid"
RAMEN_REPLICATION_ID_LABEL = "ramendr.openshift.io/replicationid"
RAMEN_STORAGE_ID_LABEL = "ramendr.openshift.io/storageid"
RAMEN_OFFLOADED_LABEL = "ramendr.openshift.io/offloaded"
RAMEN_GLOBAL_LABEL = "ramendr.openshift.io/global"
RDR_VM_PROTECTION_LABEL = "ramendr.openshift.io/k8s-resource-selector"

# constants
RBD_INTERFACE = "rbd"
CEPHFS_INTERFACE = "cephfs"
RAW_BLOCK_DEVICE = "/dev/rbdblock"

# Constant values for IOPS and Throughput is set
# considering gp2 interface, EBS volumes and EC2 instances
IOPS_FOR_1TiB_OSD = 3000
THROUGHPUT_LIMIT_OSD = 250

# EC2 instance statuses
INSTANCE_PENDING = 0
INSTANCE_STOPPING = 64
INSTANCE_STOPPED = 80
INSTANCE_RUNNING = 16
INSTANCE_SHUTTING_DOWN = 32
INSTANCE_TERMINATED = 48

# vSphere VM power statuses
VM_POWERED_OFF = "poweredOff"
VM_POWERED_ON = "poweredOn"

# Azure VM power statuses
VM_STOPPED = "stopped"
VM_STOPPING = "deallocating"
VM_STARTED = "running"
VM_STARTING = "starting"

# Node statuses
NODE_READY = "Ready"
NODE_NOT_READY = "NotReady"
NODE_READY_SCHEDULING_DISABLED = "Ready,SchedulingDisabled"
NODE_NOT_READY_SCHEDULING_DISABLED = "NotReady,SchedulingDisabled"

# Volume modes
VOLUME_MODE_BLOCK = "Block"
VOLUME_MODE_FILESYSTEM = "Filesystem"

# Alert labels
ALERT_CLUSTERERRORSTATE = "CephClusterErrorState"
ALERT_CLUSTERWARNINGSTATE = "CephClusterWarningState"
ALERT_DATARECOVERYTAKINGTOOLONG = "CephDataRecoveryTakingTooLong"
ALERT_MGRISABSENT = "CephMgrIsAbsent"
ALERT_MGRISMISSINGREPLICAS = "CephMgrIsMissingReplicas"
ALERT_MONQUORUMATRISK = "CephMonQuorumAtRisk"
ALERT_MONQUORUMLOST = "CephMonQuorumLost"
ALERT_OSDDISKNOTRESPONDING = "CephOSDDiskNotResponding"
ALERT_OSDDISKUNAVAILABLE = "CephOSDDiskUnavailable"
ALERT_PGREPAIRTAKINGTOOLONG = "CephPGRepairTakingTooLong"
ALERT_PROMETHEUSRULEFAILURES = "PrometheusRuleFailures"
ALERT_BUCKETREACHINGQUOTASTATE = "NooBaaBucketReachingQuantityQuotaState"
ALERT_BUCKETREACHINGSIZEQUOTASTATE = "NooBaaBucketReachingSizeQuotaState"
ALERT_BUCKETERRORSTATE = "NooBaaBucketErrorState"
ALERT_BUCKETEXCEEDINGQUOTASTATE = "NooBaaBucketExceedingQuantityQuotaState"
ALERT_BUCKETEXCEEDINGSIZEQUOTASTATE = "NooBaaBucketExceedingSizeQuotaState"
ALERT_NAMESPACERESOURCEERRORSTATE = "NooBaaNamespaceResourceErrorState"
ALERT_NAMESPACEBUCKETERRORSTATE = "NooBaaNamespaceBucketErrorState"
ALERT_NOOBAA_REPLICATION_TARGET_UNREACHABLE = "NooBaaReplicationTargetUnreachable"
ALERT_NODEDOWN = "CephNodeDown"
ALERT_CLUSTERNEARFULL = "CephClusterNearFull"
ALERT_CLUSTERCRITICALLYFULL = "CephClusterCriticallyFull"
ALERT_CLUSTEROBJECTSTORESTATE = "ClusterObjectStoreState"
ALERT_KMSSERVERCONNECTIONALERT = "KMSServerConnectionAlert"
ALERT_KUBEHPAREPLICASMISMATCH = "KubeHpaReplicasMismatch"
ALERT_KUBEPERSISTENTVOLUMEINODESFILLINGUP = "KubePersistentVolumeInodesFillingUp"
ALERT_CEPHMONLOWCOUNT = "CephMonLowNumber"
ALERT_CEPHOSDSLOWOPS = "CephOSDSlowOps"
ALERT_STORAGECLIENTHEARTBEATMISSED = "StorageClientHeartbeatMissed"
ALERT_STORAGECLIENTINCOMPATIBLEOPERATORVERSION = (
    "StorageClientIncompatibleOperatorVersion"
)

ALERT_CEPH_OSD_VERSION_MISMATCH = "CephOSDVersionMismatch"
ALERT_PERSISTENT_VOLUME_USAGE_CRITICAL = "PersistentVolumeUsageCritical"
ALERT_CEPH_CLUSTER_READ_ONLY = "CephClusterReadOnly"
ALERT_CEPH_MON_VERSION_MISMATCH = "CephMonVersionMismatch"
ALERT_CEPH_POOL_QUOTA_BYTES_CRITICALLY_EXHAUSTED = (
    "CephPoolQuotaBytesCriticallyExhausted"
)
ALERT_CEPH_POOL_QUOTA_BYTES_NEAR_EXHAUSTION = "CephPoolQuotaBytesNearExhaustion"
ALERT_CEPH_MDS_MISSING_REPLICAS = "CephMdsMissingReplicas"
ALERT_CEPH_MON_HIGH_NUMBER_OF_LEADER_CHANGES = "CephMonHighNumberOfLeaderChanges"
ALERT_CEPH_OSD_CRITICALLY_FULL = "CephOSDCriticallyFull"
ALERT_OBC_QUOTA_OBJECTS_ALERT = "ObcQuotaObjectsAlert"
ALERT_OBC_QUOTA_BYTES_EXHAUSED_ALERT = "ObcQuotaBytesExhausedAlert"
ALERT_ODF_RBD_CLIENT_BLOCKED = "ODFRBDClientBlocked"
ALERT_ODF_MIRROR_DAEMON_STATUS = "OdfMirrorDaemonStatus"
ALERT_ODF_MIRRORING_IMAGE_HEALTH = "OdfPoolMirroringImageHealth"
ALERT_CEPH_OSD_FLAPPING = "CephOSDFlapping"
ALERT_CEPH_OSD_NEAR_FULL = "CephOSDNearFull"
ALERT_CEPH_OSD_DOWN = "CephOSDDown"
ALERT_PERSISTENT_VOLUME_USAGE_NEAR_FULL = "PersistentVolumeUsageNearFull"
ALERT_ODF_PERSISTENT_VOLUME_MIRROR_STATUS = "ODFPersistentVolumeMirrorStatus"
ALERT_OBC_QUOTA_BYTES_ALERT = "ObcQuotaBytesAlert"
ALERT_MDSCACHEUSAGEHIGH = "MDSCacheUsageHigh"
ALERT_MDSCPUUSAGEHIGH = "MDSCPUUsageHigh"
ALERT_ODFOPERATORNOTUPGRADABLE = "ODFOperatorNotUpgradeable"
RUNBOOK_URL_ODFOPERATORNOTUPGRADABLE = (
    "https://github.com/openshift/runbooks/blob/master/alerts/"
    "openshift-container-storage-operator/ODFOperatorNotUpgradeable.md"
)
# ODF 4.21 new alerts
ALERT_ODF_CORE_POD_RESTART = "ODFCorePodRestarted"
ALERT_ODF_DISK_UTILIZATION_HIGH = "ODFDiskUtilizationHigh"
ALERT_ODF_NODE_LATENCY_HIGH_OSD_NODES = "ODFNodeLatencyHighOnOSDNodes"
ALERT_ODF_NODE_LATENCY_HIGH_NON_OSD_NODES = "ODFNodeLatencyHighOnNonOSDNodes"
ALERT_ODF_NODE_NIC_BANDWIDTH_SATURATION = "ODFNodeNICBandwidthSaturation"
ALERT_ODF_NODE_MTU_LESS_THAN_9000 = "ODFNodeMTULessThan9000"
ALERT_CEPHFS_ORPHANED_SNAPSHOT = "CephFSOrphanedSnapshot"
ALERT_CEPHFS_STALE_SUBVOLUME = "CephFSStaleSubvolume"
CEPHFS_SNAPSHOT_STATE_ORPHANED = "orphaned"
CEPHFS_SNAPSHOT_STATE_BOUND = "bound"
ALERT_MDSXATTR = "CephXattrSetLatency"
ALERT_CEPHX_KEY_GENERATION_FAILED = "CephxKeyGenerationFailed"
OCS_CEPHX_DAEMON_KEY_ROTATION_MISMATCH_METRIC = "ocs_cephx_daemon_key_rotation_mismatch"
CEPHX_CREATED_WITH_FEATURES_ANNOTATION = "ocs.openshift.io/created-with-cephx-features"
ALERT_OCSCephBlockPoolPhaseFailure = "OCSCephBlockPoolPhaseFailure"
ALERT_OCSCephBlockPoolRadosNamespacePhaseFailure = (
    "OCSCephBlockPoolRadosNamespacePhaseFailure"
)
ALERT_OCSCephFilesystemPhaseFailure = "OCSCephFilesystemPhaseFailure"
ALERT_OCSCephFilesystemSubVolumeGroupPhaseFailure = (
    "OCSCephFilesystemSubVolumeGroupPhaseFailure"
)
ALERT_OCSCephClusterPhaseFailure = "OCSCephClusterPhaseFailure"
ALERT_OCSCephNFSPhaseFailure = "OCSCephNFSPhaseFailure"
ALERT_OCSCephNVMeOFGatewayPhaseFailure = "OCSCephNVMeOFGatewayPhaseFailure"
ALERT_OCSCephRBDMirrorPhaseFailure = "OCSCephRBDMirrorPhaseFailure"
ALERT_OCSCephObjectStoreUserPhaseFailure = "OCSCephObjectStoreUserPhaseFailure"
ALERT_OCSNooBaaPhaseFailure = "OCSNooBaaPhaseFailure"
CEPHX_CREATED_AT_DF_VERSION_ANNOTATION = "ocs.openshift.io/created-at-df-version"
DESIRED_CEPHX_KEY_GEN_ENV = "DESIRED_CEPHX_KEY_GEN"
DEFAULT_DESIRED_CEPHX_KEY_GEN = 2
CEPHX_KEY_GENERATION_DECREASE_ERROR = "keyGeneration cannot be decreased"
CEPHX_KEY_GENERATION_REMOVE_ERROR = "keyGeneration cannot be removed once set"
CEPHX_KEY_GENERATION_TYPE_ERROR = "must be of type integer"
# Boolean ``true`` on an int64 CRD field is rejected as ``must be of type int64``
# with an empty value, not ``must be of type integer: "boolean"``.
CEPHX_KEY_GENERATION_TYPE_ERRORS = (
    CEPHX_KEY_GENERATION_TYPE_ERROR,
    "must be of type int64",
)

# OCP platform alert labels
ALERT_WATCHDOG = "Watchdog"
ALERT_ALERTMANAGER_RECEIVERS_NOT_CONFIGURED = "AlertmanagerReceiversNotConfigured"
ALERT_INSIGHTS_RECOMMENDATION_ACTIVE = "InsightsRecommendationActive"
ALERT_UPDATE_AVAILABLE = "UpdateAvailable"
ALERT_CLUSTER_NOT_UPGRADEABLE = "ClusterNotUpgradeable"
ALERT_CLUSTER_OPERATOR_DOWN = "ClusterOperatorDown"
ALERT_CLUSTER_OPERATOR_DEGRADED = "ClusterOperatorDegraded"
ALERT_KUBE_DAEMONSET_ROLLOUT_STUCK = "KubeDaemonSetRolloutStuck"
ALERT_KUBE_DEPLOYMENT_REPLICAS_MISMATCH = "KubeDeploymentReplicasMismatch"
ALERT_KUBE_STATEFULSET_REPLICAS_MISMATCH = "KubeStatefulSetReplicasMismatch"
ALERT_KUBE_POD_NOT_READY = "KubePodNotReady"
ALERT_KUBE_CONTAINER_WAITING = "KubeContainerWaiting"
ALERT_TARGET_DOWN = "TargetDown"
ALERT_POD_DISRUPTION_BUDGET_AT_LIMIT = "PodDisruptionBudgetAtLimit"
ALERT_POD_DISRUPTION_BUDGET_LIMIT = "PodDisruptionBudgetLimit"
ALERT_KUBE_NODE_NOT_READY = "KubeNodeNotReady"
ALERT_KUBE_NODE_UNREACHABLE = "KubeNodeUnreachable"
ALERT_KUBE_API_ERROR_BUDGET_BURN = "KubeAPIErrorBudgetBurn"
ALERT_ETCD_HIGH_NUMBER_OF_LEADER_CHANGES = "etcdHighNumberOfLeaderChanges"
ALERT_ETCD_GRPC_REQUESTS_SLOW = "etcdGRPCRequestsSlow"
ALERT_ETCD_GRPC_READ_REQUESTS_SLOW = "etcdGRPCReadRequestsSlow"
ALERT_ETCD_GRPC_WRITE_REQUESTS_SLOW = "etcdGRPCWriteRequestsSlow"
ALERT_ETCD_MEMBER_COMMUNICATION_SLOW = "etcdMemberCommunicationSlow"
ALERT_CSV_ABNORMAL_FAILED_OVER_2_MIN = "CsvAbnormalFailedOver2Min"
ALERT_CANNOT_RETRIEVE_UPDATES = "CannotRetrieveUpdates"
ALERT_INSTALL_PLAN_STEP_APPLIED_WITH_WARNINGS = "InstallPlanStepAppliedWithWarnings"

# Alerts that are known to be fired during OCP or ODF upgrade because pods,
# nodes and operators are restarted in a rolling manner. Alerts collected
# during an upgrade that are not listed here are reported as unexpected by
# post upgrade alert check. The list can be extended for a particular run by
# UPGRADE/expected_alerts config option.
EXPECTED_UPGRADE_ALERTS = [
    # dead man's switch alert that is firing all the time by design
    ALERT_WATCHDOG,
    # informational alerts not related to the health of the cluster
    ALERT_ALERTMANAGER_RECEIVERS_NOT_CONFIGURED,
    ALERT_INSIGHTS_RECOMMENDATION_ACTIVE,
    ALERT_UPDATE_AVAILABLE,
    ALERT_CLUSTER_NOT_UPGRADEABLE,
    # test clusters run pre-release builds that are not present in the update
    # channel, so the cluster version operator cannot retrieve updates for
    # them (reason VersionNotFound) regardless of the upgrade
    ALERT_CANNOT_RETRIEVE_UPDATES,
    # workloads and operators are restarted during upgrade
    ALERT_CLUSTER_OPERATOR_DOWN,
    ALERT_CLUSTER_OPERATOR_DEGRADED,
    ALERT_KUBE_DAEMONSET_ROLLOUT_STUCK,
    ALERT_KUBE_DEPLOYMENT_REPLICAS_MISMATCH,
    ALERT_KUBE_STATEFULSET_REPLICAS_MISMATCH,
    ALERT_KUBE_POD_NOT_READY,
    ALERT_KUBE_CONTAINER_WAITING,
    ALERT_TARGET_DOWN,
    ALERT_POD_DISRUPTION_BUDGET_AT_LIMIT,
    ALERT_POD_DISRUPTION_BUDGET_LIMIT,
    # nodes are drained and rebooted during OCP upgrade
    ALERT_KUBE_NODE_NOT_READY,
    ALERT_KUBE_NODE_UNREACHABLE,
    ALERT_NODEDOWN,
    # control plane components are restarted during OCP upgrade
    ALERT_KUBE_API_ERROR_BUDGET_BURN,
    ALERT_ETCD_HIGH_NUMBER_OF_LEADER_CHANGES,
    # etcd members are restarted one by one and the remaining members serve
    # the whole load, which increases the request latency and the round trip
    # time between the members
    ALERT_ETCD_GRPC_REQUESTS_SLOW,
    ALERT_ETCD_GRPC_READ_REQUESTS_SLOW,
    ALERT_ETCD_GRPC_WRITE_REQUESTS_SLOW,
    ALERT_ETCD_MEMBER_COMMUNICATION_SLOW,
    # CSVs go through Failed/Replacing phases while operators are upgraded
    ALERT_CSV_ABNORMAL_FAILED_OVER_2_MIN,
    # Ceph daemons are restarted one by one and run mixed versions until the
    # ODF upgrade is finished
    ALERT_CLUSTERWARNINGSTATE,
    ALERT_CEPH_OSD_VERSION_MISMATCH,
    ALERT_CEPH_MON_VERSION_MISMATCH,
    ALERT_CEPH_MON_HIGH_NUMBER_OF_LEADER_CHANGES,
    ALERT_MGRISABSENT,
    ALERT_MGRISMISSINGREPLICAS,
    ALERT_CEPH_MDS_MISSING_REPLICAS,
    ALERT_ODF_CORE_POD_RESTART,
    # the provider server and the client operator are restarted during the
    # upgrade, so the client heartbeat is missed for a while
    ALERT_STORAGECLIENTHEARTBEATMISSED,
    # CephFS subvolumes left behind by previously deleted volumes are counted
    # as stale. They are not removed by the upgrade, so the alert is tolerated
    # regardless of whether it is still firing when the upgrade is finished.
    ALERT_CEPHFS_STALE_SUBVOLUME,
]

# Alerts that are tolerated only when they are not firing anymore at the time
# of the post upgrade alert check. They are fired during an upgrade for a
# legitimate reason, but the condition that fired them has to be resolved by
# the end of the upgrade. When such an alert is still firing, it is reported
# as unexpected even though it is listed here.
EXPECTED_UPGRADE_ALERTS_IF_RECOVERED = [
    # OSDs running on a drained or rebooted node are down for a while, but all
    # of them have to be up again once the upgrade is finished. A single OSD
    # that stays down keeps the cluster in HEALTH_WARN, which is not detected
    # by the Ceph health monitor running during the upgrade because the
    # monitor only reacts to HEALTH_ERR.
    ALERT_CEPH_OSD_DOWN,
    # OLM reports warnings returned by the API server when install plan steps
    # of the upgraded operators are applied
    ALERT_INSTALL_PLAN_STEP_APPLIED_WITH_WARNINGS,
    # the ODF operator is marked as not upgradeable while the storage cluster
    # is being reconciled to the new version
    ALERT_ODFOPERATORNOTUPGRADABLE,
    # the client operator is upgraded after the provider, so the versions of
    # the two differ by more than one minor version for a while
    ALERT_STORAGECLIENTINCOMPATIBLEOPERATORVERSION,
]

# DR Pending Cleanup Alert (OCS 4.22+)
ALERT_APPLICATION_CLEANUP_PENDING = "ApplicationCleanupPending"
ALERT_APPLICATION_CLEANUP_PENDING_THRESHOLD = 15 * 60  # 15 minutes in seconds

# OCS Deployment related constants
OPERATOR_NODE_LABEL = "cluster.ocs.openshift.io/openshift-storage=''"
INFRA_NODE_LABEL = "node-role.kubernetes.io/infra=''"
GPU_NODE_LABEL = "gpu.isf.ibm.com=''"
NODE_SELECTOR_ANNOTATION = "openshift.io/node-selector="
TOPOLOGY_ROOK_LABEL = "topology.rook.io/rack"
OPERATOR_NODE_TAINT = "node.ocs.openshift.io/storage=true:NoSchedule"
OPERATOR_CATALOG_SOURCE_NAME = "redhat-operators"
IBM_OPERATOR_CATALOG_SOURCE_NAME = "ibm-operator-catalog"
OSBS_BOUNDLE_IMAGE = "registry-proxy.engineering.redhat.com/rh-osbs/iib-pub-pending"
MARKETPLACE_NAMESPACE = "openshift-marketplace"
MONITORING_NAMESPACE = "openshift-monitoring"
OPERATOR_INTERNAL_SELECTOR = "ocs-operator-internal=true"
REDHAT_OPERATOR_SELECTOR = "catalog=redhat-operators"
OPERATOR_CS_QUAY_API_QUERY = (
    "https://quay.io/api/v1/repository/rhceph-dev/{image}/"
    "tag/?onlyActiveTags=true&limit={tag_limit}&page={page}"
)
OPTIONAL_OPERATORS_SELECTOR = "catalog=optional-operators"
OPTIONAL_OPERATORS = "optional-operators"
OCS_OPERATOR_BUNDLE_IMAGE = "quay.io/rhceph-dev/ocs-operator-bundle"
OCS_CATALOG_SOURCE_NAME = "ocs-catalogsource"
MCE_DEV_CATALOG_SOURCE_NAME = "mce-dev-catalog"

OCS_DEPLOYMENTS = [
    "csi-addons-controller-manager",
    "noobaa-operator",
    "ocs-operator",
    "odf-console",
    "odf-operator-controller-manager",
    "rook-ceph-operator",
    "ux-backend-server",
]

OCS_DEPLOYMENTS_4_16 = OCS_DEPLOYMENTS + [
    "ocs-client-operator-console",
    "ocs-client-operator-controller-manager",
    "prometheus-operator",
]
OCS_DEPLOYMENTS_4_17 = OCS_DEPLOYMENTS_4_16 + [
    "ceph-csi-controller-manager",
]

# OCP related constants
OPENSHIFT_UPGRADE_INFO_API = (
    "https://api.openshift.com/api/upgrades_info/v1/graph?channel={channel}"
)

# Performance profile related constants
PERFORMANCE_PROFILE_LEAN = "lean"
PERFORMANCE_PROFILE_BALANCED = "balanced"
PERFORMANCE_PROFILE_PERFORMANCE = "performance"

LEAN_PROFILE_REQUEST_CPU_VALUES = {
    "mgr": "500m",
    "mon": "500m",
    "osd": "1500m",
    "mds": "1",
    "rgw": "1",
}

LEAN_PROFILE_REQUEST_MEMORY_VALUES = {
    "mgr": "1Gi",
    "mon": "1Gi",
    "osd": "3Gi",
    "mds": "2Gi",
    "rgw": "1Gi",
}

BALANCED_PROFILE_REQUEST_CPU_VALUES = {
    "mgr": "1",
    "mon": "1",
    "osd": "2",
    "mds": "2",
    "rgw": "2",
}

BALANCED_PROFILE_REQUEST_MEMORY_VALUES = {
    "mgr": "1536Mi",
    "mon": "2Gi",
    "osd": "5Gi",
    "mds": "6Gi",
    "rgw": "2Gi",
}

PERFORMANCE_PROFILE_REQUEST_CPU_VALUES = {
    "mgr": "1500m",
    "mon": "1500m",
    "osd": "4",
    "mds": "3",
    "rgw": "2",
}
PERFORMANCE_PROFILE_REQUEST_MEMORY_VALUES = {
    "mgr": "2Gi",
    "mon": "3Gi",
    "osd": "8Gi",
    "mds": "8Gi",
    "rgw": "4Gi",
}

LEAN_PROFILE_CPU_LIMIT_VALUES = {
    "mgr": "1",
    "mon": "500m",
    "osd": "1500m",
    "mds": "1",
    "rgw": "1",
}

LEAN_PROFILE_MEMORY_LIMIT_VALUES = {
    "mgr": "2Gi",
    "mon": "1Gi",
    "osd": "3Gi",
    "mds": "2Gi",
    "rgw": "1Gi",
}

BALANCED_PROFILE_CPU_LIMIT_VALUES = {
    "mgr": "2",
    "mon": "1",
    "osd": "2",
    "mds": "2",
    "rgw": "2",
}

BALANCED_PROFILE_MEMORY_LIMIT_VALUES = {
    "mgr": "3Gi",
    "mon": "2Gi",
    "osd": "5Gi",
    "mds": "6Gi",
    "rgw": "2Gi",
}

PERFORMANCE_PROFILE_CPU_LIMIT_VALUES = {
    "mgr": "3",
    "mon": "1500m",
    "osd": "4",
    "mds": "3",
    "rgw": "2",
}
PERFORMANCE_PROFILE_MEMORY_LIMIT_VALUES = {
    "mgr": "4Gi",
    "mon": "3Gi",
    "osd": "8Gi",
    "mds": "8Gi",
    "rgw": "4Gi",
}

# Podsecurity admission policies
PSA_PRIVILEGED = "privileged"
PSA_BASELINE = "baseline"
PSA_RESTRICTED = "restricted"

# SCC annotations for user namespaces
SA_SCC_UID_RANGE = "openshift.io/sa.scc.uid-range"
SA_SCC_SUPPLEMENTAL_GROUPS = "openshift.io/sa.scc.supplemental-groups"

# Platforms
AWS_PLATFORM = "aws"
AZURE_PLATFORM = "azure"
AZURE_WITH_LOGS_PLATFORM = "azure-with-logs"
AZURE_STS_PLATFORM = "azure-sts"
GCP_STS_PLATFORM = "gcp-sts"
GCP_PLATFORM = "gcp"
VSPHERE_PLATFORM = "vsphere"
BAREMETAL_PLATFORM = "baremetal"
FYRE_PLATFORM = "fyre"
IBM_POWER_PLATFORM = "powervs"
IBM_CLOUD_BAREMETAL_PLATFORM = "ibm_cloud_baremetal"
BAREMETALPSI_PLATFORM = "baremetalpsi"
RGW_PLATFORM = "rgw"
SELF_REF_MCG_PLATFORM = "self-ref-mcg"
IBMCLOUD_PLATFORM = "ibm_cloud"
IBM_COS_PLATFORM = "ibmcos"
IBM_PLATFORM = "ibm"
OPENSHIFT_DEDICATED_PLATFORM = "openshiftdedicated"
RHV_PLATFORM = "rhv"
ROSA_PLATFORM = "rosa"
FUSIONAAS_PLATFORM = "fusion_aas"
ROSA_HCP_PLATFORM = "rosa_hcp"
IBM_HCI_PLATFORM = "ibm_hci"
CLASSIC_INFRA_TYPE = "classic"
VPC_INFRA_TYPE = "vpc"
ROSA_PLATFORMS = [ROSA_PLATFORM, ROSA_HCP_PLATFORM]
ROSA_HCP_DS_NAMESPACE = "kube-system"
ROSA_HCP_DS_LABEL = "app=roks-icsp"
ROSA_HCP_HOST_REGISTRIES_CONF_D = "/host/etc/containers/registries.conf.d"
ROSA_HCP_HOST_AUTH_JSON = "/host/etc/containers/auth.json"
ROSA_HCP_HOST_KUBELET_CONFIG = "/host/var/lib/kubelet/config.json"
ROSA_HCP_CRIO_CONF_DROP_IN = "/host/etc/crio/crio.conf.d/00-default"
ROSA_HCP_KONFLUX_MIRROR_CONF = "020-konflux-mirror.conf"
ROSA_HCP_ROKS_ICSP_SA_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "rosa-hcp-roks-icsp-serviceaccount.yaml"
)
ROSA_HCP_ROKS_ICSP_DS_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "rosa-hcp-roks-icsp-daemonset.yaml"
)
ROSA_HCP_ROKS_ICSP_SVC_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "rosa-hcp-roks-icsp-service.yaml"
)
ROSA_HCP_ROKS_ICSP_MC_CRD_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "rosa-hcp-roks-icsp-machineconfig-crd.yaml"
)
HCI_BAREMETAL = "hci_baremetal"
HCI_VSPHERE = "hci_vsphere"
HCP_AWS = "hcp_aws"
ACM_OCP_DEPLOYMENT = "acm_ocp_deployment"
ON_PREM_PLATFORMS = [
    VSPHERE_PLATFORM,
    BAREMETAL_PLATFORM,
    BAREMETALPSI_PLATFORM,
    IBM_POWER_PLATFORM,
    RHV_PLATFORM,
    HCI_BAREMETAL,
    HCI_VSPHERE,
    IBM_HCI_PLATFORM,
]
CLOUD_PLATFORMS = [
    AWS_PLATFORM,
    AZURE_PLATFORM,
    GCP_PLATFORM,
    IBM_PLATFORM,
    IBMCLOUD_PLATFORM,
    ROSA_PLATFORM,
    OPENSHIFT_DEDICATED_PLATFORM,
    ROSA_HCP_PLATFORM,
]
MANAGED_SERVICE_PLATFORMS = [
    OPENSHIFT_DEDICATED_PLATFORM,
    ROSA_PLATFORM,
    FUSIONAAS_PLATFORM,
]
BAREMETAL_PLATFORMS = [
    BAREMETAL_PLATFORM,
    BAREMETALPSI_PLATFORM,
    HCI_BAREMETAL,
    IBM_POWER_PLATFORM,
]
AWS_STS_PLATFORMS = [AWS_PLATFORM, ROSA_PLATFORM, ROSA_HCP_PLATFORM]
NFS_OUTCLUSTER_TEST_PLATFORMS = [AWS_PLATFORM, IBMCLOUD_PLATFORM, HCI_BAREMETAL]

IPI_DEPL_TYPE = "ipi"
UPI_DEPL_TYPE = "upi"
MANAGED_DEPL_TYPE = "managed"
LOCAL_DEPL_TYPE = "local"
GLOBAL_DEPL_TYPE = "global"
MANAGED_CP_DEPL_TYPE = "managed_cp"
AI_AGENT_DEPL_TYPE = "ai_agent"
DEPLOYMENT_TYPES = [IPI_DEPL_TYPE, UPI_DEPL_TYPE, MANAGED_DEPL_TYPE, LOCAL_DEPL_TYPE]

DEFAULT_AWS_REGION = "us-east-2"


HCI_PROVIDER_CLIENT_PLATFORMS = [
    HCI_BAREMETAL,
    HCI_VSPHERE,
    IBM_HCI_PLATFORM,
]

IBM_REGIONS = ["us-east", "us-south", "ca-tor", "us"]
IBM_CLOUD_SUBNETS = {
    # Washington D.C.
    "us-east": {
        "us-east-1": "10.241.0.0/18",
        "us-east-2": "10.241.64.0/18",
        "us-east-3": "10.241.128.0/18",
    },
    # Dallas
    "us-south": {
        "us-south-1": "10.240.0.0/18",
        "us-south-2": "10.240.64.0/18",
        "us-south-3": "10.240.128.0/18",
    },
    # Toronto
    "ca-tor": {
        "ca-tor-1": "10.242.0.0/18",
        "ca-tor-2": "10.242.64.0/18",
        "ca-tor-3": "10.242.128.0/18",
    },
}

HCI_PC_OR_MS_PLATFORM = MANAGED_SERVICE_PLATFORMS + HCI_PROVIDER_CLIENT_PLATFORMS
# AWS i3 worker instance for LSO
AWS_LSO_WORKER_INSTANCE = "i3en.2xlarge"

# AWS region constant
AWS_REGION = "eu-central-1"

# ignition files
BOOTSTRAP_IGN = "bootstrap.ign"
MASTER_IGN = "master.ign"
WORKER_IGN = "worker.ign"
SNO_BOOTSTRAP_IGN = "bootstrap-in-place-for-live-iso.ign"

# terraform provider constants
TERRAFORM_IGNITION_PROVIDER_VERSION = "v2.1.0"

# Minimum storage needed for vSphere Datastore in bytes.
MIN_STORAGE_FOR_DATASTORE = 1.1 * 1024**4

# vSphere related constants

VSPHERE_NODE_USER = "core"
VSPHERE_INSTALLER_BRANCH = "release-4.3"
VSPHERE_INSTALLER_REPO = "https://github.com/openshift/installer.git"
VSPHERE_CLUSTER_LAUNCHER = VSPHERE_SCALEUP_REPO = (
    "https://gitlab.cee.redhat.com/aosqe/v4-scaleup.git"
)
VSPHERE_DIR = os.path.join(EXTERNAL_DIR, "installer/upi/vsphere/")
INSTALLER_IGNITION = os.path.join(VSPHERE_DIR, "machine/ignition.tf")
VM_IFCFG = os.path.join(VSPHERE_DIR, "vm/ifcfg.tmpl")
INSTALLER_ROUTE53 = os.path.join(VSPHERE_DIR, "route53/main.tf")
INSTALLER_MACHINE_CONF = os.path.join(VSPHERE_DIR, "machine/main.tf")
VM_MAIN = os.path.join(VSPHERE_DIR, "vm/main.tf")
VM_MAIN_JSON = os.path.join(VSPHERE_DIR, "vm/main.tf.json")
VSPHERE_CONFIG_PATH = os.path.join(TOP_DIR, "conf/ocsci/vsphere_upi_vars.yaml")
ODF_CLI_DR_CONFIG_PATH = os.path.join(TOP_DIR, "conf/ocsci/odf_cli_dr.yaml")
VSPHERE_MAIN = os.path.join(VSPHERE_DIR, "main.tf")
VSPHERE_VAR = os.path.join(VSPHERE_DIR, "variables.tf")
VM_VAR = os.path.join(VSPHERE_DIR, "vm/variables.tf")
TERRAFORM_DATA_DIR = "terraform_data"
TERRAFORM_PLUGINS_DIR = ".terraform"
SCALEUP_TERRAFORM_DATA_DIR = "scaleup_terraform_data"
RUST_URL = "https://sh.rustup.rs"
COREOS_INSTALLER_REPO = "https://github.com/coreos/coreos-installer.git"

# v4-scaleup
CLUSTER_LAUNCHER_VSPHERE_DIR = os.path.join(
    EXTERNAL_DIR, "v4-scaleup/ocp4-rhel-scaleup/"
)
CLUSTER_LAUNCHER_MACHINE_CONF = "vsphere/machines/vsphere-rhel-machine.tf"

TERRAFORM_VARS = "terraform.tfvars"
VM_DISK_TYPE = "thin"
VM_DISK_MODE = "persistent"
INSTALLER_DEFAULT_DNS = "1.1.1.1"

LIFECYCLE = 'lifecycle { ignore_changes = ["disk"] }'
CSR_BOOTSTRAPPER_NODE = "node-bootstrapper"

# Hardware Virtualization
hardware_virtualization_config = {"nested_hv_enabled": "true"}

# VMware Datastore types
VMFS = "VMFS"
VSAN = "vsan"

# VMware VM Default network settings.
VM_DEFAULT_NETWORK_ADAPTER = "Network adapter 1"
VM_DEFAULT_NETWORK = "VM Network"

# terraform haproxy service
TERRAFORM_HAPROXY_SERVICE = os.path.join(VSPHERE_DIR, "lb/haproxy.service")

# haproxy image used by the openshift-installer for the vSphere UPI load
# balancer unit (upi/vsphere/lb/haproxy.service). Used up to OCP 4.17, it is
# part of the OCP release payload (mirrored together with other release
# images via `oc adm release mirror`).
HAPROXY_LB_IMAGE_LEGACY = "quay.io/openshift/origin-haproxy-router"
# Used from OCP 4.18 onwards (backported across all active release branches
# around 2026-11-17). It is a standalone image, not part of the OCP release
# payload, so for disconnected deployments it has to be mirrored separately.
HAPROXY_LB_IMAGE = "registry.access.redhat.com/hi/haproxy:latest"

# vSphere IPI related constants
NUM_OF_VIPS = 2

# Config related constants
config_keys_patterns_to_censor = ["passw", "token", "secret", "key", "credential"]
config_keys_expressions_to_censor = [
    "AccountKey",
    "AccountName",
    "ApplicationID",
    "ApplicationSecret",
    "LogsAnalyticsWorkspaceID",
    "TenantID",
    "db_url",
    ".dockerconfigjson",
]

# packages
RHEL_POD_PACKAGES = [
    "openssh-clients",
    "openshift-ansible",
    "openshift-clients",
    "jq",
    "yum-utils",
]

# common locations
POD_UPLOADPATH = RHEL_TMP_PATH = "/tmp/"
YUM_REPOS_PATH = "/etc/yum.repos.d/"
YUM_VARS_PATH = "/etc/yum/vars/"
PEM_PATH = "/etc/pki/ca-trust/source/anchors/"
FIPS_LOCATION = "/proc/sys/crypto/fips_enabled"

# Upgrade related constants, keeping some space between, so we can add
# additional order.
ORDER_BEFORE_UPGRADE = 10
ORDER_BEFORE_OCP_UPGRADE = 20
ORDER_OCP_UPGRADE = 30
ORDER_AFTER_OCP_UPGRADE = 40
# Multicluster orchestrator
ORDER_MCO_UPGRADE = 42
# DR Hub operator
ORDER_DR_HUB_UPGRADE = 44
# ACM Operator
ORDER_ACM_UPGRADE = 46
ORDER_MCE_UPGRADE = 46
ORDER_OCP_ON_KUBEVIRT_UPGRADE = 48
ORDER_BEFORE_OCS_UPGRADE = 50
ORDER_OCS_UPGRADE = 60
ORDER_AFTER_OCS_UPGRADE = 70
ORDER_BEFORE_FDF_UPGRADE = 50
ORDER_FDF_UPGRADE = 60
ORDER_AFTER_FDF_UPGRADE = 70
# ODF to FDF migration (distinct from FDF-to-FDF upgrade)
ORDER_BEFORE_FDF_MIGRATION = 72
ORDER_FDF_MIGRATION = 75
ORDER_AFTER_FDF_MIGRATION = 78
ORDER_AFTER_UPGRADE = 80

# Deployment constants
OCS_CSV_PREFIX = "ocs-operator"
LOCAL_STORAGE_CSV_PREFIX = "local-storage-operator"
COUCHBASE_CSV_PREFIX = "couchbase-operator"
LATEST_TAGS = (
    "latest",
    "latest-stable",
    "-rc",
)
STABLE = "stable"
EC2_USER = "ec2-user"
OCS_SUBSCRIPTION = "ocs-operator"
ODF_SUBSCRIPTION = "odf-operator"
ROOK_OPERATOR_CONFIGMAP = "rook-ceph-operator-config"
ROOK_OPERATOR_CONFIGMAP_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "rook-ceph-operator-configmap.yaml"
)
ROOK_CONFIG_OVERRIDE_CONFIGMAP = "rook-config-override"
ROOK_CEPH_MON_ENDPOINTS = "rook-ceph-mon-endpoints"
MIRROR_OPENSHIFT_USER_FILE = "mirror_openshift_user"
MIRROR_OPENSHIFT_PASSWORD_FILE = "mirror_openshift_password"
NOOBAA_POSTGRES_CONFIGMAP = "noobaa-postgres-config"
NOOBAA_CONFIGMAP = "noobaa-config"
NOOBAA_CORE_LEASE_NAME = "noobaa-core-lease"
NOOBAA_POSTGRES_SECRET = "noobaa-pgsql-secret"
NOOBAA_POSTGRES_12_VERSION = 12
ROOK_CEPH_OPERATOR = "rook-ceph-operator"
ROOK_CEPH_CSI_CONFIG = "rook-ceph-csi-config"
PDBSTATEMAP = "rook-ceph-pdbstatemap"
CSI_MAPPING_CONFIG = "rook-ceph-csi-mapping-config"
OCS_OPERATOR_CONFIG = "ocs-operator-config"
METRICS_EXPORTER_CONF = "ocs-metrics-exporter-ceph-conf"
MANAGED_FUSION_AGENT = "managed-fusion-agent"
OCS_CLIENT_OPERATOR = "ocs-client-operator"
ODF_CSI_ADDONS_OPERATOR = "odf-csi-addons-operator"
# Base VNET name - cluster name will be appended to make it unique per cluster
ARO_VNET = "aro-vnet"
ARO_VNET_ADDRESS_PREFIXES = "10.0.0.0/22"
ARO_WORKER_SUBNET = "worker-subnet"
ARO_MASTER_SUBNET = "master-subnet"
ARO_WORKER_SUBNET_ADDRESS_PREFIXES = "10.0.2.0/23"
ARO_MASTER_SUBNET_ADDRESS_PREFIXES = "10.0.0.0/23"
CLIENT_OPERATOR_CONFIGMAP = "ocs-client-operator-config"
CLIENT_OPERATOR_CSI_IMAGES = "ocs-client-operator-csi-images"
MCO_SUBSCRIPTION = "odf-multicluster-orchestrator"
DR_HUB_OPERATOR_SUBSCRIPTION = (
    "odr-hub-operator-stable-PLACEHOLDER-redhat-operators-openshift-marketplace"
)
DR_HUB_OPERATOR_SUBSCRIPTION_LABEL = (
    "operators.coreos.com/odr-hub-operator.openshift-operators"
)
DR_CLUSTER_OPERATOR_SUBSCRIPTION = "ramen-dr-cluster-subscription"
RBD_MIRROR_DAEMON_DEPLOYMENT = "rook-ceph-rbd-mirror-a"
MDS_DAEMON_DEPLOYMENT_ONE = "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a"
MDS_DAEMON_DEPLOYMENT_TWO = "rook-ceph-mds-ocs-storagecluster-cephfilesystem-b"
ROOK_CEPH_OSD_ONE = "rook-ceph-osd-1"
ROOK_CEPH_MGR_A = "rook-ceph-mgr-a"
SUBMARINER_DEPLOYMENT = "submariner-operator"
SUBMARINER_LIGHTHOUSE_AGENT_DEPLOYMENT = "submariner-lighthouse-agent"
SUBMARINER_LIGHTHOUSE_COREDNS_DEPLOYMENT = "submariner-lighthouse-coredns"

# UI Deployment constants
HTPASSWD_SECRET_NAME = "htpass-secret"
HTPASSWD_SECRET_YAML = "frontend/integration-tests/data/htpasswd-secret.yaml"
HTPASSWD_PATCH_YAML = "frontend/integration-tests/data/patch-htpasswd.yaml"
CHROME_BROWSER = "chrome"
UI_DEPLOYMENT = "ui"
SUPPORTED_BROWSERS = CHROME_BROWSER
KUBEADMIN = "kubeadmin"

# Managed service deployment constants
OSD_DEPLOYER = "ocs-osd-deployer"
OSE_PROMETHEUS_OPERATOR = "ose-prometheus-operator"

# Inventory
INVENTORY_TEMPLATE = "inventory.yaml.j2"
INVENTORY_FILE = "inventory.yaml"

INVENTORY_TEMPLATE_HAPROXY = "inventory_haproxy.yaml.j2"
INVENTORY_FILE_HAPROXY = "inventory_haproxy.yaml"

# users
VM_RHEL_USER = "test"

# playbooks
SCALEUP_ANSIBLE_PLAYBOOK = "/usr/share/ansible/openshift-ansible/playbooks/scaleup.yml"

# annotations
REVISION_ANNOTATION = "deployment.kubernetes.io/revision"

# labels
MASTER_LABEL = "node-role.kubernetes.io/master"
WORKER_LABEL = "node-role.kubernetes.io/worker"
APP_LABEL = "node-role.kubernetes.io/app"
STRESS_CLI_APP_LABEL = "app=stress-cli"
S3CLI_APP_LABEL = "app=s3cli"
OSD_NODE_LABEL = "node.ocs.openshift.io/osd=''"
OCS_OSD_DEPLOYER_CSV_LABEL = "operators.coreos.com/ocs-osd-deployer.openshift-storage"

# well known topologies
ZONE_LABEL = "topology.kubernetes.io/zone"
REGION_LABEL = "topology.kubernetes.io/region"
RACK_LABEL = "topology.rook.io/rack"

# Cluster name limits
CLUSTER_NAME_MIN_CHARACTERS = 5
CLUSTER_NAME_MAX_CHARACTERS = 17

STAGE_CA_FILE = os.path.join(TEMPLATE_DIR, "ocp-deployment", "stage-ca.crt")

# PDB NAMES
MDS_PDB = "rook-ceph-mds-ocs-storagecluster-cephfilesystem"
OSD_PDB = "rook-ceph-osd"
MON_PDB = "rook-ceph-mon-pdb"
MGR_PDB = "rook-ceph-mgr-pdb"
RGW_PDB = "rook-ceph-rgw-ocs-storagecluster-cephobjectstore"
NOOBAA_DB_PG_PDB = "noobaa-db-pg-cluster-primary"
PDB_COUNT = 3
PDB_COUNT_2_MGR = 4
PDB_COUNT_ARBITER = 4
PDB_COUNT_ARBITER_VSPHERE = 5

# MGR COUNT
MGR_COUNT = 1
MGR_COUNT_415 = 2

# Supported Ceph MON counts for deployment
SUPPORTED_MON_COUNTS = (3, 5)

# Root Disk size
CURRENT_VM_ROOT_DISK_SIZE = "60"
VM_ROOT_DISK_SIZE = "120"

# Secrets
RBD_PROVISIONER_SECRET = "rook-csi-rbd-provisioner"
RBD_NODE_SECRET = "rook-csi-rbd-node"
CEPHFS_PROVISIONER_SECRET = "rook-csi-cephfs-provisioner"
CEPHFS_NODE_SECRET = "rook-csi-cephfs-node"
RBD_PROVISIONER_SECRET_419 = "rbd-provisioner"
RBD_NODE_SECRET_419 = "rbd-node"
CEPHFS_PROVISIONER_SECRET_419 = "cephfs-provisioner"
CEPHFS_NODE_SECRET_419 = "cephfs-node"
# CSI VolumeSnapshotClass parameter keys for snapshotter-list secret
CSI_SNAPSHOTTER_LIST_SECRET_NAME_PARAM = (
    "csi.storage.k8s.io/snapshotter-list-secret-name"
)
CSI_SNAPSHOTTER_LIST_SECRET_NAMESPACE_PARAM = (
    "csi.storage.k8s.io/snapshotter-list-secret-namespace"
)
FUSION_AGENT_CONFIG_SECRET = "managed-fusion-agent-config"
# OSU = ObjectStoreUser, shortened for compliance with flake8+black because of line length issues
OSU_SECRET_BASE = "rook-ceph-object-user-ocs-{}storagecluster-cephobjectstore-{}-{}"
CEPH_OBJECTSTOREUSER_SECRET = OSU_SECRET_BASE.format(
    "", "ocs-storagecluster", "cephobjectstoreuser"
)
CEPH_EXTERNAL_OBJECTSTOREUSER_SECRET = OSU_SECRET_BASE.format(
    "external-", "ocs-storagecluster", "cephobjectstoreuser"
)
NOOBAA_OBJECTSTOREUSER_SECRET = OSU_SECRET_BASE.format(
    "", "noobaa", "ceph-objectstore-user"
)
EXTERNAL_MODE_NOOBAA_OBJECTSTOREUSER_SECRET = OSU_SECRET_BASE.format(
    "external-", "noobaa", "ceph-objectstore-user"
)
OCS_SECRET = "ocs-secret"
AZURE_NOOBAA_SECRET = "noobaa-azure-container-creds"
# Names of Managed Service secrets are derived from addon name
# Following secret strings contain only suffix
MANAGED_SMTP_SECRET_SUFFIX = "-smtp"
MANAGED_PAGERDUTY_SECRET_SUFFIX = "-pagerduty"
MANAGED_DEADMANSSNITCH_SECRET_SUFFIX = "-deadmanssnitch"
MANAGED_PARAMETERS_SECRET_PREFIX = "addon-"
MANAGED_PARAMETERS_SECRET_SUFFIX = "-parameters"
MANAGED_ALERTMANAGER_SECRET = "alertmanager-managed-ocs-alertmanager-generated"
MANAGED_ONBOARDING_SECRET = "onboarding-ticket-key"
MANAGED_PROVIDER_SERVER_SECRET = "ocs-provider-server"
MANAGED_MON_SECRET = "rook-ceph-mon"
ONBOARDING_PRIVATE_KEY = "onboarding-private-key"


# JSON Schema
OSD_TREE_ROOT = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "name": {"const": "default"},
        "type": {"const": "root"},
        "type_id": {"const": 11},
        "children": {"type": "array", "items": {"type": "integer"}},
    },
    "required": ["children", "id", "name", "type", "type_id"],
    "additionalProperties": False,
}

OSD_TREE_RACK = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "type": {"const": "rack"},
        "type_id": {"const": 3},
        "pool_weights": {"type": "object"},
        "children": {"type": "array", "items": {"type": "integer"}},
    },
    "required": ["children", "id", "name", "pool_weights", "type", "type_id"],
    "additionalProperties": False,
}

OSD_TREE_HOST = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "type": {"const": "host"},
        "type_id": {"const": 1},
        "pool_weights": {"type": "object"},
        "children": {"type": "array", "items": {"type": "integer"}},
    },
    "required": ["children", "id", "name", "pool_weights", "type", "type_id"],
    "additionalProperties": False,
}

OSD_TREE_OSD = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "device_class": {"type": "string"},
        "name": {"pattern": "osd[.][0-9]+"},
        "type": {"const": "osd"},
        "type_id": {"const": 0},
        "crush_weight": {"type": "number"},
        "depth": {"type": "integer"},
        "pool_weights": {"type": "object"},
        "exists": {"type": "integer"},
        "status": {"const": "up"},
        "reweight": {"type": "integer"},
        "primary_affinity": {"type": "integer"},
    },
    "required": [
        "crush_weight",
        "depth",
        "device_class",
        "exists",
        "id",
        "name",
        "pool_weights",
        "primary_affinity",
        "reweight",
        "status",
        "type",
        "type_id",
    ],
    "additionalProperties": False,
}

OSD_TREE_REGION = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "type": {"const": "region"},
        "type_id": {"const": 10},
        "pool_weights": {"type": "object"},
        "children": {"type": "array", "items": {"type": "integer"}},
    },
    "required": ["children", "id", "name", "pool_weights", "type", "type_id"],
    "additionalProperties": False,
}

OSD_TREE_ZONE = {
    "type": "object",
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "type": {"const": "zone"},
        "type_id": {"const": 9},
        "pool_weights": {"type": "object"},
        "children": {"type": "array", "items": {"type": "integer"}},
    },
    "required": ["children", "id", "name", "pool_weights", "type", "type_id"],
    "additionalProperties": False,
}

FUSION_SC_DEFAULT_STORAGE_PROFILE = {
    "blockPoolConfiguration": {
        "parameters": {
            "pg_autoscale_mode": "off",
            "pg_num": "128",
            "pgp_num": "128",
            "target_size_ratio": ".49",
        }
    },
    "deviceClass": "ssd",
    "name": "default-storage-profile",
    "sharedFilesystemConfiguration": {
        "parameters": {
            "pg_autoscale_mode": "off",
            "pg_num": "512",
            "pgp_num": "512",
        }
    },
}

FUSION_SC_RESOURCES_NAMES = ["crashcollector", "mds", "mgr", "mon"]

# gather bootstrap
GATHER_BOOTSTRAP_PATTERN = "openshift-install gather bootstrap --help"

# must-gather commands output files
MUST_GATHER_COMMANDS = [
    "ceph_versions",
    "ceph_status",
    "ceph_report",
    "ceph_pg_dump",
    "ceph_osd_tree",
    "ceph_osd_stat",
    "ceph_osd_dump",
    "ceph_osd_df_tree",
    "ceph_osd_crush_show-tunables",
    "ceph_osd_crush_dump",
    "ceph_mon_stat",
    "ceph_mon_dump",
    "ceph_mgr_dump",
    "ceph_mds_stat",
    "ceph_health_detail",
    "ceph_fs_ls",
    "ceph_fs_dump",
    "ceph_df",
    "ceph_auth_list",
]

MUST_GATHER_COMMANDS_JSON = [
    "ceph_versions_--format_json-pretty",
    "ceph_status_--format_json-pretty",
    "ceph_report_--format_json-pretty",
    "ceph_pg_dump_--format_json-pretty",
    "ceph_osd_tree_--format_json-pretty",
    "ceph_osd_stat_--format_json-pretty",
    "ceph_osd_dump_--format_json-pretty",
    "ceph_osd_df_tree_--format_json-pretty",
    "ceph_osd_crush_show-tunables_--format_json-pretty",
    "ceph_osd_crush_dump_--format_json-pretty",
    "ceph_mon_stat_--format_json-pretty",
    "ceph_mon_dump_--format_json-pretty",
    "ceph_mgr_dump_--format_json-pretty",
    "ceph_mds_stat_--format_json-pretty",
    "ceph_health_detail_--format_json-pretty",
    "ceph_fs_ls_--format_json-pretty",
    "ceph_fs_dump_--format_json-pretty",
    "ceph_df_--format_json-pretty",
    "ceph_auth_list_--format_json-pretty",
]

# ceph debug commands
CEPHOBJECTSTORE_TOOL_CMD = "ceph-objectstore-tool"
CEPHMONSTORE_TOOL_CMD = "ceph-monstore-tool"

# local storage
LOCAL_STORAGE_NAMESPACE = "openshift-local-storage"
LOCAL_STORAGE_OPERATOR_NAME = "local-storage-operator"
LOCAL_VOLUME_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "local-volume.yaml")
LOCAL_STORAGE_OPTIONAL_OPERATORS = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "local-storage-optional-operators.yaml"
)
LOCAL_VOLUME_DISCOVERY_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR, "local-volume-discovery.yaml"
)
LOCAL_VOLUME_DISCOVERY = (
    "localvolumediscovery.local.storage.openshift.io/auto-discover-devices"
)
LOCAL_VOLUME_SET_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "local-volume-set.yaml")
LOCAL_VOLUME_SET = "localvolumesets.local.storage.openshift.io"

AUTO_DISCOVER_DEVICES_RESOURCE = "auto-discover-devices"
LOCAL_BLOCK_RESOURCE = "localblock"

# All worker default config files
RHCOS_WORKER_CONF = os.path.join(CONF_DIR, "ocsci/aws_upi_rhcos_workers.yaml")
AWS_WORKER_NODE_TEMPLATE = "06_cluster_worker_node.yaml"
AWS_S3_UPI_BUCKET = "ocs-qe-upi"
AWS_WORKER_LOGICAL_RESOURCE_ID = "Worker0"
RHEL_WORKERS_CONF = os.path.join(CONF_DIR, "ocsci/aws_upi_rhel{version}_workers.yaml")

# Users
NB_SERVICE_ACCOUNT_BASE = "system:serviceaccount:openshift-storage:{}"
NOOBAA_SERVICE_ACCOUNT_NAME = "noobaa"
NOOBAA_DB_SERVICE_ACCOUNT_NAME = "noobaa-db"
NOOBAA_ENDPOINT_SERVICE_ACCOUNT_NAME = "noobaa-endpoint"
NOOBAA_ENDPOINT_SERVICE_ACCOUNT = NB_SERVICE_ACCOUNT_BASE.format(
    NOOBAA_ENDPOINT_SERVICE_ACCOUNT_NAME
)
NOOBAA_SERVICE_ACCOUNT = NB_SERVICE_ACCOUNT_BASE.format(NOOBAA_SERVICE_ACCOUNT_NAME)
NOOBAA_DB_SERVICE_ACCOUNT = NB_SERVICE_ACCOUNT_BASE.format(
    NOOBAA_DB_SERVICE_ACCOUNT_NAME
)


# Services
RGW_SERVICE_INTERNAL_MODE = "rook-ceph-rgw-ocs-storagecluster-cephobjectstore"
RGW_SERVICE_EXTERNAL_MODE = "rook-ceph-rgw-ocs-external-storagecluster-cephobjectstore"

# S3 UI Provider Types (matches odf-console S3ProviderType enum)
S3_PROVIDER_NOOBAA = "noobaa"
S3_PROVIDER_RGW_INTERNAL = "rgwInternal"

# Routes
RGW_ROUTE_INTERNAL_MODE = "ocs-storagecluster-cephobjectstore"
RGW_ROUTE_INTERNAL_MODE_SECURE = "ocs-storagecluster-cephobjectstore-secure"
RGW_ROUTE_EXTERNAL_MODE = "ocs-external-storagecluster-cephobjectstore"

# Miscellaneous
NOOBAA_OPERATOR_POD_CLI_PATH = "/usr/local/bin/noobaa-operator"
NOOBAA_OPERATOR_LOCAL_CLI_PATH = os.path.join(DATA_DIR, "mcg-cli")
CLI_TOOL_LOCAL_PATH = os.path.join(DATA_DIR, "odf-cli")
# New constant for unified CLI usage (same as CLI_TOOL_LOCAL_PATH but more explicit)
ODF_CLI_LOCAL_PATH = os.path.join(DATA_DIR, "odf-cli")
DEFAULT_INGRESS_CRT = "router-ca.crt"
DEFAULT_INGRESS_CRT_LOCAL_PATH = f"{DATA_DIR}/mcg-{DEFAULT_INGRESS_CRT}"
DEFAULT_INGRESS_CRT_OPENSHIFT = "default-ingress-cert"
SERVICE_CA_CRT = "service-ca.crt"
SERVICE_MONITORS = "servicemonitors"
SERVICE_CA_CRT_AWSCLI_PATH = f"/cert/{SERVICE_CA_CRT}"
AWSCLI_CA_BUNDLE_PATH = "/tmp/ca-bundle.crt"
EXTERNAL_RGW_CA_CM_KEY = "rgw-external-ca.pem"
EXTERNAL_RGW_CA_CONTAINER_PATH = f"/cert/{EXTERNAL_RGW_CA_CM_KEY}"
AWSCLI_RELAY_POD_NAME = "awscli-relay-pod"
JAVAS3_POD_NAME = "java-s3"
SCALECLI_SERVICE_CA_CM_NAME = "scalecli-service-ca"
STRESSCLI_SERVICE_CA_CM_NAME = "stress-cli-service-ca"
AWSCLI_SERVICE_CA_CONFIGMAP_NAME = "awscli-service-ca"
AWSCLI_TEST_OBJ_DIR = "/test_objects/"
MCG_CLI_DEV_IMAGE = "quay.io/rhceph-dev/mcg-cli"
# mcg-cli official image is used only for live deployments of ODF 4.13 and 4.14
# (from 4.15 on, the odf-cli image is used instead), so the odf4 namespace is
# permanently correct here.
MCG_CLI_OFFICIAL_IMAGE = "registry.redhat.io/odf4/mcg-cli-rhel9"
# The ODF image namespace follows the ODF major version (odf4 for ODF 4.y.z,
# odf5 for ODF 5.y.z), see ocs_ci.utility.version.get_odf_image_namespace()
ODF_CLI_DEV_IMAGE_TEMPLATE = "quay.io/rhceph-dev/{namespace}-odf-cli-rhel9"
ODF_CLI_OFFICIAL_IMAGE_TEMPLATE = "registry.redhat.io/{namespace}/odf-cli-rhel9"
# The ODF CLI image also ships the standalone noobaa CLI, as one tarball per
# platform under this directory.
CLI_IMAGE_RELEASES_DIR = "/releases"
ACM_CATSRC_IMAGE = "quay.io:443/acm-d/acm-dev-catalog"
MCE_CATSRC_IMAGE = "quay.io:443/acm-d/mce-dev-catalog"

# Storage classes provisioners
OCS_PROVISIONERS = [
    "openshift-storage.rbd.csi.ceph.com",
    "openshift-storage.cephfs.csi.ceph.com",
    "openshift-storage.noobaa.io/obc",
    "topolvm.cybozu.com",
    "topolvm.io",
    "openshift-storage-client.rbd.csi.ceph.com",
    "openshift-storage-client.cephfs.csi.ceph.com",
]
RBD_PROVISIONER = "openshift-storage.rbd.csi.ceph.com"
CEPHFS_PROVISIONER = "openshift-storage.cephfs.csi.ceph.com"

# CephFS MDS pinning through VolumeAttributesClass (RHSTOR-9488)
VAC_NAME_PREFIX = "cephfs-mds-pin"
VAC_KIND = "VolumeAttributesClass"
VAC_API_VERSION = "storage.k8s.io/v1"
PIN_EXPORT_KEY = "mds-pin-export"
PIN_DISTRIBUTED_KEY = "mds-pin-distributed"
UPGRADE_NAMESPACE = "cephfs-vac-mds-pin-upgrade"
UPGRADE_UNPINNED_PVC = "vac-pin-unpinned"
UPGRADE_PINNED_PVC = "vac-pin-prepinned"
UPGRADE_PREPINNED_RANK = 1

# Bucket Policy action lists
bucket_website_action_list = ["PutBucketWebsite", "GetBucketWebsite", "PutObject"]
bucket_version_action_list = ["PutBucketVersioning", "GetBucketVersioning"]
object_version_action_list = ["PutObject", "GetObjectVersion", "DeleteObjectVersion"]

# Flexy config constants
FLEXY_MNT_CONTAINER_DIR = "/mnt"
FLEXY_HOST_DIR = "flexy-dir"
FLEXY_HOST_DIR_PATH = os.path.join(DATA_DIR, FLEXY_HOST_DIR)
FLEXY_DEFAULT_ENV_FILE = "ocs-osp.env"
OPENSHIFT_MISC_BASE = "private-openshift-misc/functionality-testing"
FLEXY_BAREMETAL_UPI_TEMPLATE = "upi-on-baremetal/versioned-installer-openstack"
FLEXY_AWS_UPI_TEMPLATE = "upi-on-aws/versioned-installer"
FLEXY_VSPHERE_UPI_TEMPLATE = "upi-on-aws/versioned-installer"
FLEXY_GIT_CRYPT_KEYFILE = os.path.join(DATA_DIR, "git-crypt-keyfile")
NTP_CHRONY_CONF = os.path.join(TEMPLATE_DIR, "ocp-deployment", "ntp_chrony.yaml")
FLEXY_DEFAULT_PRIVATE_CONF_REPO = (
    "https://gitlab.cee.redhat.com/ocs/flexy-ocs-private.git"
)
FLEXY_JENKINS_USER = "jenkins"
FLEXY_DEFAULT_PRIVATE_CONF_BRANCH = "master"
OPENSHIFT_CONFIG_NAMESPACE = "openshift-config"
OPENSHIFT_CONFIG_MANAGED_NAMESPACE = "openshift-config-managed"
FLEXY_RELATIVE_CLUSTER_DIR = "flexy/workdir/install-dir"
FLEXY_IMAGE_URL = "images.paas.redhat.com/dno-ood/ocp4:latest"
FLEXY_ENV_FILE_UPDATED_NAME = "ocs-flexy-env-file-updated.env"
FLEXY_ENV_FILE_UPDATED_PATH = os.path.join(
    FLEXY_HOST_DIR_PATH, FLEXY_ENV_FILE_UPDATED_NAME
)
REGISTRY_SVC = "registry.ci.openshift.org/ocp/release"
REGISTRY_SVC_V5 = "registry.ci.openshift.org/ocp/release-5"
# GA release repo on quay. Unlike the CI registry (which splits 4.x -> release
# and 5.x -> release-5), quay hosts both 4.x and 5.x GA payloads in this single
# repo, tagged with the version + arch suffix (e.g. 4.18.56-x86_64, 5.0.1-x86_64).
QUAY_REGISTRY_SVC = "quay.io/openshift-release-dev/ocp-release"
FLEXY_USER_LOCAL_UID = 101000

OCP_RELEASE_IMAGE_MIRROR_PATH = "ocp/release"
OCP_RELEASE_IMAGE_MIRROR_PATH_V5 = "ocp/release-5"
FLEXY_OCP_RELEASE_IMAGE_MIRROR_PATH = "ocp/release"

# domains required to be accessible through proxy on disconnected cluster
DISCON_CL_PROXY_ALLOWED_DOMAINS = (
    ".debian.org",
    ".fedoraproject.org",
    "ocsci-test-files.s3.amazonaws.com",
    ".elb.amazonaws.com",
    "s3.openshift-storage.svc",
    ".s3.us-west-1.amazonaws.com",
    ".s3.us-east-2.amazonaws.com",
    "s3.amazonaws.com",
    "mirrorlist.centos.org",
    "mirror.centos.org",
)

NO_PROXY_LOCALHOST = ["localhost", "127.0.0.1", "::1"]
# mirrored redhat-operators index image for catalog source namespace and name
MIRRORED_INDEX_IMAGE_NAMESPACE = "olm-mirror"
MIRRORED_INDEX_IMAGE_NAME = "redhat-operator-index"
# following packages are required for live disconnected cluster installation
# (all images related to those packages will be mirrored to the mirror registry)
# for OCP <= 4.10
DISCON_CL_REQUIRED_PACKAGES = [
    "cluster-logging",
    "elasticsearch-operator",
    "local-storage-operator",
    "mcg-operator",
    "noobaa-operator",
    "ocs-operator",
    "odf-csi-addons-operator",
    "odf-lvm-operator",
    "odf-multicluster-orchestrator",
    "odf-operator",
]
# for OCP >= 4.11
# the list of available packages can be obtained via following command:
# oc mirror list operators --catalog REGISTRY_IMAGE
DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION = {
    "4.11": [
        "cluster-logging",
        "elasticsearch-operator",
        "mcg-operator",
        "ocs-operator",
        "odf-csi-addons-operator",
        "odf-lvm-operator",
        "odf-multicluster-orchestrator",
        "odf-operator",
    ],
    "4.12": [
        "cluster-logging",
        "elasticsearch-operator",
        # we might need to uncomment next line, if we would like to use it in
        # disconnected deployment:
        # "lvms-operator",
        "mcg-operator",
        "ocs-operator",
        "odf-csi-addons-operator",
        "odf-multicluster-orchestrator",
        "odf-operator",
    ],
}
# the list of packages for 4.13 and 4.14 seems to be the same as 4.12
DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.13"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.12"]
)

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.14"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.12"]
)

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.15"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.12"]
)

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.16"] = [
    "ocs-operator",
    "odf-operator",
    "mcg-operator",
    "odf-csi-addons-operator",
    "ocs-client-operator",
    "odf-prometheus-operator",
    "recipe",
    "rook-ceph-operator",
    "odr-cluster-operator",
    "odr-hub-operator",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION[
    "4.17"
] = DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.16"] + [
    "cephcsi-operator",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION[
    "4.18"
] = DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.17"] + [
    "odf-dependencies",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION[
    "4.19"
] = DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.18"] + [
    "odf-multicluster",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.20"] = [
    "ocs-operator",
    "odf-operator",
    "mcg-operator",
    "odf-csi-addons-operator",
    "ocs-client-operator",
    "odf-prometheus-operator",
    "recipe",
    "rook-ceph-operator",
    "odr-cluster-operator",
    "odr-hub-operator",
    "cephcsi-operator",
    "odf-dependencies",
    "odf-multicluster-orchestrator",
    "cnsa-dependencies",
    "odf-external-snapshotter-operator",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.21"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.20"]
)

# the list is gathered via following command (run it on one line!)
# opm-rhel9 render quay.io/rhceph-dev/ocs-registry:4.22.0-65.konflux -o json |
#   jq 'select(.name=="odf-dependencies.v4.22.0-65.stable") | .properties[] |
#   select(.type=="olm.package.required") | .value.packageName'
DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION[
    "4.22"
] = DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.20"] + [
    "ceph-volsync-plugin-operator",
    "ocs-tls-profiles",
]

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.23"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.22"]
)

DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["5.0"] = (
    DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION["4.23"]
)

# PSI-openstack constants
NOVA_CLNT_VERSION = "2.0"
CINDER_CLNT_VERSION = "3.0"

# URLs
AUTH_CONFIG_DOCS = (
    "https://ocs-ci.readthedocs.io/en/latest/docs/getting_started.html"
    "#authentication-config"
)

# Conversions
TP_CONVERSION = {" B/s": 0.000000976562, " KiB/s": 0.000976562, " MiB/s": 1}

BYTES_IN_KB = 1024
BYTES_IN_MB = 1024**2
BYTES_IN_GB = 1024**3
BYTES_IN_TB = 1024**4

# Expected pods
NOOBAA_POD_NAMES = [
    NOOBAA_OPERATOR_DEPLOYMENT,
    NOOBAA_ENDPOINT_DEPLOYMENT,
    NOOBAA_DB_STATEFULSET,
    NOOBAA_CORE_STATEFULSET,
    NOOBAA_BG_WORKERS_STATEFULSET,
]
MON_POD_NAMES = "rook-ceph-mon"
OSD_POD_NAMES = "rook-ceph-osd"
MDS_POD_NAMES = "rook-ceph-mds"
MGR_POD_NAMES = "rook-ceph-mgr"
RBD_MIRROR_POD_NAMES = "rook-ceph-rbd-mirror"
RGW_POD_NAMES = "rook-ceph-rgw"
CRASHCOLLECTOR_POD_NAMES = "rook-ceph-crashcollector"
EXPORTER_POD_NAMES = "rook-ceph-exporter"
CEPH_PODS_NAMES = [
    ROOK_CEPH_OPERATOR,
    MON_POD_NAMES,
    OSD_POD_NAMES,
    MDS_POD_NAMES,
    MGR_POD_NAMES,
    RBD_MIRROR_POD_NAMES,
    RGW_POD_NAMES,
    CRASHCOLLECTOR_POD_NAMES,
    EXPORTER_POD_NAMES,
]


# LSO
ROOT_DISK_NAME = "sda"
RDM = "RDM"
VMDK = "VMDK"
DIRECTPATH = "VMDirectPath"
AWS_EBS = "EBS"
DISK_MODE = "independent_persistent"
COMPATABILITY_MODE = "physicalMode"
DISK_PATH_PREFIX = "/vmfs/devices/disks/"

# OS
RHEL_OS = "RHEL"
RHCOS = "RHCOS"

# Scale constants
IBM_STORAGE_SCALE_NAMESPACE = "ibm-spectrum-scale"
IBM_STORAGE_SCALE_CLUSTER_NAME = "ibm-spectrum-scale"
IBM_STORAGE_SCALE_CLUSTER_KIND = "Cluster.scale.spectrum.ibm.com"
IBM_STORAGE_SCALE_REMOTECLUSTER_KIND = "RemoteCluster.scale.spectrum.ibm.com"
IBM_STORAGE_SCALE_FILESYSTEM_KIND = "Filesystem.scale.spectrum.ibm.com"
IBM_STORAGE_SCALE_DAEMON_KIND = "Daemon.scale.spectrum.ibm.com"
IBM_STORAGE_SCALE_DAEMON_NAME = "ibm-spectrum-scale"
IBM_STORAGE_SCALE_FSRD_KIND = "FilesystemRecoveryData.scale.spectrum.ibm.com"
IBM_STORAGE_SCALE_CSI_PROVISIONER = "spectrumscale.csi.ibm.com"

# VolumeGroupReplication (VGR) resources created by Ramen for every IBM Storage
# Scale consistency group (Fusion Access Metro-DR)
GLOBAL_VGR_PREFIX = "global-"
# Replication states of a VGR (``spec.replicationState`` / ``status.state``)
VGR_STATE_PRIMARY = "Primary"
VGR_STATE_SECONDARY = "Secondary"
VGR_VALID_STATES = (VGR_STATE_PRIMARY, VGR_STATE_SECONDARY)
# VGR labels set by the IBM Storage Scale DR integration
VGR_DR_STATE_LABEL = "scale.spectrum.ibm.com/dr-state"
VGR_DR_PRIMARY_LABEL = "scale.spectrum.ibm.com/dr-primary"
VGR_DR_PRIMARY_RELOCATED = "relocated"
VGR_VALID_DR_STATES = (
    "unmounting",
    "unmounted",
    "recovering",
    "active",
    "passive",
)

IBM_STORAGE_SCALE_LOCALDISK_KIND = "LocalDisk.scale.spectrum.ibm.com"

# ``spec.local.replication`` of the Filesystem CR. A filesystem created by the
# Fusion Access LUN group wizard starts out with Scale owning the replication.
# Metro-DR hands that over to the SAN, so the filesystem has to be moved to
# external before it can be protected, and external is the only replication a
# Fusion Access Metro-DR setup supports.
SCALE_FS_REPLICATION_EXTERNAL = "external"

# status.conditions that have to be True before a Filesystem or a LocalDisk is
# fit for a DR test to build on
SCALE_FS_CONDITION_MOUNTED = "Mounted"
SCALE_FS_HEALTHY_CONDITIONS = (
    "Success",
    "Healthy",
    SCALE_FS_CONDITION_MOUNTED,
    "StorageClass",
)
SCALE_LOCALDISK_HEALTHY_CONDITIONS = (
    "Healthy",
    "Available",
    "Ready",
    "LocalDiskIO",
)
SCALE_LOCALDISK_FS_LABEL = "scale.spectrum.ibm.com/filesystem"

# ``ramendr.openshift.io/storageid`` is ``<scale cluster id>-<filesystem id>``.
# applyFsRecoveryData.sh rewrites the cluster id of the primary to this
# placeholder, expecting the Ramen relocation controller to substitute the one
# of the recovery cluster. Until it does, the label is not a usable storage id,
# and a DRPolicy cannot build its peerClasses out of it.
SCALE_STORAGE_ID_PLACEHOLDER = "XXX"

# Filesystem recovery data scripts for FA-MDR, maintained by IBM at
# https://github.com/IBM/storage-fusion/tree/master/fusion-access
# Pinned to a commit on purpose: the scripts apply resources to a live recovery
# cluster, so picking up an upstream change has to be a reviewed bump here
# rather than something a CI run inherits silently. Override the ref with
# ENV_DATA['fa_mdr_recovery_scripts_ref'] to test an unreleased version.
FA_MDR_RECOVERY_SCRIPTS_REF = "d967d0563f774370359d06476de707c4a221a6fb"
FA_MDR_RECOVERY_SCRIPTS_URL = (
    "https://raw.githubusercontent.com/IBM/storage-fusion/{ref}/fusion-access/{script}"
)
FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT = "collectFsRecoveryData.sh"
FA_MDR_APPLY_RECOVERY_DATA_SCRIPT = "applyFsRecoveryData.sh"
# Pinned commit URL for the IBM Storage Scale MCO (Machine Config Operator)
# manifest. The URL is not stable and is expected to change over time.
IBM_STORAGE_SCALE_MCO_URL = (
    "https://raw.githubusercontent.com/IBM/ibm-spectrum-scale-container-native/"
    "502fbcbe968651d2c94bd6b8419958c835383696/generated/scale/mco/mco.yaml"
)
IBM_STORAGE_SCALE_OPERATOR_PACKAGE = "ibm-spectrum-scale-operator"
IBM_STORAGE_SCALE_OPERATOR_CHANNEL = "stable-v60.2"
IBM_ENTITLEMENT_SECRET_NAME = "ibm-entitlement-key"
IBM_QUAYIO_SECRET_NAME = "quayio-secret"
REMOTE_CLUSTER = "RemoteCluster"
SCALE_NODE_SELECTOR = {"scale-label": "app-scale"}
SCALE_LABEL = "scale-label=app-scale"
# TODO: Revisit the dict value once there is change in instance/vm/server type
# TODO: Generic worker count value to support all kind of pods.
# Note: Below worker count value is based on performance pod and each pod
# will be attached with 20 PVC's each, i.e. if we create 3000 PVCs then
# will be creating 150 pods each pod attached with 20 PVCs and in PVC
# there will be minimal fio started
# aws dict value is based on the manual execution result with m5.4xlarge instance and perf pod
# vmware dict value is based on each worker vm config of min 12CPU and 64G RAM
# bm dict value is based on each worker BM machine of config 40CPU and 256G/184G RAM
# azure dict value is based on assumption similar to vmware vms min worker config of 12CPU and 64G RAM
SCALE_WORKER_DICT = {
    40: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    80: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    240: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    1500: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    3000: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    4500: {"aws": 3, "vmware": 3, "bm": 2, "azure": 3, "rhv": 3, "ibm_cloud": 3},
    6000: {"aws": 6, "vmware": 6, "bm": 4, "azure": 6, "rhv": 6, "ibm_cloud": 6},
    9000: {"aws": 6, "vmware": 6, "bm": 4, "azure": 6, "rhv": 6, "ibm_cloud": 6},
}
SCALE_MAX_PVCS_PER_NODE = 500
SCALE_PVC_ROUND_UP_VALUE = {
    40: 40,
    80: 80,
    240: 240,
    1500: 1520,
    3000: 3040,
    4500: 4560,
    6000: 6080,
    9000: 9120,
}

# Production config instance type
AWS_PRODUCTION_INSTANCE_TYPE = "m5.4xlarge"
AZURE_PRODUCTION_INSTANCE_TYPE = "Standard_D16s_v3"

# Cluster metrics
THROUGHPUT_QUERY = "(sum(rate(ceph_pool_wr_bytes[1m]) + rate(ceph_pool_rd_bytes[1m])))"
LATENCY_QUERY = "cluster:ceph_disk_latency:join_ceph_node_disk_irate1m"
IOPS_QUERY = "sum(rate(ceph_pool_wr[1m])) + sum(rate(ceph_pool_rd[1m]))"
USED_SPACE_QUERY = "ceph_cluster_total_used_bytes"

# files
REMOTE_FILE_URL = "http://download.ceph.com/tarballs/ceph_15.1.0.orig.tar.gz"
FILE_PATH = "/tmp/ceph.tar.gz"

# terraform tfstate modules
BOOTSTRAP_MODULE = "module.ipam_bootstrap"
BOOTSTRAP_MODULE_413 = "module.bootstrap"
LOAD_BALANCER_MODULE = "module.ipam_lb"
COMPUTE_MODULE = "module.ipam_compute"
CONTROL_PLANE = "module.ipam_control_plane"
COMPUTE_MODULE_VM = "module.compute_vm"

# proxy location
HAPROXY_LOCATION = "/etc/haproxy/haproxy.cfg"
HAPROXY_SERVICE = "/etc/systemd/system/haproxy.service"

# chrony conf
CHRONY_CONF = "/etc/chrony.conf"

# NTP server
RH_NTP_CLOCK = "clock1.rdu2.redhat.com"

# Disruptions pod names
OSD = "osd"
ROOK_OPERATOR = "operator"
MON_DAEMON = "mon"

# cluster expansion
MAX_OSDS = 18

# Minimum cluster requirements in term of node specs
MIN_NODE_CPU = 16
MIN_NODE_MEMORY = 64 * 10**9

# aws tags
AWS_CLOUDFORMATION_TAG = "aws:cloudformation:stack-name"

# aws prefixes
ACCOUNT_ROLE_PREFIX_ROSA_HCP = "accroleshcp"
OPERATOR_ROLE_PREFIX_ROSA_HCP = "oproleshcp"

# aws hcp constants
HCP_DEPLOYER_POLICY = os.path.join(
    TEMPLATE_DIR, "ocs-deployment", "provider-mode", "aws-hcp", "iam_role_policy.json"
)
HCP_DEPLOYER_IAM_ROLE = "aws-agent-deployer-role"
HCP_DEPLOYER_IAM_POLICY = "aws-hcp-deployer-policy"
HCP_OIDC_S3_SECRET = "hypershift-operator-oidc-provider-s3-credentials"


# aws volume constants
AWS_VOL_PVC_NAME_TAG = "kubernetes.io/created-for/pvc/name"
AWS_VOL_PV_NAME_TAG = "kubernetes.io/created-for/pv/name"
AWS_VOL_PVC_NAMESPACE = "kubernetes.io/created-for/pvc/namespace"
AWS_VOL_OSD_SIZE = 4096
AWS_VOL_OSD_IOPS = 12000
AWS_VOL_MON_SIZE = 50
AWS_VOL_MON_IOPS = 3000

# Bare Metal constants
DNSMASQ_PXE_CONF_FILE_TEMPLATE = os.path.join("ocp-deployment", "dnsmasq.pxe.conf.j2")
DNSMASQ_COMMON_CONF_FILE_TEMPLATE = os.path.join(
    "ocp-deployment", "dnsmasq.common.conf.j2"
)
PXELINUX_CFG_IPXE_TEMPLATE = os.path.join("ocp-deployment", "pxelinux.cfg.ipxe.j2")
PXELINUX_CFG_DISK0_TEMPLATE = os.path.join("ocp-deployment", "pxelinux.cfg.disk0.j2")
RHCOS_IMAGES_FILE = os.path.join(TEMPLATE_DIR, "ocp-deployment", "rhcos_images.yaml")
PXE_FILE = os.path.join(TEMPLATE_DIR, "baremetal-pxefile")
coreos_url_prefix = "https://mirror.openshift.com/pub/openshift-v4/dependencies/rhcos"
BM_DEFAULT_CLUSTER_NAME = "ocp-baremetal-auto"
BM_STATUS_ABSENT = "ABSENT"
BM_STATUS_PRESENT = "PRESENT"
BM_STATUS_RESPONSE_UPDATED = "UPDATED"
BM_METAL_IMAGE = "rhcos-metal.x86_64.raw.gz"
BM_DEBUG_NODE_NS = "baremetal-debug-ns"

# RHV related constants
RHV_CONFIG_FILEPATH = os.path.expanduser("~/.ovirt/ovirt-config.yaml")
RHV_DISK_FORMAT_COW = "COW"
RHV_DISK_FORMAT_RAW = "RAW"
RHV_DISK_INTERFACE_VIRTIO_SCSI = "VIRTIO_SCSI"

# MCG constants
PLACEMENT_BUCKETCLASS = "placement-bucketclass"
AWS_S3_ENDPOINT = "https://s3.amazonaws.com"
NAMESPACE_FILESYSTEM = "nsfs"
ARCHIVE_PLATFORM = "archive"


# Cosbench constants
COSBENCH = "cosbench"
COSBENCH_PROJECT = "cosbench-project"
COSBENCH_IMAGE = "quay.io/ocsci/cosbench:latest"
COSBENCH_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "cosbench")
COSBENCH_POD = os.path.join(COSBENCH_DIR, "cosbench_pod.yaml")
COSBENCH_CONFIGMAP = os.path.join(COSBENCH_DIR, "cosbench_configmap.yaml")

# Quay operator constants
QUAY_OPERATOR = "quay-operator"
OPENSHIFT_OPERATORS = "openshift-operators"
QUAY_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "quay")
QUAY_SUB = os.path.join(QUAY_DIR, "quay_subscription.yaml")
QUAY_SUPER_USER = os.path.join(QUAY_DIR, "quay_super_user_config.yaml")
QUAY_REGISTRY = os.path.join(QUAY_DIR, "quay_registry.yaml")

# Quay operator registry API
QUAY_SUPERUSER = "quayadmin"
QUAY_PW = "quaypass123"
QUAY_USER_INIT = "api/v1/user/initialize"
QUAY_USER_GET = "api/v1/superuser/users/"
QUAY_ORG_POST = "api/v1/organization/"
QUAY_REPO_POST = "api/v1/repository"

# logreader workload deployment yaml files
LOGWRITER_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "logwriter")
LOGWRITER_CEPHFS_REPRODUCER = os.path.join(LOGWRITER_DIR, "cephfs.reproducer.yaml")
LOGWRITER_CEPHFS_READER = os.path.join(LOGWRITER_DIR, "cephfs.logreader.yaml")
LOGWRITER_CEPHFS_WRITER = os.path.join(LOGWRITER_DIR, "cephfs.logwriter.yaml")
LOGWRITER_STS_PATH = os.path.join(LOGWRITER_DIR, "logwriter.rbd.yaml")

# Network Fence CRDs
NETWORK_FENCE_CLASS_CRD = os.path.join(
    TEMPLATE_CSI_ADDONS_DIR, "network-fence-class.yaml"
)
NETWORK_FENCE_CRD = os.path.join(TEMPLATE_CSI_ADDONS_DIR, "network-fence-rbd.yaml")

# MCG namespace constants
MCG_NS_AWS_ENDPOINT = "https://s3.{}.amazonaws.com"
MCG_NS_AZURE_ENDPOINT = "https://blob.core.windows.net"
MCG_NS_RESOURCE = "ns_resource"
MCG_NSS = "ns-store"
MCG_NS_BUCKET = "ns-bucket"
MCG_CONNECTION = "connection"
NAMESPACE_POLICY_TYPE_SINGLE = "Single"
NAMESPACE_POLICY_TYPE_MULTI = "Multi"
NAMESPACE_POLICY_TYPE_CACHE = "Cache"

# MCG version-dependent constants
OBJECTBUCKETNAME_46ANDBELOW = "ObjectBucketName"
OBJECTBUCKETNAME_47ANDABOVE = "objectBucketName"

# Cloud provider default endpoints
# Upon use, utilize .format() to replace the curly braces where necessary
AZURE_BLOB_ENDPOINT_TEMPLATE = "https://{}.blob.core.windows.net"
IBM_COS_GEO_ENDPOINT_TEMPLATE = "https://s3.{}.cloud-object-storage.appdomain.cloud"

# NooBaa backingstore types
BACKINGSTORE_TYPE_AWS = "aws-s3"
BACKINGSTORE_TYPE_AZURE = "azure-blob"
BACKINGSTORE_TYPE_S3_COMP = "s3-compatible"
BACKINGSTORE_TYPE_GOOGLE = "google-cloud-storage"
BACKINGSTORE_TYPE_PV_POOL = "pv-pool"
BACKINGSTORE_TYPE_IBMCOS = "ibm-cos"


# Squads assignment
# Tests are assigned to Squads based on patterns matching test path.
# For example: In case following test fails:
# tests/e2e/registry/test_pod_from_registry.py::TestRegistryImage::test_run_pod_local_image
# the pattern "/registry/" match the test path and so the test belongs to
# Magenta squad.
SQUADS = {
    "Aqua": ["/lvmo/"],
    "Brown": ["/z_cluster/", "/nfs_feature/"],
    "Green": ["/encryption/", "/pv_services/", "/storageclass/"],
    "Blue": ["/monitoring/"],
    "Red": ["/mcg/", "/rgw/"],
    "Purple": ["/ecosystem/"],
    "Magenta": ["/workloads/", "/flowtest/", "/lifecycle/", "/kcs/", "/system_test/"],
    "Grey": ["/performance/"],
    "Orange": ["/scale/"],
    "Black": ["/ui/"],
    "Yellow": ["/managed-service/"],
    "Turquoise": ["/disaster-recovery/"],
    "White": ["/resilience/", "/krkn_chaos/"],
}
SQUAD_CHECK_IGNORED_MARKERS = ["ignore_owner", "libtest"]

PRODUCTION_JOBS_PREFIX = ["jnk"]

# Cloud Manager available platforms
CLOUD_MNGR_PLATFORMS = [
    "AWS",
    "GCP",
    "AZURE",
    "AZURE_WITH_LOGS",
    "IBMCOS",
    "AWS_STS",
    "AZURE_STS",
    "GCP_STS",
    "SELF_REF_MCG",
]

# Vault related configurations
VAULT_VERSION_INFO_URL = "https://github.com/hashicorp/vault/releases/latest"
VAULT_DOWNLOAD_BASE_URL = "https://releases.hashicorp.com/vault"

# Vault related constants
VAULT_DEFAULT_NAMESPACE = ""
VAULT_DEFAULT_PATH_PREFIX = "ocs"
VAULT_DEFAULT_POLICY_PREFIX = "rook"
VAULT_DEFAULT_NAMESPACE_PREFIX = "ocs-namespace"
VAULT_DEFAULT_TLS_SERVER = ""
VAULT_KMS_CONNECTION_DETAILS_RESOURCE = "ocs-kms-connection-details"
VAULT_KMS_TOKEN_RESOURCE = "ocs-kms-token"
VAULT_CLIENT_CERT_PATH = os.path.join(DATA_DIR, "vault-client.crt")
VAULT_CA_CERT_PEM = os.path.join(DATA_DIR, "vault-ca-cert.pem")
VAULT_CLIENT_CERT_PEM = os.path.join(DATA_DIR, "vault-client-cert.pem")
VAULT_PRIVKEY_PEM = os.path.join(DATA_DIR, "vault-privkey.pem")
VAULT_KMS_PROVIDER = "vault"
HPCS_KMS_PROVIDER = "hpcs"
KMIP_KMS_PROVIDER = "kmip"
VAULT_NOOBAA_ROOT_SECRET_PATH = "NOOBAA_ROOT_SECRET_PATH"
VAULT_KMS_CSI_CONNECTION_DETAILS = "csi-kms-connection-details"
VAULT_KMS_CSI_TOKEN = "ceph-csi-kms-token"
VAULT_CWD_KMS_SA_NAME = "odf-vault-auth"
VAULT_TOKEN_AUTH = "token"
VAULT_KUBERNETES_AUTH = "kubernetes"
VAULT_KUBERNETES_AUTH_ROLE = "odf-rook-ceph-op"
VAULT_HCP_NAMESPACE = "admin"
# min and max Noobaa endpoints
MIN_NB_ENDPOINT_COUNT_POST_DEPLOYMENT = 1
MCG_TESTS_MIN_NB_ENDPOINT_COUNT = 2
MAX_NB_ENDPOINT_COUNT = 2

VOLUMESNAPSHOT = "volumesnapshot"
LOGICALVOLUME = "logicalvolume"

PERF_IMAGE = "quay.io/ocsci/perf:latest"
NGINX_FIO_IMAGE = "quay.io/ocsci/nginx:fio"
FEDORA_FIO_IMAGE = "quay.io/ocsci/fedora:fio"

ROOK_CEPH_CONFIG_VALUES = """
[global]
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
[osd]
osd_memory_target_cgroup_limit_ratio = 0.5
"""

ROOK_CEPH_CONFIG_VALUES_48 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
[osd]
osd_memory_target_cgroup_limit_ratio = 0.5
"""

ROOK_CEPH_CONFIG_VALUES_49 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
[osd]
osd_memory_target_cgroup_limit_ratio = 0.5
"""

ROOK_CEPH_CONFIG_VALUES_410 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
rbd_mirror_die_after_seconds = 3600
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
"""

ROOK_CEPH_CONFIG_VALUES_411 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
rbd_mirror_die_after_seconds = 3600
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
"""

ROOK_CEPH_CONFIG_VALUES_412 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
"""

ROOK_CEPH_CONFIG_VALUES_414 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
bluestore_prefer_deferred_size_hdd = 0
"""

ROOK_CEPH_CONFIG_VALUES_415 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
mon_warn_on_pool_no_redundancy = false
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
bluestore_prefer_deferred_size_hdd = 0
"""

ROOK_CEPH_CONFIG_VALUES_416 = """
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
mon_warn_on_pool_no_redundancy = false
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
bluestore_prefer_deferred_size_hdd = 0
"""

ROOK_CEPH_CONFIG_VALUES_418 = r"""
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_max_pg_per_osd = 600
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
mon_warn_on_pool_no_redundancy = false
bluestore_prefer_deferred_size_hdd = 0
bluestore_slow_ops_warn_lifetime = 0
[osd]
osd_memory_target_cgroup_limit_ratio = 0.8
[client.rbd-mirror.a]
debug_ms = 1
debug_rbd = 15
debug_rbd_mirror = 30
log_file = /var/log/ceph/\$cluster-\$name.log
[client.rbd-mirror-peer]
debug_ms = 1
debug_rbd = 15
debug_rbd_mirror = 30
log_file = /var/log/ceph/\$cluster-\$name.log
"""

ROOK_CEPH_CONFIG_VALUES_419 = r"""
[global]
bdev_flock_retry = 20
mon_osd_full_ratio = .85
mon_osd_backfillfull_ratio = .8
mon_osd_nearfull_ratio = .75
mon_pg_warn_max_object_skew = 0
mon_data_avail_warn = 15
mon_warn_on_pool_no_redundancy = false

bluestore_prefer_deferred_size_hdd = 0
bluestore_slow_ops_warn_lifetime = 0

[osd]
osd_memory_target_cgroup_limit_ratio = 0.8

[client.rbd-mirror.a]
debug_ms = 1
debug_rbd = 15
debug_rbd_mirror = 30
log_file = /var/log/ceph/\$cluster-\$name.log

[client.rbd-mirror-peer]
debug_ms = 1
debug_rbd = 15
debug_rbd_mirror = 30
log_file = /var/log/ceph/\$cluster-\$name.log

"""

ROOK_CEPH_CONFIG_VALUES_420 = {
    "global": {
        "bdev_flock_retry": "20",
        "bluestore_prefer_deferred_size_hdd": "0",
        "bluestore_slow_ops_warn_lifetime": "0",
        "mon_data_avail_warn": "15",
        "mon_max_pg_per_osd": "1000",
        "mon_pg_warn_max_object_skew": "0",
        "mon_target_pg_per_osd": "200",
        "rbd_default_pool": "ocs-storagecluster-cephblockpool",
    },
    "osd": {"osd_memory_target_cgroup_limit_ratio": "0.8"},
}


CEPH_DEBUG_CONFIG_VALUES = """
[mon]
debug_mon = 30
debug_ms = 1
debug_paxos = 20
debug_crush = 20
"""


# Values from configmap noobaa-postgres-config
NOOBAA_POSTGRES_TUNING_VALUES = """
max_connections = 300
shared_buffers = 1GB
effective_cache_size = 3GB
maintenance_work_mem = 256MB
checkpoint_completion_target = 0.9
wal_buffers = 16MB
default_statistics_target = 100
random_page_cost = 1.1
effective_io_concurrency = 300
work_mem = 1747kB
min_wal_size = 2GB
max_wal_size = 8GB
shared_preload_libraries = 'pg_stat_statements'
"""

# Values from configmap noobaa-postgres-config wrt OCP version 4.9 and above
NOOBAA_POSTGRES_TUNING_VALUES_4_9 = """
max_connections = 600
shared_buffers = 1GB
effective_cache_size = 3GB
maintenance_work_mem = 256MB
checkpoint_completion_target = 0.9
wal_buffers = 16MB
default_statistics_target = 100
random_page_cost = 1.1
effective_io_concurrency = 300
work_mem = 1747kB
min_wal_size = 2GB
max_wal_size = 8GB
shared_preload_libraries = 'pg_stat_statements'
"""

WORKLOAD_STORAGE_TYPE_BLOCK = "block"
WORKLOAD_STORAGE_TYPE_FS = "fs"
# Components of OCS
OCS_COMPONENTS = ["rgw", "cephfs", "noobaa", "blockpools"]
OCS_COMPONENTS_MAP = {
    "rgw": "cephObjectStores",
    "cephfs": "cephFilesystems",
    "noobaa": "multiCloudGateway",
    "blockpools": "cephBlockPools",
    "cephnonresilentpools": "cephNonResilientPools",
    "cephobjectstoreusers": "cephObjectStoreUsers",
}

DEFAULT_PAXOS_SERVICE_TRIM_MIN = 250
DEFAULT_PAXOS_SERVICE_TRIM_MAX = 500
DEFAULT_OSD_OP_COMPLAINT_TIME = 30.000000

# Separators
SHA_SEPARATOR = "@sha256:"

# ibmcloud related constants
IBMCLOUD_VOLUME_NAME = "ibmvolume"

# manifest.json and background.js files used for Chrome extention configuring
# authenticated proxy, see also:
# https://botproxy.net/docs/how-to/setting-chromedriver-proxy-auth-with-selenium-using-python/
CHROME_PROXY_EXTENSION_MANIFEST_TEMPLATE = os.path.join(
    "ui", "chrome-proxy-extension-manifest.json.j2"
)
CHROME_PROXY_EXTENSION_BACKGROUND_TEMPLATE = os.path.join(
    "ui", "chrome-proxy-extension-background.js.j2"
)
WEB_DRIVER_CHROME_OBJ_TYPE = "<class 'selenium.webdriver.chrome.webdriver.WebDriver'>"

# storage system status
STORAGE_SYSTEM_STATUS = {
    "Available": "True",
    "Progressing": "False",
    "StorageSystemInvalid": "False",
    "VendorCsvReady": "True",
    "VendorSystemPresent": "True",
}

PATCH_DEFAULT_SOURCES_CMD = (
    "oc patch operatorhub.config.openshift.io/cluster -p="
    '\'{{"spec":{{"disableAllDefaultSources":{disable}}}}}\' --type=merge'
)
PATCH_SPECIFIC_SOURCES_CMD = (
    "oc patch operatorhub.config.openshift.io/cluster -p="
    '\'{{"spec":{{"sources":[{{"disabled":{disable},"name":"{source_name}"'
    "}}]}}}}' --type=merge"
)

# Submariner constants
SUBMARINER_OPERATOR_NAMESPACE = "submariner-operator"
SUBMARINER_GATEWAY_ACTIVE_LABEL = "gateway.submariner.io/status=active"
SUBMARINER_GATEWAY_NODE_LABEL = "submariner.io/gateway=true"
GLOBALNET_STATUS = "True"
SUBMARINER_DOWNSTREAM_UNRELEASED = os.path.join(
    TEMPLATE_MULTICLUSTER_DIR, "submariner_downstream_unreleased_catsrc.yaml"
)
ACM_CATSRC = SUBMARINER_DOWNSTREAM_UNRELEASED
ACM_CATSRC_NAME = "acm-catalogsource"
# We need to append version string at the end of this url
SUBMARINER_DOWNSTREAM_UNRELEASED_BUILD_URL = (
    "https://datagrepper.engineering.redhat.com/raw?topic=/topic/"
    "VirtualTopic.eng.ci.redhat-container-image.pipeline.complete"
    "&rows_per_page=25&delta=12960000&contains=submariner-operator-bundle-container-v"
)
ACM_BREW_BUILD_URL = (
    "https://datagrepper.engineering.redhat.com/raw?topic=/topic/"
    "VirtualTopic.eng.ci.redhat-container-image.pipeline.complete"
    "&rows_per_page=25&delta=1296000&contains=acm"
)
SUBCTL_DOWNSTREAM_URL = "registry.redhat.io/rhacm2/"
SUBCTL_BREW_DOWNSTREAM_URL = "registry-proxy.engineering.redhat.com/rh-osbs/rhacm2-"

# OADP
OADP_BREW_BUILD_URL = (
    "https://datagrepper.engineering.redhat.com/raw?topic=/"
    "topic/VirtualTopic.eng.ci.redhat-container-image.pipeline.complete"
    "&rows_per_page=25&delta=15552000&contains=oadp-operator-bundle-container"
)
OADP_CATALOG_NAME = "oadp-catalog"

# BREW
BREW_REPO = "brew.registry.redhat.io/rh-osbs/iib"
BREW_CATALOG_NAME = "brew-catalog"
BREW_CATALOG_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "brew-catalog.yaml")
BREW_ICSP = os.path.join(TEMPLATE_DEPLOYMENT_DIR, "brew_registry_idms.yaml")

# Multicluster related
MCE_NAMESPACE = "multicluster-engine"
MCE_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_MCE, "mce_namespace.yaml")
MCE_CATSRC_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_MCE, "mce_catsrc.yaml")
MCE_CATSRC_NAME = "mce-catalogsource"
MCE_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_MCE, "mce_subscription.yaml"
)
MIRROR_REGISTRY_CONFIG_CM_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_MCE, "mirror_registry_config_cm.yaml"
)
MCE_SUBSCRIPTION_NAME = "multicluster-engine"
MCE_OPERATOR = "multicluster-engine"
MCE_OPERATOR_OPERATOR_NAME_WITH_NS = f"{MCE_OPERATOR}.{MCE_NAMESPACE}"
MCE_RESOURCE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_MCE, "mce_resource.yaml")
MCE_OPERATOR_GROUP_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_MCE, "mce_operatorgroup.yaml"
)
MULTICLUSTER_ENGINE_CRD = "multiclusterengines.multicluster.openshift.io"
HYPERSHIFT_NAMESPACE = "hypershift"
SUPPORTED_VERSIONS_CONFIGMAP = "supported-versions"
IMAGE_OVERRIDE_JSON = os.path.join(TEMPLATE_DEPLOYMENT_DIR_MCE, "image-override.json")

# OpenSSL Certificate parameters
OPENSSL_KEY_SIZE = 2048
OPENSSL_CERT_COUNTRY_NAME = ".."
OPENSSL_CERT_STATE_OR_PROVINCE_NAME = "."
OPENSSL_CERT_LOCALITY_NAME = "."
OPENSSL_CERT_ORGANIZATION_NAME = "OCS"
OPENSSL_CERT_ORGANIZATIONAL_UNIT_NAME = "OCS-QE"
OPENSSL_CERT_EMAIL_ADDRESS = "ocs-qe@redhat.com"
SSL_CERT_PROVIDER_OCS_QE_CA = "ocs-qe-ca"
SSL_CERT_PROVIDER_LETS_ENCRYPT = "letsencrypt"

# ACM Hub Parameters
ACM_HUB_OPERATORGROUP_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "operatorgroup.yaml"
)
ACM_HUB_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "subscription.yaml"
)
ACM_HUB_MULTICLUSTERHUB_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "multiclusterhub.yaml"
)
ACM_HUB_KLUSTERLET_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "klusterlet-addon-config.yaml"
)
ACM_HUB_NAMESPACE = "open-cluster-management"
ACM_HUB_OPERATOR_NAME = "advanced-cluster-management"
ACM_MULTICLUSTER_HUB = "MultiClusterHub"
ACM_MULTICLUSTER_RESOURCE = "multiclusterhub"
ACM_HUB_UNRELEASED_DEPLOY_REPO = "https://github.com/stolostron/deploy.git"
ACM_HUB_UNRELEASED_ICSP_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "imagecontentsourcepolicy.yaml"
)
SUBMARINER_DOWNSTREAM_BREW_ICSP = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "submariner_downstream_brew_icsp.yaml"
)
SUBMARINER_DOWNSTREAM_BREW_IDMS = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "submariner_downstream_brew_idms.yaml"
)
ACM_BREW_ICSP_YAML = os.path.join(TEMPLATE_DIR, "acm-deployment", "acm_brew_icsp.yaml")
ACM_CATALOGSOURCE_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "acm_catalogsource.yaml"
)
MCE_CATALOGSOURCE_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "mce_catalogsource.yaml"
)
ACM_BREW_IDMS_YAML = os.path.join(TEMPLATE_DIR, "acm-deployment", "acm_brew_idms.yaml")
ACM_HUB_UNRELEASED_PULL_SECRET_TEMPLATE = "pull-secret.yaml.j2"
ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE = "odf-multicluster-orchestrator"
ACM_ODR_HUB_OPERATOR_RESOURCE = "odr-hub-operator"
ACM_MANAGEDCLUSTER = "managedclusters.cluster.open-cluster-management.io"
ACM_LOCAL_CLUSTER = "local-cluster"
ACM_CLUSTERSET_LABEL = "cluster.open-cluster-management.io/clusterset"
ACM_ADDONS_NAMESPACE = "open-cluster-management-agent-addon"
ACM_ADDONS_NAMESPACE_DISCOVERY = "open-cluster-management-agent-addon-discovery"
ACM_HUB_OPERATOR_NAME_WITH_NS = f"{ACM_HUB_OPERATOR_NAME}.{ACM_HUB_NAMESPACE}"
ACM_MANAGEDCLUSTER_ADDONS = "managedclusteraddons.addon.open-cluster-management.io"
ACM_ADDON_DEPLOYMENT_CONFIG_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "addon_deployment_config.yaml"
)
POLICY_MCE_HCP_AUTOIMPORT_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "policy_mce_hcp_autoimport.yaml"
)
POLICY_MCE_HCP_AUTOIMPORT_PLACEMENT_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "policy_mce_hcp_autoimport_placement.yaml"
)
POLICY_MCE_HCP_AUTOIMPORT_PLACEMENT_BINDING_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "policy_mce_hcp_autoimport_placement_binding.yaml"
)
ACM_OPERATOR_SUBSCRIPTION = "acm-operator-subscription"

SUBMARINER_ADDON_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "submariner_addon.yaml"
)
SUBMARINER_CONFIG_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "submariner_config.yaml"
)
SUBMARINER_BROKER_YAML = os.path.join(
    TEMPLATE_DIR, "acm-deployment", "submariner_broker.yaml"
)
CLUSTERSET_YAML = os.path.join(TEMPLATE_DIR, "acm-deployment", "clusterset.yaml")
GITOPS_NAMESPACE = "openshift-gitops"
GITOPS_OPERATOR_NAME = "openshift-gitops-operator"
GITOPS_CLUSTER_NAME = "gitops-cluster"
GITOPS_CLUSTER = "GitOpsCluster"
GITOPS_CLUSTER_NAMESPACE = "openshift-gitops"
GITOPS_CLUSTER_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "gitops_cluster.yaml"
)
GITOPS_PLACEMENT_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "gitops_placement.yaml"
)
GITOPS_MANAGEDCLUSTER_SETBINDING_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "managedcluster_setbinding.yaml"
)
GITOPS_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "subscription.yaml"
)
GITOPS_OPERATORGROUP_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "gitops_og.yaml"
)
GITOPS_PRIVATE_REPO_SECRET = "private-repo-git"
GITOPS_PRIVATE_REPO_SECRET_YAML = os.path.join(
    TEMPLATE_DIR, "gitops-deployment", "gitops_private_repo_secret.yaml"
)
PRIVATE_REPO_SUB_SECRET = "private-repo-git-sub"
PRIVATE_REPO_SUB_SECRET_YAML = os.path.join(TEMPLATE_DIR, "DR", "secret.yaml")
OADP_NAMESPACE = "openshift-adp"
OADP_OPERATOR_NAME = "redhat-oadp-operator"
OADP_SUBSCRIPTION_YAML = os.path.join(
    TEMPLATE_DIR, "oadp-deployment", "subscription.yaml"
)
OADP_NS_YAML = os.path.join(TEMPLATE_DIR, "oadp-deployment", "namespace_opg_oadp.yaml")
ACM_HUB_BACKUP_NAMESPACE = "open-cluster-management-backup"
ACM_OBSERVABILITY_NAMESPACE = "open-cluster-management-observability"
ACM_HUB_RESTORE = "Restore"
ACM_BACKUP_SCHEDULE = "BackupSchedule"
KLUSTERLET_CONFIG = "KlusterletConfig"
KLUSTERLET_CONFIG_MCE_IMPORT_NAME = "mce-import-klusterlet-config"

# Vault encryption KMS types for PV encryption
VAULT_TOKEN = "vaulttokens"
VAULT_TENANT_SA = "vaulttenantsa"
RBD_CSI_VAULT_TOKEN_REVIEWER_NAME = "rbd-csi-vault-token-review"
# ACM UI related constants
PLATFORM_XPATH_MAP = {
    "vsphere": "cc_provider_vmware_vsphere",
    "AWS": None,
    "baremetal": None,
    "azure": None,
}
ACM_PLATOFRM_VSPHERE_CRED_PREFIX = "vsphereacmocp-"
# example release image url : quay.io/openshift-release-dev/ocp-release:4.9.23-x86_64
ACM_OCP_RELEASE_IMG_URL_PREFIX = "registry.ci.openshift.org/ocp/release"
ACM_VSPHERE_NETWORK = "VM Network"
ACM_CLUSTER_DEPLOY_TIMEOUT = 2700  # 45 minutes
ACM_CLUSTER_DESTROY_TIMEOUT = 2700  # 45 minutes
ACM_CLUSTER_DEPLOYMENT_LABEL_KEY = "hive.openshift.io/cluster-deployment-name"
ACM_CLUSTER_DEPLOYMENT_SECRET_TYPE_LABEL_KEY = "hive.openshift.io/secret-type"
ACM_4_7_MULTICLUSTER_URL = "/multicloud/infrastructure/clusters/managed"
ACM_CSV_LABEL = (
    "operators.coreos.com/advanced-cluster-management.open-cluster-management= "
)
# Concatenated CA file for vcenter
VSPHERE_CA_FILE_PATH = os.path.join(DATA_DIR, "vsphere_ca.crt")
SSH_PRIV_KEY = os.path.expanduser(os.path.join("~", ".ssh", "openshift-dev.pem"))
SSH_PUB_KEY = os.path.expanduser(os.path.join("~", ".ssh", "openshift-dev.pub"))
SPACE = " "

# DR actions
ACTION_FAILOVER = "Failover"
ACTION_RELOCATE = "Relocate"

# Longevity constants
STAGE_0_NAMESPACE = "ever-running-project"

FSYNC = os.path.join(TEMPLATE_WORKLOAD_DIR, "helper_scripts/fsync.py")

# Sno and lvmo constants
SNO_NODE_NAME = "sno-edge-0"
LVMO_POD_LABEL = {
    "410": {
        "controller_manager_label": "control-plane=controller-manager",
        "topolvm-controller_label": "app.kubernetes.io/name=topolvm-controller",
        "topolvm-node_label": "app=topolvm-node",
        "vg-manager_label": "app=vg-manager",
    },
    "default": {
        "controller_manager_label": "app.kubernetes.io/name=lvms-operator",
        "topolvm-controller_label": "app.kubernetes.io/component=topolvm-controller",
        "topolvm-node_label": "app.kubernetes.io/component=topolvm-node",
        "vg-manager_label": "app.kubernetes.io/name=vg-manager",
    },
    "411-old": {
        "controller_manager_label": "app.kubernetes.io/name=lvm-operator",
        "topolvm-controller_label": "app.lvm.openshift.io=topolvm-controller",
        "topolvm-node_label": "app.lvm.openshift.io=topolvm-node",
        "vg-manager_label": "app.lvm.openshift.io=vg-manager",
    },
}
LVM_PROVISIONER_4_11 = "topolvm.cybozu.com"
LVM_PROVISIONER = "topolvm.io"
TOPOLVM_METRICS = [
    "topolvm_thinpool_data_percent",
    "topolvm_thinpool_metadata_percent",
    "topolvm_thinpool_size_bytes",
    "topolvm_volumegroup_available_bytes",
    "topolvm_volumegroup_size_bytes",
]
TOPOLVM_ALERTS = {
    "vg_data_75_precent": "VolumeGroupUsageAtThresholdNearFull",
    "vg_data_85_precent": "VolumeGroupUsageAtThresholdCritical",
    "tp_data_75_precent": "ThinPoolDataUsageAtThresholdNearFull",
    "tp_data_85_precent": "ThinPoolDataUsageAtThresholdCritical",
    "metadata_75_precent": "ThinPoolMetaDataUsageAtThresholdNearFull",
    "metadata_85_precent": "ThinPoolMetaDataUsageAtThresholdCritical",
}


WARP_CLIENT_PORT = 7761

UI_INPUT_RULES_GENERAL = {
    "rule1": "Starts and ends with a lowercase letter or number",
    "rule2": "Only lowercase letters, numbers, non-consecutive periods, or hyphens",
    "rule3": "Cannot be used before",
    "rule4": "No more than 253 characters",
}

UI_INPUT_RULES_BACKING_STORE = {
    "rule1": "No more than 43 characters",
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": "A unique name for the BackingStore within the project",
}

UI_INPUT_RULES_BUCKET_CLASS = {
    "rule1": "3-63 characters",
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": "Avoid using the form of an IP address",
    "rule5": "Cannot be used before",
}

UI_INPUT_RULES_OBJECT_BUCKET_CLAIM = {
    "rule1": UI_INPUT_RULES_GENERAL["rule4"],
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": "Cannot be used before within the same namespace",
}

UI_INPUT_RULES_NAMESPACE_STORE = {
    "rule1": "No more than 43 characters",
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": "A unique name for the NamespaceStore within the project",
}

UI_INPUT_RULES_BLOCKING_POOL = {
    "rule1": UI_INPUT_RULES_GENERAL["rule4"],
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": UI_INPUT_RULES_GENERAL["rule3"],
}

EC_SUPPORTED_PROFILES = [
    {"scheme": "2+2", "k": 2, "m": 2},
    {"scheme": "4+2", "k": 4, "m": 2},
    {"scheme": "5+2", "k": 5, "m": 2},
    {"scheme": "6+2", "k": 6, "m": 2},
    {"scheme": "8+3", "k": 8, "m": 3},
    {"scheme": "8+4", "k": 8, "m": 4},
    {"scheme": "8+6", "k": 8, "m": 6},
]

UI_INPUT_RULES_STORAGE_SYSTEM = {
    "rule1": UI_INPUT_RULES_GENERAL["rule4"],
    "rule2": UI_INPUT_RULES_GENERAL["rule1"],
    "rule3": UI_INPUT_RULES_GENERAL["rule2"],
    "rule4": UI_INPUT_RULES_GENERAL["rule3"],
}

# DR
DRPC_PATH = os.path.join(TEMPLATE_DIR, "DR", "drpc.yaml")
DRPC_RECIPE_PATH = os.path.join(TEMPLATE_DIR, "DR", "drpc_with_recipe.yaml")
RECIPE_PATH = os.path.join(TEMPLATE_DIR, "DR", "recipe_with_checkhooks.yaml")
PLACEMENT_PATH = os.path.join(TEMPLATE_DIR, "DR", "placement.yaml")
PLACEMENT_SUBSCRIPTION_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "placement_subscription.yaml"
)
MANAGEDCLUSTER_SETBINDING_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "managedcluster_setbinding.yaml"
)
CHANNEL_PATH = os.path.join(TEMPLATE_DIR, "DR", "channel.yaml")
SUBSCRIPTION_APP_PATH = os.path.join(TEMPLATE_DIR, "DR", "app.yaml")
SUBSCRIPTION_WORKLOAD_TEMPLATE_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "subscription.yaml"
)
SUBSCRIPTION_NAMESPACE_TEMPLATE_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "namespace.yaml"
)
APPSET_WORKLOAD_TEMPLATE = os.path.join(
    TEMPLATE_DIR, "DR", "appset_workload_template.yaml"
)
CLUSTERROLEBINDING_APPSET_PULLMODEL_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "clusterrolebinding_appset_pullmodel.yaml"
)
THANOS_PATH = os.path.join(TEMPLATE_DIR, "DR", "thanos.yaml")
MULTICLUSTEROBSERVABILITY_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "multiclusterobservability.yaml"
)
OBSERVABILITYMETRICSCONFIGMAP_PATH = os.path.join(
    TEMPLATE_DIR, "DR", "observability-metrics-configmap.yaml"
)
APPLICATION_SET = "ApplicationSet"
PLACEMENT = "Placement"
GITOPS_CLUSTER_NAMESPACE = "openshift-gitops"
APPLICATION_ARGOCD = "applications.argoproj.io"
PLACEMENT_KIND = "placements.cluster.open-cluster-management.io"

DISCOVERED_APPS = "DiscoveredApps"
DR_OPS_NAMESPACE = "openshift-dr-ops"
DPA_DISCOVERED_APPS_PATH = os.path.join(TEMPLATE_DIR, "DR", "dpa_discovered_apps.yaml")

DISABLE_DR_EACH_APP = os.path.join(TEMPLATE_DIR, "DR", "disable_dr_each_app.sh")
REMOVE_DR_EACH_MANAGED_CLUSTER = os.path.join(TEMPLATE_DIR, "DR", "dr_conf_removal.sh")
CLUSTERSELECTORPATH = "/spec/predicates/0/requiredClusterSelector/labelSelector/matchExpressions/0/values/0"
EXPERIMENTAL_ANNOTATION_PATH = (
    "/metadata/annotations/"
    "cluster.open-cluster-management.io~1experimental-scheduling-disable"
)

# CNV
VIRTUAL_MACHINE_INSTANCES = "vmi"

# Stretch cluster
STRETCH_CLUSTER_NAMESPACE = "sc-project"

ARBITER_ZONE = "a"
DATA_ZONE_1 = "b"
DATA_ZONE_2 = "c"

DATA_ZONE_LABELS = ["data-1", "data-2"]
ARBITER_ZONE_LABEL = ["arbiter"]
ZONES_LABELS = DATA_ZONE_LABELS + ARBITER_ZONE_LABEL

RGW_SVC_TOPOLOGY_ANNOTATIONS = "service.kubernetes.io/topology-mode: Auto"

NETSPLIT_DATA_1_DATA_2 = f"{DATA_ZONE_1}{DATA_ZONE_2}"
NETSPLIT_ARBITER_DATA_1 = f"{ARBITER_ZONE}{DATA_ZONE_1}"
NETSPLIT_ARBITER_DATA_1_AND_ARBITER_DATA_2 = (
    f"{ARBITER_ZONE}{DATA_ZONE_1}-{ARBITER_ZONE}{DATA_ZONE_2}"
)
NETSPLIT_ARBITER_DATA_1_AND_DATA_1_DATA_2 = (
    f"{ARBITER_ZONE}{DATA_ZONE_1}-{DATA_ZONE_1}{DATA_ZONE_2}"
)

NODE_OUT_OF_SERVICE_TAINT = "node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"

# Logwriter workload labels

LOGWRITER_CEPHFS_LABEL = "app=logwriter-cephfs"
LOGREADER_CEPHFS_LABEL = "app=logreader-cephfs"
LOGWRITER_RBD_LABEL = "app=logwriter-rbd"

# Logwriter workload names
LOGWRITER_CEPHFS_NAME = "logwriter-cephfs"
LOGWRITER_RBD_NAME = "logwriter-rbd"
LOGREADER_CEPHFS_NAME = "logreader-cephfs"

# Fusion Access stretch cluster
# Zone labels used by a Fusion Access stretch cluster. Unlike the ODF arbiter
# stretch cluster the data zones are not named 'data-1'/'data-2', so the data
# zones are discovered at runtime and only the arbiter label is fixed here.
FUSION_ACCESS_ARBITER_ZONE_LABEL = "arbiter"

# Default storage class backed by the IBM Storage Scale (CNSA) filesystem.
# Overridable through ENV_DATA['fusion_access_storageclass'].
FUSION_ACCESS_SC = "san-fs1"

# Storage class for CNV VM disks backed by the same filesystem. The Spectrum
# Scale CSI driver does not support 'volumeMode: Block', which is what the VM
# disk PVC requests, so this dedicated storage class is needed instead of
# FUSION_ACCESS_SC. Overridable through ENV_DATA['fusion_access_vm_storageclass'].
FUSION_ACCESS_SC_VM = "san-fs1-vm"

# Fusion Access workload templates
FUSION_ACCESS_WORKLOAD_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "fusion_access")
BUSYBOX_FUSION_PATH = os.path.join(FUSION_ACCESS_WORKLOAD_DIR, "busybox.fusion.yaml")
FILE_UPLOADER_FUSION_PATH = os.path.join(
    FUSION_ACCESS_WORKLOAD_DIR, "file-uploader.fusion.yaml"
)

# Fusion Access workload labels and names
BUSYBOX_FUSION_LABEL = "workload=busybox-fusion"
FILE_UPLOADER_FUSION_LABEL = "workload=file-uploader-fusion"
BUSYBOX_FUSION_NAME = "busybox-fusion"
FILE_UPLOADER_FUSION_NAME = "file-uploader-fusion"

# File written into every workload volume before a failure is induced, used to
# assert data integrity once the workloads have moved to the surviving zone
FUSION_ACCESS_BASELINE_FILE = "zonetest-baseline.txt"

# IBM Storage Scale (CNSA) core pods. There is one per node of the Scale
# cluster, each named after the node it runs on, and on a container native
# deployment they are the only place the 'mm' admin commands can be run from
SCALE_CORE_POD_LABEL = "app.kubernetes.io/name=core"
SCALE_CORE_CONTAINER = "gpfs"
SCALE_MM_BIN_PATH = "/usr/lpp/mmfs/bin"

# State 'mmgetstate' reports for a node whose GPFS daemon is up and has
# rejoined the cluster
SCALE_NODE_STATE_ACTIVE = "active"

# Daemon CR of the Scale cluster and the annotation its Quorum controller keeps
# the current set of quorum nodes in. The operator moves the quorum role off a
# node whose daemon goes down and moves it back once the node returns, so this
# annotation, and not 'mmgetstate', is what tells a test whether a node has
# really rejoined the quorum
SCALE_DAEMON_KIND = "Daemon"
SCALE_DAEMON_NAME = "ibm-spectrum-scale"
SCALE_QUORUM_NODES_ANNOTATION = "scale.spectrum.ibm.com/quorum-nodes"

# prometheus metrics queries
PVC_NAMESPACES_BY_USED = (
    "sum by (namespace, persistentvolumeclaim) "
    "(kubelet_volume_stats_used_bytes{namespace='${namespace}'} * "
    "on (namespace, persistentvolumeclaim) "
    "group_left(storageclass, provisioner) (kube_persistentvolumeclaim_info * on (storageclass) "
    "group_left(provisioner) kube_storageclass_info "
    "{provisioner=~'(.*rbd.csi.ceph.com)|(.*cephfs.csi.ceph.com)|(ceph.rook.io/block)'}))"
)
STORAGE_CLASSES_BY_USED = (
    "sum(topk by (namespace,persistentvolumeclaim) (1, kubelet_volume_stats_used_bytes) * "
    "on (namespace,persistentvolumeclaim) group_left(storageclass, provisioner) (kube_persistentvolumeclaim_info * "
    "on (storageclass) group_left(provisioner) "
    "kube_storageclass_info {provisioner=~'(.*rbd.csi.ceph.com)|(.*cephfs.csi.ceph.com)|(ceph.rook.io/block)'})) "
    "by (storageclass, provisioner)"
)
PODS_BY_USED = (
    "sum by(namespace,pod) (((max by(namespace,persistentvolumeclaim) (kubelet_volume_stats_used_bytes)) * "
    "on (namespace,persistentvolumeclaim) group_right() ((kube_running_pod_ready*0+1) * "
    "on(namespace, pod)  group_right() kube_pod_spec_volumes_persistentvolumeclaims_info)) * "
    "on(namespace,persistentvolumeclaim) group_left(provisioner) (kube_persistentvolumeclaim_info * "
    "on (storageclass)  group_left(provisioner) "
    "kube_storageclass_info {provisioner=~'(.*rbd.csi.ceph.com)|(.*cephfs.csi.ceph.com)|(ceph.rook.io/block)'}))"
)


# NOOBAA MISC
NOOBAA_REGIONS_CODE_URL = (
    "https://github.com/noobaa/noobaa-operator/blob/master/pkg/util/util.go#L1108"
)
AWS_REGIONS_DOC_URL = "https://docs.aws.amazon.com/general/latest/gr/rande.html"

# dir of template for html reports
HTML_REPORT_TEMPLATE_DIR = "ocs_ci/templates/html_reports/"


# Google Cloud platform
GCP_PROJECT_ODF_QE = "odf-qe"
# Operation names
OPERATION_STOP = "stop"
OPERATION_START = "start"
OPERATION_RESTART = "restart"
OPERATION_TERMINATE = "terminate"

# Resize osd
MAX_RESIZE_OSD = "8Ti"
AWS_MAX_RESIZE_OSD_COUNT = 1
# The max total cluster capacity, including all OSDs
MAX_TOTAL_CLUSTER_CAPACITY = "12Ti"
MAX_IBMCLOUD_TOTAL_CLUSTER_CAPACITY = "24Ti"

# CCOCTL
CCOCTL_LOG_FILE = "ccoctl-service-id.log"

# Noobaa Secrets
NOOBAA_BACKEND_SECRET = "noobaa-root-master-key-backend"
NOOBAA_VOLUME_SECRET = "noobaa-root-master-key-volume"

# Noobaa built in accounts
NB_OPERATOR_ACC_NAME = "operator@noobaa.io"

# ascii characters
ENTER_KEY = chr(13)

# Large size chunk IO
CHUNK = os.path.join(TEMPLATE_WORKLOAD_DIR, "helper_scripts/chunk.py")

# Ingress Node Firewall related constants
INGRESS_NODE_FIREWALL_NAMESPACE = "openshift-ingress-node-firewall"
INGRESS_NODE_FIREWALL_CSV_NAME = "ingress-node-firewall"
INGRESS_NODE_FIREWALL_OPERATOR_NAME = "ingress-node-firewall"
INF_NAMESPACE_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_INF, "namespace.yaml")
INF_OPERATORGROUP_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_INF, "operatorgroup.yaml")
INF_SUBSCRIPTION_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_INF, "subscription.yaml")
INF_CONFIG_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_INF, "config.yaml")
INF_RULES_YAML = os.path.join(TEMPLATE_DEPLOYMENT_DIR_INF, "rules.yaml")

# helper script to perform meta data operations [create, rename, change permissions...etc] on app pod to fill MDS cache
METAIO = os.path.join(TEMPLATE_WORKLOAD_DIR, "helper_scripts/meta_data_io.py")
# helper script to perform file creation IO on app pod to fill MDS cpu
FILE_CREATOR_IO = os.path.join(
    TEMPLATE_WORKLOAD_DIR, "helper_scripts/file_creator_io.py"
)
EXTENDED_ATTRIBUTES = os.path.join(
    TEMPLATE_WORKLOAD_DIR, "helper_scripts/check_xattr.py"
)

# workaround: marking disks as ssd
MC_WORKAROUND_SSD = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_OCP, "workaround-ssd-machine-config.yaml"
)

# Fusion Data Foundation
FDF_TEMPLATE_DIR = os.path.join(TEMPLATE_DIR, "fusion-data-foundation")
FDF_IMAGE_TAG_MIRROR_SET = os.path.join(FDF_TEMPLATE_DIR, "image-tag-mirror-set.yaml")
FDF_IMAGE_DIGEST_MIRROR_SET = os.path.join(
    FDF_TEMPLATE_DIR, "image-digest-mirror-set.yaml"
)
FDF_SERVICE_CR = os.path.join(FDF_TEMPLATE_DIR, "data-foundation-instance.yaml")
FDF_IMAGESET_CONFIG = os.path.join(FDF_TEMPLATE_DIR, "fdf-imageset-config.yaml")
FDF_REGISTRIES_CONF_TEMPLATE = os.path.join(
    FDF_TEMPLATE_DIR, "registries.conf.template"
)
SPECTRUM_FUSION_CR = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_FUSION, "spectrum-fusion.yaml"
)
FDF_ODFCLUSTER_CR = os.path.join(FDF_TEMPLATE_DIR, "odfcluster.yaml")
FDF_CATSRC_CR = os.path.join(FDF_TEMPLATE_DIR, "isf_datafoundation_catsrc.yaml")
FDF_CATSRC_IMAGE_PATH = "icr.io/cpopen/isf-data-foundation-catalog"
FDF_NAMESPACE = "ibm-spectrum-fusion-ns"
FUSION_NAMESPACE = "ibm-spectrum-fusion-ns"
ISF_CATALOG_SOURCE_NAME = "isf-catalog"
ISF_OPERATOR_SOFTWARE_CATALOG_SOURCE_YAML = "catalog-source.yaml.j2"
ISF_OPERATOR_IDMS_YAML = "image-digest-mirror-set.yaml.j2"
FDF_IMAGE_DIGEST_MIRROR_SET_FILENAME = "idms.yaml"
FDF_SERVICE_NAME = "odfmanager"

# Standalone FDF deployment (RHSTOR-8840)
# CatalogSource name matches the example YAML from the RHSTOR-8840 analysis doc.
FDF_STANDALONE_CATALOG_SOURCE_NAME = "ibm-operators"
FDF_STANDALONE_OPERATOR_SELECTOR = f"catalog={FDF_STANDALONE_CATALOG_SOURCE_NAME}"
FDF_STANDALONE_CATSRC_YAML = os.path.join(
    FDF_TEMPLATE_DIR, "fdf_standalone_catsrc.yaml"
)

CREATE = "create"
EDIT = "edit"
DELETE = "delete"
MACHINE_POOL_ACTIONS = [CREATE, EDIT, DELETE]
# MDR multicluster roles
MDR_ROLES = ["ActiveACM", "PassiveACM", "PrimaryODF", "SecondaryODF"]
RDR_ROLES = ["ActiveACM", "PrimaryODF", "SecondaryODF"]
ACM_RANK = 1
MANAGED_CLUSTER_RANK = 2

ENCRYPTION_DASHBOARD_CONTEXT_MAP = {
    "Cluster-wide encryption": "cluster_wide_encryption",
    "Storage class encryption": "storageclass_encryption",
    "In-transit encryption": "intransit_encryption",
    "Object storage": "object_storage",
}
# PatternFly success/enabled icon colors (PF5 color/fill attrs; PF6 prefers data-test)
UI_SUCCESS_ICON_COLORS = ("#3e8635", "#1a7f37", "#3d7317")

# Multiple device classes Yaml files
STORAGE_DEVICESET_YAML = os.path.join(
    MULTIPLE_DEVICECLASSES_DIR, "storage-device-set.yaml"
)
DEVICECLASS_CEPHBLOCKPOOL_YAML = os.path.join(
    MULTIPLE_DEVICECLASSES_DIR, "deviceclass-cephblockpool.yaml"
)
DEVICECLASS_STORAGECLASS_YAML = os.path.join(
    MULTIPLE_DEVICECLASSES_DIR, "deviceclass-storageclass.yaml"
)


# NFS
NFS_STORAGECLASS_NAME = "ocs-storagecluster-ceph-nfs"
COPY_NFS_STORAGECLASS_NAME = "ocs-storagecluster-ceph-nfs-copy"
NFS_NAMESPACE_NAME = "nfs-storage"
NFS_TEMPLATE_DIR = os.path.join(TEMPLATE_DIR, "nfs")
NFS_SA_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "nfs_sa.yaml")
NFS_CLUSTER_ROLE_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "cluster-role.yaml")
NFS_CLUSTER_ROLE_BINDING_YAML_DIR = os.path.join(
    NFS_TEMPLATE_DIR, "cluster-role-binding.yaml"
)
NFS_ROLE_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "role.yaml")
NFS_ROLE_BINDING_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "role-binding.yaml")
NFS_DEPLOYMENT_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "deployment.yaml")
NFS_SC_YAML_DIR = os.path.join(NFS_TEMPLATE_DIR, "storageclass.yaml")
NFS_SCC_NAME = "nfs-client-provisioner"
NFS_SC_NAME = "nfs-client"
NFS_CSI_PLUGIN_PROVISIONER_LABEL = "app=csi-nfsplugin-provisioner"
NFS_CSI_PLUGIN_LABEL = "app=csi-nfsplugin"
NFS_CSI_CTRLPLUGIN_LABEL_419 = "app=openshift-storage.nfs.csi.ceph.com-ctrlplugin"
NFS_CSI_NODEPLUGIN_LABEL_419 = "app=openshift-storage.nfs.csi.ceph.com-nodeplugin"
NFS_DEFAULT_SERVICE_NAME = "ocs-storagecluster-cephnfs-service"
NFS_SNAPSHOT_CLASS_NAME = "ocs-storagecluster-nfsplugin-snapclass"
DAEMONSET_CSI_CEPHFS = "openshift-storage.cephfs.csi.ceph.com-nodeplugin"
DAEMONSET_CSI_RBD = "openshift-storage.rbd.csi.ceph.com-nodeplugin"
# CSI nodeplugin daemonset names used before ODF 4.19, where the daemonsets
# were created by rook-ceph operator instead of cephcsi-operator
DAEMONSET_CSI_CEPHFS_PRE_419 = "csi-cephfsplugin"
DAEMONSET_CSI_RBD_PRE_419 = "csi-rbdplugin"
DAEMONSET_CSI_RBD_CSI_ADDONS = (
    "openshift-storage.rbd.csi.ceph.com-nodeplugin-csi-addons"
)
DAEMONSET_CSI_CEPHFS_CSI_ADDONS = (
    "openshift-storage.cephfs.csi.ceph.com-nodeplugin-csi-addons"
)
# The expected mds cache memory values
MDS_CACHE_MEMORY = 3221225472
LOWER_REQ_MDS_CACHE_MEMORY = 1073741824

# Auto-scaling Yaml files
AUTO_SCALING_YAML = os.path.join(AUTO_SCALING_DIR, "storage-autoscaler.yaml")

TEMPLATE_VDBENCH_DIR = os.path.join(TEMPLATE_WORKLOAD_DIR, "vdbench")

# Workload YAML files (around line 200-250)
VDBENCH_DEPLOYMENT_YAML = os.path.join(TEMPLATE_VDBENCH_DIR, "deployment.yaml")
VDBENCH_CONFIGMAP_YAML = os.path.join(TEMPLATE_VDBENCH_DIR, "configmap.yaml")
VDBENCH_BENCHMARK_YAML = os.path.join(TEMPLATE_VDBENCH_DIR, "vdbench_benchmark.yaml")

# Container images (around line 800-900)
VDBENCH_DEFAULT_IMAGE = "quay.io/pakamble/vdbench:latest"

# Workload types (around line 950-1000)
VDBENCH_WORKLOAD_TYPE = "vdbench"
VDBENCH_CONTAINER_NAME = "vdbench-container"
VDBENCH_CONFIG_MOUNT_PATH = "/config"
VDBENCH_DATA_MOUNT_PATH = "/vdbench-data"
VDBENCH_BLOCK_DEVICE_PATH = "/dev/vdbench-device"

# Default resource limits
VDBENCH_DEFAULT_MEMORY_REQUEST = "1Gi"
VDBENCH_DEFAULT_MEMORY_LIMIT = "2Gi"
VDBENCH_DEFAULT_CPU_REQUEST = "500m"
VDBENCH_DEFAULT_CPU_LIMIT = "1000m"

# Timeout values
VDBENCH_POD_READY_TIMEOUT = 300
VDBENCH_WORKLOAD_COMPLETION_TIMEOUT = 3600
VDBENCH_SCALING_TIMEOUT = 180
# StorageAutoScaler Values
PROMETHEUS_RECONCILE_TIMEOUT = 660
# Seconds to wait after IO before querying Prometheus (scrape + rule eval)
PROMETHEUS_SCRAPE_WAIT = 180

# ODF recovery profiles
LOW_RECOVERY_OPS = "low_recovery_ops"
BALANCED = "balanced"
HIGH_RECOVERY_OPS = "high_recovery_ops"

# mclock_recovery_profiles
MCLOCK_HIGH_CLIENT_OPS = "high_client_ops"
MCLOCK_BALANCED = "balanced"
MCLOCK_HIGH_RECOVERY_OPS = "high_recovery_ops"

# chaos Tests constants
KRKN_DIR = os.path.join(DATA_DIR, "krkn")
KRKN_CHAOS_DIR = os.path.join(TOP_DIR, "ocs_ci", "krkn_chaos")
KRKN_SCENARIO_TEMPLATE_DIR = os.path.join(KRKN_CHAOS_DIR, "template")
KRKN_GLOBAL_CONFIG_TEMPLATE = os.path.join(
    KRKN_SCENARIO_TEMPLATE_DIR, "krkn_global_config.yaml.j2"
)
KRKN_CHAOS_SCENARIO_LIST = os.path.join(
    KRKN_CHAOS_DIR, "config", "chaos_scenarios.yaml"
)
KRKN_CHAOS_SCENARIO_DIR = os.path.join(DATA_DIR, "krkn_scenarios")
KRKN_OUTPUT_DIR = os.path.join(DATA_DIR, "krkn_output")
KRKN_RUN_CMD = os.path.join(KRKN_DIR, "run_kraken.py")
KRKN_SCENARIO_TEMPLATE = os.path.join(KRKN_SCENARIO_TEMPLATE_DIR, "scenarios")

# Krkn supported cloud types for node scenarios
KRKN_CLOUD_AWS = "aws"
KRKN_CLOUD_AZURE = "azure"
# krknctl / krkn-hub node-scenarios validate CLOUD_TYPE against ibmcloud (not "ibm")
KRKN_CLOUD_IBM = "ibmcloud"
KRKN_CLOUD_BAREMETAL = "bm"
KRKN_CLOUD_VMWARE = "vmware"

# Krkn node scenario actions
KRKN_NODE_START = "node_start_scenario"
KRKN_NODE_STOP = "node_stop_scenario"
KRKN_NODE_STOP_START = "node_stop_start_scenario"
KRKN_NODE_TERMINATION = "node_termination_scenario"
KRKN_NODE_REBOOT = "node_reboot_scenario"
KRKN_NODE_DISK_DETACH_ATTACH = "node_disk_detach_attach_scenario"
KRKN_STOP_KUBELET = "stop_kubelet_scenario"
KRKN_STOP_START_KUBELET = "stop_start_kubelet_scenario"
KRKN_RESTART_KUBELET = "restart_kubelet_scenario"
KRKN_NODE_CRASH = "node_crash_scenario"

# krknclt chaos constants
KRKNCTL_BINARY_TAR = "https://krkn-chaos.gateway.scarf.sh/krknctl-v0.14.2-beta-linux-amd64-centos9.tar.gz"
KRKNCTL = os.path.join(DATA_DIR, "krknctl")
KRKNCTL_PLAN_TEMPLATE = os.path.join(
    KRKN_SCENARIO_TEMPLATE_DIR, "scenarios", "keknctl", "plan.json.j2"
)

CSI_ADDONS_CONFIGMAP_NAME = "csi-addons-config"
RBD_CSI_ADDONS_PLUGIN_DIR = (
    "/var/lib/kubelet/plugins/openshift-storage.rbd.csi.ceph.com"
)
CEPHFS_CSI_ADDONS_PLUGIN_DIR = (
    "/var/lib/kubelet/plugins/openshift-storage.cephfs.csi.ceph.com"
)
RBD_CSI_ADDONS_SOCKET_NAME = "csi-addons.sock"
HYPERSHIFT_ADDON_DISCOVERYPREFIX = "dr"
CEPHFS_CSI_ADDONS_SOCKET_NAME = "csi-addons.sock"

# Fill pool job and PVC Yaml files
FILL_POOL_JOB_YAML = os.path.join(TEMPLATE_FIO_DIR, "fill_pool_job.yaml")
FILL_POOL_PVC_YAML = os.path.join(TEMPLATE_FIO_DIR, "fill_pool_pvc.yaml")

# CBT (Changed Block Tracking) metadata tool templates and constants
CBT_LISTER_POD_YAML = os.path.join(TEMPLATE_CBT_DIR, "lister_pod.yaml")
CBT_VERIFIER_POD_YAML = os.path.join(TEMPLATE_CBT_DIR, "verifier_pod.yaml")
CBT_CONFIGMAP_NAME = "openshift-storage.rbd.csi.ceph.com"
CBT_SERVICE_NAME = "openshift-storage-rbd-snapshot-metadata"

# KEDA and RGW HA
KEDACORE_REPO_URL = "https://kedacore.github.io/charts"
KEDA_TRIGGER_AUTHENTICATION_YAML = os.path.join(
    TEMPLATE_DIR, "keda", "trigger_authentication.yaml"
)
KEDA_SCALED_OBJECT_YAML = os.path.join(TEMPLATE_DIR, "keda", "scaled_object.yaml")
THANOS_QUERIER_INTERNAL_ADDRESS = "https://thanos-querier.openshift-monitoring.svc:9091"
CLUSTER_MONITORING_VIEW_ROLE = "cluster-monitoring-view"
CEPHOBJECTSTORE_NAME = f"{DEFAULT_STORAGE_CLUSTER}-{CEPHOBJECTSTORE}"
CEPHOBJECTSTORE_NAME_EC = f"{DEFAULT_STORAGE_CLUSTER}-{CEPHOBJECTSTORE}-ec"
DEFAULT_STORAGECLASS_RGW_EC = f"{DEFAULT_CLUSTERNAME}-ceph-rgw-ec"
ENABLE_RGW_HPA_ANNOTATION_KEY = "ocs.openshift.io/enable-rgw-autoscale"

# Monitoring status
MON_STATUS_UP = "up"
MON_STATUS_DOWN = "down"

# ODF 4.21 health overview resources
BLACKBOX_POD_LABEL = "app.kubernetes.io/name=odf-blackbox-exporter"
BLACKBOX_POD_LABEL_422_AND_ABOVE = "app=odf-blackbox-exporter"

# ODF 4.21 health overview mock alerts dir
HEALTHALERTS_DIR = os.path.join(TEMPLATE_DIR, "health_overview_alerts")
FDF_CATALOG_NAME = "isf-data-foundation-catalog"
FDF_OPERATOR_SELECTOR = "fdf-operator-internal=true"

# CSI PORTS
CEPH_NODE_PORT = 31659

# Ceph network ports
CEPH_MON_MSGR2_PORT = 3300  # Ceph Monitor (msgr2 protocol)
CEPH_MON_LEGACY_PORT = 6789  # Ceph Monitor (legacy protocol)
CEPH_EXPORTER_PORT = 9283  # Ceph Exporter (metrics)
CEPH_OSD_PORT_MIN = 6800  # Ceph OSD port range start
CEPH_OSD_PORT_MAX = 7300  # Ceph OSD port range end

# IBM HCI
IBM_HCI_RACK_DIR = os.path.join(DATA_DIR, "rack_details")

MANIFEST_WORKS = "manifestworks.work.open-cluster-management.io"
# IBM Fusion Access Operator for SAN
TEMPLATE_DEPLOYMENT_DIR_FUSION_ACCESS = os.path.join(TEMPLATE_DIR, "fusion-access")
FUSION_ACCESS_NAMESPACE = "ibm-fusion-access"
FUSION_ACCESS_CATALOG_SOURCE_NAME = "certified-operators"
FUSION_ACCESS_OPERATOR_NAME = "openshift-fusion-access-operator"
FUSION_ACCESS_CR_YAML = os.path.join(
    TEMPLATE_DEPLOYMENT_DIR_FUSION_ACCESS, "fusion-access-san.yaml"
)

CONFIRM_DELETION_ANNOTATION = "uninstall.ocs.openshift.io/confirm-deletion"

# Deployment names
OCS_OPERATOR_DEPLOYMENT = "ocs-operator"

# MCG Performance Profiles
# Profiles accepted by the StorageCluster CRD enum. The NooBaa CRD additionally
# accepts "dev-env" and "mini-env", which must be rejected on the StorageCluster CR.
MCG_PROFILES = ("default", "mixed-workload", "small-objects")
MCG_ONLY_PROFILES = ("dev-env", "mini-env")

# Volume count the default pv-pool backingstore is created with, per profile.
# Stamped at creation only - getPVPoolNumVolumes never lowers an existing count.
MCG_PV_POOL_NUM_VOLUMES = {
    "default": 3,
    "mixed-workload": 3,
    "small-objects": 3,
    "dev-env": 1,
    "mini-env": 1,
}

# MCG core image hardening (RHSTOR-9530): the hardened mcg-core-rhel9 image, the
# components expected to run it, and the tools/paths it removed vs. must keep.

# Image-name substring used to find the pods/containers running the mcg-core image
MCG_CORE_IMAGE_NAME_SUBSTRING = "mcg-core-rhel9"

# Pod-name substrings of the components expected to run the mcg-core image
MCG_CORE_IMAGE_EXPECTED_POD_COMPONENTS = [
    "noobaa-core",
    "noobaa-endpoint",
    "noobaa-bg-workers",
]

# The noobaa-core module tree inside the image, and the compiled add-ons it holds
MCG_CORE_IMAGE_NOOBAA_CORE_DIR = "/root/node_modules/noobaa-core"
MCG_CORE_IMAGE_NATIVE_ADDON_DIR = f"{MCG_CORE_IMAGE_NOOBAA_CORE_DIR}/build/Release"

# Vendored librdkafka tree; the hardening dropped its build leftovers (below) but
# kept the tree itself, so its presence is a positive control for those checks
MCG_CORE_IMAGE_NODE_RDKAFKA_DIR = (
    f"{MCG_CORE_IMAGE_NOOBAA_CORE_DIR}/node_modules/node-rdkafka"
)
MCG_CORE_IMAGE_LIBRDKAFKA_DIR = f"{MCG_CORE_IMAGE_NODE_RDKAFKA_DIR}/deps/librdkafka"

# Non-essential tools the hardening removed
MCG_CORE_HARDENING_FORBIDDEN_BINARIES = [
    "npm",
    "strace",
    "wget",
    "nc",
    "oc",
    "kubectl",
    "tar",
]

# librdkafka build leftovers (C sources and examples) the hardening removed
MCG_CORE_HARDENING_FORBIDDEN_ARTIFACT_DIRS = [
    f"{MCG_CORE_IMAGE_LIBRDKAFKA_DIR}/src",
    f"{MCG_CORE_IMAGE_LIBRDKAFKA_DIR}/examples",
]

# Packaging archive left in /tmp after extraction, which the hardening removed
MCG_CORE_HARDENING_NVA_TAR_GLOB = "/tmp/noobaa-NVA.tar*"

# Essential tools that must survive the hardening
MCG_CORE_HARDENING_REQUIRED_BINARIES = [
    "bash",
    "sh",
    "node",
    "cat",
    "grep",
    "awk",
    "sed",
    "date",
    "mv",
    "rm",
    "cp",
    "mkdir",
    "chmod",
    "touch",
    "ls",
    "find",
    "kill",
    "sleep",
    "base64",
    "openssl",
    "ps",
    "less",
]

# Essential paths that must survive the hardening
MCG_CORE_HARDENING_REQUIRED_PATHS = [
    "/usr/sbin/rsyslogd",
    "/usr/sbin/logrotate",
    "/usr/local/bin/node",
    MCG_CORE_IMAGE_NATIVE_ADDON_DIR,
]

# Essential configuration files that must survive the hardening
MCG_CORE_HARDENING_REQUIRED_FILES = [
    "/etc/rsyslog.conf",
    "/etc/logrotate.d/noobaa-logrotate",
]

# MCG core image size reduction (RHSTOR-9572): the extra build leftovers and
# debug tools the slim ODF 5.1 image dropped, on top of the hardening lists
# above.
MCG_CORE_SLIM_REMOVED_PATHS = [
    "/usr/bin/vim",
    "/usr/share/vim",
    "/usr/bin/lsof",
    "/usr/local/bin/npm",
    "/usr/share/doc/nodejs",
    f"{MCG_CORE_IMAGE_NATIVE_ADDON_DIR}/obj.target",
    f"{MCG_CORE_IMAGE_NODE_RDKAFKA_DIR}/build/Release/obj.target",
]

# Paths RHSTOR-9572 listed but the 5.1 image still ships, tracked by
# DFBUGS-13253. Excluded from the removed-path check so it reports real
# regressions rather than a known defect. Delete entries here as the fix lands
# to put them back under test; when the list is empty, delete it and its uses.
MCG_CORE_SLIM_KNOWN_LEFTOVERS_DFBUGS_13253 = [
    "/usr/bin/lsof",
    "/usr/share/doc/nodejs",
    f"{MCG_CORE_IMAGE_NATIVE_ADDON_DIR}/obj.target",
    f"{MCG_CORE_IMAGE_NODE_RDKAFKA_DIR}/build/Release/obj.target",
]

# Directory roots holding the leftover compiler output DFBUGS-13253 covers.
# Filters the open artifact search so it still catches new leftovers appearing
# anywhere else.
MCG_CORE_SLIM_KNOWN_LEFTOVER_DIRS_DFBUGS_13253 = [
    f"{MCG_CORE_IMAGE_NATIVE_ADDON_DIR}/obj.target",
    f"{MCG_CORE_IMAGE_NATIVE_ADDON_DIR}/.deps",
    f"{MCG_CORE_IMAGE_NODE_RDKAFKA_DIR}/build/Release/obj.target",
    f"{MCG_CORE_IMAGE_NODE_RDKAFKA_DIR}/build/Release/.deps",
    f"{MCG_CORE_IMAGE_NOOBAA_CORE_DIR}/node_modules/heapdump/build/Release",
    f"{MCG_CORE_IMAGE_LIBRDKAFKA_DIR}/src-cpp",
    f"{MCG_CORE_IMAGE_LIBRDKAFKA_DIR}/tests",
]
