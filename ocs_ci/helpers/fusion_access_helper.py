"""
Helper functions specific to Fusion Access (IBM Storage Scale / CNSA) stretch
clusters.

Everything that is common with the ODF arbiter stretch cluster, such as the
zone aware logwriter workload, finding the nodes of a zone or looking for a
write pause, is reused from
:py:mod:`ocs_ci.ocs.resources.stretchcluster` and
:py:mod:`ocs_ci.helpers.stretchcluster_helper`. Only the bits that have no
counterpart there live in this module.

"""

import logging
import re

import requests

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.node import get_node_objs, get_nodes_having_label, get_worker_nodes
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.resources.pod import (
    Pod,
    get_pod_node,
    get_pods_having_label,
    wait_for_pods_by_label_count,
    wait_for_pods_to_be_running,
)
from ocs_ci.ocs.resources.pvc import PVC
from ocs_ci.utility import templating
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import TimeoutSampler
from ocs_ci.helpers import helpers
from ocs_ci.helpers.cnv_helpers import check_fio_status

logger = logging.getLogger(__name__)


def get_fusion_access_storageclass():
    """
    Get the storage class backed by the IBM Storage Scale filesystem

    Returns:
        str: Name of the storage class

    """
    return config.ENV_DATA.get("fusion_access_storageclass", constants.FUSION_ACCESS_SC)


def get_fusion_access_vm_storageclass():
    """
    Get the storage class used for CNV VM disks backed by the IBM Storage
    Scale filesystem

    Returns:
        str: Name of the storage class

    """
    return config.ENV_DATA.get(
        "fusion_access_vm_storageclass", constants.FUSION_ACCESS_SC_VM
    )


def create_fusion_access_vm_pvc(source_name, namespace, pvc_size="30Gi"):
    """
    Create the PVC backing a CNV VM disk on the Fusion Access VM storage
    class.

    The generic 'cnv_workload' fixture always requests 'volumeMode: Block'
    for this PVC, but the Spectrum Scale CSI driver only supports
    'Filesystem', so this builds the PVC directly from the same template
    instead of going through 'create_pvc_using_data_source'. The resulting
    PVC is meant to be passed as 'existing_pvc_obj' to 'cnv_workload', which
    then skips its own PVC creation and uses this one as-is.

    Since 'existing_pvc_obj' is only used to wire the VM to the PVC,
    'VirtualMachine.delete()' never deletes it or the VolumeImportSource it
    was created from, so the caller is expected to register both with
    'teardown_factory'. The PVC is returned as a PVC object rather than the
    generic OCS object 'create_resource' hands back, since the teardown
    factory reads 'reclaim_policy' off every PVC it is given and that
    property only exists on the PVC class.

    Args:
        source_name (str): Name of the VolumeImportSource data source for the PVC
        namespace (str): The namespace in which to create the PVC
        pvc_size (str): Size of the PVC

    Returns:
        pvc_obj: PVC object

    """
    pvc_data = templating.load_yaml(constants.CNV_VM_PVC_YAML)
    pvc_data["metadata"]["name"] = helpers.create_unique_resource_name("test", "pvc")
    pvc_data["metadata"]["namespace"] = namespace
    pvc_data["spec"]["dataSourceRef"]["name"] = source_name
    pvc_data["spec"]["accessModes"] = [constants.ACCESS_MODE_RWX]
    pvc_data["spec"]["resources"]["requests"]["storage"] = pvc_size
    pvc_data["spec"]["storageClassName"] = get_fusion_access_vm_storageclass()
    pvc_data["spec"]["volumeMode"] = constants.VOLUME_MODE_FILESYSTEM
    helpers.create_resource(**pvc_data)
    pvc_obj = PVC(**pvc_data)
    logger.info(f"Created PVC {pvc_obj.name} for the Fusion Access VM")

    return pvc_obj


def get_arbiter_nodes():
    """
    Get the nodes of the arbiter zone of the stretch cluster

    Returns:
        list: OCS objects representing the arbiter nodes

    Raises:
        UnexpectedBehaviour: If the cluster has no arbiter node

    """
    label = f"{constants.ZONE_LABEL}={constants.FUSION_ACCESS_ARBITER_ZONE_LABEL}"
    arbiter_nodes = [OCS(**node_info) for node_info in get_nodes_having_label(label)]
    if not arbiter_nodes:
        raise UnexpectedBehaviour(
            f"No node labeled {label} was found, this is not a stretch cluster "
            f"with an arbiter zone"
        )
    logger.info(f"Arbiter nodes: {[node.name for node in arbiter_nodes]}")
    return arbiter_nodes


def get_zone_of_node(node_name):
    """
    Get the zone a node belongs to

    Args:
        node_name (str): Name of the node

    Returns:
        str: Zone label value of the node, None if the node is not labeled

    """
    node_obj = get_node_objs([node_name])[0]
    return node_obj.get()["metadata"]["labels"].get(constants.ZONE_LABEL)


def get_data_zones():
    """
    Get the data zones of the stretch cluster.

    A Fusion Access stretch cluster does not use the 'data-1'/'data-2' zone
    names of the ODF arbiter cluster, so the data zones are discovered from the
    node labels instead of being hardcoded. The arbiter zone is excluded.

    Returns:
        list: Sorted list of data zone label values

    Raises:
        UnexpectedBehaviour: If the cluster does not have exactly two data zones

    """
    arbiter_zone = config.DEPLOYMENT.get(
        "arbiter_zone", constants.FUSION_ACCESS_ARBITER_ZONE_LABEL
    )
    zones = set()
    for node_info in (
        OCP(kind=constants.NODE).get(selector=constants.ZONE_LABEL).get("items", [])
    ):
        zone = node_info["metadata"]["labels"].get(constants.ZONE_LABEL)
        if zone and zone != arbiter_zone and zone not in constants.ARBITER_ZONE_LABEL:
            zones.add(zone)

    data_zones = sorted(zones)
    if len(data_zones) != 2:
        raise UnexpectedBehaviour(
            f"Expected exactly 2 data zones on a stretch cluster, found {data_zones}"
        )
    logger.info(f"Data zones of the stretch cluster: {data_zones}")
    return data_zones


def wait_for_luns_visible(node_name, timeout=600, sleep_time=20):
    """
    Wait for the shared SAN LUNs to show up as block devices on a node.

    'lsblk -S' lists the SCSI devices along with the transport they are
    reached over, so the LUNs are identified by their 'iscsi' transport. This
    checks what actually matters, the disks being visible to the node, rather
    than the iSCSI session being up, and it needs no target details.

    Args:
        node_name (str): Name of the node to check
        timeout (int): Time in seconds to wait for the LUNs to show up
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If no LUN is visible on the node within the
            timeout

    """
    ocp_obj = OCP()
    try:
        for out in TimeoutSampler(
            timeout=timeout,
            sleep=sleep_time,
            func=ocp_obj.exec_oc_cmd,
            command=f"debug node/{node_name} -- chroot /host lsblk -S -o NAME,TRAN,SIZE",
            out_yaml_format=False,
            ignore_error=True,
        ):
            luns = [line for line in str(out).splitlines() if "iscsi" in line]
            if luns:
                logger.info(
                    f"Node {node_name} sees {len(luns)} LUN(s):\n" + "\n".join(luns)
                )
                return
            logger.warning(f"Node {node_name} sees no LUN yet, lsblk output:\n{out}")
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"Node {node_name} still sees no SAN LUN after {timeout} seconds, "
            f"its NSDs will not come back"
        )


def wait_for_luns_not_visible(node_name, timeout=600, sleep_time=20):
    """
    Wait for the shared SAN LUNs to disappear as block devices from a node.

    The inverse of :py:func:`wait_for_luns_visible`, used to confirm a SAN
    outage has actually taken effect on a node. An 'iscsiadm' logout returns
    as soon as the session teardown is issued, the SCSI devices are removed
    shortly after, so the disks going away is what gets waited on rather than
    the exit code of the logout.

    Args:
        node_name (str): Name of the node to check
        timeout (int): Time in seconds to wait for the LUNs to disappear
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If the node still sees a LUN within the timeout

    """
    ocp_obj = OCP()
    try:
        for out in TimeoutSampler(
            timeout=timeout,
            sleep=sleep_time,
            func=ocp_obj.exec_oc_cmd,
            command=f"debug node/{node_name} -- chroot /host lsblk -S -o NAME,TRAN,SIZE",
            out_yaml_format=False,
            ignore_error=True,
        ):
            luns = [line for line in str(out).splitlines() if "iscsi" in line]
            if not luns:
                logger.info(f"Node {node_name} no longer sees any SAN LUN")
                return
            logger.warning(
                f"Node {node_name} still sees {len(luns)} LUN(s):\n" + "\n".join(luns)
            )
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"Node {node_name} still sees its SAN LUNs after {timeout} seconds, "
            f"the storage outage did not take effect"
        )


def get_iscsi_target():
    """
    Read the iSCSI target details of the SAN from ENV_DATA and validate them.

    The values are environment specific and are never hardcoded. They are
    validated before being interpolated into a shell command.

    Returns:
        tuple: iSCSI target portal IP and IQN

    Raises:
        ValueError: If 'san_iscsi_ip' or 'san_iscsi_iqn' of ENV_DATA is missing
            or malformed

    """
    iscsi_ip = config.ENV_DATA.get("san_iscsi_ip")
    iscsi_iqn = config.ENV_DATA.get("san_iscsi_iqn")

    # IP must be a dotted-decimal address; IQN must follow the iqn. format.
    if not re.fullmatch(r"[\d]{1,3}(\.[\d]{1,3}){3}", iscsi_ip or ""):
        raise ValueError(f"san_iscsi_ip '{iscsi_ip}' is not a valid IPv4 address")
    if not re.fullmatch(r"iqn\.\d{4}-\d{2}\.[a-zA-Z0-9.\-:]+", iscsi_iqn or ""):
        raise ValueError(f"san_iscsi_iqn '{iscsi_iqn}' is not a valid IQN")

    return iscsi_ip, iscsi_iqn


def disconnect_iscsi_luns(node_names, timeout=600):
    """
    Take the SAN storage away from the given nodes by logging them out of the
    iSCSI target, then verify their LUNs are gone.

    This simulates the storage arrays of a zone failing while the nodes
    themselves stay up and keep reporting Ready, which is what separates a SAN
    outage from a node outage. The IBM Storage Scale filesystem loses its NSDs
    on these nodes and unmounts there, the rest of the cluster keeps serving
    the filesystem over the nodes that still reach the SAN.

    Logging out is deliberately done per node rather than against the target as
    a whole, so that only the zone under test loses its storage. Every session
    of the node is logged out, the SAN LUNs are the only iSCSI storage these
    nodes have and the counterpart login in :py:func:`discover_iscsi_luns`
    restores all of them.

    Args:
        node_names (list): Names of the nodes to disconnect from the SAN
        timeout (int): Time in seconds to wait for the LUNs to disappear on
            each node once the logout has been issued

    Raises:
        UnexpectedBehaviour: If a node still sees its LUNs

    """
    logger.info(f"Disconnecting the SAN LUNs from the nodes {node_names}")
    ocp_obj = OCP()
    for node_name in node_names:
        # A non zero exit is not fatal here on purpose, the logout fails with
        # 'No matching sessions found' on a node that already lost its session.
        # The LUNs being gone is verified below instead of trusting the exit
        # code. stderr is kept so a genuine logout failure stays visible
        out = ocp_obj.exec_oc_cmd(
            f"debug node/{node_name} -- chroot /host sh -c "
            f"'iscsiadm -m node --logoutall=all'",
            out_yaml_format=False,
            ignore_error=True,
        )
        logger.info(f"iSCSI logout output of {node_name}:\n{out}")

    logger.info("iSCSI logout issued, verifying the LUNs are gone")
    for node_name in node_names:
        wait_for_luns_not_visible(node_name, timeout=timeout)
    logger.info(f"The SAN LUNs are gone from the nodes {node_names}")


def discover_iscsi_luns(timeout=600, node_names=None):
    """
    Rediscover the shared SAN LUNs and log back into the iSCSI target on the
    given nodes, then verify the LUNs are actually visible on each of them.

    A node loses its iSCSI sessions when it is powered off and they are not
    reliably re-established on their own once it boots back up. Without the
    LUNs the node cannot bring its NSDs back and rejoin the IBM Storage Scale
    cluster, so the discovery has to be run again after the nodes of a failed
    zone are started. It is also what brings the storage back after a SAN
    outage induced with :py:func:`disconnect_iscsi_luns`.

    The target address and IQN are read from ENV_DATA, they are environment
    specific and are never hardcoded here.

    Args:
        timeout (int): Time in seconds to wait for the LUNs to become visible
            on each node once the login has been issued
        node_names (list): Names of the nodes to run the discovery on. All the
            worker nodes when not given

    Raises:
        ValueError: If 'san_iscsi_ip' or 'san_iscsi_iqn' of ENV_DATA is missing
            or malformed
        UnexpectedBehaviour: If a node does not see the LUNs

    """
    iscsi_ip, iscsi_iqn = get_iscsi_target()

    worker_nodes = node_names if node_names is not None else get_worker_nodes()
    logger.info(f"Starting LUN discovery on the nodes {worker_nodes}")
    ocp_obj = OCP()
    for node_name in worker_nodes:
        # stderr is deliberately not discarded so that a genuine discovery or
        # login failure is visible in the logs. A non zero exit is not fatal
        # here on purpose, 'iscsiadm -l' fails with 'already exists' on the
        # nodes that never went down and therefore still hold a session. The
        # LUNs are verified below instead of trusting the exit code
        out = ocp_obj.exec_oc_cmd(
            f"debug node/{node_name} -- chroot /host sh -c "
            f'\'iscsiadm -m discovery -t st -p "{iscsi_ip}"; '
            f'iscsiadm --mode node --target "{iscsi_iqn}" '
            f'--portal "{iscsi_ip}" -l\'',
            out_yaml_format=False,
            ignore_error=True,
            secrets=[iscsi_ip, iscsi_iqn],
        )
        logger.info(f"iSCSI discovery and login output of {node_name}:\n{out}")

    logger.info("LUN discovery completed, verifying the LUNs are visible")
    for node_name in worker_nodes:
        wait_for_luns_visible(node_name, timeout=timeout)
    logger.info("The SAN LUNs are visible on all the worker nodes")


def get_fusion_access_filesystem():
    """
    Get the name of the IBM Storage Scale filesystem backing the storage class

    Falls back to deriving it from the storage class' 'volBackendFs' parameter
    through :py:func:`get_scale_filesystem_name` rather than a hardcoded
    default, the filesystem name is chosen at deployment time and does not
    always match the constant

    Returns:
        str: Name of the filesystem

    """
    return (
        config.ENV_DATA.get("fusion_access_filesystem") or get_scale_filesystem_name()
    )


def get_filesystem_mounted_nodes(exclude_nodes=None):
    """
    Get the nodes the IBM Storage Scale filesystem is currently mounted on.

    'mmlsmount <fs> -L' lists one line per node holding the mount, with the
    daemon node name in the second column. The node names of the Scale cluster
    match the OCP node names, so the short name is what gets returned.

    Args:
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command

    Returns:
        set: Names of the nodes the filesystem is mounted on

    """
    filesystem = get_fusion_access_filesystem()
    core_pod = get_scale_core_pod(exclude_nodes=exclude_nodes)
    out = core_pod.exec_cmd_on_pod(
        command=f"mmlsmount {filesystem} -L",
        container_name="gpfs",
        out_yaml_format=False,
    )

    # Lines look like '  10.1.160.212    compute-3  ', the header and the
    # summary line above them have no leading IP address
    mounted_nodes = set()
    for line in str(out).splitlines():
        fields = line.split()
        if len(fields) >= 2 and re.fullmatch(r"[\d]{1,3}(\.[\d]{1,3}){3}", fields[0]):
            mounted_nodes.add(fields[1].split(".")[0])

    logger.info(f"Filesystem {filesystem} is mounted on {sorted(mounted_nodes)}")
    return mounted_nodes


def wait_for_filesystem_unmounted(node_names, timeout=900, sleep_time=30):
    """
    Wait for the IBM Storage Scale filesystem to be unmounted on the given
    nodes.

    When the SAN disappears from under a node the GPFS daemon loses its NSDs
    and panics the filesystem on that node, which shows up as the node
    dropping out of the 'mmlsmount' list. That unmount is not instant, the
    daemon first retries the IO, so this polls.

    Args:
        node_names (list): Names of the nodes expected to lose the mount
        timeout (int): Time in seconds to wait for the unmount
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If the filesystem is still mounted on any of the
            nodes within the timeout

    """
    # 'get_filesystem_mounted_nodes' only has the short daemon node name to
    # read off 'mmlsmount', so the Kubernetes node names passed in here are
    # shortened the same way before comparing the two
    short_names = {name.split(".")[0] for name in node_names}
    logger.info(f"Waiting for the filesystem to be unmounted on {node_names}")
    try:
        for mounted_nodes in TimeoutSampler(
            timeout=timeout,
            sleep=sleep_time,
            func=get_filesystem_mounted_nodes,
            exclude_nodes=node_names,
        ):
            still_mounted = short_names & mounted_nodes
            if not still_mounted:
                logger.info(f"The filesystem is unmounted on {node_names}")
                return
            logger.info(
                f"The filesystem is still mounted on {sorted(still_mounted)}, waiting"
            )
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"The filesystem is still mounted on some of the nodes {node_names} "
            f"after {timeout} seconds, the storage outage did not reach the "
            f"Storage Scale cluster"
        )


def wait_for_filesystem_mounted(node_names, timeout=900, sleep_time=30):
    """
    Wait for the IBM Storage Scale filesystem to be mounted again on the given
    nodes.

    A node reports Ready, and its LUNs come back, well before the GPFS daemon
    has brought its NSDs back up and remounted the filesystem, so this is what
    tells a zone is actually usable again rather than merely powered on.

    Args:
        node_names (list): Names of the nodes expected to regain the mount
        timeout (int): Time in seconds to wait for the mount
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If the filesystem is not mounted on all the nodes
            within the timeout

    """
    # See the matching comment in 'wait_for_filesystem_unmounted' for why the
    # names are shortened before comparing against 'get_filesystem_mounted_nodes'
    short_names = {name.split(".")[0] for name in node_names}
    logger.info(f"Waiting for the filesystem to be mounted again on {node_names}")
    try:
        for mounted_nodes in TimeoutSampler(
            timeout=timeout, sleep=sleep_time, func=get_filesystem_mounted_nodes
        ):
            not_mounted = short_names - mounted_nodes
            if not not_mounted:
                logger.info(f"The filesystem is mounted again on {node_names}")
                return
            logger.info(
                f"The filesystem is not mounted yet on {sorted(not_mounted)}, waiting"
            )
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"The filesystem is not mounted on some of the nodes {node_names} "
            f"after {timeout} seconds, the recovered zone did not rejoin the "
            f"Storage Scale cluster"
        )


def create_workload_from_template(
    template_path, namespace, sc_name=None, teardown_factory=None
):
    """
    Create all the resources of a multi document workload template.

    Used for the Fusion Access busybox and file-uploader workloads, which are
    made up of a PVC, a Deployment and optionally a Service and a Route.

    Args:
        template_path (str): Path of the multi document workload template
        namespace (str): Namespace to create the resources in
        sc_name (str): Storage class to use for the PVC of the workload. The
            storage class defined in the template is used when not provided
        teardown_factory (function): Teardown factory to register the created
            resources with

    Returns:
        list: OCS objects representing the created resources, in the order
            they are defined in the template. PVCs are returned as PVC objects

    """
    created_resources = []
    for resource_data in templating.load_yaml(template_path, multi_document=True):
        resource_data["metadata"]["namespace"] = namespace
        is_pvc = resource_data["kind"] == constants.PVC
        if sc_name and is_pvc:
            resource_data["spec"]["storageClassName"] = sc_name

        resource_obj = helpers.create_resource(**resource_data)
        if is_pvc:
            # 'create_resource' hands back a generic OCS object, but the
            # teardown factory reads 'reclaim_policy' off every PVC it is
            # given and that property only exists on the PVC class
            resource_obj = PVC(**resource_data)
        if teardown_factory:
            teardown_factory(resource_obj)
        created_resources.append(resource_obj)
        logger.info(
            f"Created {resource_data['kind']} {resource_obj.name} in {namespace}"
        )

    return created_resources


def deploy_workload_and_wait(
    template_path,
    namespace,
    label,
    sc_name=None,
    teardown_factory=None,
    pvc_timeout=600,
    pod_timeout=600,
):
    """
    Create a workload from its template and wait for its PVC(s) to be Bound
    and its pod(s) to be Running before returning.

    Deploying every workload this way, one at a time, rather than creating
    them all first and waiting afterwards, means a workload that fails to
    come up is caught right where it was created instead of surfacing later
    as an unrelated looking timeout once every workload is already being
    waited on at once.

    Args:
        template_path (str): Path of the multi document workload template
        namespace (str): Namespace to create the resources in
        label (str): Label of the workload, used to wait for its pod(s)
        sc_name (str): Storage class to use for the PVC of the workload. The
            storage class defined in the template is used when not provided
        teardown_factory (function): Teardown factory to register the created
            resources with
        pvc_timeout (int): Time in seconds to wait for the PVC(s) to be Bound
        pod_timeout (int): Time in seconds to wait for the pod(s) to be Running

    Returns:
        list: OCS objects representing the created resources, same as
            'create_workload_from_template'

    """
    created_resources = create_workload_from_template(
        template_path=template_path,
        namespace=namespace,
        sc_name=sc_name,
        teardown_factory=teardown_factory,
    )
    for resource_obj in created_resources:
        if isinstance(resource_obj, PVC):
            logger.info(f"Waiting for PVC {resource_obj.name} to reach Bound state")
            helpers.wait_for_resource_state(
                resource_obj, state=constants.STATUS_BOUND, timeout=pvc_timeout
            )

    wait_for_workload_pods(labels=[label], namespace=namespace, timeout=pod_timeout)
    return created_resources


def get_running_workload_pods(label, namespace):
    """
    Get the pods of a workload that are running and not terminating.

    A pod on a node that is down keeps its Running status until the node
    controller evicts it, at which point it gets a deletion timestamp but stays
    Running because the kubelet is unreachable and cannot confirm it is gone.
    Both of those have to be filtered out when looking for a usable pod.

    Args:
        label (str): Label of the workload
        namespace (str): Namespace of the workload

    Returns:
        list: Pod objects of the running pods of the workload

    """
    running_pods = []
    for pod_data in get_pods_having_label(label=label, namespace=namespace):
        pod_obj = Pod(**pod_data)
        if (
            pod_obj.status() == constants.STATUS_RUNNING
            and pod_obj.get()["metadata"].get("deletionTimestamp") is None
        ):
            running_pods.append(pod_obj)

    return running_pods


@retry(UnexpectedBehaviour, tries=10, delay=30)
def get_workload_pod(label, namespace):
    """
    Get the single running pod of a Deployment based workload.

    Args:
        label (str): Label of the workload
        namespace (str): Namespace of the workload

    Returns:
        Pod: Pod object of the running workload pod

    Raises:
        UnexpectedBehaviour: If there is no running pod for the workload

    """
    running_pods = get_running_workload_pods(label=label, namespace=namespace)
    if not running_pods:
        raise UnexpectedBehaviour(f"No running pod found for the workload {label}")

    return running_pods[0]


def wait_for_workload_pods(labels, namespace, expected_count=None, timeout=600):
    """
    Wait for the pods of the given workloads to be in Running state

    Args:
        labels (list): Labels of the workloads to wait for
        namespace (str): Namespace of the workloads
        expected_count (int): Number of pods each workload is expected to have.
            When given, the pods are waited for to be recreated first. Needed
            after a node failure, where the replicas of the failed nodes are
            gone and waiting only on the surviving pods would pass instantly
        timeout (int): Time in seconds to wait for the pods to be running

    Raises:
        UnexpectedBehaviour: If a workload does not reach 'expected_count' pods

    """
    for label in labels:
        if expected_count is not None:
            if not wait_for_pods_by_label_count(
                label=label,
                expected_count=expected_count,
                namespace=namespace,
                timeout=timeout,
            ):
                raise UnexpectedBehaviour(
                    f"Workload {label} did not reach {expected_count} pods "
                    f"within {timeout} seconds"
                )
            pod_names = [
                pod_data["metadata"]["name"]
                for pod_data in get_pods_having_label(label=label, namespace=namespace)
            ]
        else:
            # No count given, just wait for at least one pod to exist. A pod
            # freshly created through 'create_workload_from_template' is not
            # immediate either, the Deployment controller takes a moment to
            # create it, so this cannot be a single, unretried lookup
            pod_names = []
            try:
                for pod_data_list in TimeoutSampler(
                    timeout=timeout,
                    sleep=10,
                    func=get_pods_having_label,
                    label=label,
                    namespace=namespace,
                ):
                    if pod_data_list:
                        pod_names = [
                            pod_data["metadata"]["name"] for pod_data in pod_data_list
                        ]
                        break
            except TimeoutExpiredError:
                pass

        if not pod_names:
            raise UnexpectedBehaviour(
                f"No pods found with label {label} in namespace {namespace} "
                f"within {timeout} seconds"
            )
        logger.info(
            f"Waiting for pod(s) {pod_names} of workload {label} to reach "
            f"Running state"
        )
        if not retry(CommandFailed, tries=6, delay=10)(wait_for_pods_to_be_running)(
            namespace=namespace, pod_names=pod_names, timeout=timeout
        ):
            raise UnexpectedBehaviour(
                f"Workload {label} pods {pod_names} did not reach Running state "
                f"within {timeout} seconds"
            )
        logger.info(f"Workload pods {pod_names} are running")


def _make_pod_sh_exec(pod_obj, container=None):
    """
    Build a function that runs a shell command on a pod, targeting a specific
    container when given.

    'exec_sh_cmd_on_pod' has no way to target a single container of a
    multi-container pod: it forwards an unknown 'container' kwarg straight
    down to 'subprocess.run', which rejects it. 'exec_cmd_on_pod' does support
    picking a container through 'container_name', but it runs its command
    argument directly rather than through a shell, so it cannot be given the
    same command string as-is, it has to be wrapped in 'sh -c' itself.

    Args:
        pod_obj (Pod): Pod object to run the command on
        container (str, optional): Container to target, uses the pod's only
            container when None

    Returns:
        function: Takes a shell command string and returns its stdout

    """
    if container:
        return lambda command: pod_obj.exec_cmd_on_pod(
            command=f"sh -c '{command}'",
            out_yaml_format=False,
            container_name=container,
        )
    return lambda command: pod_obj.exec_sh_cmd_on_pod(command=command, sh="sh")


def create_baseline_file(pod_obj, mount_path, container=None):
    """
    Write a file with random content into the volume of a workload and
    calculate its md5sum. The file is verified after the failure to make sure
    the data written before the failure is intact.

    Args:
        pod_obj (Pod): Pod object of the workload
        mount_path (str): Path the workload volume is mounted at
        container (str, optional): Target container name for multi-container pods

    Returns:
        str: md5sum of the file created

    """
    file_path = f"{mount_path}/{constants.FUSION_ACCESS_BASELINE_FILE}"
    if container is None and "file-uploader" in pod_obj.name:
        container = "file-generator"

    exec_sh = _make_pod_sh_exec(pod_obj, container)
    exec_sh(f"head -c 65536 /dev/urandom | od -An -x > {file_path} && sync")
    md5sum = exec_sh(f"md5sum {file_path}").split()[0]
    logger.info(f"Baseline file created at {file_path} with md5sum {md5sum}")
    return md5sum


def verify_baseline_file(pod_obj, mount_path, md5sum_before, container=None):
    """
    Verify the baseline file written before the failure is intact

    Args:
        pod_obj (Pod): Pod object of the workload
        mount_path (str): Path the workload volume is mounted at
        md5sum_before (str): md5sum of the file before the failure
        container (str, optional): Target container name for multi-container pods

    Raises:
        AssertionError: If the md5sum of the file has changed

    """
    file_path = f"{mount_path}/{constants.FUSION_ACCESS_BASELINE_FILE}"
    if container is None and "file-uploader" in pod_obj.name:
        container = "file-generator"

    exec_sh = _make_pod_sh_exec(pod_obj, container)
    md5sum_after = exec_sh(f"md5sum {file_path}").split()[0]
    assert md5sum_before == md5sum_after, (
        f"Data corruption detected in {pod_obj.name}! md5sum of {file_path} was "
        f"{md5sum_before} before the failure and is {md5sum_after} now"
    )
    logger.info(f"Data integrity verified for {pod_obj.name}, md5sum {md5sum_after}")


@retry((AssertionError, requests.RequestException), tries=10, delay=30)
def verify_route_accessible(route_name, namespace):
    """
    Verify the route of a workload responds.

    Note the file-uploader route uses edge TLS termination without an insecure
    policy, so it has to be accessed over https. Plain http is answered with a
    503 by the router by design.

    Args:
        route_name (str): Name of the route
        namespace (str): Namespace of the route

    Raises:
        AssertionError: If the route does not respond with 200

    """
    route_obj = OCP(kind=constants.ROUTE, namespace=namespace, resource_name=route_name)
    host = route_obj.get()["spec"]["host"]
    response = requests.get(f"https://{host}", verify=False, timeout=60)
    assert (
        response.status_code == 200
    ), f"Route https://{host} responded with {response.status_code}, expected 200"
    logger.info(f"Route https://{host} is accessible")


def verify_workload_moved_out_of_zone(
    label, namespace, zone, timeout=1200, sleep_time=30
):
    """
    Wait for the pod of a workload to be rescheduled out of a failed zone and
    verify it comes up in the surviving zone.

    This polls rather than checking once. The pods of an unreachable node are
    not evicted straight away, they keep their Running status and have no
    deletion timestamp until the default 5 minute
    'node.kubernetes.io/unreachable:NoExecute' toleration expires. Checking as
    soon as the nodes report NotReady therefore finds the original pod, still
    apparently healthy, on a node of the failed zone.

    Args:
        label (str): Label of the workload
        namespace (str): Namespace of the workload
        zone (str): Zone the workload is expected to move out of
        timeout (int): Time in seconds to wait for the pod to be running in the
            surviving zone. Has to comfortably exceed the 5 minute eviction
            toleration plus the time it takes to schedule and start the
            replacement pod
        sleep_time (int): Time in seconds between two checks

    Returns:
        Pod: Pod object of the workload running in the surviving zone

    Raises:
        UnexpectedBehaviour: If the failed zone is not a data zone, or if the
            workload has no running pod in the surviving data zone within the
            timeout

    """
    data_zones = get_data_zones()
    if zone not in data_zones:
        raise UnexpectedBehaviour(
            f"Failed zone {zone} is not one of the data zones {data_zones}"
        )
    # Match the surviving data zone explicitly rather than accepting any zone
    # that is not the failed one. The workloads have no scheduling constraint
    # keeping them off the arbiter node or off a node with no zone label, and
    # landing on either of those is not the failover this is verifying
    surviving_zone = next(data_zone for data_zone in data_zones if data_zone != zone)
    logger.info(f"Waiting for the workload {label} to run in zone {surviving_zone}")

    def _pod_in_surviving_zone():
        for pod_obj in get_running_workload_pods(label=label, namespace=namespace):
            node_name = get_pod_node(pod_obj).name
            node_zone = get_zone_of_node(node_name)
            if node_zone == surviving_zone:
                return pod_obj, node_name, node_zone
            logger.info(
                f"Workload {label} pod {pod_obj.name} is running on {node_name} "
                f"in zone {node_zone}, waiting for it to come up in "
                f"{surviving_zone}"
            )
        return None

    try:
        for result in TimeoutSampler(
            timeout=timeout, sleep=sleep_time, func=_pod_in_surviving_zone
        ):
            if result:
                pod_obj, node_name, node_zone = result
                logger.info(
                    f"Workload {label} moved to pod {pod_obj.name} on node "
                    f"{node_name} in zone {node_zone}"
                )
                return pod_obj
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"Workload {label} has no running pod in the surviving zone "
            f"{surviving_zone} after {timeout} seconds"
        )


def verify_vm_moved_out_of_zone(vm_obj, zone, timeout=1500, sleep_time=30):
    """
    Wait for a VM to be rescheduled out of a failed zone and verify it comes up
    in the surviving zone.

    Unlike the Deployment based workloads, the VM does not move on its own. Once
    the 5 minute 'node.kubernetes.io/unreachable' toleration expires the
    virt-launcher pod of the unreachable node is only marked for deletion and
    stays in Terminating state, as the kubelet that has to confirm the removal
    is down. The VM is not started elsewhere until that pod is gone, so the pod
    has to be force deleted.

    Args:
        vm_obj (VirtualMachine): VirtualMachine object
        zone (str): Zone the VM is expected to move out of
        timeout (int): Time in seconds to wait for the VM to be running in the
            surviving zone. Has to comfortably exceed the 5 minute eviction
            toleration plus the time it takes to schedule and boot the VM
        sleep_time (int): Time in seconds between two checks

    Returns:
        str: Name of the node of the surviving zone the VM is running on

    Raises:
        UnexpectedBehaviour: If the failed zone is not a data zone, or if the VM
            is not running in the surviving data zone within the timeout

    """
    data_zones = get_data_zones()
    if zone not in data_zones:
        raise UnexpectedBehaviour(
            f"Failed zone {zone} is not one of the data zones {data_zones}"
        )
    surviving_zone = next(data_zone for data_zone in data_zones if data_zone != zone)
    logger.info(f"Waiting for the VM {vm_obj.name} to run in zone {surviving_zone}")

    pod_ocp_obj = OCP(kind=constants.POD, namespace=vm_obj.namespace)

    def _force_delete_stuck_launcher_pods():
        for pod_data in get_pods_having_label(
            label=f"vm.kubevirt.io/name={vm_obj.name}", namespace=vm_obj.namespace
        ):
            if pod_data["metadata"].get("deletionTimestamp") is None:
                continue
            pod_name = pod_data["metadata"]["name"]
            node_name = pod_data["spec"].get("nodeName")
            if node_name and get_zone_of_node(node_name) == zone:
                logger.info(
                    f"virt-launcher pod {pod_name} is stuck in Terminating on "
                    f"node {node_name} of the failed zone {zone}, force deleting it"
                )
                try:
                    pod_ocp_obj.delete(resource_name=pod_name, force=True, wait=False)
                except CommandFailed as ex:
                    if "not found" not in str(ex).lower():
                        raise

    def _vm_node_in_surviving_zone():
        _force_delete_stuck_launcher_pods()
        try:
            vmi_obj = vm_obj.get_vmi_instance()
            if not vmi_obj.is_vmi_running():
                return None
            node_name = vmi_obj.node()
        except CommandFailed:
            # The VMI is gone while the VM is being started again
            return None
        node_zone = get_zone_of_node(node_name)
        if node_zone == surviving_zone:
            return node_name
        logger.info(
            f"VM {vm_obj.name} is reported running on node {node_name} in zone "
            f"{node_zone}, waiting for it to come up in {surviving_zone}"
        )
        return None

    try:
        for node_name in TimeoutSampler(
            timeout=timeout, sleep=sleep_time, func=_vm_node_in_surviving_zone
        ):
            if node_name:
                logger.info(
                    f"VM {vm_obj.name} moved to node {node_name} in zone "
                    f"{surviving_zone}"
                )
                return node_name
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"VM {vm_obj.name} is not running in the surviving zone "
            f"{surviving_zone} after {timeout} seconds"
        )


@retry((CommandFailed, AssertionError), tries=10, delay=30)
def verify_vm_fio_running(vm_obj):
    """
    Verify the continuous fio I/O started inside the VM is running

    Args:
        vm_obj (VirtualMachine): VirtualMachine object

    Raises:
        AssertionError: If the fio service of the VM is not running

    """
    assert check_fio_status(vm_obj), f"fio is not running inside the VM {vm_obj.name}"
    logger.info(f"fio is running inside the VM {vm_obj.name}")


def get_scale_filesystem_name():
    """
    Get the name of the IBM Storage Scale filesystem backing the Fusion Access
    storage class.

    Read from the 'volBackendFs' parameter of the storage class rather than
    hardcoded, the filesystem name is chosen at deployment time.

    Returns:
        str: Name of the Storage Scale filesystem, for example 'fs1'

    Raises:
        UnexpectedBehaviour: If the storage class has no 'volBackendFs'
            parameter

    """
    sc_name = get_fusion_access_storageclass()
    sc_data = OCP(kind=constants.STORAGECLASS, resource_name=sc_name).get()
    filesystem = sc_data.get("parameters", {}).get("volBackendFs")
    if not filesystem:
        raise UnexpectedBehaviour(
            f"Storage class {sc_name} has no 'volBackendFs' parameter, it does "
            f"not look like an IBM Storage Scale storage class"
        )
    logger.info(f"Storage class {sc_name} is backed by the filesystem {filesystem}")
    return filesystem


def get_scale_core_pod(exclude_nodes=None):
    """
    Get a running IBM Storage Scale core pod to run the 'mm' admin commands
    from.

    There is one core pod per node of the Scale cluster. A test that takes a
    node down must not try to exec into the core pod of that node, so the
    nodes that are expected to be unreachable are excluded.

    The pod is matched to a node through its 'spec.nodeName' rather than
    through its name. The core pods happen to be named after their node
    today, but relying on that would silently stop excluding anything if the
    naming ever changed, and the exec into the unreachable pod would then
    hang instead of failing.

    Args:
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used, typically the nodes that have been shut down

    Returns:
        Pod: Pod object of a running core pod

    Raises:
        UnexpectedBehaviour: If there is no usable core pod

    """
    exclude_nodes = exclude_nodes or []
    for pod_data in get_pods_having_label(
        label=constants.SCALE_CORE_POD_LABEL,
        namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
        statuses=[constants.STATUS_RUNNING],
    ):
        # Read the node and deletion timestamp off the data already fetched,
        # calling Pod.get() here would be an extra API call per pod. A pod on
        # an unreachable node keeps reporting 'Running' with a deletion
        # timestamp set until the kubelet confirms it is gone, so that alone
        # does not mean the pod is actually usable
        if (
            pod_data.get("metadata", {}).get("deletionTimestamp") is None
            and pod_data.get("spec", {}).get("nodeName") not in exclude_nodes
        ):
            return Pod(**pod_data)

    raise UnexpectedBehaviour(
        f"No running IBM Storage Scale core pod found outside of the nodes "
        f"{exclude_nodes}"
    )


def exec_scale_cmd(command, exclude_nodes=None, timeout=600):
    """
    Run an IBM Storage Scale 'mm' admin command from a core pod

    Args:
        command (str): The 'mm' command to run, without the path, for example
            'mmgetstate -a -Y'
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command
        timeout (int): Timeout in seconds for the command

    Returns:
        str: Raw output of the command

    """
    pod_obj = get_scale_core_pod(exclude_nodes=exclude_nodes)
    output = pod_obj.exec_cmd_on_pod(
        command=f"{constants.SCALE_MM_BIN_PATH}/{command}",
        container_name=constants.SCALE_CORE_CONTAINER,
        out_yaml_format=False,
        timeout=timeout,
    )
    return str(output)


def parse_scale_cmd_output(output):
    """
    Parse the colon delimited output of an 'mm' command run with '-Y'.

    The format is one 'HEADER' line naming the fields followed by one line per
    record, both using the same field positions. Captured (truncated below for
    width) from a real cluster running 'mmgetstate -a -Y': 'nodeName' is the
    long admin hostname, 'daemonShortName' is the short name matching the
    Kubernetes node name::

        mmgetstate::HEADER:...:nodeName:nodeNumber:state:quorum:nodesUp:...:daemonShortName:...
        mmgetstate::...:control-plane-0.admin...:1:active:3:5:...:control-plane-0:...

    The field positions differ between commands and between releases, so the
    indices are taken from the HEADER line instead of being hardcoded.

    Args:
        output (str): Raw output of an 'mm' command run with '-Y'

    Returns:
        list: One dict per record, mapping field name to value

    """
    header = None
    records = []
    for line in output.splitlines():
        fields = line.strip().split(":")
        if len(fields) < 3:
            continue
        if fields[2] == "HEADER":
            header = fields
            continue
        if header is None:
            continue
        records.append(
            {
                name: fields[index]
                for index, name in enumerate(header)
                if index < len(fields) and name not in ("", "HEADER", "reserved")
            }
        )

    return records


def get_scale_node_states(exclude_nodes=None):
    """
    Get the GPFS daemon state of every node of the Storage Scale cluster.

    A node that is unreachable is reported as 'unknown', one that is reachable
    but whose daemon has not joined the cluster as 'down', and a healthy node
    as 'active'.

    Args:
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command

    Returns:
        dict: Mapping of the short node name to its GPFS state

    """
    records = parse_scale_cmd_output(
        exec_scale_cmd("mmgetstate -a -Y", exclude_nodes=exclude_nodes)
    )
    node_states = {
        record["daemonShortName"]: record["state"]
        for record in records
        if record.get("daemonShortName")
    }
    logger.info(f"GPFS node states: {node_states}")
    return node_states


def verify_scale_quorum_maintained(exclude_nodes=None):
    """
    Verify the Storage Scale cluster still has a majority quorum.

    'mmgetstate' reports, on every record, how many quorum nodes are needed for
    a majority and how many are currently up, which is the authoritative answer
    from the daemon itself and is used here rather than counting nodes.

    Args:
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command

    Returns:
        tuple: Number of quorum nodes needed and number currently up

    Raises:
        UnexpectedBehaviour: If the output cannot be read
        AssertionError: If the cluster has lost its majority quorum

    """
    records = parse_scale_cmd_output(
        exec_scale_cmd("mmgetstate -a -Y", exclude_nodes=exclude_nodes)
    )
    if not records:
        raise UnexpectedBehaviour("'mmgetstate -a -Y' returned no record")

    quorum_needed = int(records[0]["quorum"])
    quorum_up = int(records[0]["nodesUp"])
    assert quorum_up >= quorum_needed, (
        f"The IBM Storage Scale cluster has lost its quorum, only {quorum_up} "
        f"quorum nodes are up and {quorum_needed} are needed for a majority"
    )
    logger.info(
        f"Storage Scale quorum is maintained, {quorum_up} quorum nodes are up "
        f"and {quorum_needed} are needed for a majority"
    )
    return quorum_needed, quorum_up


def get_nodes_with_filesystem_mounted(filesystem=None, exclude_nodes=None):
    """
    Get the nodes the Storage Scale filesystem is currently mounted on

    Args:
        filesystem (str): Name of the Storage Scale filesystem. Discovered from
            the storage class when not provided
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command

    Returns:
        list: Sorted names of the nodes the filesystem is mounted on

    """
    filesystem = filesystem or get_scale_filesystem_name()
    records = parse_scale_cmd_output(
        exec_scale_cmd(f"mmlsmount {filesystem} -L -Y", exclude_nodes=exclude_nodes)
    )
    mounted_on = sorted(
        record["nodeName"] for record in records if record.get("nodeName")
    )
    logger.info(f"Filesystem {filesystem} is mounted on {mounted_on}")
    return mounted_on


def get_scale_quorum_nodes():
    """
    Get the set of nodes currently holding the quorum role, as recorded by the
    CNSA operator on the Daemon CR.

    The operator moves the quorum role off a node whose daemon goes down, so
    that the configured number of quorum nodes stays available, and moves it
    back once the node returns. That makes this annotation, rather than the
    GPFS daemon state, the thing to check to decide whether a node has really
    rejoined the quorum.

    Returns:
        set: Short names of the nodes currently designated as quorum nodes

    """
    daemon_obj = OCP(
        kind=constants.SCALE_DAEMON_KIND,
        namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
        resource_name=constants.SCALE_DAEMON_NAME,
    )
    annotation = (
        daemon_obj.get()["metadata"]
        .get("annotations", {})
        .get(constants.SCALE_QUORUM_NODES_ANNOTATION, "")
    )
    quorum_nodes = {node for node in annotation.split(",") if node}
    logger.info(f"Storage Scale quorum nodes: {sorted(quorum_nodes)}")
    return quorum_nodes


def wait_for_scale_nodes_active(
    node_names, exclude_nodes=None, timeout=900, sleep_time=30
):
    """
    Wait for the GPFS daemon of the given nodes to reach the 'active' state

    Args:
        node_names (list): Short names of the nodes to wait for
        exclude_nodes (list): Names of the nodes whose core pod must not be
            used to run the command
        timeout (int): Time in seconds to wait for the nodes to become active
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If a node is not active within the timeout

    """

    def _nodes_active():
        node_states = get_scale_node_states(exclude_nodes=exclude_nodes)
        not_active = {
            name: node_states.get(name)
            for name in node_names
            if node_states.get(name) != constants.SCALE_NODE_STATE_ACTIVE
        }
        if not_active:
            logger.info(f"Waiting for the GPFS daemon of {not_active} to be active")
        return not not_active

    try:
        for is_active in TimeoutSampler(
            timeout=timeout, sleep=sleep_time, func=_nodes_active
        ):
            if is_active:
                logger.info(f"The GPFS daemon of the nodes {node_names} is active")
                return
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"The GPFS daemon of the nodes {node_names} did not become active "
            f"within {timeout} seconds"
        )


def wait_for_scale_quorum_nodes(expected_quorum_nodes, timeout=900, sleep_time=30):
    """
    Wait for the quorum node designation to match the given set.

    Used after a node that used to hold the quorum role comes back, to wait for
    the operator to move the role back onto it. The operator only does so once
    it has removed the 'gpfs-down-since' annotation from the node, which is
    well after the GPFS daemon of that node reports 'active', so this has to be
    waited for rather than checked straight away.

    Args:
        expected_quorum_nodes (set): Short names of the nodes expected to hold
            the quorum role
        timeout (int): Time in seconds to wait for the designation to match
        sleep_time (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If the quorum nodes do not match within the
            timeout

    """

    def _quorum_nodes_match():
        quorum_nodes = get_scale_quorum_nodes()
        if quorum_nodes != expected_quorum_nodes:
            logger.info(
                f"Quorum nodes are {sorted(quorum_nodes)}, waiting for them to "
                f"be {sorted(expected_quorum_nodes)}"
            )
        return quorum_nodes == expected_quorum_nodes

    try:
        for is_restored in TimeoutSampler(
            timeout=timeout, sleep=sleep_time, func=_quorum_nodes_match
        ):
            if is_restored:
                logger.info(
                    f"The quorum nodes are back to {sorted(expected_quorum_nodes)}"
                )
                return
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"The quorum nodes are still not {sorted(expected_quorum_nodes)} "
            f"after {timeout} seconds"
        )


def get_workload_placement(labels, namespace):
    """
    Get where the pods of the given workloads run, how often they have
    restarted, and their UID.

    Used by the arbiter failure test to assert the workloads were not disturbed
    at all. A pod that was evicted and recreated by a Deployment gets a new
    name, but the logwriter workload is a StatefulSet: a replacement pod keeps
    the same name and can land back on the same node with its restart count
    reset to 0, which would otherwise look identical to a pod that was never
    touched. The UID is unique to each pod object and changes on every
    recreation, so it is what actually catches that case.

    Args:
        labels (list): Labels of the workloads
        namespace (str): Namespace of the workloads

    Returns:
        dict: Mapping of the pod name to a tuple of its node name, the sum of
            the restart counts of its containers, and its UID

    """
    placement = {}
    for label in labels:
        for pod_obj in get_running_workload_pods(label=label, namespace=namespace):
            pod_data = pod_obj.get()
            restarts = sum(
                container.get("restartCount", 0)
                for container in pod_data["status"].get("containerStatuses", [])
            )
            placement[pod_obj.name] = (
                pod_data["spec"]["nodeName"],
                restarts,
                pod_data["metadata"]["uid"],
            )

    logger.info(f"Workload placement: {placement}")
    return placement
