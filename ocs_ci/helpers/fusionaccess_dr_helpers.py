"""
Helper functions for Fusion Access Metro-DR (MDR) test cases.

Fusion Access for SAN uses IBM Storage Scale as the underlying storage
technology, therefore a Fusion Access cluster has **no** CephCluster or
StorageCluster object. Any generic MDR helper that reaches out to Ceph (for
example ``ceph_health_check``) must not be used here. Everything else in
:mod:`ocs_ci.helpers.dr_helpers` is reused as-is.

The module is built around :class:`FusionAccessDRApp`, a thin uniform wrapper
around the different DR workload classes (CNV ApplicationSet VMs, CNV
Discovered Apps VMs, Recipe protected Discovered Apps and plain busybox
Deployment apps). The wrapper hides the per-workload-type differences in
placement names, DRPC location and relocate arguments so the test code can
drive every application through the exact same calls.

It also contains helpers to inspect and update the VolumeGroupReplication (VGR)
resources created by Ramen for IBM Storage Scale filesystems.
"""

import json
import logging

from ocs_ci.framework import config
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers.cnv_helpers import (
    cal_md5sum_vm,
    run_dd_io,
)
from ocs_ci.ocs import constants, defaults
from ocs_ci.ocs.dr.dr_workload import validate_data_integrity
from ocs_ci.ocs.exceptions import CommandFailed, ResourceNotFoundError
from ocs_ci.ocs.node import get_nodes_in_statuses, get_node_objs
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs.resources.pod import wait_for_pods_to_be_running
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import run_cmd

logger = logging.getLogger(__name__)

# Application categories handled by the Fusion Access Metro-DR test cases
APP_TYPE_APPSET_VM = "appset-vm"
APP_TYPE_DISCOVERED_VM = "discovered-vm"
APP_TYPE_DISCOVERED_RECIPE = "discovered-recipe"
APP_TYPE_BUSYBOX_SUBSCRIPTION = "busybox-subscription"
APP_TYPE_BUSYBOX_APPSET = "busybox-appset"

# Application categories backed by a CNV VirtualMachine
VM_APP_TYPES = (APP_TYPE_APPSET_VM, APP_TYPE_DISCOVERED_VM)

# Application categories protected as ODF Discovered (imperative) Apps
DISCOVERED_APP_TYPES = (APP_TYPE_DISCOVERED_VM, APP_TYPE_DISCOVERED_RECIPE)

# Application categories deployed through OpenShift GitOps ApplicationSets
APPSET_APP_TYPES = (APP_TYPE_APPSET_VM, APP_TYPE_BUSYBOX_APPSET)

# Metro-DR replicates synchronously, so the DRPolicy scheduling interval - which
# expresses the RPO - has to be zero for every protected application.
ZERO_RPO_SCHEDULING_INTERVALS = ("0m", "0")

# Name used to derive the file/script/pid paths of the continuously running
# VM IO loop (see start_continuous_vm_io)
CONTINUOUS_IO_SERVICE_NAME = "fusionaccess_dr_io"

# Paths used by the continuous IO loop inside the VM. The DR CNV workloads
# boot a Cirros guest, which has no package manager, no systemd and no
# qemu-guest-agent, so the generic fio/systemd based helpers in
# ocs_ci.helpers.cnv_helpers (used by other, non-DR CNV tests) cannot be
# reused here. A plain busybox-compatible shell loop with dd, backgrounded
# over SSH with nohup, is used instead - see _start_continuous_dd_io_loop.
CONTINUOUS_IO_SCRIPT_PATH = f"/tmp/{CONTINUOUS_IO_SERVICE_NAME}.sh"
CONTINUOUS_IO_PID_FILE = f"/tmp/{CONTINUOUS_IO_SERVICE_NAME}.pid"
CONTINUOUS_IO_LOG_PATH = f"/tmp/{CONTINUOUS_IO_SERVICE_NAME}.log"

# Number of 1KiB blocks written by dd for every data baseline file in a VM
DD_IO_BLOCK_COUNT = "10240"

# Resource kinds compared between relocation cycles to detect resource leaks
RESOURCE_LEAK_KINDS = (
    constants.PVC,
    constants.PV,
    constants.POD,
)

# Namespaces owned by Fusion Access that must stay healthy across relocations
FUSION_ACCESS_NAMESPACES = (defaults.FUSION_ACCESS_NAMESPACE,)


class FusionAccessDRApp:
    """
    Uniform view over a single DR protected application.

    The Fusion Access Metro-DR test cases protect four different kinds of
    application at the same time. Each underlying workload class exposes its
    placement name under a different attribute and needs slightly different
    arguments when a DR action is triggered. This wrapper normalises all of
    that so callers can treat every application identically.
    """

    def __init__(self, workload, app_type):
        """
        Args:
            workload (DRWorkload): Deployed workload instance
            app_type (str): One of the ``APP_TYPE_*`` module constants

        Raises:
            ValueError: If an unknown application type is passed

        """
        known_app_types = (
            APP_TYPE_APPSET_VM,
            APP_TYPE_DISCOVERED_VM,
            APP_TYPE_DISCOVERED_RECIPE,
            APP_TYPE_BUSYBOX_SUBSCRIPTION,
            APP_TYPE_BUSYBOX_APPSET,
        )
        if app_type not in known_app_types:
            raise ValueError(
                f"Unknown application type '{app_type}', expected one of {known_app_types}"
            )
        self.workload = workload
        self.app_type = app_type

    def __repr__(self):
        return f"{self.app_type}/{self.name}"

    @property
    def name(self):
        """
        str: Human readable application name used in log messages

        """
        return getattr(self.workload, "workload_name", None) or self.placement_name

    @property
    def namespace(self):
        """
        str: Namespace the application workload runs in

        """
        return self.workload.workload_namespace

    @property
    def is_vm(self):
        """
        bool: True when the application is backed by a CNV VirtualMachine

        """
        return self.app_type in VM_APP_TYPES

    @property
    def is_discovered_app(self):
        """
        bool: True when the application is protected as a Discovered App

        """
        return self.app_type in DISCOVERED_APP_TYPES

    @property
    def workload_type(self):
        """
        str: Workload type understood by :mod:`ocs_ci.helpers.dr_helpers`

        """
        if self.is_discovered_app:
            return constants.DISCOVERED_APPS
        if self.app_type in APPSET_APP_TYPES:
            return constants.APPLICATION_SET
        return constants.SUBSCRIPTION

    @property
    def placement_name(self):
        """
        str: Placement name of the application

        """
        if self.is_discovered_app:
            return self.workload.discovered_apps_placement_name
        if self.app_type == APP_TYPE_APPSET_VM:
            return self.workload.cnv_workload_placement_name
        if self.app_type == APP_TYPE_BUSYBOX_APPSET:
            return self.workload.appset_placement_name
        return self.workload.sub_placement_name

    @property
    def drpc_namespace(self):
        """
        str: Namespace holding the DRPC of the application on the hub cluster

        """
        if self.is_discovered_app:
            return constants.DR_OPS_NAMESPACE
        if self.app_type in APPSET_APP_TYPES:
            return constants.GITOPS_CLUSTER_NAMESPACE
        return self.namespace

    @property
    def drpc_name(self):
        """
        str: Name of the DRPC protecting the application

        """
        if self.is_discovered_app:
            return self.placement_name
        return f"{self.placement_name}-drpc"

    @property
    def vrg_name(self):
        """
        str: VolumeReplicationGroup name, only meaningful for Discovered Apps

        """
        return self.placement_name if self.is_discovered_app else ""

    @property
    def vm_obj(self):
        """
        obj: VirtualMachine object of the application, None for non VM apps

        """
        return getattr(self.workload, "vm_obj", None)

    @property
    def vm_username(self):
        """
        str: SSH user of the VM, None for non VM applications

        """
        return getattr(self.workload, "vm_username", None)


def get_app_drpc(app):
    """
    Build the DRPC object of the given application.

    Note that instantiating a DRPC switches the active context to the hub
    cluster, so callers that care about the current context must restore it.

    Args:
        app (FusionAccessDRApp): Application to fetch the DRPC for

    Returns:
        DRPC: DRPC object of the application

    """
    return DRPC(namespace=app.drpc_namespace, resource_name=app.drpc_name)


def get_app_primary_cluster(app):
    """
    Get the cluster the application is currently running on.

    Args:
        app (FusionAccessDRApp): Application to query

    Returns:
        str: Name of the current primary managed cluster

    """
    return dr_helpers.get_current_primary_cluster_name(
        namespace=app.namespace,
        workload_type=app.workload_type,
        discovered_apps=app.is_discovered_app,
        resource_name=app.drpc_name,
    )


def get_app_secondary_cluster(app):
    """
    Get the cluster the application would be relocated to.

    Args:
        app (FusionAccessDRApp): Application to query

    Returns:
        str: Name of the current secondary managed cluster

    """
    return dr_helpers.get_current_secondary_cluster_name(
        namespace=app.namespace,
        workload_type=app.workload_type,
        discovered_apps=app.is_discovered_app,
        resource_name=app.drpc_name,
    )


def switch_to_app_primary(app):
    """
    Switch the active context to the cluster the application runs on.

    Every command that talks to a workload - ``virtctl ssh`` into a VM or
    ``oc exec`` into a pod - runs against the active context, so the context
    has to follow the application as it moves between the sites.

    Args:
        app (FusionAccessDRApp): Application to switch the context to

    Returns:
        str: Name of the cluster the context was switched to

    """
    primary_cluster = get_app_primary_cluster(app)
    config.switch_to_cluster_by_name(primary_cluster)
    return primary_cluster


def _start_continuous_dd_io_loop(vm_obj, file_path, size, interval, username=None):
    """
    Launch a never ending dd based IO loop on a VM, detached from the SSH
    session with ``nohup`` so it keeps running after that session ends.

    This does not survive the VM being recreated, which is what happens on
    every relocation - Cirros has no systemd (or any other init system) to
    restart it on boot, so the loop has to be relaunched with this function
    again after every relocation. See :func:`start_continuous_vm_io`.

    Args:
        vm_obj (obj): The virtual machine object.
        file_path (str): Full path of the file the loop repeatedly overwrites.
        size (str): Number of 1KiB blocks dd writes on every iteration.
        interval (int): Seconds to sleep between iterations.
        username (str, optional): SSH username, see :func:`verify_continuous_vm_io`.

    """
    loop_script = (
        "while true; do "
        f"dd if=/dev/urandom of={file_path} bs=1024 count={size} 2>/dev/null; "
        f"sleep {interval}; "
        "done"
    )
    vm_obj.run_ssh_cmd(
        f"printf '%s' '{loop_script}' > {CONTINUOUS_IO_SCRIPT_PATH}",
        username=username,
    )
    vm_obj.run_ssh_cmd(
        f"nohup sh {CONTINUOUS_IO_SCRIPT_PATH} > {CONTINUOUS_IO_LOG_PATH} 2>&1 & "
        f"echo $! > {CONTINUOUS_IO_PID_FILE}",
        username=username,
    )


def _check_continuous_dd_io_status(vm_obj, username=None):
    """
    Check whether the loop started by :func:`_start_continuous_dd_io_loop` is
    still running.

    Args:
        vm_obj (obj): The virtual machine object.
        username (str, optional): SSH username, see :func:`verify_continuous_vm_io`.

    Returns:
        bool: True if the loop's process is still alive, False otherwise

    """
    output = vm_obj.run_ssh_cmd(
        f"kill -0 $(cat {CONTINUOUS_IO_PID_FILE}) && echo RUNNING",
        username=username,
    )
    return "RUNNING" in output


def start_continuous_vm_io(apps, size=DD_IO_BLOCK_COUNT, interval=5):
    """
    Start a never ending dd based IO workload inside every VM based application.

    The loop is backgrounded with ``nohup`` so it keeps running after this
    function's SSH session ends, keeping the cluster under load. It does not
    survive the VM being recreated, which happens on every relocation, so
    this has to be called again after every relocation, not just once before
    the first one - see :func:`_start_continuous_dd_io_loop`.

    Args:
        apps (list): List of FusionAccessDRApp instances
        size (str): Number of 1KiB blocks dd writes on every loop iteration
        interval (int): Seconds to sleep between loop iterations

    """
    vm_apps = [app for app in apps if app.is_vm]
    logger.info(f"Starting continuous IO on {len(vm_apps)} VM based applications")
    with config.RunWithConfigContext(config.cur_index):
        for app in vm_apps:
            switch_to_app_primary(app)
            logger.info(f"Starting continuous dd IO loop on VM of application {app}")
            _start_continuous_dd_io_loop(
                vm_obj=app.vm_obj,
                file_path=f"/{CONTINUOUS_IO_SERVICE_NAME}.dat",
                size=size,
                interval=interval,
                username=app.vm_username,
            )


def verify_continuous_vm_io(apps, stage):
    """
    Verify the continuous dd IO workload is still running inside every VM.

    The VM username is passed explicitly. Letting it be looked up from the VM
    spec would run an ``oc`` query bound to the cluster the VM object was built
    against, which after a relocation is the cluster the VM no longer runs on.

    Args:
        apps (list): List of FusionAccessDRApp instances
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If the IO workload is not running on one of the VMs

    """
    with config.RunWithConfigContext(config.cur_index):
        for app in [app for app in apps if app.is_vm]:
            switch_to_app_primary(app)
            try:
                io_running = _check_continuous_dd_io_status(
                    vm_obj=app.vm_obj,
                    username=app.vm_username,
                )
            except CommandFailed as ex:
                # kill -0 exits non zero when the loop's process is gone
                logger.error(
                    f"Could not read the status of the {CONTINUOUS_IO_SERVICE_NAME} "
                    f"IO loop on VM {app.workload.vm_name} of application {app}: {ex}"
                )
                io_running = False
            logger.assertion(
                f"Continuous IO after {stage}: app={app}, vm={app.workload.vm_name}, "
                f"running={io_running}"
            )
            assert io_running, (
                f"Continuous IO is not running on VM {app.workload.vm_name} of "
                f"application {app} after {stage}"
            )


class DataBaseline:
    """
    Records the data written to the protected applications and its checksums.

    A new file is written to every VM based application at each stage of the
    test and its MD5 checksum is remembered. All previously recorded files are
    re-verified after every relocation, which makes a silent corruption of
    older data detectable and not only of the data written last.

    The busybox Deployment applications maintain their own hash file while they
    run, so for those applications only the namespace is tracked and the
    verification is delegated to
    :func:`ocs_ci.ocs.dr.dr_workload.validate_data_integrity`.
    """

    def __init__(self):
        # file path inside the VM -> {application name: md5 checksum}
        self.vm_checksums = {}

    @property
    def tracked_files(self):
        """
        list: File paths that have been written and checksummed so far

        """
        return list(self.vm_checksums)

    def add_data(self, apps, file_path, size=DD_IO_BLOCK_COUNT):
        """
        Write a new file to every VM based application and record its checksum.

        Args:
            apps (list): List of FusionAccessDRApp instances
            file_path (str): Full path of the file to write inside the VMs
            size (str): Number of 1KiB blocks written by dd inside the VM

        """
        vm_apps = [app for app in apps if app.is_vm]
        logger.info(
            f"Writing {file_path} on {len(vm_apps)} VM based applications and "
            f"recording its checksum"
        )
        checksums = {}
        with config.RunWithConfigContext(config.cur_index):
            for app in vm_apps:
                switch_to_app_primary(app)
                checksums[app.name] = run_dd_io(
                    vm_obj=app.vm_obj,
                    file_path=file_path,
                    size=size,
                    username=app.vm_username,
                    verify=True,
                )
                logger.info(
                    f"Checksum recorded: app={app}, file={file_path}, "
                    f"md5={checksums[app.name]}"
                )
        self.vm_checksums[file_path] = checksums

    def verify(self, apps, stage):
        """
        Re-verify every recorded checksum and the busybox hash files.

        Args:
            apps (list): List of FusionAccessDRApp instances
            stage (str): Test stage the check runs at, used in log messages

        Raises:
            AssertionError: On any checksum mismatch

        """
        with config.RunWithConfigContext(config.cur_index):
            for app in apps:
                switch_to_app_primary(app)
                if not app.is_vm:
                    logger.info(
                        f"Verifying hash file of application {app} after {stage}"
                    )
                    validate_data_integrity(app.namespace)
                    continue
                for file_path, checksums in self.vm_checksums.items():
                    current_md5 = cal_md5sum_vm(
                        vm_obj=app.vm_obj,
                        file_path=file_path,
                        username=app.vm_username,
                    )
                    expected_md5 = checksums[app.name]
                    logger.assertion(
                        f"Data integrity after {stage}: app={app}, file={file_path}, "
                        f"expected={expected_md5}, actual={current_md5}, "
                        f"match={expected_md5 == current_md5}"
                    )
                    assert expected_md5 == current_md5, (
                        f"Data corruption detected after {stage} on application {app}: "
                        f"checksum of {file_path} changed from {expected_md5} to {current_md5}"
                    )


def verify_app_resources_created(app, timeout=1800):
    """
    Wait for all workload resources of the application on the current cluster.

    Args:
        app (FusionAccessDRApp): Application to verify
        timeout (int): Time in seconds to wait for the resources

    """
    dr_helpers.wait_for_all_resources_creation(
        app.workload.workload_pvc_count,
        app.workload.workload_pod_count,
        app.namespace,
        timeout=timeout,
        discovered_apps=app.is_discovered_app,
        vrg_name=app.vrg_name,
    )
    if app.is_vm:
        dr_helpers.wait_for_cnv_workload(
            vm_name=app.workload.vm_name,
            namespace=app.namespace,
            phase=constants.STATUS_RUNNING,
        )


def verify_app_resources_deleted(app, timeout=1800):
    """
    Wait for all workload resources of the application to vanish from the
    current cluster.

    Args:
        app (FusionAccessDRApp): Application to verify
        timeout (int): Time in seconds to wait for the deletion

    """
    dr_helpers.wait_for_all_resources_deletion(
        namespace=app.namespace,
        timeout=timeout,
        discovered_apps=app.is_discovered_app,
        vrg_name=app.vrg_name,
        skip_vrg_check=app.is_discovered_app,
    )


def cleanup_released_pvs(apps):
    """
    Delete every PV left Released in the namespace of every app, on the
    current cluster, working around a known IBM Storage Scale CSI driver bug.

    The CSI provisioner's DeleteVolume call for a PV backed by a global VGR's
    external replication always fails with "unable to get filesystem Name for
    FsUUID", so the PV is left Released forever after its PVC is deleted
    instead of being garbage collected. The known workaround is to strip the
    PV's finalizers and delete it directly.

    Args:
        apps (list): List of FusionAccessDRApp instances

    """
    namespaces = {app.namespace for app in apps}
    pv_ocp = OCP(kind=constants.PV)
    pvs = pv_ocp.get(dont_raise=True, silent=True) or {}
    for pv in pvs.get("items", []):
        claim_ref = pv.get("spec", {}).get("claimRef") or {}
        if claim_ref.get("namespace") not in namespaces:
            continue
        if pv.get("status", {}).get("phase") != constants.STATUS_RELEASED:
            continue
        pv_name = pv["metadata"]["name"]
        # Re-check right before acting: the CSI provisioner keeps retrying
        # DeleteVolume in the background and may succeed on its own between
        # listing PVs above and getting here, so the PV may already be gone
        # or no longer Released by now: This is known bug in CNSA and until we get it using the WA
        current_pv = pv_ocp.get(resource_name=pv_name, dont_raise=True, silent=True)
        if not current_pv:
            logger.info(f"PV {pv_name} is already gone; skipping")
            continue
        if current_pv.get("status", {}).get("phase") != constants.STATUS_RELEASED:
            logger.info(f"PV {pv_name} is no longer Released; skipping")
            continue
        logger.info(
            f"PV {pv_name} ({claim_ref.get('namespace')}/{claim_ref.get('name')}) "
            f"is stuck Released due to a known CNSA bug; stripping its "
            f"finalizers and deleting it"
        )
        run_cmd(  # IgnoreDeprecation
            f"oc patch pv {pv_name} --type=merge "
            f'-p \'{{"metadata":{{"finalizers":null}}}}\''
        )
        run_cmd(
            f"oc delete pv {pv_name} --wait=false --ignore-not-found"
        )  # IgnoreDeprecation


def initiate_relocate_app(app):
    """
    Patch the DRPC of a single application to Relocate, without waiting for
    it to complete.

    Every application protected in a Fusion Access Metro-DR cycle shares the
    same underlying IBM Storage Scale filesystem/global VGR, which only
    relocates once every DRPC referencing it has been patched to Relocate -
    waiting for one application's DRPC to settle before patching the next
    would deadlock forever. Use :func:`relocate_dr_apps`, which calls this for
    every application first and only then waits for each DRPC to settle.

    Args:
        app (FusionAccessDRApp): Application to initiate the relocation of

    Returns:
        tuple: (old primary cluster name, new primary cluster name, DRPC object)

    """
    old_primary = get_app_primary_cluster(app)
    target_cluster = get_app_secondary_cluster(app)
    logger.info(f"Relocating application {app}: {old_primary} -> {target_cluster}")

    relocate_kwargs = dict(
        preferred_cluster=target_cluster,
        namespace=app.namespace,
        workload_type=app.workload_type,
        workload_placement_name=app.placement_name,
        wait_for_relocate=False,
    )
    if app.is_discovered_app:
        relocate_kwargs.update(
            discovered_apps=True,
            old_primary=old_primary,
            workload_instance=app.workload,
        )
    drpc_obj = dr_helpers.relocate(**relocate_kwargs)
    return old_primary, target_cluster, drpc_obj


def relocate_dr_apps(apps, cycle):
    """
    Run one complete relocation cycle for every protected application.

    Every application's DRPC is patched to Relocate first; only once all of
    them have been patched does this wait for each to reach the Relocating
    phase - see :func:`initiate_relocate_app` for why. Discovered Apps are not
    reconciled by ACM: Ramen parks their DRPC progression at
    WaitForUserToCleanUp until the test removes the resources from the old
    primary, which ``dr_helpers.do_discovered_apps_cleanup()`` does (without
    waiting for it to complete). That cleanup has to run before waiting for
    the Relocating phase below, not after, since the DRPC can never reach it
    otherwise. Just like the Relocate patches, the deletion is triggered for
    every Discovered App first and only then waited on (via
    :func:`verify_app_resources_deleted`, further below): all of them share
    the same underlying replication, which only demotes once every
    application's resources have been deleted from the old primary, so
    waiting on one before the rest have even been deleted would deadlock.

    Before verifying resources are gone from the old primary, and again
    before verifying they are running on the new primary, every global VGR
    there is also confirmed to have reached the role CNSA sets on it (its
    ``spec.replicationState`` and ``dr-state`` label - see
    :func:`verify_vgr_labels`) and then patched with
    :func:`update_vgr_status_state` on CNSA's behalf - see that function's
    docstring for why skipping this step leaves the PVCs stuck Terminating
    forever. Only after the old primary's VGR is confirmed Secondary are its
    applications' resources waited on to actually disappear, which is also
    what unblocks the Discovered Apps' deletion triggered above - waiting on
    it any earlier would hit the same deadlock. The resources are then
    verified to be gone from the cluster it came from and to be running on
    the cluster it moved to, and the DRPC is verified to settle in the
    ``Completed`` progression state.

    Args:
        apps (list): List of FusionAccessDRApp instances
        cycle (int): Relocation cycle number, used in log messages

    Returns:
        str: Name of the cluster the applications are running on afterwards

    """
    old_primary = get_app_primary_cluster(apps[0])
    new_primary = get_app_secondary_cluster(apps[0])
    logger.info(
        f"Relocation cycle {cycle}: relocating {len(apps)} applications from "
        f"{old_primary} to {new_primary}"
    )
    drpc_objs = {}
    for app in apps:
        app_old_primary, app_new_primary, drpc_obj = initiate_relocate_app(app)
        assert (app_old_primary, app_new_primary) == (old_primary, new_primary), (
            f"Application {app} is not placed like the other protected applications, "
            f"it was relocated from {app_old_primary} to {app_new_primary} while the "
            f"rest moved from {old_primary} to {new_primary}"
        )
        drpc_objs[app] = drpc_obj

    logger.info(
        f"Relocation cycle {cycle}: running post relocate cleanup on {old_primary}"
    )
    discovered_apps = [app for app in apps if app.is_discovered_app]
    for app in discovered_apps:
        # Waits for the DRPC's WaitForUserToCleanUp progression itself, then
        # triggers removal of the application's resources from old_primary,
        # without waiting for it to complete - see the docstring above for
        # why every Discovered App's deletion must be triggered before any of
        # them are waited on.
        dr_helpers.do_discovered_apps_cleanup(
            drpc_name=app.placement_name,
            old_primary=old_primary,
            workload_namespace=app.workload.workload_namespace,
            workload_dir=app.workload.workload_dir,
            vrg_name=app.workload.discovered_apps_placement_name,
            wait_for_completion=False,
        )
    logger.info(
        f"Relocation cycle {cycle}: waiting for every DRPC to reach the Relocating phase"
    )
    for app, drpc_obj in drpc_objs.items():
        logger.info(
            f"Wait for {constants.DRPC}: {drpc_obj.resource_name} to reach "
            f"{constants.STATUS_RELOCATING} phase"
        )
        drpc_obj.wait_for_phase(constants.STATUS_RELOCATING, timeout=1200, sleep=15)

    verify_drpc_relocate_consensus(apps, new_primary)

    logger.info(
        f"Relocation cycle {cycle}: unblocking VGR secondary transition on {old_primary}"
    )
    config.switch_to_cluster_by_name(old_primary)
    for vgr in get_global_vgrs():
        vgr_name = vgr["metadata"]["name"]
        retry(AssertionError, tries=10, delay=5, backoff=1)(
            _assert_vgr_spec_replication_state
        )(vgr_name, constants.VGR_STATE_SECONDARY)
        retry(AssertionError, tries=40, delay=15, backoff=1)(verify_vgr_labels)(
            vgr_name, dr_state="unmounted", dr_primary=None
        )
        update_vgr_status_state(vgr_name, state=constants.VGR_STATE_SECONDARY)
        verify_vgr_replication_state(vgr_name, constants.VGR_STATE_SECONDARY)

    logger.info(
        f"Relocation cycle {cycle}: verifying resources are removed from {old_primary}"
    )
    for app in apps:
        verify_app_resources_deleted(app)
    cleanup_released_pvs(apps)

    logger.info(
        f"Relocation cycle {cycle}: unblocking VGR primary transition on {new_primary}"
    )
    config.switch_to_cluster_by_name(new_primary)
    for vgr in get_global_vgrs():
        vgr_name = vgr["metadata"]["name"]
        retry(AssertionError, tries=40, delay=15, backoff=1)(
            verify_vgr_replication_state
        )(vgr_name, constants.VGR_STATE_PRIMARY)
        retry(AssertionError, tries=40, delay=15, backoff=1)(verify_vgr_labels)(
            vgr_name, dr_state="active", dr_primary=None
        )

    logger.info(
        f"Relocation cycle {cycle}: verifying applications are running on {new_primary}"
    )
    for app in apps:
        verify_app_resources_created(app)
    verify_vrg_data_conditions(apps, stage=f"relocation {cycle}")

    verify_relocate_completed(apps, cycle)
    verify_vgr_roles(new_primary, old_primary, stage=f"relocation {cycle}")
    return new_primary


def verify_relocate_completed(apps, cycle):
    """
    Verify the DRPC of every application reports a completed relocation.

    Args:
        apps (list): List of FusionAccessDRApp instances
        cycle (int): Relocation cycle number, used in log messages

    Raises:
        AssertionError: If a DRPC does not reach the Completed progression

    """
    with config.RunWithAcmConfigContext():
        for app in apps:
            drpc_obj = get_app_drpc(app)
            logger.info(
                f"Waiting for DRPC {drpc_obj.resource_name} of application {app} to "
                f"complete relocation cycle {cycle}"
            )
            drpc_obj.wait_for_progression_status(
                status=constants.STATUS_COMPLETED, timeout=900
            )


def verify_rpo_zero(apps, stage, verify_policy_interval=True):
    """
    Verify RPO=0 is preserved for every protected application.

    Metro-DR replicates synchronously, therefore a zero RPO is expressed by a
    DRPolicy scheduling interval of ``0m`` combined with a DRPC that reports
    both ``PeerReady`` and ``ClusterDataProtected``. The scheduling interval
    is static configuration shared by every application using the same
    DRPolicy, so it is verified once per DRPolicy and only when requested. The
    two DRPC conditions are dynamic and are verified for every application on
    every call.

    Args:
        apps (list): List of FusionAccessDRApp instances
        stage (str): Test stage the check runs at, used in log messages
        verify_policy_interval (bool): Verify the DRPolicy scheduling interval
            (once per DRPolicy). Needed only once, before the relocations

    Raises:
        AssertionError: If RPO=0 is not preserved for one of the applications

    """
    verified_policies = set()
    with config.RunWithAcmConfigContext():
        for app in apps:
            drpc_obj = get_app_drpc(app)
            if verify_policy_interval and drpc_obj.drpolicy not in verified_policies:
                scheduling_interval = drpc_obj.drpolicy_obj.get()["spec"][
                    "schedulingInterval"
                ]
                logger.assertion(
                    f"RPO check after {stage}: drpolicy={drpc_obj.drpolicy}, "
                    f"schedulingInterval={scheduling_interval}, zero_rpo="
                    f"{scheduling_interval in ZERO_RPO_SCHEDULING_INTERVALS}"
                )
                assert scheduling_interval in ZERO_RPO_SCHEDULING_INTERVALS, (
                    f"RPO=0 is not preserved after {stage}: DRPolicy "
                    f"{drpc_obj.drpolicy} has a scheduling interval of "
                    f"{scheduling_interval} instead of 0m"
                )
                verified_policies.add(drpc_obj.drpolicy)
            drpc_obj.wait_for_peer_ready_status()
            drpc_obj.wait_for_clusterdataprotected_status()


def _get_condition_status(resource, condition_type):
    """
    Get the status of a condition of a resource.

    Args:
        resource (dict): Resource to inspect
        condition_type (str): Condition type, e.g. ``Mounted``

    Returns:
        str: Condition status (``True``/``False``) or None if it is missing

    """
    for condition in (resource.get("status") or {}).get("conditions") or []:
        if condition.get("type") == condition_type:
            return condition.get("status")
    return None


def verify_drpc_relocate_consensus(apps, target_cluster):
    """
    Verify the DRPCs of all applications agree on the Relocate action and on
    its target cluster.

    Applications backed by the same global VGR share one filesystem, so the
    relocation only progresses when all their DRPCs request the same action
    towards the same cluster.

    Args:
        apps (list): List of FusionAccessDRApp instances
        target_cluster (str): Cluster the applications are relocated to

    Raises:
        AssertionError: If a DRPC requests a different action or target

    """
    with config.RunWithAcmConfigContext():
        for app in apps:
            spec = get_app_drpc(app).get()["spec"]
            action, preferred_cluster = spec.get("action"), spec.get("preferredCluster")
            logger.assertion(
                f"DRPC consensus: app={app}, action={action}, "
                f"preferredCluster={preferred_cluster}, expected="
                f"{constants.ACTION_RELOCATE}/{target_cluster}"
            )
            assert (action, preferred_cluster) == (
                constants.ACTION_RELOCATE,
                target_cluster,
            ), (
                f"DRPC of application {app} requests {action}/{preferred_cluster}, "
                f"expected {constants.ACTION_RELOCATE}/{target_cluster}"
            )


# Accepted ``scale.spectrum.ibm.com/dr-state`` VGR label values, compared case
# insensitively, per VGR role: the filesystem is mounted on the primary site and
# unmounted on the secondary site.
VGR_ROLE_DR_STATES = {
    constants.VGR_STATE_PRIMARY: ("mounted", "active"),
    constants.VGR_STATE_SECONDARY: ("unmounted", "passive"),
}


@retry(AssertionError, tries=10, delay=30, backoff=1)
def verify_vgr_roles(primary_cluster, secondary_cluster, stage):
    """
    Verify the IBM Storage Scale DR state of every global VGR on both sites.

    On the primary site the VGR is Primary (``spec.replicationState`` and
    ``status.state``), its ``dr-state`` label says mounted and the Filesystem
    reports the ``Mounted`` condition. On the secondary site the VGR is
    Secondary, the ``dr-state`` label says unmounted and the Filesystem is not
    mounted. After a relocation the ``dr-primary`` label of the Filesystem and
    of its LocalDisks is ``relocated`` on the old primary and points at the
    local cluster on the new primary. CNSA sets these asynchronously after the
    DRPC progression, hence the retry.

    Args:
        primary_cluster (str): Name of the cluster expected to be Primary
        secondary_cluster (str): Name of the cluster expected to be Secondary
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If a VGR, Filesystem or LocalDisk is not in the state
            expected for its role

    """
    with config.RunWithConfigContext(config.cur_index):
        for cluster_name, role in (
            (primary_cluster, constants.VGR_STATE_PRIMARY),
            (secondary_cluster, constants.VGR_STATE_SECONDARY),
        ):
            config.switch_to_cluster_by_name(cluster_name)
            vgrs = get_global_vgrs()
            assert vgrs, f"No global VGR found on cluster {cluster_name} after {stage}"
            for vgr in vgrs:
                vgr_name = vgr["metadata"]["name"]
                fs_name = vgr["spec"]["volumeGroupReplicationClassName"]
                verify_vgr_replication_state(vgr_name, role)

                dr_state = (vgr["metadata"].get("labels") or {}).get(
                    constants.VGR_DR_STATE_LABEL
                )
                assert (dr_state or "").lower() in VGR_ROLE_DR_STATES[role], (
                    f"VGR {vgr_name} on {cluster_name} ({role}) has "
                    f"{constants.VGR_DR_STATE_LABEL}={dr_state!r} after {stage}, "
                    f"expected one of {VGR_ROLE_DR_STATES[role]}"
                )

                filesystem = OCP(
                    kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND,
                    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
                ).get(resource_name=fs_name)
                mounted = (
                    _get_condition_status(
                        filesystem, constants.SCALE_FS_CONDITION_MOUNTED
                    )
                    == "True"
                )
                logger.assertion(
                    f"Filesystem {fs_name} on {cluster_name} ({role}) after {stage}: "
                    f"mounted={mounted}"
                )
                assert mounted == (role == constants.VGR_STATE_PRIMARY), (
                    f"Filesystem {fs_name} on {cluster_name} ({role}) has "
                    f"mounted={mounted} after {stage}"
                )

                localdisks = (
                    OCP(
                        kind=constants.IBM_STORAGE_SCALE_LOCALDISK_KIND,
                        namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
                    )
                    .get(selector=f"{constants.SCALE_LOCALDISK_FS_LABEL}={fs_name}")
                    .get("items", [])
                )
                assert (
                    localdisks
                ), f"No LocalDisk of filesystem {fs_name} found on {cluster_name}"
                for resource in [filesystem] + localdisks:
                    name = resource["metadata"]["name"]
                    dr_primary = (resource["metadata"].get("labels") or {}).get(
                        constants.VGR_DR_PRIMARY_LABEL
                    )
                    relocated = dr_primary == constants.VGR_DR_PRIMARY_RELOCATED
                    logger.assertion(
                        f"{resource['kind']} {name} on {cluster_name} ({role}) after "
                        f"{stage}: {constants.VGR_DR_PRIMARY_LABEL}={dr_primary}"
                    )
                    assert dr_primary and (
                        relocated == (role == constants.VGR_STATE_SECONDARY)
                    ), (
                        f"{resource['kind']} {name} on {cluster_name} ({role}) has "
                        f"{constants.VGR_DR_PRIMARY_LABEL}={dr_primary!r} after "
                        f"{stage}: expected 'relocated' on the secondary and the "
                        f"local cluster id on the primary"
                    )


def verify_relocation_prerequisites(apps, source_cluster, recovery_cluster):
    """
    Verify the state expected before the first Relocate: the workloads run on
    the source cluster, whose global VGRs are Primary and whose VRGs are
    DataReady and DataProtected.

    The recovery cluster has no global VGR at all at this point - CNSA only
    creates it once a Relocate/Failover actually moves a workload there, so
    unlike ``verify_vgr_roles`` (which runs after a relocation has happened)
    this does not check the recovery cluster's VGR state.

    Args:
        apps (list): List of FusionAccessDRApp instances
        source_cluster (str): Name of the cluster the workloads run on
        recovery_cluster (str): Name of the cluster the workloads move to

    Raises:
        AssertionError: If a VGR or VRG is not in the expected state

    """
    with config.RunWithConfigContext(config.cur_index):
        for cluster_name, role in ((source_cluster, constants.VGR_STATE_PRIMARY),):
            config.switch_to_cluster_by_name(cluster_name)
            vgrs = get_global_vgrs()
            assert vgrs, f"No global VGR found on cluster {cluster_name}"
            for vgr in vgrs:
                verify_vgr_replication_state(vgr["metadata"]["name"], role)
            if role == constants.VGR_STATE_PRIMARY:
                verify_vrg_data_conditions(apps, stage="workload deployment")


@retry(AssertionError, tries=10, delay=30, backoff=1)
def verify_vrg_data_conditions(apps, stage):
    """
    Verify the VRG of every application on the current cluster reports
    ``DataReady`` and ``DataProtected``, which Ramen sets once the VGR is
    Primary and the PVCs are usable.

    Args:
        apps (list): List of FusionAccessDRApp instances
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If a VRG is missing or a condition is not True

    """
    for app in apps:
        vrg_ocp = OCP(
            kind=constants.VOLUME_REPLICATION_GROUP,
            namespace=(
                constants.DR_OPS_NAMESPACE if app.is_discovered_app else app.namespace
            ),
        )
        vrgs = (
            [vrg_ocp.get(resource_name=app.vrg_name)]
            if app.vrg_name
            else vrg_ocp.get().get("items", [])
        )
        assert vrgs, f"No VRG found for application {app} after {stage}"
        for vrg in vrgs:
            for condition_type in ("DataReady", "DataProtected"):
                status = _get_condition_status(vrg, condition_type)
                logger.assertion(
                    f"VRG {vrg['metadata']['name']} of application {app} after "
                    f"{stage}: {condition_type}={status}"
                )
                assert status == "True", (
                    f"VRG {vrg['metadata']['name']} of application {app} has "
                    f"{condition_type}={status} after {stage}"
                )


def collect_resource_snapshot(apps, cluster_names):
    """
    Count the workload resources of every application on both managed clusters.

    The counts are summed over the managed clusters so that the snapshot does
    not depend on which site currently hosts the applications. Comparing two
    snapshots taken at the same point of a relocation cycle therefore shows
    resources that were left behind on a site.

    Args:
        apps (list): List of FusionAccessDRApp instances
        cluster_names (list): Names of the managed clusters to inspect

    Returns:
        dict: Mapping of ``(namespace, kind)`` to the total resource count

    """
    snapshot = {}
    with config.RunWithConfigContext(config.cur_index):
        for cluster_name in cluster_names:
            config.switch_to_cluster_by_name(cluster_name)
            for app in apps:
                for kind in RESOURCE_LEAK_KINDS:
                    count = dr_helpers.get_resource_count(kind, app.namespace)
                    key = (app.namespace, kind)
                    snapshot[key] = snapshot.get(key, 0) + count
                    logger.debug(
                        f"Resource count: cluster={cluster_name}, "
                        f"namespace={app.namespace}, kind={kind}, count={count}"
                    )
    return snapshot


def verify_no_resource_leaks(baseline_snapshot, current_snapshot, stage):
    """
    Compare two resource snapshots and fail on any resource left behind.

    Args:
        baseline_snapshot (dict): Snapshot taken before the relocation cycles
        current_snapshot (dict): Snapshot taken after the relocation cycles
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If any namespace holds more resources than the baseline

    """
    leaked = {
        key: (baseline_snapshot.get(key, 0), count)
        for key, count in current_snapshot.items()
        if count > baseline_snapshot.get(key, 0)
    }
    logger.assertion(
        f"Resource leak check after {stage}: compared "
        f"{len(current_snapshot)} namespace/kind counters, leaked={len(leaked)}"
    )
    assert not leaked, (
        f"Resource leak detected after {stage}. The following "
        f"namespace/kind counters grew (expected, actual): {leaked}"
    )


def verify_system_stability(cluster_names, stage):
    """
    Verify both Fusion Access managed clusters are healthy.

    Fusion Access clusters have no CephCluster, so cluster health is asserted
    through the node readiness, the FusionAccess CR phase and the pods of the
    Fusion Access namespaces.

    Args:
        cluster_names (list): Names of the managed clusters to verify
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If one of the managed clusters is not healthy

    """
    # Imported here on purpose, ocs_ci.deployment imports back into
    # ocs_ci.helpers and a module level import would be circular.
    from ocs_ci.deployment.fusion_access import fusion_access_status_check

    with config.RunWithConfigContext(config.cur_index):
        for cluster_name in cluster_names:
            config.switch_to_cluster_by_name(cluster_name)
            logger.info(f"Verifying stability of managed cluster {cluster_name}")

            all_nodes = get_node_objs()
            not_ready_nodes = get_nodes_in_statuses(
                [
                    constants.NODE_NOT_READY,
                    constants.NODE_NOT_READY_SCHEDULING_DISABLED,
                ],
                node_objs=all_nodes,
            )
            logger.assertion(
                f"Node readiness after {stage}: cluster={cluster_name}, "
                f"total={len(all_nodes)}, not_ready={len(not_ready_nodes)}"
            )
            assert not not_ready_nodes, (
                f"Managed cluster {cluster_name} has nodes which are not ready after "
                f"{stage}: {[node.name for node in not_ready_nodes]}"
            )

            fusion_access_status_check()

            for namespace in FUSION_ACCESS_NAMESPACES:
                pods_running = wait_for_pods_to_be_running(
                    namespace=namespace,
                    timeout=900,
                    skip_for_status=[constants.STATUS_COMPLETED],
                )
                logger.assertion(
                    f"Fusion Access pods after {stage}: cluster={cluster_name}, "
                    f"namespace={namespace}, all_running={pods_running}"
                )
                assert pods_running, (
                    f"Not all pods of namespace {namespace} are running on managed "
                    f"cluster {cluster_name} after {stage}"
                )


def verify_workloads_healthy(apps, stage):
    """
    Verify every protected application is up and serving IO.

    Args:
        apps (list): List of FusionAccessDRApp instances
        stage (str): Test stage the check runs at, used in log messages

    """
    with config.RunWithConfigContext(config.cur_index):
        for app in apps:
            switch_to_app_primary(app)
            verify_app_resources_created(app)
    verify_continuous_vm_io(apps, stage)


def get_global_vgrs(namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get all global VolumeGroupReplication (VGR) resources of a namespace.

    Args:
        namespace (str): Namespace to look for the VGRs in

    Returns:
        list: VGR resources (dicts) whose name starts with ``global-``

    """
    vgr_ocp = OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace)
    vgrs = [
        vgr
        for vgr in vgr_ocp.get().get("items", [])
        if vgr["metadata"]["name"].startswith(constants.GLOBAL_VGR_PREFIX)
    ]
    logger.info(
        f"Found {len(vgrs)} global VGR(s) in namespace {namespace}: "
        f"{[vgr['metadata']['name'] for vgr in vgrs]}"
    )
    return vgrs


def get_vgr_name_by_fs_name(fs_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get the name of the global VGR backing a filesystem.

    The filesystem is matched against ``spec.volumeGroupReplicationClassName``
    of the global VGRs (for example ``lg1``).

    Args:
        fs_name (str): Name of the FileSystem, e.g. ``lg1``
        namespace (str): Namespace to look for the VGR in

    Returns:
        str: Name of the VGR, e.g. ``global-aaa8300a-6a9715fb``

    Raises:
        ResourceNotFoundError: If no global VGR exists for the filesystem

    """
    for vgr in get_global_vgrs(namespace):
        if vgr["spec"].get("volumeGroupReplicationClassName") == fs_name:
            vgr_name = vgr["metadata"]["name"]
            logger.info(f"VGR {vgr_name} belongs to filesystem {fs_name}")
            return vgr_name
    raise ResourceNotFoundError(
        f"No global VGR found for filesystem {fs_name} in namespace {namespace}"
    )


def get_vgr(vgr_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get a VolumeGroupReplication resource.

    Args:
        vgr_name (str): Name of the VGR
        namespace (str): Namespace of the VGR

    Returns:
        dict: The VGR resource

    """
    return OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace).get(
        resource_name=vgr_name
    )


def get_vgr_replication_state(
    vgr_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE
):
    """
    Get the current replication state (``spec.replicationState``) of a VGR.

    Args:
        vgr_name (str): Name of the VGR
        namespace (str): Namespace of the VGR

    Returns:
        str: Replication state as set in the spec, e.g. ``secondary``, or an
            empty string if the VGR has no ``spec.replicationState``

    """
    state = (get_vgr(vgr_name, namespace).get("spec") or {}).get(
        "replicationState"
    ) or ""
    logger.info(f"VGR {vgr_name} replication state: {state}")
    return state


def _assert_vgr_spec_replication_state(vgr_name, state):
    """
    Assert a VGR's ``spec.replicationState`` matches ``state``, for use with
    :func:`ocs_ci.utility.retry.retry` while CNSA/Ramen propagate the role
    requested by the DRPC action into the VGR's spec.

    Args:
        vgr_name (str): Name of the VGR
        state (str): Expected replicationState, Primary or Secondary

    Raises:
        AssertionError: If spec.replicationState does not match yet

    """
    actual = get_vgr_replication_state(vgr_name)
    assert (
        actual.lower() == state.lower()
    ), f"VGR {vgr_name} spec.replicationState is {actual!r}, not {state} yet"


def _normalize_vgr_state(state):
    """
    Map a VGR state to its canonical spelling, ignoring the case.

    Args:
        state (str): State to normalize, e.g. ``primary`` or ``Secondary``

    Returns:
        str: ``Primary`` or ``Secondary``

    Raises:
        AssertionError: If the state is not a valid VGR state

    """
    for valid_state in constants.VGR_VALID_STATES:
        if str(state).lower() == valid_state.lower():
            return valid_state
    raise AssertionError(f"State {state!r} not in {constants.VGR_VALID_STATES}")


def verify_vgr_replication_state(
    vgr_name, state, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE
):
    """
    Verify that ``spec.replicationState`` and ``status.state`` of a VGR both
    match the state passed by the test (comparison is case insensitive).

    Args:
        vgr_name (str): Name of the VGR
        state (str): Expected state, Primary or Secondary
        namespace (str): Namespace of the VGR

    Raises:
        AssertionError: If the passed state is invalid or does not match

    """
    state = _normalize_vgr_state(state)
    vgr = get_vgr(vgr_name, namespace)
    spec_state = (vgr.get("spec") or {}).get("replicationState") or ""
    status_state = (vgr.get("status") or {}).get("state") or ""
    logger.info(
        f"VGR {vgr_name}: spec.replicationState={spec_state}, "
        f"status.state={status_state}, expected={state}"
    )
    assert (
        spec_state.lower() == state.lower()
    ), f"VGR {vgr_name} spec.replicationState is {spec_state!r}, expected {state!r}"
    assert (
        status_state.lower() == state.lower()
    ), f"VGR {vgr_name} status.state is {status_state!r}, expected {state!r}"


def verify_vgr_labels(
    vgr_name,
    dr_state,
    dr_primary=constants.VGR_DR_PRIMARY_RELOCATED,
    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
):
    """
    Verify the IBM Storage Scale DR labels of a VGR.

    Args:
        vgr_name (str): Name of the VGR
        dr_state (str): Expected value of the ``scale.spectrum.ibm.com/dr-state``
            label, one of Unmounting, Unmounted, recovering, Active, passive
        dr_primary (str): Expected value of the
            ``scale.spectrum.ibm.com/dr-primary`` label. Defaults to
            ``relocated``. Pass None to skip checking this label, for DR
            lifecycle phases where it holds a different value.
        namespace (str): Namespace of the VGR

    Raises:
        AssertionError: If dr_state is invalid, or a label is missing or does
            not match

    """
    assert (
        dr_state in constants.VGR_VALID_DR_STATES
    ), f"dr-state {dr_state!r} not in {constants.VGR_VALID_DR_STATES}"
    labels = (get_vgr(vgr_name, namespace).get("metadata") or {}).get("labels") or {}
    logger.info(f"VGR {vgr_name} labels: {labels}")
    actual_dr_state = labels.get(constants.VGR_DR_STATE_LABEL)
    assert actual_dr_state == dr_state, (
        f"VGR {vgr_name} label {constants.VGR_DR_STATE_LABEL} is "
        f"{actual_dr_state!r}, expected {dr_state!r}"
    )
    if dr_primary is not None:
        actual_dr_primary = labels.get(constants.VGR_DR_PRIMARY_LABEL)
        assert actual_dr_primary == dr_primary, (
            f"VGR {vgr_name} label {constants.VGR_DR_PRIMARY_LABEL} is "
            f"{actual_dr_primary!r}, expected {dr_primary!r}"
        )


def update_vgr_status_state(
    vgr_name,
    state=constants.VGR_STATE_SECONDARY,
    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
):
    """
    Update ``status.state`` of a VGR through the status subresource, using::

        oc patch VolumeGroupReplication <name> -n <namespace> \\
            --subresource status --type merge -p '{"status": {"state": "Secondary"}}'

    The command is run through :class:`OCP`, so it goes to the cluster of the
    current context in a multicluster run.

    ``csi-addons-controller-manager`` is the controller that normally
    reconciles a VGR's status once CNSA confirms, through the ``dr-state``
    label (see :func:`verify_vgr_labels`), that a site is prepared for a new
    role. It is scaled to 0 replicas in this environment, so that
    confirmation never reaches Ramen, which then never clears the
    ``pvc-vr-protection`` finalizer of the PVCs backed by the VGR, leaving
    them stuck Terminating forever. Until CNSA/that controller handles this
    itself, the test has to patch the status subresource manually on its
    behalf - call this only after :func:`verify_vgr_labels` has confirmed
    CNSA actually prepared the site for the role being set here.

    Args:
        vgr_name (str): Name of the VGR
        state (str): State to set, Primary or Secondary, in any case
            (default Secondary)
        namespace (str): Namespace of the VGR

    """
    state = _normalize_vgr_state(state)
    patch = json.dumps({"status": {"state": state}})
    logger.info(f"Setting status.state of VGR {vgr_name} to {state}")
    OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace).exec_oc_cmd(
        f"patch {constants.VOLUME_GROUP_REPLICATION} {vgr_name} "
        f"--subresource status --type merge -p '{patch}'",
        out_yaml_format=False,
    )
