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
resources created by Ramen for IBM Storage Scale filesystems, and to bring a
freshly deployed Fusion Access pair to the state a Metro-DR test needs:
filesystem and disks healthy, the replication of the filesystem handed over to
the SAN, and the recovery data copied from the primary site to the peer.
"""

import glob
import json
import logging
import os
import shlex
import shutil
import stat
import tarfile
import tempfile

from ocs_ci.framework import config
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers.cnv_helpers import (
    cal_md5sum_vm,
    run_dd_io,
)
from ocs_ci.ocs import constants, defaults
from ocs_ci.ocs.dr.dr_workload import validate_data_integrity
from ocs_ci.ocs.exceptions import CommandFailed, ResourceNotFoundError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs.utils import get_non_acm_cluster_config
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import (
    TimeoutSampler,
    download_with_retries,
    exec_cmd,
    run_cmd,
)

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
# Logged by the loop to CONTINUOUS_IO_LOG_PATH whenever a dd write fails, so a
# failed write is distinguishable from one that simply never ran - see
# _check_continuous_dd_io_status
CONTINUOUS_IO_WRITE_FAILED_MARKER = "FUSIONACCESS_DR_IO_WRITE_FAILED"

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
    # dd's own stderr is suppressed since on a successful write it is either
    # empty or just a noisy transfer summary, depending on the dd flavor the
    # guest OS ships (BusyBox dd has no ``status=`` flag to silence that). A
    # failed write is instead reported through its own exit status, logged as
    # an explicit, dd-flavor independent marker that
    # _check_continuous_dd_io_status greps for.
    loop_script = (
        "while true; do "
        f"dd if=/dev/urandom of={file_path} bs=1024 count={size} 2>/dev/null "
        f"|| echo {CONTINUOUS_IO_WRITE_FAILED_MARKER}; "
        f"sleep {interval}; "
        "done"
    )
    # A VM recreated by a relocation reports Running (see wait_for_cnv_workload
    # in verify_app_resources_created) before its guest OS has finished booting
    # and started sshd, so the first run_ssh_cmd below can be issued too early.
    vm_obj.wait_for_ssh_connectivity(username=username)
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
    still running and its writes are actually succeeding.

    The loop's shell process stays alive even when every one of its dd writes
    fails (ENOSPC, a storage outage, ...), since the loop never checks dd's
    exit status before sleeping and looping again. Confirming the process is
    alive is therefore not enough - the log it writes to is also checked for
    the failure marker logged by a failed write.

    Args:
        vm_obj (obj): The virtual machine object.
        username (str, optional): SSH username, see :func:`verify_continuous_vm_io`.

    Returns:
        bool: True if the loop's process is alive and no write has failed

    """
    # Two separate commands, not one joined by ";" or "()" grouping: run_ssh_cmd
    # prepends "sudo " to the whole string by default, and sudo needs a real
    # command name right after it, not shell grouping syntax.
    proc_output = vm_obj.run_ssh_cmd(
        f"kill -0 $(cat {CONTINUOUS_IO_PID_FILE}) 2>/dev/null "
        f"&& echo PROC_ALIVE || echo PROC_DEAD",
        username=username,
    )
    log_output = vm_obj.run_ssh_cmd(
        f"grep -q {CONTINUOUS_IO_WRITE_FAILED_MARKER} {CONTINUOUS_IO_LOG_PATH} "
        f"2>/dev/null && echo DD_WRITE_FAILED || echo DD_WRITE_OK",
        username=username,
    )
    if "DD_WRITE_FAILED" in log_output:
        logger.error(
            f"Continuous IO loop on VM {vm_obj.name} logged at least one "
            f"failed write in {CONTINUOUS_IO_LOG_PATH}: {log_output}"
        )
        return False
    return "PROC_ALIVE" in proc_output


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
        try:
            run_cmd(  # IgnoreDeprecation
                f"oc patch pv {pv_name} --type=merge "
                f'-p \'{{"metadata":{{"finalizers":null}}}}\''
            )
        except CommandFailed as ex:
            if "NotFound" in str(ex):
                logger.info(
                    f"PV {pv_name} was deleted before its finalizers could be "
                    f"patched; nothing left to do"
                )
                continue
            raise
        run_cmd(
            f"oc delete pv {pv_name} --wait=false --ignore-not-found"
        )  # IgnoreDeprecation


def failover_apps(apps):
    """
    Fail over every protected application to the secondary site at once.

    Every application protected in a Fusion Access Metro-DR cycle shares the
    same underlying IBM Storage Scale filesystem/global VGR, which only
    promotes the secondary site to Primary once every DRPC referencing it has
    requested Failover - waiting for one application's DRPC to reach the
    FailedOver phase before patching the next would deadlock forever if the
    primary site is down (see :func:`ocs_ci.helpers.dr_helpers.failover`'s
    ``wait_for_failover``). Every DRPC is therefore patched to Failover first,
    and only then are they waited on - the same pattern used by
    :func:`relocate_dr_apps` for Relocate.

    Once every DRPC reaches the FailedOver phase, this verifies the global
    VGR(s) on the recovery site were created and promoted to Primary (both
    spec and status, set by CNSA automatically) with the filesystem mounted,
    and that every application's resources are running there.

    Args:
        apps (list): List of FusionAccessDRApp instances

    Returns:
        str: Name of the cluster the applications failed over to

    """
    old_primary = get_app_primary_cluster(apps[0])
    recovery_cluster = get_app_secondary_cluster(apps[0])
    logger.info(
        f"Failing over {len(apps)} applications from {old_primary} to "
        f"{recovery_cluster}"
    )

    drpc_objs = {}
    for app in apps:
        logger.info(f"Initiating failover of application {app} to {recovery_cluster}")
        failover_kwargs = dict(
            failover_cluster=recovery_cluster,
            namespace=app.namespace,
            workload_type=app.workload_type,
            workload_placement_name=app.placement_name,
            skip_odf_cli_validation=True,
            wait_for_failover=False,
        )
        if app.is_discovered_app:
            failover_kwargs.update(
                discovered_apps=True,
                old_primary=old_primary,
            )
        drpc_objs[app] = dr_helpers.failover(**failover_kwargs)

    logger.info(
        f"Waiting for every DRPC to reach the {constants.STATUS_FAILEDOVER} phase"
    )
    for app, drpc_obj in drpc_objs.items():
        drpc_obj.wait_for_phase(constants.STATUS_FAILEDOVER, timeout=360, sleep=10)

    logger.info(
        f"Verifying the global VGR(s) on {recovery_cluster} were promoted to Primary"
    )
    config.switch_to_cluster_by_name(recovery_cluster)
    vgrs = get_global_vgrs()
    assert vgrs, f"No global VGR found on {recovery_cluster} after the failover"
    for vgr in vgrs:
        vgr_name = vgr["metadata"]["name"]
        fs_name = vgr["spec"]["volumeGroupReplicationClassName"]
        retry(AssertionError, tries=40, delay=15, backoff=1)(
            verify_vgr_replication_state
        )(vgr_name, constants.VGR_STATE_PRIMARY)
        retry(AssertionError, tries=40, delay=15, backoff=1)(verify_vgr_labels)(
            vgr_name, dr_state="active", dr_primary=None
        )
        mounted = is_filesystem_mounted(fs_name)
        logger.assertion(
            f"Filesystem {fs_name} on {recovery_cluster} after failover: "
            f"mounted={mounted}"
        )
        assert mounted, (
            f"Filesystem {fs_name} on {recovery_cluster} is not mounted after "
            f"the failover"
        )

    logger.info(
        f"Verifying all application resources are running on {recovery_cluster}"
    )
    for app in apps:
        verify_app_resources_created(app)

    logger.info(
        f"Verifying every DRPC reports the {constants.STATUS_CLEANING_UP} progression"
    )
    # Progression cannot reach Completed yet - that requires old_primary's
    # resources to be cleaned up, which requires it to be reachable again
    # (see cleanup_old_primary_after_failover()) - but it should still have
    # moved past the FailedOver phase into this pending cleanup state,
    # confirming Ramen is proceeding as expected rather than stuck elsewhere.
    for app, drpc_obj in drpc_objs.items():
        drpc_obj.wait_for_progression_status(
            status=constants.STATUS_CLEANING_UP, timeout=300, sleep=10
        )

    return recovery_cluster


def cleanup_old_primary_after_failover(apps, old_primary):
    """
    Demote the old primary site after a failover and clean up its resources.

    Must be called only once old_primary is reachable again (e.g. once its
    nodes are back up after a Failover test that had powered it down).

    Every application protected in a Fusion Access Metro-DR cycle shares the
    same underlying IBM Storage Scale filesystem/global VGR, which only
    demotes once every Discovered App's resources have been deleted from
    old_primary - the deletion is therefore triggered for every Discovered
    App first, without waiting for it to complete, before any of them are
    waited on - the same pattern used by :func:`relocate_dr_apps`.

    RamenDR/CNSA then demote the global VGR(s) on old_primary to Secondary;
    their status.state is patched manually (the csi-addons-controller-manager
    is scaled to 0 in this environment - see :func:`update_vgr_status_state`)
    and the filesystem is confirmed to unmount. Finally, every application's
    resources are confirmed removed from old_primary and the Released PVs
    left behind by a known CNSA bug are cleaned up.

    Args:
        apps (list): List of FusionAccessDRApp instances
        old_primary (str): Name of the cluster that was primary before the
            failover

    """
    discovered_apps = [app for app in apps if app.is_discovered_app]

    logger.info(f"Triggering the Discovered Apps cleanup on {old_primary}")
    for app in discovered_apps:
        # wait_for_completion=False: every Discovered App here shares the
        # same underlying global VGR/filesystem, which only demotes once
        # every application's resources have been deleted from old_primary -
        # waiting on one before the rest have even been triggered would
        # deadlock. See relocate_dr_apps() for the same pattern.
        dr_helpers.do_discovered_apps_cleanup(
            drpc_name=app.placement_name,
            old_primary=old_primary,
            workload_namespace=app.workload.workload_namespace,
            workload_dir=app.workload.workload_dir,
            vrg_name=app.workload.discovered_apps_placement_name,
            wait_for_completion=False,
        )

    logger.info(
        f"Verifying RamenDR demotes the global VGR(s) on {old_primary} to "
        f"Secondary and that the filesystem unmounts"
    )
    config.switch_to_cluster_by_name(old_primary)
    for vgr in get_global_vgrs():
        vgr_name = vgr["metadata"]["name"]
        fs_name = vgr["spec"]["volumeGroupReplicationClassName"]
        retry(AssertionError, tries=40, delay=15, backoff=1)(
            assert_vgr_spec_replication_state
        )(vgr_name, constants.VGR_STATE_SECONDARY)
        retry(AssertionError, tries=40, delay=15, backoff=1)(verify_vgr_labels)(
            vgr_name, dr_state="unmounted", dr_primary=None
        )
        logger.info(
            f"Manually set status.state of VGR {vgr_name} on {old_primary} "
            f"to Secondary"
        )
        update_vgr_status_state(vgr_name, state=constants.VGR_STATE_SECONDARY)
        verify_vgr_replication_state(vgr_name, constants.VGR_STATE_SECONDARY)
        mounted = is_filesystem_mounted(fs_name)
        logger.assertion(
            f"Filesystem {fs_name} on {old_primary} after failover: "
            f"mounted={mounted}"
        )
        assert not mounted, (
            f"Filesystem {fs_name} on {old_primary} is still mounted after "
            f"it was demoted to Secondary"
        )

    logger.info(f"Verifying that the applications have been deleted from {old_primary}")
    for app in apps:
        verify_app_resources_deleted(app)
    cleanup_released_pvs(apps)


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
        # The ODF CLI's "dr validate application" targets Ceph/ODF based DR,
        # which has nothing to check on a Fusion Access Metro-DR cluster
        # (IBM Storage Scale). wait_for_relocate=False already makes
        # dr_helpers.relocate() return before it would reach that call, and
        # the Fusion Access ENV_DATA conf also sets skip_odf_cli_validation
        # globally, but passing it explicitly here keeps this correct even if
        # either of those changes, instead of relying on it implicitly.
        skip_odf_cli_validation=True,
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
            assert_vgr_spec_replication_state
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

    verify_drpc_progression_completed(apps, stage=f"relocation {cycle}")
    verify_vgr_roles(new_primary, old_primary, stage=f"relocation {cycle}")
    return new_primary


def verify_drpc_progression_completed(apps, stage):
    """
    Verify the DRPC of every application reports the Completed progression.

    Used both after a Relocate and after a Failover's old-primary cleanup -
    either way Ramen only reaches Completed once it is done moving/cleaning up
    an application, so the check and its wording stay generic rather than
    implying one or the other.

    Args:
        apps (list): List of FusionAccessDRApp instances
        stage (str): Test stage the check runs at, used in log messages

    Raises:
        AssertionError: If a DRPC does not reach the Completed progression

    """
    with config.RunWithAcmConfigContext():
        for app in apps:
            drpc_obj = get_app_drpc(app)
            logger.info(
                f"Waiting for DRPC {drpc_obj.resource_name} of application {app} to "
                f"reach the Completed progression after {stage}"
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


def assert_vgr_spec_replication_state(vgr_name, state):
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


def _unmet_conditions(resource, expected_conditions):
    """
    Get the conditions of a resource that are not True yet.

    Args:
        resource (dict): Resource to inspect
        expected_conditions (list): Condition types expected to be True

    Returns:
        list: Condition types that are missing or not True, each as a
            ``<type>=<status>`` string so the caller can log what is wrong

    """
    conditions = {
        condition.get("type"): condition.get("status")
        for condition in (resource.get("status") or {}).get("conditions") or []
    }
    return [
        f"{condition_type}={conditions.get(condition_type, 'missing')}"
        for condition_type in expected_conditions
        if conditions.get(condition_type) != "True"
    ]


def get_filesystem_names(namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the names of the IBM Storage Scale filesystems of the cluster of the
    current context.

    Args:
        namespace (str): Namespace of the filesystems

    Returns:
        list: Names of the filesystems

    """
    # dont_raise, the recovery cluster of a fresh setup has the Scale CRDs but
    # no filesystem at all
    filesystems = (
        OCP(kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace).get(
            dont_raise=True
        )
        or {}
    )
    return [
        filesystem["metadata"]["name"] for filesystem in filesystems.get("items", [])
    ]


def is_filesystem_mounted(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Check whether a filesystem reports its Mounted condition True.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the filesystem is mounted

    """
    return not _unmet_conditions(
        get_filesystem(fs_name, namespace), (constants.SCALE_FS_CONDITION_MOUNTED,)
    )


def get_managed_cluster_indexes():
    """
    Get the multicluster indexes of the two managed clusters of a Metro-DR run.

    Returns:
        list: The two indexes

    """
    indexes = [
        cluster.MULTICLUSTER["multicluster_index"]
        for cluster in get_non_acm_cluster_config()
    ]
    assert len(indexes) == 2, (
        f"A Fusion Access Metro-DR setup has two managed clusters, this run has "
        f"{len(indexes)}: {indexes}"
    )
    return indexes


def get_peer_cluster_index(index):
    """
    Get the index of the managed cluster that is the peer of the given one.

    Args:
        index (int): Multicluster index of a managed cluster

    Returns:
        int: Multicluster index of its peer

    """
    indexes = get_managed_cluster_indexes()
    assert index in indexes, f"{index} is not one of the managed clusters {indexes}"
    return next(peer for peer in indexes if peer != index)


def get_filesystem_cluster_map(
    fs_names=None, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Map each managed cluster to the filesystems it is the primary of.

    The LUN group wizard is run per cluster, so a pair can perfectly well end
    up with some filesystems created on one site and some on the other, and
    each of them has to have its recovery data copied the other way. The map
    keeps the two directions apart.

    A filesystem whose CR exists on one site only is primary there, which is
    the state of a freshly created one. Once its recovery data has been
    applied the peer has a CR too, and the primary is then the site where the
    filesystem is mounted: ``applyFsRecoveryData.sh`` uses ``kubectl apply``,
    which does not write the status subresource, so the copy on the recovery
    site never reports Mounted.

    Args:
        fs_names (list): Names of the filesystems to map. Defaults to every
            filesystem found on either managed cluster.
        namespace (str): Namespace of the filesystems

    Returns:
        dict: Multicluster index of a managed cluster mapped to the names of
            the filesystems it is the primary of. Only holds the clusters that
            are the primary of at least one filesystem.

    Raises:
        ResourceNotFoundError: If a requested filesystem is on neither managed
            cluster, if no filesystem was found at all, or if the primary site
            of one of them cannot be told apart

    """
    indexes = get_managed_cluster_indexes()
    present_on = {}
    mounted_on = {}
    for index in indexes:
        with config.RunWithConfigContext(index):
            found = get_filesystem_names(namespace)
            for name in found:
                present_on.setdefault(name, []).append(index)
                if is_filesystem_mounted(name, namespace):
                    mounted_on.setdefault(name, []).append(index)
            # inside the context, so the line is tagged with the cluster it is
            # about rather than with whichever one happens to be current
            logger.info(
                f"Cluster {config.get_cluster_name_by_index(index)} has the "
                f"filesystem(s) {found}"
            )

    if fs_names:
        missing = [name for name in fs_names if name not in present_on]
        if missing:
            raise ResourceNotFoundError(
                f"Filesystem(s) {missing} are on neither managed cluster, which "
                f"hold {sorted(present_on)}"
            )
    else:
        fs_names = sorted(present_on)
    if not fs_names:
        raise ResourceNotFoundError(
            f"Neither managed cluster out of {indexes} holds the filesystem(s) "
            f"of a Fusion Access Metro-DR setup"
        )

    cluster_map = {}
    ambiguous = {}
    for name in fs_names:
        present = present_on[name]
        if len(present) == 1:
            primary_index = present[0]
        elif len(mounted_on.get(name, [])) == 1:
            # already set up once, both sites have the CR but only one mounts it
            primary_index = mounted_on[name][0]
        else:
            ambiguous[name] = [
                config.get_cluster_name_by_index(index)
                for index in mounted_on.get(name, [])
            ]
            continue
        cluster_map.setdefault(primary_index, []).append(name)

    if ambiguous:
        raise ResourceNotFoundError(
            f"Filesystem(s) {ambiguous} have a CR on both managed clusters and "
            f"are mounted on the listed ones, so their primary site is ambiguous"
        )
    logger.info(
        "Fusion Access primary sites: "
        + ", ".join(
            f"{config.get_cluster_name_by_index(index)} holds {names}"
            for index, names in cluster_map.items()
        )
    )
    return cluster_map


def get_filesystem(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get an IBM Storage Scale Filesystem resource.

    Args:
        fs_name (str): Name of the filesystem, e.g. ``lungroup1``
        namespace (str): Namespace of the filesystem

    Returns:
        dict: The Filesystem resource

    """
    return OCP(
        kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace
    ).get(resource_name=fs_name)


def verify_filesystem_healthy(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=600,
    sleep=30,
):
    """
    Wait until every condition of
    :const:`~ocs_ci.ocs.constants.SCALE_FS_HEALTHY_CONDITIONS` of a filesystem
    is True, meaning the filesystem is created, healthy, mounted and has its
    StorageClasses in place.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem
        timeout (int): Time in seconds to wait for the filesystem
        sleep (int): Time in seconds between two checks

    Raises:
        TimeoutExpiredError: If the filesystem is not healthy within the timeout

    """
    logger.info(f"Waiting for filesystem {fs_name} to report healthy")
    for unmet in TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=lambda: _unmet_conditions(
            get_filesystem(fs_name, namespace), constants.SCALE_FS_HEALTHY_CONDITIONS
        ),
    ):
        if not unmet:
            logger.info(
                f"Filesystem {fs_name} is healthy, all of "
                f"{list(constants.SCALE_FS_HEALTHY_CONDITIONS)} are True"
            )
            return
        logger.info(f"Filesystem {fs_name} is not healthy yet, waiting for {unmet}")


def get_localdisks_for_filesystem(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Get the LocalDisks backing a filesystem, selected by the
    ``scale.spectrum.ibm.com/filesystem`` label the Scale operator sets on
    every disk that is part of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the LocalDisks

    Returns:
        list: LocalDisk resources (dicts)

    Raises:
        ResourceNotFoundError: If the filesystem has no LocalDisk

    """
    localdisks = (
        OCP(kind=constants.IBM_STORAGE_SCALE_LOCALDISK_KIND, namespace=namespace)
        .get(selector=f"{constants.SCALE_LOCALDISK_FS_LABEL}={fs_name}")
        .get("items", [])
    )
    if not localdisks:
        raise ResourceNotFoundError(
            f"No LocalDisk labelled {constants.SCALE_LOCALDISK_FS_LABEL}={fs_name} "
            f"found in namespace {namespace}"
        )
    logger.info(
        f"Filesystem {fs_name} is backed by LocalDisk(s): "
        f"{[disk['metadata']['name'] for disk in localdisks]}"
    )
    return localdisks


def verify_localdisks_healthy(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=600,
    sleep=30,
):
    """
    Wait until every LocalDisk backing a filesystem has all the conditions of
    :const:`~ocs_ci.ocs.constants.SCALE_LOCALDISK_HEALTHY_CONDITIONS` True.

    A disk that lost its SAN paths keeps its Filesystem healthy for a while, so
    the disks are checked separately from the filesystem.

    Args:
        fs_name (str): Name of the filesystem the disks belong to
        namespace (str): Namespace of the LocalDisks
        timeout (int): Time in seconds to wait for the disks
        sleep (int): Time in seconds between two checks

    Raises:
        ResourceNotFoundError: If the filesystem has no LocalDisk
        TimeoutExpiredError: If a disk is not healthy within the timeout

    """

    def _unhealthy_disks():
        unhealthy = {}
        for disk in get_localdisks_for_filesystem(fs_name, namespace):
            unmet = _unmet_conditions(
                disk, constants.SCALE_LOCALDISK_HEALTHY_CONDITIONS
            )
            if unmet:
                unhealthy[disk["metadata"]["name"]] = unmet
        return unhealthy

    logger.info(f"Waiting for the LocalDisks of filesystem {fs_name} to report healthy")
    for unhealthy in TimeoutSampler(
        timeout=timeout, sleep=sleep, func=_unhealthy_disks
    ):
        if not unhealthy:
            logger.info(f"All LocalDisks of filesystem {fs_name} are healthy")
            return
        logger.info(f"LocalDisks of filesystem {fs_name} not healthy yet: {unhealthy}")


def get_filesystem_replication(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Get ``spec.local.replication`` of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The replication, e.g. ``1-way``, or an empty string if the
            filesystem is not a local one and has no ``spec.local``

    """
    filesystem = get_filesystem(fs_name, namespace)
    replication = ((filesystem.get("spec") or {}).get("local") or {}).get(
        "replication"
    ) or ""
    logger.info(f"Filesystem {fs_name} replication: {replication}")
    return replication


def set_filesystem_replication_external(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Hand the replication of a filesystem over to the SAN, the equivalent of::

        oc patch filesystem <fs_name> -n ibm-spectrum-scale --type=merge \\
            -p '{"spec":{"local":{"replication":"external"}}}'

    The Fusion Access LUN group wizard creates a filesystem as ``1-way``, where
    Scale itself keeps the replicas. In a Metro-DR setup the SAN mirrors the
    LUNs instead, so the filesystem has to be moved to ``external``. That is
    also what makes the Scale operator label the StorageClasses and create the
    VolumeGroupReplicationClass the recovery data scripts collect.

    External is the only replication a Fusion Access Metro-DR setup supports,
    so there is nothing else to set it to. The patch is a no-op if the
    filesystem is already external, which lets the caller run this on an
    already configured cluster.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the filesystem was patched, False if it was already
            external

    Raises:
        AssertionError: If the patch was rejected

    """
    replication = constants.SCALE_FS_REPLICATION_EXTERNAL
    current = get_filesystem_replication(fs_name, namespace)
    if current == replication:
        logger.info(f"Filesystem {fs_name} is already {replication}, nothing to patch")
        return False

    logger.info(
        f"Patching the replication of filesystem {fs_name} from "
        f"{current or 'unset'} to {replication}"
    )
    params = json.dumps({"spec": {"local": {"replication": replication}}})
    assert OCP(
        kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace
    ).patch(
        resource_name=fs_name, params=params, format_type="merge"
    ), f"Failed to patch the replication of filesystem {fs_name} to {replication}"
    return True


def wait_for_filesystem_dr_labels(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=900,
    sleep=30,
):
    """
    Wait for the Scale operator to stamp the DR labels on a filesystem.

    The labels only appear once the filesystem has been moved to external
    replication, and the recovery data scripts refuse to collect a filesystem
    that is missing any of them.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem
        timeout (int): Time in seconds to wait for the labels
        sleep (int): Time in seconds between two checks

    Returns:
        dict: The labels of the filesystem

    Raises:
        TimeoutExpiredError: If a label is still missing after the timeout

    """
    expected_labels = (
        constants.RAMEN_GROUP_REPLICATION_ID_LABEL,
        constants.RAMEN_STORAGE_ID_LABEL,
        constants.VGR_DR_PRIMARY_LABEL,
    )
    logger.info(f"Waiting for the DR labels {list(expected_labels)} on {fs_name}")
    for labels in TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=lambda: (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
            "labels"
        )
        or {},
    ):
        missing = [label for label in expected_labels if not labels.get(label)]
        if not missing:
            logger.info(f"Filesystem {fs_name} has the DR labels: {labels}")
            return labels
        logger.info(f"Filesystem {fs_name} is still missing the labels {missing}")


def verify_recovery_script_dependencies():
    """
    Verify the binaries the IBM recovery data scripts call are on the PATH.

    The scripts shell out to ``kubectl`` rather than ``oc``, which an ocs-ci
    runner does not necessarily have, so this is checked up front instead of
    letting a script fail half way through.

    Raises:
        CommandFailed: If a binary is missing

    """
    missing = [
        binary for binary in ("kubectl", "jq", "tar") if not shutil.which(binary)
    ]
    if missing:
        raise CommandFailed(
            f"The IBM filesystem recovery data scripts need {missing} on the PATH. "
            f"Install them on the runner before running a Fusion Access DR setup."
        )


def download_fs_recovery_scripts(target_dir, ref=None):
    """
    Download the IBM filesystem recovery data scripts.

    The scripts are maintained outside of ocs-ci in
    https://github.com/IBM/storage-fusion/tree/master/fusion-access and are
    fetched at runtime from a pinned commit, so a change on the IBM side never
    silently changes what a CI run applies to a cluster.

    They are executed with access to the kubeconfigs of both managed clusters,
    so they are downloaded with the server certificate verified. That is not
    the default of the download helper, which makes it a named argument here
    rather than something left implicit.

    Args:
        target_dir (str): Directory to download the scripts into
        ref (str): Git ref to download the scripts from. Defaults to
            ``ENV_DATA['fa_mdr_recovery_scripts_ref']``, falling back to
            :const:`~ocs_ci.ocs.constants.FA_MDR_RECOVERY_SCRIPTS_REF`

    Returns:
        dict: Script file name mapped to the path it was downloaded to

    Raises:
        CommandFailed: If a script could not be downloaded

    """
    ref = ref or config.ENV_DATA.get(
        "fa_mdr_recovery_scripts_ref", constants.FA_MDR_RECOVERY_SCRIPTS_REF
    )
    target_dir = os.path.abspath(target_dir)
    scripts = {}
    for script in (
        constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT,
        constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT,
    ):
        url = constants.FA_MDR_RECOVERY_SCRIPTS_URL.format(ref=ref, script=script)
        path = os.path.join(target_dir, script)
        logger.info(f"Downloading {url} to {path}")
        if not download_with_retries(url, path, verify=True):
            raise CommandFailed(f"Failed to download the recovery script from {url}")
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
        scripts[script] = path
    return scripts


def _run_recovery_script(script_path, args, workdir, kubeconfig, ignore_error=False):
    """
    Run one of the IBM recovery data scripts against a specific cluster.

    ``exec_cmd`` overwrites KUBECONFIG in the environment of the command with
    the one of the current run, so the kubeconfig of the wanted cluster is
    passed as a shell assignment on the command line instead.

    Both scripts write every diagnostic to stdout and leave stderr empty, so
    the CommandFailed ``exec_cmd`` raises on its own carries no message at all.
    ``exec_cmd`` is therefore told to ignore the return code, and the error is
    raised here instead, with the output of the script in it.

    Args:
        script_path (str): Absolute path of the script to run
        args (list): Arguments to pass to the script
        workdir (str): Absolute path of the directory to run the script in,
            the collect script writes its tarball to the current directory
        kubeconfig (str): Path of the kubeconfig of the cluster to run against
        ignore_error (bool): True to return the result of a script that exited
            non zero instead of raising

    Returns:
        CompletedProcess: The result of the command

    Raises:
        CommandFailed: If the script exited non zero and ignore_error is False

    """
    command = " ".join(
        [
            f"KUBECONFIG={shlex.quote(kubeconfig)}",
            shlex.quote(script_path),
            *(shlex.quote(arg) for arg in args),
        ]
    )
    # the return code is handled here, so that the output of the script makes
    # it into the error rather than being dropped by exec_cmd
    completed_process = exec_cmd(
        command, shell=True, cwd=workdir, timeout=1800, ignore_error=True
    )
    script_name = os.path.basename(script_path)
    output = "\n".join(
        stream.decode(errors="replace").strip()
        for stream in (completed_process.stdout, completed_process.stderr)
        if stream
    )
    logger.info(f"{script_name} output:\n{output}")
    if completed_process.returncode and not ignore_error:
        raise CommandFailed(
            f"{script_name} exited {completed_process.returncode}:\n{output}"
        )
    return completed_process


def collect_fs_recovery_data(fs_names, workdir, kubeconfig):
    """
    Run ``collectFsRecoveryData.sh`` on the primary cluster.

    The script collects the Filesystem, LocalDisk, StorageClass,
    VolumeGroupReplicationClass and FilesystemRecoveryData resources of the
    given filesystems into a tarball that
    :func:`apply_fs_recovery_data` replays on the peer cluster.

    Has to be called in the config context of the primary cluster, the
    replication of the filesystems is read through it.

    Args:
        fs_names (list): Names of the filesystems to collect
        workdir (str): Directory holding the scripts, the tarball is written here
        kubeconfig (str): Path of the kubeconfig of the primary cluster

    Returns:
        str: Path of the collected tarball

    Raises:
        CommandFailed: If a filesystem is not on external replication yet, if
            the script produced no tarball, or a tarball that is missing one of
            the filesystems

    """
    workdir = os.path.abspath(workdir)

    # the script hard gates on the replication: a filesystem that is still on
    # one of the n-way modes is skipped with nothing but a line on stdout, and
    # the script exits 0 all the same. Catching it here says why
    replications = {
        fs_name: get_filesystem_replication(fs_name) for fs_name in fs_names
    }
    not_external = {
        fs_name: replication
        for fs_name, replication in replications.items()
        if replication != constants.SCALE_FS_REPLICATION_EXTERNAL
    }
    if not_external:
        raise CommandFailed(
            f"Filesystem(s) {not_external} are not on "
            f"{constants.SCALE_FS_REPLICATION_EXTERNAL} replication. "
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} skips those, set "
            f"spec.local.replication before collecting the recovery data."
        )

    script = os.path.join(workdir, constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT)
    logger.info(f"Collecting the recovery data of filesystem(s) {fs_names}")
    _run_recovery_script(script, ["--fs", ",".join(fs_names)], workdir, kubeconfig)

    tarballs = glob.glob(os.path.join(workdir, "fs-recovery-data-*.tar.gz"))
    if not tarballs:
        raise CommandFailed(
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} did not write a "
            f"recovery data tarball to {workdir}"
        )
    tarball = max(tarballs, key=os.path.getmtime)

    # the script skips a filesystem whose resources are not labelled yet and
    # still exits 0 as long as it collected at least one, so a tarball on its
    # own does not mean every filesystem made it in
    with tarfile.open(tarball) as archive:
        collected = {
            os.path.basename(member)[: -len(".json")]
            for member in archive.getnames()
            if member.endswith(".json")
        }
    missing = [fs_name for fs_name in fs_names if fs_name not in collected]
    if missing:
        raise CommandFailed(
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} skipped the "
            f"filesystem(s) {missing}, {tarball} holds only {sorted(collected)}. "
            f"They are most likely missing the Ramen DR labels."
        )
    logger.info(f"Collected the recovery data of {fs_names} into {tarball}")
    return tarball


def apply_fs_recovery_data(tarball, fs_names, workdir, kubeconfig):
    """
    Run ``applyFsRecoveryData.sh`` on the recovery cluster.

    The script replays the resources collected by
    :func:`collect_fs_recovery_data`, replacing the storage id of the primary
    cluster with a placeholder the Ramen relocation controller fills in with
    the id of the recovery cluster.

    Args:
        tarball (str): Path of the tarball returned by the collect step
        fs_names (list): Names of the filesystems to apply
        workdir (str): Directory holding the scripts
        kubeconfig (str): Path of the kubeconfig of the recovery cluster

    """
    workdir = os.path.abspath(workdir)
    script = os.path.join(workdir, constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT)
    tarball = os.path.abspath(tarball)
    logger.info(f"Applying the recovery data of filesystem(s) {fs_names}")

    # the script strips every space out of the path it is given, so quoting
    # the argument is not enough, the tarball has to live somewhere without
    # one. The log directory of a run is free to have a space in it
    staging_dir = None
    if " " in tarball:
        staging_dir = tempfile.mkdtemp(prefix="fa-mdr-recovery-data-")
        staged = os.path.join(staging_dir, os.path.basename(tarball).replace(" ", "_"))
        logger.info(
            f"The path of {tarball} has a space in it, which "
            f"{constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT} drops, staging it "
            f"as {staged}"
        )
        shutil.copyfile(tarball, staged)
        tarball = staged

    try:
        _run_recovery_script(
            script,
            ["--tar", tarball, "--fs", ",".join(fs_names)],
            workdir,
            kubeconfig,
        )
    finally:
        if staging_dir:
            shutil.rmtree(staging_dir, ignore_errors=True)
    logger.info(f"Applied the recovery data of {fs_names} to the recovery cluster")


def get_filesystem_storage_id(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the ``ramendr.openshift.io/storageid`` label of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The storage id, or an empty string if the filesystem is not
            labelled yet

    """
    labels = (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
        "labels"
    ) or {}
    return labels.get(constants.RAMEN_STORAGE_ID_LABEL, "")


# Cluster scoped resources the Scale operator labels with the storage id of
# the filesystem, and that Ramen pairs across the two sites
STORAGE_ID_LABELLED_KINDS = (
    constants.STORAGECLASS,
    constants.VOLUME_GROUP_REPLICATION_CLASS,
)


def _get_dr_labelled_resources(kind, group_replication_id):
    """
    Get the cluster scoped resources of a kind carrying a
    ``groupreplicationid`` label.

    Args:
        kind (str): Kind to look for, e.g. StorageClass
        group_replication_id (str): Value of the
            ``ramendr.openshift.io/groupreplicationid`` label

    Returns:
        list: The matching resources (dicts)

    """
    selector = f"{constants.RAMEN_GROUP_REPLICATION_ID_LABEL}={group_replication_id}"
    return OCP(kind=kind).get(selector=selector).get("items", [])


def _get_group_replication_id(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the ``ramendr.openshift.io/groupreplicationid`` label of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The group replication id, or an empty string if the filesystem is
            not labelled yet

    """
    labels = (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
        "labels"
    ) or {}
    return labels.get(constants.RAMEN_GROUP_REPLICATION_ID_LABEL, "")


def _get_storage_ids_by_kind(group_replication_id):
    """
    Get the storage ids carried by the resources of a group replication id,
    per kind, so that a kind that has no resource at all can be told apart
    from one whose resources are simply not labelled.

    Args:
        group_replication_id (str): Value of the
            ``ramendr.openshift.io/groupreplicationid`` label

    Returns:
        dict: Each of :const:`STORAGE_ID_LABELLED_KINDS` mapped to the set of
            storage ids its resources carry. The set is empty for a kind with
            no resource, and holds an empty string for a resource that carries
            no storage id.

    """
    return {
        kind: {
            (resource["metadata"].get("labels") or {}).get(
                constants.RAMEN_STORAGE_ID_LABEL, ""
            )
            for resource in _get_dr_labelled_resources(kind, group_replication_id)
        }
        for kind in STORAGE_ID_LABELLED_KINDS
    }


def _missing_storage_id_kinds(storage_ids_by_kind):
    """
    Get the kinds Ramen pairs the two sites through that have no resource of
    the filesystem at all.

    Args:
        storage_ids_by_kind (dict): As returned by
            :func:`_get_storage_ids_by_kind`

    Returns:
        list: The kinds with no resource

    """
    return [kind for kind, ids in storage_ids_by_kind.items() if not ids]


def _is_own_storage_id(storage_ids, primary_storage_id):
    """
    Check whether a set of storage ids is a single one the recovery cluster
    can own: present, the same on every resource, not the one of the primary
    and not the placeholder ``applyFsRecoveryData.sh`` leaves behind.

    Args:
        storage_ids (set): Storage ids found on the recovery cluster
        primary_storage_id (str): Storage id of the filesystem on the primary

    Returns:
        bool: True if the ids are usable as they are

    """
    if len(storage_ids) != 1:
        return False
    storage_id = next(iter(storage_ids))
    return (
        bool(storage_id)
        and storage_id != primary_storage_id
        and (not storage_id.startswith(f"{constants.SCALE_STORAGE_ID_PLACEHOLDER}-"))
    )


def is_recovery_data_applied(
    fs_name, primary_storage_id, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Check whether a cluster already holds the recovery data of a filesystem.

    True means the filesystem has been copied here, every resource Ramen pairs
    the two sites through is here with it, and they carry a storage id of
    their own, so running the collect and apply scripts again would change
    nothing. Run this on the recovery cluster.

    A storage id on its own is not enough to answer with: the apply script
    creates a StorageClass and a VolumeGroupReplicationClass per filesystem,
    and the one that did make it over would otherwise vouch for the one that
    did not.

    Args:
        fs_name (str): Name of the filesystem
        primary_storage_id (str): Storage id the filesystem has on the primary
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the recovery data is already in place

    """
    if fs_name not in get_filesystem_names(namespace):
        return False
    group_replication_id = _get_group_replication_id(fs_name, namespace)
    if not group_replication_id:
        return False

    storage_ids_by_kind = _get_storage_ids_by_kind(group_replication_id)
    missing_kinds = _missing_storage_id_kinds(storage_ids_by_kind)
    if missing_kinds:
        logger.info(
            f"Filesystem {fs_name} is on this cluster but has no {missing_kinds}, "
            f"its recovery data has to be applied again"
        )
        return False
    return _is_own_storage_id(
        set().union(*storage_ids_by_kind.values()), primary_storage_id
    )


def ensure_peer_storage_id(
    fs_name,
    primary_storage_id,
    peer_storage_id=None,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
):
    """
    Make sure the StorageClasses and VolumeGroupReplicationClasses of a
    filesystem on the recovery cluster carry a storage id of their own.

    ``applyFsRecoveryData.sh`` is supposed to replace the cluster id part of
    ``ramendr.openshift.io/storageid`` with a ``XXX`` placeholder, which the
    Ramen relocation controller then substitutes with the id of the recovery
    cluster. Neither half of that always happens, and a DRPolicy only builds
    its peerClasses out of two StorageClasses whose storage ids genuinely
    differ, so the placeholder and a copy of the primary's id are both fixed up
    here. The VolumeGroupReplicationClasses get the same value as the
    StorageClasses, otherwise Ramen cannot match the two.

    Run this on the recovery cluster, after :func:`apply_fs_recovery_data`.

    Args:
        fs_name (str): Name of the filesystem
        primary_storage_id (str): Storage id the filesystem has on the primary
            cluster, the value the recovery cluster must not end up with
        peer_storage_id (str): Storage id to set, which takes precedence over
            whatever the recovery cluster currently carries. Defaults to
            ``ENV_DATA['fa_mdr_peer_storage_id']``, falling back to the
            filesystem id of the primary prefixed with the uid of the Scale
            Cluster of the recovery cluster, which is unique per cluster and
            stable across runs.
        namespace (str): Namespace of the filesystem

    Returns:
        str: The storage id the recovery cluster ended up with

    Raises:
        ResourceNotFoundError: If the filesystem has no groupreplicationid, or
            one of the kinds Ramen pairs the sites through is not on the
            recovery cluster
        AssertionError: If the storage id asked for is the one of the primary

    """
    group_replication_id = _get_group_replication_id(fs_name, namespace)
    if not group_replication_id:
        raise ResourceNotFoundError(
            f"Filesystem {fs_name} on the recovery cluster has no "
            f"{constants.RAMEN_GROUP_REPLICATION_ID_LABEL} label, the recovery "
            f"data was not applied"
        )

    storage_ids_by_kind = _get_storage_ids_by_kind(group_replication_id)
    missing_kinds = _missing_storage_id_kinds(storage_ids_by_kind)
    if missing_kinds:
        raise ResourceNotFoundError(
            f"The recovery cluster has no {missing_kinds} of filesystem "
            f"{fs_name}, which Ramen pairs the two sites through. Relabelling "
            f"what is here would hide that the recovery data is incomplete."
        )
    current_ids = set().union(*storage_ids_by_kind.values())

    # an explicitly requested id wins over whatever is on the cluster, so it is
    # resolved and checked before deciding there is nothing to do
    storage_id = peer_storage_id or config.ENV_DATA.get("fa_mdr_peer_storage_id")
    assert storage_id != primary_storage_id, (
        f"The storage id {storage_id} asked for is the one of the primary "
        f"cluster, the DRPolicy would not pair the two sites"
    )
    if storage_id:
        # the resources are already on the requested id
        usable = current_ids == {storage_id}
    else:
        usable = _is_own_storage_id(current_ids, primary_storage_id)
    if usable:
        storage_id = storage_id or next(iter(current_ids))
        logger.info(
            f"The recovery cluster already has its own storage id {storage_id} "
            f"for filesystem {fs_name}, nothing to relabel"
        )
        return storage_id

    logger.info(
        f"Storage id(s) {sorted(current_ids)} of filesystem {fs_name} on the "
        f"recovery cluster are not the wanted ones, the primary has "
        f"{primary_storage_id}"
    )
    if not storage_id:
        filesystem_id = primary_storage_id.split("-", 1)[-1]
        scale_cluster = OCP(
            kind=constants.IBM_STORAGE_SCALE_CLUSTER_KIND, namespace=namespace
        ).get(resource_name=constants.IBM_STORAGE_SCALE_CLUSTER_NAME)
        storage_id = f"{scale_cluster['metadata']['uid'].split('-')[0]}-{filesystem_id}"
        assert storage_id != primary_storage_id, (
            f"The storage id {storage_id} derived for the recovery cluster is "
            f"the one of the primary cluster, which means the two run the same "
            f"Scale cluster. The DRPolicy would not pair the two sites."
        )

    for kind in STORAGE_ID_LABELLED_KINDS:
        for resource in _get_dr_labelled_resources(kind, group_replication_id):
            name = resource["metadata"]["name"]
            logger.info(f"Labelling {kind} {name} with storage id {storage_id}")
            OCP(kind=kind).exec_oc_cmd(
                f"label --overwrite {kind} {name} "
                f"{constants.RAMEN_STORAGE_ID_LABEL}={storage_id}",
                out_yaml_format=False,
            )
    return storage_id
