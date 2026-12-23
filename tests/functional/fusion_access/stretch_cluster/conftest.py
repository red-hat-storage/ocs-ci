import logging

import pytest

from ocs_ci.helpers.cnv_helpers import (
    cal_md5sum_vm,
    create_volume_import_source,
    run_fio,
)
from ocs_ci.helpers.fusion_access_helper import (
    create_baseline_file,
    create_fusion_access_vm_pvc,
    deploy_workload_and_wait,
    get_fusion_access_storageclass,
    get_workload_pod,
    verify_vm_fio_running,
)
from ocs_ci.helpers.helpers import wait_for_resource_state
from ocs_ci.ocs import constants
from ocs_ci.helpers.fusion_access_helper import discover_iscsi_luns
from ocs_ci.ocs.node import wait_for_nodes_status
from ocs_ci.ocs.resources.stretchcluster import StretchCluster

log = logging.getLogger(__name__)


@pytest.fixture()
def setup_fusion_access_workloads(
    request,
    setup_stretch_cluster_project,
    setup_logwriter_rbd_workload_factory,
    teardown_factory,
    cnv_workload,
    setup_cnv,
):
    """
    Deploy the application set used by the Fusion Access stretch cluster tests
    and take a data integrity baseline of every volume.

    The applications are:

    * logwriter: a zone aware StatefulSet, one replica per data zone, each with
      its own volume. Reuses the stretch cluster logwriter template and factory,
      only the storage class and the access mode are overridden so the volumes
      are backed by the IBM Storage Scale filesystem
    * busybox: a single replica Deployment on a shared volume
    * file-uploader: a single replica Deployment on a shared volume, exposed
      through a Service and a Route
    * virtual machine: booted off a standalone PVC on the IBM Storage Scale
      storage class, same as the ODF arbiter stretch cluster tests do through
      the 'cnv_workload' fixture. A test file is written into it and a
      continuous fio workload is started, so there is I/O going on while the
      failure is injected

    Returns:
        tuple: StretchCluster object, a dict mapping each workload label to
            the md5sum of its baseline file and the VirtualMachine object

    """

    def factory():
        namespace = setup_stretch_cluster_project.namespace
        sc_name = get_fusion_access_storageclass()
        sc_obj = StretchCluster()

        # Zone aware logwriter StatefulSet, backed by RWX Scale volumes
        sc_obj.rbd_logwriter_sts = setup_logwriter_rbd_workload_factory(
            zone_aware=True,
            sc_name=sc_name,
            access_mode=constants.ACCESS_MODE_RWX,
        )
        log.info("Logwriter workload is running")

        # busybox and file-uploader Deployments, each one's PVC and pod are
        # waited on before the next workload is created
        deploy_workload_and_wait(
            template_path=constants.BUSYBOX_FUSION_PATH,
            namespace=namespace,
            label=constants.BUSYBOX_FUSION_LABEL,
            sc_name=sc_name,
            teardown_factory=teardown_factory,
        )
        log.info("Busybox workload is running")

        deploy_workload_and_wait(
            template_path=constants.FILE_UPLOADER_FUSION_PATH,
            namespace=namespace,
            label=constants.FILE_UPLOADER_FUSION_LABEL,
            sc_name=sc_name,
            teardown_factory=teardown_factory,
        )
        log.info("File-uploader workload is running")

        # VM on a standalone PVC backed by the Scale storage class, with a test
        # file written into it and continuous fio I/O running.
        # The PVC is created upfront on the Fusion Access VM storage class
        # and passed in as 'existing_pvc_obj', since the Spectrum Scale CSI
        # driver doesn't support the 'volumeMode: Block' PVC that
        # 'cnv_workload' would otherwise create on its own.
        volumeimportsource_obj = create_volume_import_source(
            url=constants.CNV_CENTOS_SOURCE
        )
        teardown_factory(volumeimportsource_obj)
        vm_pvc_obj = create_fusion_access_vm_pvc(
            source_name=volumeimportsource_obj.name, namespace=namespace
        )
        log.info(f"Waiting for VM PVC {vm_pvc_obj.name} to reach Bound state")
        wait_for_resource_state(vm_pvc_obj, state=constants.STATUS_BOUND, timeout=1200)
        # 'VirtualMachine.delete()' only cleans up a PVC and VolumeImportSource
        # it created itself, not ones handed to it through 'existing_pvc_obj',
        # so it is registered here instead. This is deliberately done only
        # once Bound: the generic teardown factory reads the PVC's backing PV
        # reclaim policy before deleting it, which requires 'spec.volumeName'
        # to be set, and would fail outside its own 'CommandFailed' handling
        # for a PVC that never bound, aborting cleanup of every resource
        # registered before it in the same teardown
        teardown_factory(vm_pvc_obj)
        log.info(f"VM PVC {vm_pvc_obj.name} is Bound, waiting for the VM to be running")
        vm_obj = cnv_workload(
            volume_interface=constants.VM_VOLUME_PVC,
            access_mode=constants.ACCESS_MODE_RWX,
            existing_pvc_obj=vm_pvc_obj,
            namespace=namespace,
        )
        vm_obj.run_ssh_cmd(command="mkdir /test && sudo chmod -R 777 /test")
        vm_obj.run_ssh_cmd(
            command="< /dev/urandom tr -dc 'A-Za-z0-9' | head -c 10485760 > /test/file_1.txt && sync"
        )
        vm_md5sum = cal_md5sum_vm(vm_obj, file_path="/test/file_1.txt")
        log.info(f"VM {vm_obj.name} test file md5sum: {vm_md5sum}")

        # Continuous I/O. The fio service is restarted by systemd if it exits,
        # so it keeps writing for the whole test, including after the VM is
        # rebooted on another node
        run_fio(vm_obj, filename="/test/fio_testfile")
        verify_vm_fio_running(vm_obj)
        log.info(f"VM {vm_obj.name} is running with continuous fio I/O")

        # Take a data integrity baseline of every volume
        sc_obj.get_logwriter_reader_pods(
            label=constants.LOGWRITER_RBD_LABEL, namespace=namespace
        )
        md5sum_before = {}
        for pod_obj in sc_obj.workload_map[constants.LOGWRITER_RBD_LABEL][0]:
            md5sum_before[pod_obj.name] = create_baseline_file(
                pod_obj, mount_path="/mnt/target"
            )

        for label, mount_path in (
            (constants.BUSYBOX_FUSION_LABEL, "/mnt/test"),
            (constants.FILE_UPLOADER_FUSION_LABEL, "/srv"),
        ):
            pod_obj = get_workload_pod(label=label, namespace=namespace)
            md5sum_before[label] = create_baseline_file(pod_obj, mount_path=mount_path)

        md5sum_before[vm_obj.name] = vm_md5sum
        log.info(f"Baseline md5sums of the workload volumes: {md5sum_before}")
        return sc_obj, md5sum_before, vm_obj

    return factory


@pytest.fixture()
def fusion_access_node_recovery_teardown(request, nodes):
    """
    Ensure all cluster nodes are restarted and SAN LUNs rediscovered
    on teardown if a failure occurs during the test.
    """

    def finalizer():
        log.info("Running fusion_access_node_recovery_teardown finalizer")
        try:
            wait_for_nodes_status(status=constants.NODE_READY, timeout=120)
        except Exception:
            log.warning(
                "Some nodes are not Ready during teardown, attempting node start..."
            )
            try:
                nodes.restart_nodes_by_stop_and_start_teardown()
            except Exception as e:
                log.warning(f"Error restarting nodes in teardown: {e}")
            try:
                wait_for_nodes_status(status=constants.NODE_READY, timeout=600)
            except Exception as e:
                log.warning(f"Nodes did not become Ready in teardown: {e}")

        try:
            discover_iscsi_luns()
            log.info("iSCSI LUNs rediscovered successfully in teardown")
        except Exception as e:
            log.warning(f"iSCSI LUN discovery during teardown encountered: {e}")

    request.addfinalizer(finalizer)
