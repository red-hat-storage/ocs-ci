"""
Tests for efficient SELinux volume relabelling for RWO/RWX volumes.

Feature: RHSTOR-9623 - from ODF 5.1 the pod SELinux label is applied as a
mount option (-o context=<label>) instead of recursively relabelling every
file on the volume, so pod startup no longer scales with the file count.
"""

import logging

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    magenta_squad,
    polarion_id,
)
from ocs_ci.framework.testlib import (
    E2ETest,
    kms_config_required,
    skipif_ocs_version,
    tier1,
    tier4b,
)
from ocs_ci.helpers import helpers
from ocs_ci.helpers.helpers import (
    verify_csidriver_selinux_mount_enabled,
    verify_selinux_context_mount,
)
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    PodNotCreated,
    TimeoutExpiredError,
)
from ocs_ci.ocs.node import get_node_objs, wait_for_nodes_status
from ocs_ci.ocs.resources import pod as res_pod
from ocs_ci.ocs.resources.pod import wait_for_pods_to_be_running
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


FILE_COPIES = 5
MIN_FILES = 100000
FILE_CREATION_TIMEOUT = 1800
MD5SUM_SAMPLE_SIZE = 5
SELINUX_LEVEL_A = "s0:c10,c20"
SELINUX_LEVEL_B = "s0:c30,c40"


def create_deployment_pod(pvc_obj, sa_name, interface, replica_count=1, **kwargs):
    """
    Create a deployment backed app pod that writes a large number of files.

    Args:
        pvc_obj (PVC): PVC the pod should mount
        sa_name (str): Service account granting the deployment pod privileges
        interface (str): constants.CEPHFILESYSTEM or constants.CEPHBLOCKPOOL
        replica_count (int): Number of app pod replicas
        **kwargs: Extra arguments forwarded to helpers.create_pod

    Returns:
        Pod: one of the created app pod objects

    Raises:
        PodNotCreated: if the pod could not be created

    """
    logger.info(
        f"Creating deployment pod with {replica_count} replica(s) attached to "
        f"PVC {pvc_obj.name}, writing {FILE_COPIES} copies of kernel files"
    )
    try:
        pod_obj = helpers.create_pod(
            interface_type=interface,
            pvc_name=pvc_obj.name,
            namespace=pvc_obj.namespace,
            sa_name=sa_name,
            deployment=True,
            replica_count=replica_count,
            pod_dict_path=constants.PERF_DEPLOY_YAML,
            command=["/opt/multiple_files.sh"],
            command_args=[f"{FILE_COPIES}", constants.FLEXY_MNT_CONTAINER_DIR],
            **kwargs,
        )
    except Exception:
        logger.exception(f"Pod attached to PVC {pvc_obj.name} was not created")
        raise PodNotCreated(f"Pod attached to PVC {pvc_obj.name} was not created")
    logger.info(f"Deployment pod created: {pod_obj.name}")
    return pod_obj


def get_deployment_app_pods(pod_obj):
    """
    Get all running app pods belonging to the same deployment as pod_obj.

    The app pod is re-spun on every restart, so the pod object held by a test
    goes stale and has to be looked up again by its deployment label.

    Args:
        pod_obj (Pod): Any app pod of the deployment

    Returns:
        list: Pod objects currently backing the deployment

    """
    label = f"name={pod_obj.labels.get('name')}"
    pod_dicts = res_pod.get_pods_having_label(
        label=label,
        namespace=pod_obj.namespace,
        statuses=[constants.STATUS_RUNNING],
    )
    return [res_pod.Pod(**pod_dict) for pod_dict in pod_dicts]


def wait_for_files_created(pod_obj, min_files=MIN_FILES):
    """
    Wait until the app pod has written at least min_files files to its volume.

    Polling the real file count is what makes the volume genuinely file-dense;
    a fixed sleep silently produces a sparse volume on a slow cluster, and the
    test then proves nothing about relabelling cost.

    Args:
        pod_obj (Pod): App pod writing the files
        min_files (int): Minimum number of files expected on the volume

    Raises:
        TimeoutExpiredError: if the file count is not reached in time

    """
    logger.info(f"Waiting for at least {min_files} files on pod {pod_obj.name}")
    cmd = f"find {constants.FLEXY_MNT_CONTAINER_DIR} -type f | wc -l"
    try:
        for file_count in TimeoutSampler(
            timeout=FILE_CREATION_TIMEOUT,
            sleep=60,
            func=lambda: int(pod_obj.exec_sh_cmd_on_pod(command=cmd).strip()),
        ):
            logger.info(f"Pod {pod_obj.name} has {file_count} files on its volume")
            if file_count >= min_files:
                return
    except TimeoutExpiredError:
        raise TimeoutExpiredError(
            f"Pod {pod_obj.name} did not reach {min_files} files within "
            f"{FILE_CREATION_TIMEOUT}s. The volume is not file-dense enough "
            f"to exercise SELinux relabelling."
        )


def get_random_files(pod_obj, num_of_files=MD5SUM_SAMPLE_SIZE):
    """
    Pick random files from nested directories on the pod volume.

    Args:
        pod_obj (Pod): App pod
        num_of_files (int): Number of files to sample

    Returns:
        list: Absolute paths of the sampled files

    """
    cmd = f"find {constants.FLEXY_MNT_CONTAINER_DIR} -type f | shuf -n {num_of_files}"
    random_files = pod_obj.exec_sh_cmd_on_pod(command=cmd).split()
    logger.info(f"Sampled {len(random_files)} random files from {pod_obj.name}")
    return random_files


def collect_md5sum(pod_obj, files):
    """
    Collect md5sum checksums for the given files.

    Args:
        pod_obj (Pod): App pod
        files (list): Absolute file paths

    Returns:
        list: md5sum values in the same order as files

    """
    return [
        res_pod.cal_md5sum(pod_obj=pod_obj, file_name=file_path) for file_path in files
    ]


def verify_data_integrity(pod_obj, files, expected_md5sum):
    """
    Verify that the sampled files still hold their original content.

    Args:
        pod_obj (Pod): App pod
        files (list): Absolute file paths
        expected_md5sum (list): Checksums captured before the operation

    Raises:
        AssertionError: when any checksum differs

    """
    current_md5sum = collect_md5sum(pod_obj=pod_obj, files=files)
    assert current_md5sum == expected_md5sum, (
        f"Data integrity check failed on pod {pod_obj.name}. "
        f"Expected {expected_md5sum}, got {current_md5sum}"
    )
    logger.info(f"Data integrity verified for {len(files)} files on {pod_obj.name}")


def restart_app_pods(pod_obj, wait_for_files=True):
    """
    Delete the app pods of a deployment and wait for the replacements.

    Args:
        pod_obj (Pod): Any app pod of the deployment
        wait_for_files (bool): Wait for the re-spun pod to finish rewriting
            its files before returning. The app pod command recreates the
            file tree on every start, so md5sum has to wait for it to settle
            or it reads a half written file.

    Returns:
        list: The re-spun app pod objects

    """
    app_pods = get_deployment_app_pods(pod_obj=pod_obj)
    logger.info(f"Restarting app pods: {[app_pod.name for app_pod in app_pods]}")
    for app_pod in app_pods:
        app_pod.delete(wait=True)

    new_pods = []
    for sampled_pods in TimeoutSampler(
        timeout=900, sleep=15, func=get_deployment_app_pods, pod_obj=pod_obj
    ):
        if len(sampled_pods) == len(app_pods):
            new_pods = sampled_pods
            break

    assert wait_for_pods_to_be_running(
        pod_names=[new_pod.name for new_pod in new_pods], timeout=900, sleep=15
    ), f"Re-spun pods {[p.name for p in new_pods]} did not reach Running state"

    if wait_for_files:
        wait_for_files_created(pod_obj=new_pods[0])
    return new_pods


def delete_deployment_by_name(deployment_name, namespace):
    """
    Delete a Deployment and wait until it is gone.

    Args:
        deployment_name (str): Name of the Deployment
        namespace (str): Namespace holding the Deployment

    """
    deploy_obj = ocp.OCP(kind=constants.DEPLOYMENT, namespace=namespace)
    deploy_obj.delete(resource_name=deployment_name)
    deploy_obj.wait_for_delete(resource_name=deployment_name)


@pytest.fixture()
def deployment_cleanup(request):
    """
    Track app pod deployments created by a test and remove them afterwards.

    teardown_factory only removes the Pod, which a Deployment immediately
    recreates, so the Deployment itself has to be deleted.

    Yields:
        list: append app pod objects to have their Deployment deleted

    """
    created_pods = []

    def finalizer():
        for app_pod in created_pods:
            try:
                res_pod.delete_deployment_pods(app_pod)
            except CommandFailed:
                logger.warning(f"Deployment of {app_pod.name} already removed")

    request.addfinalizer(finalizer)
    return created_pods


@magenta_squad
@tier1
@skipif_ocs_version("<4.21")
class TestSelinuxContextMount(E2ETest):
    """
    Verify SELinux context mounting for RWO and RWX persistent volumes.

    """

    @pytest.fixture(autouse=True, scope="class")
    def setup(
        self,
        request,
        project_factory_class,
        pvc_factory_class,
        service_account_factory_class,
    ):
        """
        Create file-dense RWX and RWO volumes with app pods attached.

        RWX gets two replicas sharing the volume with the same SELinux label,
        which is the supported shared-access configuration under context
        mounting.
        """
        self.__class__.proj_obj = project_factory_class()
        self.__class__.sa_obj = service_account_factory_class(
            project=self.__class__.proj_obj
        )

        logger.info("Creating RWX CephFS PVC and RWO RBD PVC")
        self.__class__.rwx_pvc = pvc_factory_class(
            interface=constants.CEPHFILESYSTEM,
            project=self.__class__.proj_obj,
            access_mode=constants.ACCESS_MODE_RWX,
            size=25,
            status=constants.STATUS_BOUND,
        )
        self.__class__.rwo_pvc = pvc_factory_class(
            interface=constants.CEPHBLOCKPOOL,
            project=self.__class__.proj_obj,
            access_mode=constants.ACCESS_MODE_RWO,
            size=25,
            status=constants.STATUS_BOUND,
        )

        self.__class__.rwx_pod = create_deployment_pod(
            pvc_obj=self.__class__.rwx_pvc,
            sa_name=self.__class__.sa_obj.name,
            interface=constants.CEPHFILESYSTEM,
            replica_count=2,
        )
        self.__class__.rwo_pod = create_deployment_pod(
            pvc_obj=self.__class__.rwo_pvc,
            sa_name=self.__class__.sa_obj.name,
            interface=constants.CEPHBLOCKPOOL,
        )

        for app_pod in (self.__class__.rwx_pod, self.__class__.rwo_pod):
            wait_for_files_created(pod_obj=app_pod)

        def finalizer():
            for app_pod in (self.__class__.rwx_pod, self.__class__.rwo_pod):
                try:
                    res_pod.delete_deployment_pods(app_pod)
                except CommandFailed:
                    logger.warning(f"Deployment of {app_pod.name} already removed")

        request.addfinalizer(finalizer)

    @polarion_id("OCS-7301")
    def test_selinux_context_mount_on_new_pvcs(self):
        """
        Verify SELinux context mounting on newly created RWX and RWO PVCs.

        Steps:
            1. Verify seLinuxMount is enabled on both ceph-csi CSIDrivers.
            2. Create RWX and RWO PVCs and app pods with 100K files across
               multiple nested directories (class setup).
            3. Take md5sum checksums of random files within the pods.
            4. Restart the application pods hosting the large number of files.
            5. Verify the data integrity of the files captured in step 3.
            6. Wait for the pods to come up and check the SELinux labels.

        """
        logger.test_step("Verify seLinuxMount is enabled on the ceph-csi CSIDrivers")
        verify_csidriver_selinux_mount_enabled()

        for app_pod, access_mode in (
            (self.rwx_pod, constants.ACCESS_MODE_RWX),
            (self.rwo_pod, constants.ACCESS_MODE_RWO),
        ):
            logger.test_step(f"Collect md5sum baseline for the {access_mode} volume")
            files = get_random_files(pod_obj=app_pod)
            initial_md5sum = collect_md5sum(pod_obj=app_pod, files=files)

            logger.test_step(
                f"Verify the {access_mode} volume is mounted with a context option"
            )
            for running_pod in get_deployment_app_pods(pod_obj=app_pod):
                verify_selinux_context_mount(pod_obj=running_pod)

            logger.test_step(f"Restart the {access_mode} app pods")
            new_pods = restart_app_pods(pod_obj=app_pod)

            logger.test_step(
                f"Verify data integrity and SELinux labels after the "
                f"{access_mode} pod restart"
            )
            verify_data_integrity(
                pod_obj=new_pods[0], files=files, expected_md5sum=initial_md5sum
            )
            for running_pod in new_pods:
                verify_selinux_context_mount(pod_obj=running_pod)

    @polarion_id("OCS-7302")
    def test_conflicting_selinux_labels_on_shared_rwx_pvc(
        self, pvc_factory, service_account_factory, deployment_cleanup
    ):
        """
        Verify shared access to a CephFS RWX volume with matching and
        conflicting SELinux labels.

        A volume can only be mounted with a single context option, so pods
        that ask for different SELinux labels on the same volume must be
        refused rather than silently relabelling the volume and breaking the
        pod that is already using it.

        Steps:
            1. Create an RWX PVC and an app pod pinned to SELinux level A.
            2. Take md5sum checksums of random files in the pod.
            3. Attach a second pod with the same SELinux level and verify it
               runs and shares the volume.
            4. Attach a third pod with a conflicting SELinux level on the same
               node and verify it never reaches Running state.
            5. Verify the original pods are unaffected and the data on the
               volume was not relabelled.

        """
        proj_obj = self.proj_obj
        sa_obj = service_account_factory(project=proj_obj)

        logger.test_step("Create an RWX PVC with a pod pinned to SELinux level A")
        rwx_pvc = pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=proj_obj,
            access_mode=constants.ACCESS_MODE_RWX,
            size=25,
            status=constants.STATUS_BOUND,
        )
        pod_a = create_deployment_pod(
            pvc_obj=rwx_pvc,
            sa_name=sa_obj.name,
            interface=constants.CEPHFILESYSTEM,
            security_context={"seLinuxOptions": {"level": SELINUX_LEVEL_A}},
        )
        deployment_cleanup.append(pod_a)
        wait_for_files_created(pod_obj=pod_a)

        logger.test_step("Collect md5sum baseline from the pod using level A")
        files = get_random_files(pod_obj=pod_a)
        initial_md5sum = collect_md5sum(pod_obj=pod_a, files=files)

        context_options = helpers.get_selinux_context_mount_options(pod_obj=pod_a)
        assert any(SELINUX_LEVEL_A in option for option in context_options), (
            f"Volume of pod {pod_a.name} was not mounted with the requested "
            f"SELinux level {SELINUX_LEVEL_A}. Mount options: {context_options}"
        )

        node_name = res_pod.get_pod_node(pod_obj=pod_a).name

        logger.test_step(
            "Attach a second pod with the same SELinux level on the same node"
        )
        pod_same_label = create_deployment_pod(
            pvc_obj=rwx_pvc,
            sa_name=sa_obj.name,
            interface=constants.CEPHFILESYSTEM,
            node_name=node_name,
            security_context={"seLinuxOptions": {"level": SELINUX_LEVEL_A}},
        )
        deployment_cleanup.append(pod_same_label)
        verify_selinux_context_mount(pod_obj=pod_same_label)
        logger.info("Pods sharing the volume with a matching label both run")

        logger.test_step(
            "Attach a pod with a conflicting SELinux level on the same node"
        )
        conflicting_pod_name = helpers.create_unique_resource_name(
            "test-selinux-conflict", "pod"
        )
        with pytest.raises(PodNotCreated):
            create_deployment_pod(
                pvc_obj=rwx_pvc,
                sa_name=sa_obj.name,
                interface=constants.CEPHFILESYSTEM,
                node_name=node_name,
                pod_name=conflicting_pod_name,
                security_context={"seLinuxOptions": {"level": SELINUX_LEVEL_B}},
            )
        logger.info(
            f"Pod requesting conflicting SELinux level {SELINUX_LEVEL_B} did not "
            f"reach Running state, as expected"
        )

        try:
            conflicting_pods = res_pod.get_pods_having_label(
                label=f"name={conflicting_pod_name}", namespace=proj_obj.namespace
            )
            assert conflicting_pods, (
                f"No pod was created for deployment {conflicting_pod_name}, so "
                f"the SELinux conflict was never actually exercised"
            )
            for pod_dict in conflicting_pods:
                pod_phase = pod_dict["status"]["phase"]
                assert pod_phase != constants.STATUS_RUNNING, (
                    f"Pod {pod_dict['metadata']['name']} requested SELinux level "
                    f"{SELINUX_LEVEL_B} on a volume already mounted with "
                    f"{SELINUX_LEVEL_A} but reached {pod_phase}"
                )

            logger.test_step(
                "Verify the original pods still run and their data was not relabelled"
            )
            for app_pod in (pod_a, pod_same_label):
                app_pod.reload()
                assert app_pod.status() == constants.STATUS_RUNNING, (
                    f"Pod {app_pod.name} is no longer Running after a conflicting "
                    f"pod tried to mount the same volume"
                )
                verify_selinux_context_mount(pod_obj=app_pod)
            verify_data_integrity(
                pod_obj=pod_a, files=files, expected_md5sum=initial_md5sum
            )
        finally:
            delete_deployment_by_name(
                deployment_name=conflicting_pod_name, namespace=proj_obj.namespace
            )

    @polarion_id("OCS-7303")
    def test_selinux_context_mount_on_snapshot_restore_and_clone(
        self,
        snapshot_factory,
        snapshot_restore_factory,
        pvc_clone_factory,
        deployment_cleanup,
    ):
        """
        Verify SELinux context mounting on restored and cloned PVCs.

        Steps:
            1. Take md5sum checksums of random files in the RWX and RWO pods.
            2. Take a snapshot of each PVC and restore it to a new PVC.
            3. Attach pods to the restored PVCs.
            4. Create a clone of each restored PVC and attach pods to it.
            5. Restart the pods and verify data integrity.
            6. Wait for the pods to come up and check the SELinux labels.

        """
        for source_pvc, source_pod, access_mode in (
            (self.rwx_pvc, self.rwx_pod, constants.ACCESS_MODE_RWX),
            (self.rwo_pvc, self.rwo_pod, constants.ACCESS_MODE_RWO),
        ):
            logger.test_step(f"Collect md5sum baseline for the {access_mode} volume")
            files = get_random_files(pod_obj=source_pod)
            initial_md5sum = collect_md5sum(pod_obj=source_pod, files=files)

            logger.test_step(f"Snapshot and restore the {access_mode} PVC")
            snap_obj = snapshot_factory(source_pvc, wait=True)
            restored_pvc = snapshot_restore_factory(
                snapshot_obj=snap_obj,
                access_mode=access_mode,
                status=constants.STATUS_BOUND,
            )

            logger.test_step(f"Clone the restored {access_mode} PVC")
            cloned_pvc = pvc_clone_factory(
                pvc_obj=restored_pvc,
                access_mode=access_mode,
                status=constants.STATUS_BOUND,
            )

            for derived_pvc, kind in (
                (restored_pvc, "restored"),
                (cloned_pvc, "cloned"),
            ):
                logger.test_step(
                    f"Attach a pod to the {kind} {access_mode} PVC and verify it"
                )
                derived_pod = helpers.create_pod(
                    interface_type=(
                        constants.CEPHFILESYSTEM
                        if access_mode == constants.ACCESS_MODE_RWX
                        else constants.CEPHBLOCKPOOL
                    ),
                    pvc_name=derived_pvc.name,
                    namespace=derived_pvc.namespace,
                    sa_name=self.sa_obj.name,
                    deployment=True,
                    pod_dict_path=constants.PERF_DEPLOY_YAML,
                )
                deployment_cleanup.append(derived_pod)
                verify_selinux_context_mount(pod_obj=derived_pod)
                verify_data_integrity(
                    pod_obj=derived_pod, files=files, expected_md5sum=initial_md5sum
                )

                logger.test_step(f"Restart the pod on the {kind} {access_mode} PVC")
                # The derived pods only hold the restored data, they do not
                # rewrite it, so there is no file creation to wait for.
                new_pods = restart_app_pods(pod_obj=derived_pod, wait_for_files=False)
                verify_selinux_context_mount(pod_obj=new_pods[0])
                verify_data_integrity(
                    pod_obj=new_pods[0], files=files, expected_md5sum=initial_md5sum
                )

    @tier4b
    @polarion_id("OCS-7304")
    def test_selinux_context_mount_after_node_shutdown(self, nodes):
        """
        Verify SELinux context mounting survives a node shutdown.

        This runs last in the class because it disrupts the shared cluster
        state the other tests rely on.

        Steps:
            1. Take md5sum checksums of random files in the RWX and RWO pods.
            2. Shut down the node on which the pods are running.
            3. Wait for the pods to be rescheduled and come up.
            4. Verify the data integrity of the files captured in step 1.
            5. Check the SELinux labels on the rescheduled pods.

        """
        logger.test_step("Collect md5sum baselines before the node shutdown")
        baselines = {}
        for app_pod, access_mode in (
            (self.rwx_pod, constants.ACCESS_MODE_RWX),
            (self.rwo_pod, constants.ACCESS_MODE_RWO),
        ):
            files = get_random_files(pod_obj=app_pod)
            baselines[access_mode] = (
                app_pod,
                files,
                collect_md5sum(pod_obj=app_pod, files=files),
            )

        target_node = res_pod.get_pod_node(pod_obj=self.rwo_pod)
        logger.test_step(f"Shut down node {target_node.name}")
        node_objs = get_node_objs(node_names=[target_node.name])
        nodes.stop_nodes(nodes=node_objs)
        wait_for_nodes_status(
            node_names=[target_node.name],
            status=constants.NODE_NOT_READY,
            timeout=600,
        )

        try:
            logger.test_step("Wait for the app pods to be rescheduled and run")
            for access_mode, (app_pod, files, initial_md5sum) in baselines.items():
                new_pods = []
                for sampled_pods in TimeoutSampler(
                    timeout=1200,
                    sleep=30,
                    func=get_deployment_app_pods,
                    pod_obj=app_pod,
                ):
                    running = [
                        sampled_pod
                        for sampled_pod in sampled_pods
                        if res_pod.get_pod_node(pod_obj=sampled_pod).name
                        != target_node.name
                    ]
                    if running:
                        new_pods = running
                        break

                logger.test_step(
                    f"Verify data integrity and SELinux label of the rescheduled "
                    f"{access_mode} pod"
                )
                verify_data_integrity(
                    pod_obj=new_pods[0], files=files, expected_md5sum=initial_md5sum
                )
                verify_selinux_context_mount(pod_obj=new_pods[0])
        finally:
            logger.info(f"Starting node {target_node.name} back up")
            nodes.start_nodes(nodes=node_objs)
            wait_for_nodes_status(
                node_names=[target_node.name],
                status=constants.NODE_READY,
                timeout=900,
            )


@magenta_squad
@tier1
@skipif_ocs_version("<4.21")
@kms_config_required
class TestSelinuxContextMountEncryptedRbd(E2ETest):
    """
    Verify SELinux context mounting over encrypted RBD volumes.

    The encryption layer sits underneath the filesystem mount, so the context
    mount option has to survive dm-crypt. This needs its own KMS backed
    StorageClass and therefore cannot share the base class setup.
    """

    @pytest.fixture(autouse=True)
    def setup(
        self,
        project_factory,
        storageclass_factory,
        pv_encryption_kms_setup_factory,
    ):
        """
        Set up the csi-kms-connection-details configmap and an encryption
        enabled RBD StorageClass.
        """
        logger.info("Setting up csi-kms-connection-details configmap")
        self.kms = pv_encryption_kms_setup_factory(kv_version="v1")
        self.proj_obj = project_factory()
        self.sc_obj = storageclass_factory(
            interface=constants.CEPHBLOCKPOOL,
            encrypted=True,
            encryption_kms_id=self.kms.kmsid,
        )
        if config.ENV_DATA["KMS_PROVIDER"].lower() == constants.VAULT_KMS_PROVIDER:
            self.kms.vault_path_token = self.kms.generate_vault_token()
            self.kms.create_vault_csi_kms_token(namespace=self.proj_obj.namespace)

    @polarion_id("OCS-7305")
    def test_selinux_context_mount_on_encrypted_rbd_pvc(
        self, pvc_factory, service_account_factory, deployment_cleanup
    ):
        """
        Verify SELinux context mounting over encrypted RBD PVCs using KMS.

        Steps:
            1. Create encrypted RBD PVCs and app pods with 100K files across
               multiple nested directories.
            2. Take md5sum checksums of random files in the pod.
            3. Restart the application pods hosting the large number of files.
            4. Verify the data integrity of the files captured in step 2.
            5. Wait for the pod to come up and check the SELinux label.

        """
        logger.test_step("Verify seLinuxMount is enabled on the ceph-csi CSIDrivers")
        verify_csidriver_selinux_mount_enabled()

        logger.test_step("Create an encrypted RBD PVC and a file-dense app pod")
        pvc_obj = pvc_factory(
            project=self.proj_obj,
            storageclass=self.sc_obj,
            access_mode=constants.ACCESS_MODE_RWO,
            size=25,
            status=constants.STATUS_BOUND,
        )
        sa_obj = service_account_factory(project=self.proj_obj)
        pod_obj = create_deployment_pod(
            pvc_obj=pvc_obj,
            sa_name=sa_obj.name,
            interface=constants.CEPHBLOCKPOOL,
        )
        deployment_cleanup.append(pod_obj)
        wait_for_files_created(pod_obj=pod_obj)

        logger.test_step("Collect md5sum baseline from the encrypted volume")
        files = get_random_files(pod_obj=pod_obj)
        initial_md5sum = collect_md5sum(pod_obj=pod_obj, files=files)

        logger.test_step("Verify the encrypted volume is mounted with a context option")
        verify_selinux_context_mount(pod_obj=pod_obj)

        logger.test_step("Restart the app pod on the encrypted volume")
        new_pods = restart_app_pods(pod_obj=pod_obj)

        logger.test_step(
            "Verify data integrity and the SELinux label after the restart"
        )
        verify_data_integrity(
            pod_obj=new_pods[0], files=files, expected_md5sum=initial_md5sum
        )
        verify_selinux_context_mount(pod_obj=new_pods[0])
