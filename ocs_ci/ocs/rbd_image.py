"""
Helpers for detecting and repairing RBD images that are missing the
``exclusive-lock``, ``object-map`` and ``fast-diff`` features.

The dedicated ODF CLI scan/repair command is not available yet, so detection
and repair use ``rbd`` commands in the Ceph tools pod and the ``odf rbd``
passthrough. ``get_missing_rbd_image_features`` and ``repair_rbd_image`` are the
only functions to change when the dedicated command lands.
"""

import logging
import re

from ocs_ci.framework import config
from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import UnexpectedBehaviour
from ocs_ci.ocs.resources.pod import (
    delete_pods,
    get_ceph_tools_pod,
    get_pod_logs,
    get_rbdfsplugin_provisioner_pods,
)
from ocs_ci.utility.rbd_image_utils import (
    rbd_rebuild_snapshot_object_maps,
    rbd_timed_diff,
)
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)


def _image_spec(pool, image, snapshot=None):
    """
    Build the ``pool/image[@snapshot]`` spec used by the rbd commands.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot (str): Optional snapshot name

    Returns:
        str: The image spec
    """
    spec = f"{pool}/{image}"
    return f"{spec}@{snapshot}" if snapshot else spec


def get_rbd_image_info(pool, image, snapshot=None):
    """
    Get the ``rbd info`` output of an image or of one of its snapshots.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot (str): Optional snapshot name

    Returns:
        dict: The image info, including ``id``, ``features``, ``flags`` and
            ``parent``
    """
    return get_ceph_tools_pod().exec_ceph_cmd(
        f"rbd info {_image_spec(pool, image, snapshot)}", format="json"
    )


def get_rbd_image_inventory(pool, image):
    """
    Collect the fields of an image that the repair must not change.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Returns:
        dict: The image ``id`` and the ``parent`` identity (image, ID, snapshot)
    """
    info = get_rbd_image_info(pool, image)
    parent = info.get("parent") or {}
    return {
        "id": info["id"],
        "parent": (parent.get("image"), parent.get("id"), parent.get("snapshot")),
    }


def get_rbd_image_snapshots(pool, image):
    """
    List the snapshots of an image, including the ones in the trash namespace.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Returns:
        list: Snapshot dicts as reported by ``rbd snap ls --all``
    """
    return get_ceph_tools_pod().exec_ceph_cmd(
        f"rbd snap ls --all {_image_spec(pool, image)}", format="json"
    )


def is_trash_snapshot(snapshot):
    """
    Check if a snapshot is in the trash namespace. These snapshots are removed
    by the user but are kept because a clone still references them. They can
    be addressed only by their ID.

    Args:
        snapshot (dict): A snapshot dict from ``rbd snap ls --all``

    Returns:
        bool: True if the snapshot is in the trash namespace
    """
    return snapshot.get("namespace", {}).get("type") == "trash"


def get_rbd_image_watchers(pool, image):
    """
    Get the clients that are watching an image.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Returns:
        list: The watchers, empty when no client uses the image
    """
    status = get_ceph_tools_pod().exec_ceph_cmd(
        f"rbd status {_image_spec(pool, image)}", format="json"
    )
    return status.get("watchers", [])


def wait_for_no_rbd_image_watchers(pool, images, timeout=180):
    """
    Wait until none of the images has a watcher.

    Args:
        pool (str): RBD pool name
        images (list): RBD image names
        timeout (int): Timeout in seconds for each image
    """
    for image in images:
        log.info(f"Waiting for image {image} to have no watchers")
        TimeoutSampler(
            timeout=timeout,
            sleep=10,
            func=get_rbd_image_watchers,
            pool=pool,
            image=image,
        ).wait_for_func_value([])


def delete_pods_and_wait_for_no_rbd_watchers(pool, pods, pvcs):
    """
    Delete the pods and wait until the volumes are detached and the RBD images
    have no watchers.

    Args:
        pool (str): RBD pool name
        pods (list): Pods to delete
        pvcs (list): PVCs mounted by the pods

    Raises:
        UnexpectedBehaviour: If the volumes are not detached
    """
    delete_pods(pods)
    log.info("VolumeAttachments of the stopped workloads are gone")
    if not helpers.wait_for_volume_detachment(pvcs):
        raise UnexpectedBehaviour(
            "Volumes were not detached after the pods were deleted"
        )
    wait_for_no_rbd_image_watchers(pool, [pvc.get_rbd_image_name for pvc in pvcs])


def check_rbd_object_map(pool, image, snapshot=None):
    """
    Run ``rbd object-map check``. The command fails if the map is invalid.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot (str): Optional snapshot name
    """
    get_ceph_tools_pod().exec_ceph_cmd(
        f"rbd object-map check {_image_spec(pool, image, snapshot)}",
        format=None,
        out_yaml_format=False,
    )


def time_rbd_diff(pool, image):
    """
    Run ``rbd diff --whole-object`` and measure how long it takes. The command
    is timed inside the Ceph tools pod, so the ``oc rsh`` overhead is not part
    of the measurement.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Returns:
        tuple: The elapsed seconds and the list of diff extents
    """
    result = rbd_timed_diff(get_ceph_tools_pod(), _image_spec(pool, image))
    log.info(
        f"rbd diff --whole-object of {image} took {result['elapsed']:.3f}s "
        f"and returned {len(result['extents'])} extents"
    )
    return result["elapsed"], result["extents"]


def get_missing_rbd_image_features(pool, image):
    """
    Detect the required features that an image is missing.

    This is the function to replace with the dedicated ODF CLI detection
    command when it is available.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Returns:
        list: The missing required features, empty for a healthy image
    """
    features = get_rbd_image_info(pool, image)["features"]
    return [
        feature
        for feature in constants.REQUIRED_RBD_IMAGE_FEATURES
        if feature not in features
    ]


def rebuild_trash_snapshots_object_maps(pool, image, snapshot_ids):
    """
    Rebuild the object maps of trash snapshots and verify the result. The
    ``rbd`` CLI cannot address these snapshots, so the rebuild runs through
    librbd in the Ceph tools pod.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot_ids (list): IDs of the trash snapshots

    Raises:
        UnexpectedBehaviour: If a snapshot is missing a feature or has flags set
    """
    results = rbd_rebuild_snapshot_object_maps(
        get_ceph_tools_pod(),
        pool,
        image,
        list(snapshot_ids),
        list(constants.REQUIRED_RBD_IMAGE_FEATURES),
    )
    if [result["snapshot_id"] for result in results] != list(snapshot_ids):
        raise UnexpectedBehaviour(
            f"Unexpected object map rebuild result for {image}: {results}"
        )
    for result in results:
        log.info(f"Rebuilt the object map of trash snapshot of {image}: {result}")
        if result["missing_features"] or result["flags"] != 0:
            raise UnexpectedBehaviour(
                f"Trash snapshot of {image} was not repaired: {result}"
            )


def repair_rbd_image(odf_cli_runner, pool, image):
    """
    Repair an RBD image offline: enable the missing features and rebuild the
    object maps of the image and of its snapshots. The image must have no
    watchers.

    This is the function to replace with the dedicated ODF CLI repair command
    when it is available.

    Args:
        odf_cli_runner (ODFCliRunner): The ODF CLI runner
        pool (str): RBD pool name
        image (str): RBD image name

    Raises:
        UnexpectedBehaviour: If the image has watchers
    """
    watchers = get_rbd_image_watchers(pool, image)
    if watchers:
        raise UnexpectedBehaviour(
            f"Image {image} has watchers and cannot be repaired offline: {watchers}"
        )
    odf_cli_runner.run_command(
        f"rbd feature enable {_image_spec(pool, image)} "
        f"{' '.join(constants.REQUIRED_RBD_IMAGE_FEATURES)}"
    )
    odf_cli_runner.run_command(f"rbd object-map rebuild {_image_spec(pool, image)}")
    trash_snapshot_ids = []
    for snapshot in get_rbd_image_snapshots(pool, image):
        if is_trash_snapshot(snapshot):
            trash_snapshot_ids.append(snapshot["id"])
        else:
            odf_cli_runner.run_command(
                f"rbd object-map rebuild {_image_spec(pool, image, snapshot['name'])}"
            )
    if trash_snapshot_ids:
        rebuild_trash_snapshots_object_maps(pool, image, trash_snapshot_ids)


def verify_rbd_image_repaired(pool, image):
    """
    Verify the features, flags and object maps of an image and of its
    snapshots that can be addressed by name. The flags are read after the
    object map check, because a failed check invalidates the object map.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name

    Raises:
        UnexpectedBehaviour: If a required feature is missing or a flag is set
    """
    log.info(f"Image {image} has all the required features and no flags")
    missing = get_missing_rbd_image_features(pool, image)
    if missing:
        raise UnexpectedBehaviour(f"Image {image} is missing the features {missing}")
    check_rbd_object_map(pool, image)
    flags = get_rbd_image_info(pool, image)["flags"]
    if flags:
        raise UnexpectedBehaviour(f"Image {image} has flags set: {flags}")
    for snapshot in get_rbd_image_snapshots(pool, image):
        if not is_trash_snapshot(snapshot):
            check_rbd_object_map(pool, image, snapshot["name"])
            flags = get_rbd_image_info(pool, image, snapshot["name"])["flags"]
            if flags:
                raise UnexpectedBehaviour(
                    f"Snapshot {snapshot['name']} of {image} has flags set: {flags}"
                )


def get_omap_generator_logs():
    """
    Get the csi-omap-generator logs of all the RBD CSI controller pods.

    Returns:
        str: The concatenated logs
    """
    return "\n".join(
        get_pod_logs(
            pod_name=pod.name,
            container=constants.CSI_OMAP_GENERATOR_CONTAINER,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        for pod in get_rbdfsplugin_provisioner_pods()
    )


def verify_automatic_parent_repair(pool, child_image, controller_logs):
    """
    Verify that the intermediate parent of a clone or of a snapshot restore was
    repaired automatically by the CSI controller and that the repair is logged.

    Args:
        pool (str): RBD pool name
        child_image (str): RBD image name of the clone or the restore
        controller_logs (str): The csi-omap-generator logs

    Raises:
        UnexpectedBehaviour: If the repair is not logged or the parent is not
            healthy
    """
    parent = get_rbd_image_info(pool, child_image).get("parent")
    if not parent:
        raise UnexpectedBehaviour(f"Image {child_image} has no parent")
    parent_image, parent_snapshot = parent["image"], parent["snapshot"]
    log.info(f"Intermediate parent of {child_image}: {parent_image}@{parent_snapshot}")
    # The controller logs the parent snapshot by its ID, not by its name
    parent_snapshot_id = next(
        snapshot["id"]
        for snapshot in get_rbd_image_snapshots(pool, parent_image)
        if snapshot["name"] == parent_snapshot
    )
    parent_spec = re.escape(_image_spec(pool, parent_image))
    log.info(f"The automatic repair of {parent_image} is logged")
    if not re.search(
        rf"enabled missing fast-diff features on image {parent_spec}\b",
        controller_logs,
    ):
        raise UnexpectedBehaviour(
            f"No automatic feature repair log found for {parent_image}"
        )
    if not re.search(
        rf"rebuilt object map of {parent_spec}@{parent_snapshot_id}\b",
        controller_logs,
    ):
        raise UnexpectedBehaviour(
            f"No automatic object map rebuild log found for {parent_image}"
        )
    if get_missing_rbd_image_features(pool, parent_image):
        raise UnexpectedBehaviour(
            f"Intermediate parent {parent_image} is missing required features"
        )
    check_rbd_object_map(pool, parent_image)
    check_rbd_object_map(pool, parent_image, parent_snapshot)
