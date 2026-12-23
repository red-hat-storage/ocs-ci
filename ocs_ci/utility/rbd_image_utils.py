"""
RBD operations that run a python script inside the Ceph tools pod.

The scripts run in the pod because the ``rados`` and ``rbd`` python modules are
installed only there, and because the timing must not include the ``oc rsh``
overhead.
"""

import os

from ocs_ci.helpers.pod_helpers import exec_python_script_on_pod
from ocs_ci.ocs.constants import RBD_SCRIPTS_DIR


def _load_script(script_filename):
    """
    Load script content from the scripts/python/rbd directory.

    Args:
        script_filename (str): Name of the script file

    Returns:
        str: Content of the script
    """
    script_path = os.path.join(RBD_SCRIPTS_DIR, script_filename)
    with open(script_path, "r", encoding="utf-8") as fh:
        return fh.read()


def rbd_timed_diff(pod_obj, image_spec):
    """
    Run ``rbd diff --whole-object`` in the pod and measure how long it takes.

    Args:
        pod_obj (Pod): The Ceph tools pod
        image_spec (str): The ``pool/image`` spec of the image

    Returns:
        dict: The ``elapsed`` seconds and the diff ``extents``
    """
    script = _load_script("timed_diff.py")
    return exec_python_script_on_pod(pod_obj, script, image_spec)


def rbd_rebuild_snapshot_object_maps(pod_obj, pool, image, snapshot_ids, feature_names):
    """
    Rebuild the object maps of RBD snapshots by their IDs using librbd in the pod.

    Args:
        pod_obj (Pod): The Ceph tools pod
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot_ids (list): IDs of the snapshots
        feature_names (list): Names of the required features (for example
            ``exclusive-lock``)

    Returns:
        list: One dict per snapshot with its ``snapshot_id``, ``flags`` and
            ``missing_features``
    """
    script = _load_script("rebuild_snapshot_object_maps.py")
    return exec_python_script_on_pod(
        pod_obj,
        script,
        pool,
        image,
        list(snapshot_ids),
        list(feature_names),
    )
