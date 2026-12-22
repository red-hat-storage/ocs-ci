"""
RBD operations that run a python script inside the Ceph tools pod.

The scripts run in the pod because the ``rados`` and ``rbd`` python modules are
installed only there, and because the timing must not include the ``oc rsh``
overhead.
"""

from ocs_ci.helpers.pod_helpers import exec_python_script_on_pod

TIMED_DIFF_SCRIPT = """
import json
import subprocess
import sys
import time

(image_spec,) = json.loads(sys.argv[1])
start = time.monotonic()
output = subprocess.run(
    ["rbd", "diff", "--whole-object", "--format", "json", image_spec],
    capture_output=True,
    text=True,
    check=True,
).stdout
elapsed = time.monotonic() - start
print(json.dumps({"elapsed": elapsed, "extents": json.loads(output or "[]")}))
"""

# The rbd CLI cannot address snapshots in the trash namespace, so the object
# maps of these snapshots are rebuilt by their IDs through librbd
REBUILD_SNAPSHOT_OBJECT_MAPS_SCRIPT = """
import json
import sys

import rados
import rbd

pool, image, snapshot_ids, feature_names = json.loads(sys.argv[1])
required_features = {
    name: getattr(rbd, f"RBD_FEATURE_{name.upper().replace('-', '_')}")
    for name in feature_names
}
results = []
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
cluster.connect()
try:
    ioctx = cluster.open_ioctx(pool)
    with rbd.Image(ioctx, image) as rbd_image:
        for snapshot_id in snapshot_ids:
            rbd_image.set_snap_by_id(snapshot_id)
            rbd_image.rebuild_object_map()
            features = rbd_image.features()
            results.append(
                {
                    "snapshot_id": snapshot_id,
                    "flags": rbd_image.flags(),
                    "missing_features": [
                        name
                        for name, bit in required_features.items()
                        if not features & bit
                    ],
                }
            )
            rbd_image.set_snap(None)
    ioctx.close()
finally:
    cluster.shutdown()
print(json.dumps(results))
"""


def rbd_timed_diff(pod_obj, image_spec):
    """
    Run ``rbd diff --whole-object`` in the pod and measure how long it takes.

    Args:
        pod_obj (Pod): The Ceph tools pod
        image_spec (str): The ``pool/image`` spec of the image

    Returns:
        dict: The ``elapsed`` seconds and the diff ``extents``
    """
    return exec_python_script_on_pod(pod_obj, TIMED_DIFF_SCRIPT, image_spec)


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
    return exec_python_script_on_pod(
        pod_obj,
        REBUILD_SNAPSHOT_OBJECT_MAPS_SCRIPT,
        pool,
        image,
        list(snapshot_ids),
        list(feature_names),
    )
