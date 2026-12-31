"""
Rebuild object maps of RBD snapshots by their IDs using librbd in the Ceph tools pod.

The rbd CLI cannot address snapshots in the trash namespace, so the object
maps of these snapshots are rebuilt by their IDs through librbd.
"""

import json
import sys

import rados
import rbd


def rebuild_snapshot_object_maps(pool, image, snapshot_ids, feature_names):
    """
    Rebuild the object maps of RBD snapshots by their IDs using librbd.

    Args:
        pool (str): RBD pool name
        image (str): RBD image name
        snapshot_ids (list): Snapshot IDs to rebuild
        feature_names (list): Names of required features (for example
            ``exclusive-lock``)

    Returns:
        list[dict]: Results per snapshot with ``snapshot_id``, ``flags``, and
            ``missing_features``
    """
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
    return results


def main():
    pool, image, snapshot_ids, feature_names = json.loads(sys.argv[1])
    results = rebuild_snapshot_object_maps(pool, image, snapshot_ids, feature_names)
    print(json.dumps(results))


if __name__ == "__main__":
    main()
