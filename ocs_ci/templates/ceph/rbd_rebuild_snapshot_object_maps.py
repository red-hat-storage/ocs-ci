"""
Rebuild the object maps of RBD snapshots by their IDs using librbd.

The ``rbd`` CLI cannot address snapshots in the trash namespace, so this uses
the ``rados`` and ``rbd`` python modules, which are installed only in the Ceph
tools pod. Executed with ``python3 -c`` in the Ceph tools pod by
``exec_python_script_on_pod``.

The only argument is a JSON list: ``[pool, image, snapshot_ids, features]``
where ``features`` are the names of the required features (for example
``exclusive-lock``). Prints a JSON list with one dict per snapshot: its
``snapshot_id``, ``flags`` and ``missing_features``.
"""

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
