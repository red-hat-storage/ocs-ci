"""
Run ``rbd diff --whole-object`` and measure how long it takes.

Executed with ``python3 -c`` in the Ceph tools pod by ``exec_python_script_on_pod``.
The only argument is a JSON list: ``[image_spec]`` where ``image_spec`` is
``pool/image``. Prints a JSON dict with the ``elapsed`` seconds and the diff
``extents``.
"""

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
