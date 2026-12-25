"""
RBD timed diff script executed in the Ceph tools pod.
"""

import json
import subprocess
import sys
import time


def timed_diff(image_spec):
    """
    Run ``rbd diff --whole-object`` and measure execution time.

    Args:
        image_spec (str): RBD image spec in the format ``pool/image``

    Returns:
        dict: Dict containing ``elapsed`` (float in seconds) and ``extents`` (list)
    """
    start = time.monotonic()
    output = subprocess.run(
        ["rbd", "diff", "--whole-object", "--format", "json", image_spec],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    elapsed = time.monotonic() - start
    return {"elapsed": elapsed, "extents": json.loads(output or "[]")}


def main():
    (image_spec,) = json.loads(sys.argv[1])
    result = timed_diff(image_spec)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
