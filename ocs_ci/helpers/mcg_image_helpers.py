"""
Helpers for inspecting the MCG core container image: how big it is and what it
ships.
"""

import logging
import re

from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.mcg import MCG
from ocs_ci.ocs.resources.pod import get_pod_logs

logger = logging.getLogger(__name__)

# Paths the slim image must not ship, from the In Scope section of RHSTOR-9572
# and the per-path audit on ODFRFE-226.
REMOVED_PATHS = (
    "/tmp/noobaa-NVA.tar",
    "/tmp/noobaa-NVA.tar.gz",
    "/usr/bin/oc",
    "/usr/bin/kubectl",
    "/usr/bin/npm",
    "/usr/bin/strace",
    "/usr/bin/wget",
    "/usr/bin/nc",
    "/usr/bin/tar",
    *constants.MCG_CORE_SLIM_REMOVED_PATHS,
    *constants.MCG_CORE_HARDENING_FORBIDDEN_ARTIFACT_DIRS,
)

# Phrases in a pod log that mean something failed to load or was missing.
LOADER_ERROR_PATTERNS = (
    "cannot open shared object",
    "ERROR: ld.so",
    "symbol lookup error",
)


def get_mcg_core_containers():
    """
    Find every container that runs the MCG core image and can be inspected.

    Returns:
        list: tuples of (Pod object, container name)

    """
    return MCG.get_mcg_core_image_containers()[0]


def get_mcg_core_image():
    """
    Read the MCG core image reference from a running pod.

    Returns:
        str: the image reference, or None when no container runs the image

    """
    containers = get_mcg_core_containers()
    if not containers:
        return None
    pod_obj, container_name = containers[0]
    for container in pod_obj.get()["spec"]["containers"]:
        if container["name"] == container_name:
            return container["image"]
    return None


def get_deployed_mcg_core_image_ids():
    """
    Collect the image IDs the running MCG core containers were started from.
    Taken from the container statuses, so an older image left in the node cache
    cannot be mistaken for the deployed one.

    Returns:
        set: imageID values, typically repository@sha256:<digest> references

    """
    image_ids = set()
    for pod_obj, container_name in get_mcg_core_containers():
        statuses = pod_obj.get().get("status", {}).get("containerStatuses") or []
        for status in statuses:
            if status["name"] == container_name and status.get("imageID"):
                image_ids.add(status["imageID"])
    return image_ids


def get_mcg_core_image_size():
    """
    Read the on-disk size of the deployed MCG core image from the container
    runtime, as reported in node .status.images. This needs no registry
    credentials and is the size the cluster actually paid for.

    The node entry is matched on the sha256 digest the running containers
    report, so a stale mcg-core image still cached on the node, for example
    after an upgrade, is not measured instead.

    Returns:
        int: image size in bytes, or None when no node reports the deployed
            image

    """
    digests = {
        image_id.split("sha256:")[-1]
        for image_id in get_deployed_mcg_core_image_ids()
        if "sha256:" in image_id
    }
    if not digests:
        logger.warning("No running MCG core container reports a sha256 image ID")
        return None

    nodes = OCP(kind=constants.NODE).get().get("items", [])
    for node in nodes:
        for image in node.get("status", {}).get("images") or []:
            names = image.get("names") or []
            if any(digest in name for digest in digests for name in names):
                return image["sizeBytes"]
    return None


def probe_paths(pod_obj, container_name, paths):
    """
    Check which of the given paths exist inside a container, and how big they
    are. Uses shell built-ins only, because the usual tools may themselves have
    been removed from the image.

    A dangling symlink counts as present, so a link left behind after its
    target was removed is still reported.

    Args:
        pod_obj (Pod): the pod to look inside
        container_name (str): container within that pod
        paths (iterable): absolute paths to check

    Returns:
        dict: path -> size in bytes, holding only the paths that exist

    """
    probe = " ".join(
        f"if [ -e {path} ] || [ -L {path} ]; then "
        f"echo PRESENT {path} $(du -sb {path} 2>/dev/null | cut -f1); fi;"
        for path in paths
    )
    output = pod_obj.exec_cmd_on_pod(
        command=f"sh -c '{probe}'",
        container_name=container_name,
        out_yaml_format=False,
    )
    present = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[0] == "PRESENT":
            size = fields[2] if len(fields) > 2 and fields[2].isdigit() else "0"
            present[fields[1]] = int(size)
    return present


def find_build_artifacts(pod_obj, container_name):
    """
    Search a container for leftover build output that no path list mentions, so
    a newly introduced artifact cannot slip in unnoticed.

    Args:
        pod_obj (Pod): the pod to search
        container_name (str): container within that pod

    Returns:
        list: absolute paths of the artifacts found

    """
    search = (
        'find / -xdev \\( -name "*.o" -o -name "obj.target" -o -name "*.tar" '
        '-o -name "*.tar.gz" \\) -not -path "/proc/*" -not -path "/sys/*" '
        "2>/dev/null || true"
    )
    output = pod_obj.exec_cmd_on_pod(
        command=f"sh -c '{search}'",
        container_name=container_name,
        out_yaml_format=False,
    )
    return [line.strip() for line in output.splitlines() if line.startswith("/")]


def is_under_known_leftover_dir(path):
    """
    Check whether a path is one of the directory roots DFBUGS-13253 covers, or
    sits inside one. Matching on the directory root rather than on a bare name
    keeps an artifact appearing elsewhere in the image visible.

    Args:
        path (str): absolute path found by the artifact search

    Returns:
        bool: True when the path is excluded by DFBUGS-13253

    """
    return any(
        path == known or path.startswith(f"{known}/")
        for known in constants.MCG_CORE_SLIM_KNOWN_LEFTOVER_DIRS_DFBUGS_13253
    )


def get_missing_binaries(
    pod_obj, container_name, binaries=constants.MCG_CORE_HARDENING_REQUIRED_BINARIES
):
    """
    Check that each required command exists and is runnable in the container.

    Args:
        pod_obj (Pod): the pod to look inside
        container_name (str): container within that pod
        binaries (iterable): command names to check

    Returns:
        list: the command names that are missing

    """
    probe = " ".join(
        f"command -v {binary} >/dev/null 2>&1 || echo MISSING {binary};"
        for binary in binaries
    )
    output = pod_obj.exec_cmd_on_pod(
        command=f"sh -c '{probe}'",
        container_name=container_name,
        out_yaml_format=False,
    )
    return [
        line.split()[1]
        for line in output.splitlines()
        if line.startswith("MISSING") and len(line.split()) > 1
    ]


def get_loader_errors_in_logs(patterns=LOADER_ERROR_PATTERNS):
    """
    Read the logs of every container running the MCG core image and look for
    phrases that mean a shared library or add-on failed to load.

    The logs are fetched unfiltered and matched here, so a failed log read
    raises instead of looking like a clean log.

    Args:
        patterns (iterable): phrases that indicate a load failure

    Returns:
        dict: "pod/container" -> list of matching log lines

    """
    matches = {}
    expression = re.compile("|".join(re.escape(pattern) for pattern in patterns))
    for pod_obj, container_name in get_mcg_core_containers():
        logs = get_pod_logs(pod_name=pod_obj.name, container=container_name)
        hits = [line for line in logs.splitlines() if expression.search(line)]
        if hits:
            matches[f"{pod_obj.name}/{container_name}"] = hits
    return matches


def get_mcg_container_restart_counts():
    """
    Collect the restart count of every container running the MCG core image. A
    crash at startup followed by a successful retry would otherwise go
    unnoticed.

    Returns:
        dict: "pod/container" -> restart count

    """
    restarts = {}
    for pod_obj, container_name in get_mcg_core_containers():
        statuses = pod_obj.get().get("status", {}).get("containerStatuses") or []
        for status in statuses:
            if status["name"] == container_name:
                restarts[f"{pod_obj.name}/{container_name}"] = status["restartCount"]
    return restarts
