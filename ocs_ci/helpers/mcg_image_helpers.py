"""
Helpers for inspecting the MCG core container image: how big it is and what it
ships.
"""

import logging

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import get_noobaa_pods, get_pod_logs

logger = logging.getLogger(__name__)

NOOBAA_CORE_MODULE_DIR = "/root/node_modules/noobaa-core"
NODE_RDKAFKA_DIR = f"{NOOBAA_CORE_MODULE_DIR}/node_modules/node-rdkafka"
LIBRDKAFKA_DIR = f"{NODE_RDKAFKA_DIR}/deps/librdkafka"

# Paths the slim image must not ship, from the In Scope section of RHSTOR-9572
# and the per-path audit on ODFRFE-226.
REMOVED_PATHS = (
    "/tmp/noobaa-NVA.tar",
    "/tmp/noobaa-NVA.tar.gz",
    "/usr/bin/oc",
    "/usr/bin/kubectl",
    "/usr/bin/npm",
    "/usr/local/bin/npm",
    "/usr/bin/vim",
    "/usr/share/vim",
    "/usr/bin/strace",
    "/usr/bin/lsof",
    "/usr/bin/wget",
    "/usr/bin/nc",
    "/usr/bin/tar",
    "/usr/share/doc/nodejs",
    f"{NOOBAA_CORE_MODULE_DIR}/build/Release/obj.target",
    f"{NODE_RDKAFKA_DIR}/build/Release/obj.target",
    f"{LIBRDKAFKA_DIR}/examples",
    f"{LIBRDKAFKA_DIR}/src",
)

# Paths that RHSTOR-9572 listed but the 5.1 image still ships, tracked by
# DFBUGS-13253. Excluded so the test reports real regressions rather than a
# known defect. Delete entries here as the fix lands to put them back under
# test; when the tuple is empty, delete it and its uses.
KNOWN_LEFTOVERS_DFBUGS_13253 = (
    "/usr/bin/lsof",
    "/usr/share/doc/nodejs",
    f"{NOOBAA_CORE_MODULE_DIR}/build/Release/obj.target",
    f"{NODE_RDKAFKA_DIR}/build/Release/obj.target",
)

# Directory fragments holding the leftover compiler output that DFBUGS-13253
# covers. Used to filter the open artifact search so it still catches new
# leftovers appearing anywhere else.
KNOWN_LEFTOVER_DIRS_DFBUGS_13253 = (
    "obj.target",
    f"{LIBRDKAFKA_DIR}/src-cpp",
    f"{LIBRDKAFKA_DIR}/tests",
)

# Commands the runtime needs. node runs the product, the rest are what an
# engineer needs to look at a live pod now that the debug tooling is gone.
REQUIRED_BINARIES = (
    "node",
    "bash",
    "sh",
    "openssl",
    "ps",
    "less",
    "cat",
    "grep",
    "sed",
    "find",
)

REQUIRED_FILES = (
    "/etc/rsyslog.conf",
    "/etc/logrotate.d/noobaa-logrotate",
)

# Compiled add-ons most at risk from the move to a minimal base image.
NATIVE_ADDON_DIR = f"{NOOBAA_CORE_MODULE_DIR}/build/Release"
NODE_RDKAFKA_REQUIRE_PATH = NODE_RDKAFKA_DIR

# Phrases in a pod log that mean something failed to load or was missing.
LOADER_ERROR_PATTERNS = (
    "cannot open shared object",
    "ERROR: ld.so",
    "symbol lookup error",
)


def get_mcg_core_containers():
    """
    Find every running container that uses the MCG core image. Covers
    noobaa-core, noobaa-endpoint, noobaa-bg-workers and pv-pool agent pods.

    Returns:
        list: tuples of (Pod object, container name)

    """
    containers = []
    for pod_obj in get_noobaa_pods():
        for container in pod_obj.get().get("spec", {}).get("containers", []):
            if constants.MCG_CORE_IMAGE_NAME in container.get("image", ""):
                containers.append((pod_obj, container["name"]))
    return containers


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


def get_mcg_core_image_size():
    """
    Read the on-disk size of the MCG core image from the container runtime, as
    reported in node .status.images. This needs no registry credentials and is
    the size the cluster actually paid for.

    Returns:
        int: image size in bytes, or None when no node reports the image

    """
    nodes = OCP(kind=constants.NODE).get().get("items", [])
    for node in nodes:
        for image in node.get("status", {}).get("images") or []:
            if any(
                constants.MCG_CORE_IMAGE_NAME in name for name in image.get("names", [])
            ):
                return image["sizeBytes"]
    return None


def probe_paths(pod_obj, container_name, paths):
    """
    Check which of the given paths exist inside a container, and how big they
    are. Uses shell built-ins only, because the usual tools may themselves have
    been removed from the image.

    Args:
        pod_obj (Pod): the pod to look inside
        container_name (str): container within that pod
        paths (iterable): absolute paths to check

    Returns:
        dict: path -> size in bytes, holding only the paths that exist

    """
    probe = " ".join(
        f"if [ -e {path} ]; then echo PRESENT {path} $(du -sb {path} "
        f"2>/dev/null | cut -f1); fi;"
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


def get_missing_binaries(pod_obj, container_name, binaries=REQUIRED_BINARIES):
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

    Args:
        patterns (iterable): phrases that indicate a load failure

    Returns:
        dict: "pod/container" -> list of matching log lines

    """
    matches = {}
    grep_expression = "|".join(patterns)
    for pod_obj, container_name in get_mcg_core_containers():
        hits = get_pod_logs(
            pod_name=pod_obj.name,
            container=container_name,
            grep=grep_expression,
            regex=True,
            first_match_only=False,
        )
        if hits.strip():
            matches[f"{pod_obj.name}/{container_name}"] = hits.splitlines()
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
    pods = OCP(
        kind=constants.POD,
        namespace=config.ENV_DATA["cluster_namespace"],
        selector=constants.NOOBAA_APP_LABEL,
    ).get()
    for pod_data in pods.get("items", []):
        images = {
            container["name"]: container.get("image", "")
            for container in pod_data["spec"]["containers"]
        }
        for status in pod_data.get("status", {}).get("containerStatuses") or []:
            if constants.MCG_CORE_IMAGE_NAME in images.get(status["name"], ""):
                name = f"{pod_data['metadata']['name']}/{status['name']}"
                restarts[name] = status["restartCount"]
    return restarts
