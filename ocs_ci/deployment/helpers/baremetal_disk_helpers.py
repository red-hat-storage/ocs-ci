"""
Bare-metal disk cleanup helpers for ODF reuse.

Wipes non-boot disks via ``scripts/bash/clean_disk_for_odf_reuse.sh`` (wipefs,
optional sgdisk zap, BlueStore metadata offsets) using a single ``oc debug``
session per node. Parallel entry point: ``clean_disks_for_nodes``.

Also provides ``detect_simulation_disk_on_node`` for BlueStore simulation disk
selection (same non-boot discovery rules as cleanup).
"""

import base64
import json
import logging
import os
import shlex
from concurrent.futures import ThreadPoolExecutor, as_completed

from ocs_ci.framework import config
from ocs_ci.ocs import constants, ocp, exceptions
from ocs_ci.ocs.exceptions import CommandFailed
from ocs_ci.utility.retry import retry

logger = logging.getLogger(__name__)

CLEAN_DISK_SCRIPT_NAME = "clean_disk_for_odf_reuse.sh"
CLEAN_DISK_SCRIPT_DEST = f"/tmp/{CLEAN_DISK_SCRIPT_NAME}"


@retry(exceptions.CommandFailed, tries=10, delay=30, backoff=1)
def disks_available_to_cleanup(worker, namespace=constants.DEFAULT_NAMESPACE):
    """
    disks available for cleanup

    Args:
        worker (object): worker node object
        namespace (str): namespace where the oc_debug command will be executed

    Returns:
        disk_names_available_for_cleanup (list): The disk names available for cleanup on a node

    """
    ocp_obj = ocp.OCP()
    cmd = """lsblk --all --noheadings --output "KNAME,PKNAME,TYPE,MOUNTPOINT" --json"""
    out = ocp_obj.exec_oc_debug_cmd(
        node=worker.name, cmd_list=[cmd], namespace=namespace
    )
    disk_to_ignore_cleanup_raw = json.loads(str(out))
    disks_available = disk_to_ignore_cleanup_raw["blockdevices"]
    boot_disks = set()
    disks_available_for_cleanup = []
    for disk in disks_available:
        # First pass: identify boot disks and filter out ROM disks
        if disk["type"] == "rom":
            continue
        if "nbd" in disk["kname"]:
            continue
        if disk["type"] == "part" and disk["mountpoint"] == "/boot":
            boot_disks.add(disk["pkname"])
        if disk["type"] == "disk":
            disks_available_for_cleanup.append(disk)

    # Second pass: filter out boot disks
    disks_available_for_cleanup = [
        disk for disk in disks_available_for_cleanup if disk["kname"] not in boot_disks
    ]
    disks_names_available_for_cleanup = [
        disk["kname"] for disk in disks_available_for_cleanup
    ]

    return disks_names_available_for_cleanup


def _disks_from_cleanup_output(script_output):
    """
    Parse device paths from clean_disk_for_odf_reuse.sh stdout.

    Prefers ``STEP: done <device>`` lines; falls back to ``STEP: cleaning``.
    """
    done_disks = []
    cleaning_disks = []
    for line in str(script_output).splitlines():
        line = line.strip()
        if line.startswith("STEP: done "):
            done_disks.append(line[len("STEP: done ") :].strip())
        elif line.startswith("STEP: cleaning "):
            cleaning_disks.append(line[len("STEP: cleaning ") :].strip())
    return done_disks or cleaning_disks


def _run_clean_disk_script(node_name, script_args, namespace, timeout=900):
    """
    Upload clean_disk_for_odf_reuse.sh and execute it in one oc debug session.

    INFO: short success summary. DEBUG: full script output.
    On failure: ERROR with full script output (``|| true`` keeps stdout available).

    Raises:
        CommandFailed: if the wipe script did not finish with ``DONE: cleaned``
    """
    script_src_path = os.path.join(
        constants.TOP_DIR, "scripts", "bash", CLEAN_DISK_SCRIPT_NAME
    )
    if not os.path.exists(script_src_path):
        raise FileNotFoundError(f"Script not found at {script_src_path}")

    with open(script_src_path, "rb") as script_file:
        script_b64 = (
            base64.b64encode(script_file.read()).decode("utf-8").replace("\n", "")
        )

    quoted_dest = shlex.quote(CLEAN_DISK_SCRIPT_DEST)
    run_argv = shlex.join(["bash", CLEAN_DISK_SCRIPT_DEST, *script_args])
    # ``2>&1 || true``: keep script diagnostics in captured stdout when wipe
    # tools fail, while still returning STEP/DONE output to the caller. silent
    # suppresses routine oc debug Starting/Removing pod stderr.
    cmd = (
        f'echo "{script_b64}" | base64 -d > {quoted_dest} && '
        f"chmod 755 {quoted_dest} && "
        f"({run_argv}) 2>&1 || true"
    )
    logger.debug(
        "Disk cleanup on %s via %s args=%s",
        node_name,
        CLEAN_DISK_SCRIPT_NAME,
        script_args,
    )
    out = str(
        ocp.OCP().exec_oc_debug_cmd(
            node=node_name,
            cmd_list=[cmd],
            namespace=namespace,
            timeout=timeout,
            secrets=[script_b64],
            use_root=True,
            # oc debug prints Starting/Removing pod lines on stderr; not real errors
            silent=True,
        )
    )

    if "DONE: cleaned" not in out:
        logger.error("Disk cleanup failed on %s. Script output:\n%s", node_name, out)
        raise CommandFailed(f"Disk cleanup failed on {node_name}")

    logger.debug("Disk cleanup output on %s:\n%s", node_name, out)
    disks = _disks_from_cleanup_output(out)
    if disks:
        disks_txt = " ".join(disks)
        logger.info(
            "Disk cleanup done on %s: wipefs, sgdisk, bluestore wipe on %s",
            node_name,
            disks_txt,
        )
    elif "DONE: cleaned 0" in out:
        logger.info("Disk cleanup done on %s: no eligible disks", node_name)
    else:
        logger.info(
            "Disk cleanup done on %s: wipefs, sgdisk, bluestore wipe on unknown devices",
            node_name,
        )
    return out


@retry(exceptions.CommandFailed, tries=10, delay=30, backoff=1)
def clean_disks(worker, namespace=constants.DEFAULT_NAMESPACE):
    """
    Perform disks cleanup on a worker via scripts/bash/clean_disk_for_odf_reuse.sh.

    One oc debug session: upload script, auto-discover non-boot disks, wipefs,
    sgdisk --zap-all when available, and BlueStore label zeroing (incl. offset 0).

    Args:
        worker (object): worker node object
        namespace (str): namespace where the oc_debug command will be executed

    """
    # --auto discovers disks on-node (same boot/rom/nbd rules as
    # disks_available_to_cleanup). Avoids a separate discover debug pod and
    # avoids major-number exclusions that skip virtio-blk on KVM/Fyre.
    script_args = ["--auto"]
    if config.DEPLOYMENT.get("partitioned_disk_on_workers", False):
        root_disk_common_path = config.ENV_DATA["baremetal"]["root_disk_common_path"]
        partition = f"{root_disk_common_path}-part5"
        logger.debug(
            "Also cleaning partition %s on %s without GPT wipe",
            partition,
            worker.name,
        )
        script_args.extend(["--no-gpt", partition])

    _run_clean_disk_script(worker.name, script_args, namespace)


def clean_disks_for_nodes(nodes, namespace=constants.DEFAULT_NAMESPACE):
    """
    Run ``clean_disks`` on each node in parallel (one ThreadPool worker per node).

    Args:
        nodes (list): node objects to wipe
        namespace (str): namespace for oc debug

    Raises:
        Exception: re-raises the first node cleanup failure after logging it
    """
    nodes = list(nodes)
    if not nodes:
        logger.info("No nodes provided for disk cleanup")
        return

    logger.info("Performing disk cleanup in parallel on %d node(s)", len(nodes))
    with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
        future_to_node = {
            executor.submit(clean_disks, node, namespace): node for node in nodes
        }
        for future in as_completed(future_to_node):
            node = future_to_node[future]
            try:
                future.result()
            except Exception:
                logger.error("Disk cleanup failed on %s", node.name)
                raise


def clean_disk(
    node_name,
    device,
    size=None,
    run_sgdisk=True,
    ocp_obj=None,
    namespace=constants.DEFAULT_NAMESPACE,
):
    """
    Perform disks cleanup for a single device via clean_disk_for_odf_reuse.sh.

    Args:
        node_name (str): name of the (worker) node where to run the disk cleanup
        device (str): path to the device to be cleaned up
        size (int): unused; size is read on the node via lsblk. Kept for
            backward-compatible callers.
        run_sgdisk (bool): if True, run sgdisk --zap-all when present on the
            host; if missing, skip zap (same as prior ocs-ci). If False, skip
            GPT wipe entirely (wipefs + BlueStore offsets only).
        ocp_obj (obj): unused; kept for backward-compatible callers
        namespace (str): namespace where the oc_debug command will be executed

    """
    if size is not None:
        logger.debug(
            "clean_disk size=%s ignored; size is obtained on-node via lsblk", size
        )
    if ocp_obj is not None:
        logger.debug("clean_disk ocp_obj ignored; oc debug is used directly")
    logger.info("Cleaning up %s on %s", device, node_name)
    script_args = [device] if run_sgdisk else ["--no-gpt", device]
    _run_clean_disk_script(node_name, script_args, namespace)


def detect_simulation_disk_on_node(wnode, namespace=None):
    """
    Detects an available /dev/sd* or /dev/nvme* disk on a given worker node.

    Uses ``disks_available_to_cleanup`` to identify non-OS disks regardless
    of platform. This avoids the alphabetical-ordering pitfall where the extra
    disk sorts before the OS disk (e.g. compute-0: sda=extra, sdb=OS would
    cause a naive ``tail -1`` to pick the OS disk).

    Args:
        wnode (ocs_ci.ocs.resources.ocs.OCS): The worker node object.
        namespace (str): Namespace for the debug pod.

    Returns:
        str or None: The detected disk path (e.g., "/dev/sdb") or None if
            not found.

    """
    namespace = namespace or constants.DEFAULT_NAMESPACE

    logger.info(
        f"Attempting to auto-detect a suitable /dev/sd*, /dev/nvme* "
        f"disk on worker node: {wnode.name}."
    )

    disk_names_available = disks_available_to_cleanup(wnode, namespace=namespace)
    candidate_disks = [
        disk_name
        for disk_name in disk_names_available
        if disk_name.startswith(("nvme", "sd"))
    ]

    if not candidate_disks:
        logger.warning(
            f"No suitable disk found for BlueStore simulation on worker node: {wnode.name}."
        )
        return None

    disk_name = f"/dev/{candidate_disks[-1]}"
    logger.info(f"Detected disk for simulation: {disk_name}")
    return disk_name
