"""
Test that the vulnerable ``set_hostname_internal`` RPC is removed from NooBaa.

Bug: DFBUGS-10232 (original) and its backports (DFBUGS-11435 odf-4.22.z, plus
the odf-4.20.z / other z-stream clones).

The ``cluster_internal_api.set_hostname_internal`` RPC interpolated its
``hostname`` parameter unsanitized into a shell ``exec(`hostname ${hostname}`)``
call in ``src/util/os_utils.js`` ``set_hostname()`` - allowing OS command
injection / RCE as root (payload e.g. ``x;id 1>&2;exit 1;``).

The fix is a **removal**: the ``set_hostname_internal`` RPC method and the
``set_hostname()`` function are deleted, leaving only the safe
``is_valid_hostname()`` validator. Verification is therefore a static
code-absence check against the shipped noobaa-core image (there is no functional
way to exercise a deleted RPC, and no ocs-ci regression test otherwise covers
it).
"""

import logging

from ocs_ci.framework.pytest_customization.marks import (
    tier2,
    magenta_squad,
    mcg,
    runs_on_provider,
    skipif_ocs_version,
    skipif_managed_service,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs.exceptions import CommandFailed
from ocs_ci.ocs.resources.pod import get_active_noobaa_core_pod

logger = logging.getLogger(__name__)

NB_CORE_SRC = "/root/node_modules/noobaa-core/src"
NB_CORE_CONTAINER = "core"

CLUSTER_INTERNAL_API = f"{NB_CORE_SRC}/api/cluster_internal_api.js"
OS_UTILS = f"{NB_CORE_SRC}/util/os_utils.js"

# Patterns that MUST be absent on a fixed build
VULN_RPC = "set_hostname_internal"
VULN_FUNC = "function set_hostname"
# Pattern that MUST remain (the safe validator that replaced the vuln function)
SAFE_VALIDATOR = "is_valid_hostname"


def _grep_lines(core_pod, pattern, path, recursive=False):
    """
    Return matching lines for ``pattern`` in ``path`` inside the core pod.

    Args:
        core_pod (Pod): The active NooBaa core pod object
        pattern (str): ERE pattern to search for
        path (str): File or directory path inside the core container
        recursive (bool): Search recursively (directory)

    Returns:
        list[str]: Matching lines (empty if none / file absent)

    """
    flags = "-rnE" if recursive else "-nE"
    try:
        out = core_pod.exec_cmd_on_pod(
            command=f'grep {flags} -- "{pattern}" {path}',
            container_name=NB_CORE_CONTAINER,
            out_yaml_format=False,
        )
        return [line for line in str(out).splitlines() if line.strip()]
    except CommandFailed:
        # grep exits non-zero when there are no matches
        return []


@mcg
@magenta_squad
@runs_on_provider
@skipif_managed_service
@skipif_ocs_version("<4.18")
class TestSetHostnameInternalRCE(MCGTest):
    """
    Verify the OS-command-injection ``set_hostname_internal`` RPC has been
    removed from the shipped NooBaa image (DFBUGS-10232 and backports).
    """

    @tier2
    def test_set_hostname_internal_rpc_removed(self):
        """
        Assert the vulnerable RPC and function are absent and only the safe
        hostname validator remains.
        """
        core_pod = get_active_noobaa_core_pod()
        logger.info(f"Checking noobaa-core image in pod {core_pod.name}")

        # 1. The RPC method must be gone from the API schema
        rpc_in_api = _grep_lines(core_pod, VULN_RPC, CLUSTER_INTERNAL_API)
        assert not rpc_in_api, (
            f"RCE regression: '{VULN_RPC}' is still defined in "
            f"{CLUSTER_INTERNAL_API}: {rpc_in_api}"
        )

        # 2. The RPC name must not appear anywhere under src/
        rpc_anywhere = _grep_lines(core_pod, VULN_RPC, NB_CORE_SRC, recursive=True)
        assert not rpc_anywhere, (
            f"RCE regression: '{VULN_RPC}' still referenced under {NB_CORE_SRC}: "
            f"{rpc_anywhere}"
        )

        # 3. The vulnerable shell-exec function must be gone from os_utils.js
        vuln_func = _grep_lines(core_pod, VULN_FUNC, OS_UTILS)
        assert not vuln_func, (
            f"RCE regression: '{VULN_FUNC}' (the unsanitized shell-exec) is still "
            f"present in {OS_UTILS}: {vuln_func}"
        )

        # 4. The safe validator must still be present
        safe = _grep_lines(core_pod, SAFE_VALIDATOR, OS_UTILS)
        assert safe, (
            f"Expected the safe '{SAFE_VALIDATOR}' validator in {OS_UTILS}, but it "
            "was not found - the file layout may have changed; re-review the fix"
        )

        logger.info(
            "PASS: set_hostname_internal RPC and set_hostname() are removed; "
            f"only {SAFE_VALIDATOR} remains ({len(safe)} line(s))"
        )
