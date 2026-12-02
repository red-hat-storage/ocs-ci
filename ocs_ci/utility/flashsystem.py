"""
Detach and re-attach SAN LUNs on an IBM FlashSystem array running Policy-Based
High Availability (PBHA), for FA-MDR failover testing.

A Metro-DR failover test needs to take a disk away from a running GPFS cluster
and later give it back. Doing that at the array is the closest thing to a real
storage-side failure: the LUN stops being mapped to the host, multipath loses
every path to it, and CNSA has to react. This module exposes only that - find a
volume by WWN, unmap it, map it back - and deliberately omits volume and host
creation, so a test can never destroy array state it did not create.

Volumes are addressed by WWN rather than by array volume name because the WWN
is what the OpenShift side knows. CNSA names each LocalDisk after the volume
UID, for example::

    localdisk-0x<32 hex characters>

:func:`get_localdisk_wwns` reads those names off the cluster, but the LUN under
test is passed in by the caller - a test file names the WWN it wants to pull,
rather than this module picking one.

Scoping: every operation is checked against one PBHA storage partition. A
volume outside that partition raises
:class:`~ocs_ci.ocs.exceptions.FlashSystemScopeError` before any command is
sent, which keeps a failover test from unmapping a LUN that belongs to another
cluster sharing the array.

Connection details come from ``ENV_DATA``, alongside the other ``san_*`` keys
the Fusion Access deployment already reads, so a run picks them up from
``data/san_details.yaml`` via ``--ocsci-conf``::

    ENV_DATA:
      san_array_host: <array management IP>
      san_array_username: <user>
      san_array_password: <password>
      san_array_partition: <PBHA storage partition>
      san_array_dry_run: false

Setting ``san_array_dry_run: true`` makes every ``svctask`` log instead of run,
while the ``svcinfo`` lookups and the partition scope check still happen for
real - a full dress rehearsal of a failover test without touching the array.

Usage::

    from ocs_ci.utility.flashsystem import FlashSystem

    with FlashSystem() as fs:
        removed = fs.detach_lun(wwn)
        # ... drive the failover, assert on CNSA/GPFS behaviour ...
        fs.attach_lun(wwn, mappings=removed)
"""

import logging
import re
from typing import Dict, Optional

import paramiko

from ocs_ci.framework import config
from ocs_ci.ocs import ocp
from ocs_ci.ocs.exceptions import (
    FlashSystemConnectionError,
    FlashSystemError,
    FlashSystemScopeError,
)

log = logging.getLogger(__name__)

LOCALDISK_KIND = "localdisks.scale.spectrum.ibm.com"
SCALE_NAMESPACE = "ibm-spectrum-scale"

# Spectrum Virtualize reports command failures as CMMVC<digits>E on stdout.
CMMVC_ERROR = re.compile(r"CMMVC\d+E")
WWN_CHARS = re.compile(r"^[0-9a-f]{32}$")
SAFE_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]*$")


def normalize_wwn(value):
    """
    Reduce any of the spellings a volume UID appears in to 32 lowercase hex
    characters, so a caller can paste whatever their tooling showed them.

    Accepts the LocalDisk resource name (``localdisk-0x6005...``), the ``0x``
    prefixed form, the bare UID, and the 33 character form that ``multipath``
    reports, where a leading ``3`` is the NAA designator rather than part of
    the UID.

    Args:
        value (str): WWN in any of the above spellings.

    Returns:
        str: 32 character lowercase hex WWN.

    Raises:
        ValueError: If the value does not reduce to a 32 character hex string.

    """
    wwn = str(value).strip().lower()
    wwn = re.sub(r"^localdisk-", "", wwn)
    wwn = re.sub(r"^0x", "", wwn)
    if len(wwn) == 33 and wwn.startswith("3"):
        wwn = wwn[1:]
    if not WWN_CHARS.match(wwn):
        raise ValueError(
            f"{value!r} is not a recognisable volume WWN; expected 32 hex "
            f"characters, optionally prefixed with '0x', 'localdisk-0x' or a "
            f"multipath NAA '3'"
        )
    return wwn


def get_localdisk_wwns(namespace=SCALE_NAMESPACE):
    """
    Read the WWN of every CNSA LocalDisk on the current cluster.

    ``spec.device`` holds a kernel name such as ``/dev/dm-11``, which says
    nothing about array identity, so the WWN is taken from the resource name
    instead.

    Args:
        namespace (str): Namespace holding the LocalDisk resources.

    Returns:
        dict: LocalDisk resource name mapped to its 32 character WWN.

    """
    localdisk = ocp.OCP(kind=LOCALDISK_KIND, namespace=namespace)
    wwns = {}
    for item in localdisk.get(all_namespaces=False).get("items", []):
        name = item.get("metadata", {}).get("name", "")
        try:
            wwns[name] = normalize_wwn(name)
        except ValueError:
            log.warning("Skipping LocalDisk %r, no WWN in its name", name)
    return wwns


class FlashSystem:
    """
    SSH session to one FlashSystem array, scoped to one PBHA storage partition.

    Every argument falls back to the matching ``san_array_*`` key in
    ``ENV_DATA``, so a test can just call ``FlashSystem()`` and let the run's
    conf supply the details.

    Args:
        host (str): Management IP or hostname. Defaults to
            ``ENV_DATA['san_array_host']``.
        username (str): SSH user. Defaults to
            ``ENV_DATA['san_array_username']``.
        password (str): SSH password. Defaults to
            ``ENV_DATA['san_array_password']``.
        partition (str): PBHA storage partition name or id that volumes must
            belong to. Defaults to ``ENV_DATA['san_array_partition']``. When
            left unset, scope checking is skipped and every operation is
            logged as unscoped.
        port (int): SSH port. Defaults to ``ENV_DATA['san_array_port']``, else
            22.
        connect_timeout (float): TCP connect timeout in seconds.
        dry_run (bool): Log ``svctask`` commands instead of running them.
            Read-only ``svcinfo`` commands still run, so scope checks and
            lookups behave normally. Defaults to
            ``ENV_DATA['san_array_dry_run']``, else False.

    """

    _BANNER_TIMEOUT = 30
    _CMD_TIMEOUT = 60

    def __init__(
        self,
        host=None,
        username=None,
        password=None,
        partition=None,
        port=None,
        connect_timeout=15.0,
        dry_run=None,
    ):
        env = config.ENV_DATA
        self.host = host or env.get("san_array_host")
        self.username = username or env.get("san_array_username")
        self.password = password or env.get("san_array_password")
        self.partition = partition or env.get("san_array_partition")
        self.port = port or env.get("san_array_port", 22)
        self.connect_timeout = connect_timeout
        self.dry_run = (
            env.get("san_array_dry_run", False) if dry_run is None else dry_run
        )

        missing = [
            key
            for key, value in (
                ("san_array_host", self.host),
                ("san_array_username", self.username),
                ("san_array_password", self.password),
            )
            if not value
        ]
        if missing:
            raise FlashSystemError(
                f"FlashSystem connection details are incomplete, missing "
                f"ENV_DATA {missing}. Add them to data/san_details.yaml and "
                f"pass it with --ocsci-conf."
            )

        self._ssh: Optional[paramiko.SSHClient] = None
        self._partition_row: Optional[Dict[str, str]] = None

    def connect(self):
        """
        Open the SSH session to the array management interface.

        Raises:
            FlashSystemConnectionError: If the connection or authentication
                fails.

        """
        log.info("Connecting to FlashSystem %s as %s", self.host, self.username)
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            client.connect(
                hostname=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                timeout=self.connect_timeout,
                banner_timeout=self._BANNER_TIMEOUT,
                look_for_keys=False,
                allow_agent=False,
            )
        except (paramiko.SSHException, OSError) as ex:
            raise FlashSystemConnectionError(
                f"SSH connection to {self.host}:{self.port} failed: {ex}"
            )
        self._ssh = client
        log.info("Connected to FlashSystem %s", self.host)

    def disconnect(self):
        """
        Close the SSH session.
        """
        if self._ssh is not None:
            self._ssh.close()
            self._ssh = None
            log.info("Disconnected from FlashSystem %s", self.host)

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *_):
        self.disconnect()

    def _run(self, command):
        """
        Run one Spectrum Virtualize CLI command over SSH.

        Args:
            command (str): Full CLI command.

        Returns:
            str: Command stdout, stripped.

        Raises:
            FlashSystemConnectionError: If the session is not open or drops.
            FlashSystemError: If the array returns a CMMVC error.

        """
        if self.dry_run and command.startswith("svctask"):
            log.info("[dry-run] %s", command)
            return ""

        if self._ssh is None:
            raise FlashSystemConnectionError(
                "Not connected; call connect() before running commands"
            )

        log.debug("FlashSystem CLI: %s", command)
        try:
            _, stdout, stderr = self._ssh.exec_command(
                command, timeout=self._CMD_TIMEOUT
            )
            out = stdout.read().decode("utf-8", errors="replace").strip()
            err = stderr.read().decode("utf-8", errors="replace").strip()
        except (paramiko.SSHException, OSError) as ex:
            raise FlashSystemConnectionError(f"SSH exec failed for {command!r}: {ex}")

        errors = [ln for ln in f"{out}\n{err}".splitlines() if CMMVC_ERROR.match(ln)]
        if errors:
            raise FlashSystemError(f"Command failed [{command!r}]: {'; '.join(errors)}")
        return out

    @staticmethod
    def _parse_table(output, delimiter=":"):
        """
        Parse delimited ``ls*`` list output into rows.

        Args:
            output (str): Raw command output, first line being the header.
            delimiter (str): Field delimiter passed to the CLI.

        Returns:
            list: One dict per row.

        """
        lines = [ln for ln in output.splitlines() if ln.strip()]
        if not lines:
            return []
        headers = lines[0].split(delimiter)
        rows = []
        for line in lines[1:]:
            values = line.split(delimiter)
            values += [""] * (len(headers) - len(values))
            rows.append(dict(zip(headers, values)))
        return rows

    @staticmethod
    def _parse_detail(output, delimiter=":"):
        """
        Parse single-object ``ls*`` detail output into one dict.

        Args:
            output (str): Raw command output of key/value lines.
            delimiter (str): Field delimiter passed to the CLI.

        Returns:
            dict: Attribute names mapped to values.

        """
        attrs = {}
        for line in output.splitlines():
            if not line.strip():
                continue
            key, sep, value = line.partition(delimiter)
            if not sep:
                key, _, value = line.partition(" ")
            key = key.strip()
            if key and key not in attrs:
                attrs[key] = value.strip()
        return attrs

    def _list(self, command):
        """
        Run a listing command and parse it into rows.

        Args:
            command (str): Full CLI command.

        Returns:
            list: One dict per row.

        """
        return self._parse_table(self._run(command))

    @staticmethod
    def _safe(name):
        """
        Reject object names that are not safe to interpolate into a command.

        Args:
            name (str): Array object name.

        Returns:
            str: The same name.

        Raises:
            ValueError: If the name contains unexpected characters.

        """
        if not SAFE_NAME.match(str(name)):
            raise ValueError(f"Unsafe array object name: {name!r}")
        return name

    @property
    def partition_id(self):
        """
        str: Numeric id of the configured storage partition.
        """
        if self._partition_row is None:
            rows = self._list("svcinfo lspartition -delim :")
            for row in rows:
                if self.partition in (row.get("name"), row.get("id")):
                    self._partition_row = row
                    break
            else:
                known = [r.get("name") for r in rows]
                raise FlashSystemScopeError(
                    f"Storage partition {self.partition!r} not found on "
                    f"{self.host}; available partitions: {known}"
                )
        return self._partition_row["id"]

    def get_ha_status(self):
        """
        Report the PBHA health of the configured partition.

        A failover test should record this before and after it runs, because a
        partition that was already degraded explains array-side failures that
        would otherwise look like product bugs.

        Returns:
            dict: The ``lspartition`` row for the configured partition.

        """
        self._partition_row = None
        self.partition_id
        return dict(self._partition_row)

    def get_volume(self, wwn):
        """
        Find the volume carrying a given WWN.

        Args:
            wwn (str): Volume WWN, in any spelling accepted by
                :func:`normalize_wwn`.

        Returns:
            dict: The volume's attributes, including ``name``, ``id`` and
                ``vdisk_UID``.

        Raises:
            FlashSystemError: If no volume on the array carries that WWN.
            FlashSystemScopeError: If the volume is outside the configured
                storage partition.

        """
        target = normalize_wwn(wwn)
        rows = self._list("svcinfo lsvdisk -delim :")

        volume = None
        if rows and "vdisk_UID" in rows[0]:
            volume = next(
                (r for r in rows if r.get("vdisk_UID", "").lower() == target), None
            )
        else:
            # Older code levels omit vdisk_UID from the list view, so fall back
            # to the per-volume detail view, which always carries it.
            for row in rows:
                detail = self._parse_detail(
                    self._run(f"svcinfo lsvdisk -delim : {self._safe(row['name'])}")
                )
                if detail.get("vdisk_UID", "").lower() == target:
                    volume = {**row, **detail}
                    break

        if volume is None:
            raise FlashSystemError(
                f"No volume with WWN {target} on {self.host}; "
                f"searched {len(rows)} volume(s)"
            )

        self._assert_in_partition(volume)
        return volume

    def _assert_in_partition(self, volume):
        """
        Confirm a volume belongs to the configured storage partition.

        Args:
            volume (dict): Volume attributes from :meth:`get_volume`.

        Raises:
            FlashSystemScopeError: If the volume is outside the partition.

        """
        if not self.partition:
            log.warning(
                "No storage partition configured; operating on volume %r "
                "without a PBHA scope check",
                volume.get("name"),
            )
            return

        owner = volume.get("partition_id") or volume.get("partition_name")
        if owner in (self.partition_id, self._partition_row.get("name")):
            return

        # Not every code level stamps partition_id onto lsvdisk, so fall back
        # to the volume group, which is always partition scoped under PBHA.
        group_id = volume.get("volume_group_id")
        if group_id:
            groups = self._list("svcinfo lsvolumegroup -delim :")
            group = next((g for g in groups if g.get("id") == group_id), None)
            if group and group.get("partition_id") == self.partition_id:
                return

        raise FlashSystemScopeError(
            f"Volume {volume.get('name')!r} (WWN {volume.get('vdisk_UID')}) is "
            f"not in storage partition {self.partition!r}; refusing to touch it"
        )

    def get_mappings(self, wwn):
        """
        List the host mappings a volume currently has.

        Args:
            wwn (str): Volume WWN.

        Returns:
            list: One dict per mapping, with ``volume_name``, ``host_name``
                and ``scsi_id``.

        """
        volume = self.get_volume(wwn)
        name = self._safe(volume["name"])
        mappings = [
            {
                "volume_name": volume["name"],
                "host_name": row.get("host_name") or row.get("name"),
                "scsi_id": row.get("SCSI_id") or row.get("scsi_id"),
            }
            for row in self._list(f"svcinfo lsvdiskhostmap -delim : {name}")
        ]
        log.info("Volume %s has %d mapping(s)", volume["name"], len(mappings))
        return mappings

    def detach_lun(self, wwn, host=None):
        """
        Unmap a LUN so the hosts using it lose every path to it.

        Args:
            wwn (str): Volume WWN, typically taken from the LocalDisk name.
            host (str): Unmap from this host only, to model a single node
                losing the LUN. When omitted, the volume is unmapped from
                every host, which models the whole site losing it.

        Returns:
            list: The mappings that were removed. Pass this straight back to
                :meth:`attach_lun` to restore the LUN exactly as it was.

        Raises:
            FlashSystemError: If the volume has no mapping to remove.

        """
        mappings = self.get_mappings(wwn)
        if host:
            mappings = [m for m in mappings if m["host_name"] == host]

        if not mappings:
            raise FlashSystemError(
                f"Volume with WWN {normalize_wwn(wwn)} has no mapping"
                + (f" to host {host!r}" if host else "")
                + " to detach"
            )

        for mapping in mappings:
            self._run(
                f"svctask rmvdiskhostmap "
                f"-host {self._safe(mapping['host_name'])} "
                f"{self._safe(mapping['volume_name'])}"
            )
            log.info(
                "Detached volume %s from host %s (was SCSI id %s)",
                mapping["volume_name"],
                mapping["host_name"],
                mapping["scsi_id"],
            )
        return mappings

    def attach_lun(self, wwn, mappings=None, host=None, scsi_id=None):
        """
        Map a LUN back to its hosts.

        Restoring the original SCSI id matters: a LUN that returns on a
        different id can present as a new device, which is a harness artefact
        rather than the product behaviour a failover test is trying to observe.
        Passing the list returned by :meth:`detach_lun` preserves it.

        Args:
            wwn (str): Volume WWN.
            mappings (list): Mappings previously returned by
                :meth:`detach_lun`. Takes precedence over ``host``.
            host (str): Host to map to, when no ``mappings`` are given.
            scsi_id (int): SCSI id to use with ``host``. Left to the array
                when omitted.

        Returns:
            list: The mappings that were created.

        Raises:
            FlashSystemError: If neither ``mappings`` nor ``host`` is given.

        """
        volume = self.get_volume(wwn)

        if mappings is None:
            if not host:
                raise FlashSystemError(
                    "attach_lun needs either mappings from a previous "
                    "detach_lun, or a host to map to"
                )
            mappings = [
                {
                    "volume_name": volume["name"],
                    "host_name": host,
                    "scsi_id": scsi_id,
                }
            ]

        for mapping in mappings:
            scsi = mapping.get("scsi_id")
            scsi_flag = f"-scsi {int(scsi)} " if scsi not in (None, "") else ""
            self._run(
                f"svctask mkvdiskhostmap -force "
                f"-host {self._safe(mapping['host_name'])} "
                f"{scsi_flag}{self._safe(volume['name'])}"
            )
            log.info(
                "Attached volume %s to host %s%s",
                volume["name"],
                mapping["host_name"],
                f" at SCSI id {scsi}" if scsi not in (None, "") else "",
            )
        return mappings
