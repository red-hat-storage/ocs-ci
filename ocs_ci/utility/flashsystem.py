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

Host scoping: under Metro-DR both clusters' hosts are mapped to the same
volume, so unmapping every mapping would take the LUN away from both sites at
once and there would be nothing left to fail over to. :meth:`FlashSystem.detach_lun`
therefore defaults to the hosts of the cluster under test, identified by their
array host name prefix. Taking the LUN from both sites is still possible, but
only by asking for it explicitly.

Connection details come from ``ENV_DATA``, alongside the other ``san_*`` keys
the Fusion Access deployment already reads, so a run picks them up from
``data/san_details.yaml`` via ``--ocsci-conf``::

    ENV_DATA:
      san_array_host: <array management IP>
      san_array_username: <user>
      san_array_password: <password>
      san_array_partition: <PBHA storage partition>
      san_array_dry_run: false
      # optional
      san_array_host_prefix: <array host name prefix, defaults to cluster_name>
      san_array_known_hosts: <path to a known_hosts file for the array>
      san_array_trust_unknown_host_key: false

Setting ``san_array_dry_run: true`` makes every ``svctask`` log instead of run,
while the ``svcinfo`` lookups and the partition scope check still happen for
real - a full dress rehearsal of a failover test without touching the array.

Usage::

    from ocs_ci.utility.flashsystem import FlashSystem

    with FlashSystem() as fs:
        removed = fs.detach_lun(wwn)        # this cluster's hosts only
        # ... drive the failover, assert on CNSA/GPFS behaviour ...
        fs.attach_lun(wwn, mappings=removed)
"""

import logging
import os
import re
from contextlib import contextmanager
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
        host_prefix (str): Array host names starting with this belong to the
            cluster under test, and are what :meth:`detach_lun` acts on by
            default. Defaults to ``ENV_DATA['san_array_host_prefix']``, else
            ``ENV_DATA['cluster_name']``.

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
        host_prefix=None,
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
        self.host_prefix = (
            host_prefix or env.get("san_array_host_prefix") or env.get("cluster_name")
        )
        self.known_hosts = os.path.expanduser(
            env.get("san_array_known_hosts") or "~/.ssh/known_hosts"
        )
        self.trust_unknown_host_key = env.get("san_array_trust_unknown_host_key", False)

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

        Note:
            Every re-raise below uses ``from None``. paramiko takes the
            password as a keyword argument, so its frame holds the cleartext
            and any renderer that prints a chained traceback with arguments -
            pytest does, by default - writes the array password into the test
            log. Breaking the chain keeps the credential inside this frame,
            where it is only ever an attribute.

        """
        log.info("Connecting to FlashSystem %s as %s", self.host, self.username)
        client = paramiko.SSHClient()
        self._load_host_keys(client)
        connected = False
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
            connected = True
        except paramiko.BadHostKeyException as ex:
            raise FlashSystemConnectionError(
                f"Host key for {self.host}:{self.port} does not match the one "
                f"on record; refusing to send the array password. Either the "
                f"array was reinstalled, in which case drop the stale entry "
                f"from {self.known_hosts}, or the endpoint is not the array: "
                f"{ex}"
            ) from None
        except paramiko.SSHException as ex:
            if self.trust_unknown_host_key or "not found in known_hosts" not in str(ex):
                raise FlashSystemConnectionError(
                    f"SSH connection to {self.host}:{self.port} failed: {ex}"
                ) from None
            raise FlashSystemConnectionError(
                f"Host key for {self.host}:{self.port} is unknown, so the "
                f"array password was not sent. Record the key once with "
                f"'ssh-keyscan -p {self.port} {self.host} >> {self.known_hosts}' "
                f"after checking it against the array, or set ENV_DATA "
                f"san_array_trust_unknown_host_key: true to accept it blindly."
            ) from None
        except OSError as ex:
            raise FlashSystemConnectionError(
                f"SSH connection to {self.host}:{self.port} failed: {ex}"
            ) from None
        finally:
            if not connected:
                # paramiko can raise with the transport already built - a
                # rejected password is the common case - and then nothing owns
                # the socket, since self._ssh is never assigned. Closing here
                # is the only point at which the client is still reachable.
                client.close()
        self._ssh = client
        log.info("Connected to FlashSystem %s", self.host)

    def _load_host_keys(self, client):
        """
        Point the client at the known_hosts file and pick a missing-key policy.

        The array is authenticated with a password, so an endpoint that can
        present an unverified host key can simply collect it. Unknown keys are
        therefore rejected unless the caller has explicitly opted out.

        Args:
            client (paramiko.SSHClient): Client to configure.

        """
        if os.path.isfile(self.known_hosts):
            client.load_host_keys(self.known_hosts)
        else:
            client.load_system_host_keys()

        if self.trust_unknown_host_key:
            log.warning(
                "san_array_trust_unknown_host_key is set; accepting whatever "
                "host key %s presents",
                self.host,
            )
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        else:
            client.set_missing_host_key_policy(paramiko.RejectPolicy())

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
            # -1 means the channel closed without the array ever sending a
            # status. Empty output then looks exactly like a clean svctask, so
            # without this a dropped session reads as a successful unmap.
            status = stdout.channel.recv_exit_status()
        except (paramiko.SSHException, OSError) as ex:
            raise FlashSystemConnectionError(f"SSH exec failed for {command!r}: {ex}")

        errors = [ln for ln in f"{out}\n{err}".splitlines() if CMMVC_ERROR.match(ln)]
        if errors:
            raise FlashSystemError(f"Command failed [{command!r}]: {'; '.join(errors)}")

        if status == -1:
            raise FlashSystemConnectionError(
                f"The session to {self.host} closed before the array reported "
                f"a status for {command!r}; whether it ran is unknown"
            )
        if status != 0:
            raise FlashSystemError(
                f"Command failed [{command!r}] with exit status {status}: "
                f"{err or out or 'no output'}"
            )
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

    def get_volume(self, wwn, mutating=False):
        """
        Find the volume carrying a given WWN.

        Args:
            wwn (str): Volume WWN, in any spelling accepted by
                :func:`normalize_wwn`.
            mutating (bool): Set by callers that are about to change mappings.
                Those require a configured storage partition, so that an
                unscoped run cannot unmap another cluster's LUN.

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

        self._assert_in_partition(volume, mutating=mutating)
        return volume

    def _assert_in_partition(self, volume, mutating=False):
        """
        Confirm a volume belongs to the configured storage partition.

        Args:
            volume (dict): Volume attributes from :meth:`get_volume`.
            mutating (bool): Whether the caller is about to change mappings.

        Raises:
            FlashSystemScopeError: If the volume is outside the partition, or
                if no partition is configured and the caller is mutating.

        """
        if not self.partition:
            if mutating:
                raise FlashSystemScopeError(
                    f"No storage partition configured, so volume "
                    f"{volume.get('name')!r} cannot be confirmed to belong to "
                    f"the cluster under test; refusing to change its mappings. "
                    f"Set ENV_DATA san_array_partition."
                )
            log.warning(
                "No storage partition configured; reading volume %r without a "
                "PBHA scope check",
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

    def get_mappings(self, wwn, mutating=False):
        """
        List the host mappings a volume currently has.

        Args:
            wwn (str): Volume WWN.
            mutating (bool): Passed through to :meth:`get_volume`, so a caller
                about to change mappings gets the stricter scope check.

        Returns:
            list: One dict per mapping, with ``volume_name``, ``host_name``
                and ``scsi_id``.

        """
        volume = self.get_volume(wwn, mutating=mutating)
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

    def mappings_for_cluster(self, mappings, host_prefix=None):
        """
        Narrow a mapping list to the hosts of one cluster.

        Under Metro-DR the same volume is mapped to both clusters' hosts, so
        this is what keeps a failover test from pulling the LUN out from under
        the cluster it is failing over to.

        Args:
            mappings (list): Mappings as returned by :meth:`get_mappings`.
            host_prefix (str): Array host name prefix identifying the cluster.
                Defaults to :attr:`host_prefix`.

        Returns:
            list: The subset of ``mappings`` whose host belongs to the cluster.

        Raises:
            FlashSystemError: If no prefix is configured to scope by.

        """
        prefix = host_prefix or self.host_prefix
        if not prefix:
            raise FlashSystemError(
                "Cannot tell which hosts belong to the cluster under test: "
                "neither ENV_DATA san_array_host_prefix nor cluster_name is "
                "set. Set one, or name the hosts explicitly."
            )
        return [
            m
            for m in mappings
            if m["host_name"] == prefix or m["host_name"].startswith(f"{prefix}-")
        ]

    def detach_lun(self, wwn, host=None, hosts=None, all_hosts=False):
        """
        Unmap a LUN so the hosts using it lose every path to it.

        By default only this cluster's hosts are unmapped, so the peer cluster
        keeps the LUN and the test has somewhere to fail over to. Unmapping
        both sites at once has to be asked for with ``all_hosts``.

        Args:
            wwn (str): Volume WWN, typically taken from the LocalDisk name.
            host (str): Unmap from this host only, to model a single node
                losing the LUN.
            hosts (list): Unmap from exactly these hosts.
            all_hosts (bool): Unmap from every host the volume is mapped to,
                across both clusters. Models the volume going away entirely.

        Returns:
            list: The mappings that were removed. Pass this straight back to
                :meth:`attach_lun` to restore the LUN exactly as it was.

        Raises:
            FlashSystemError: If more than one selection is given, if an
                explicit selection is empty, or if the selection matches no
                mapping.

        Note:
            A failure part way through is rolled back from the array's own
            view of the mappings, not from the list of removals this method
            managed to record. An SSH drop can land after the array accepted
            an unmap, so the host named by the failed command is in doubt and
            has to be re-read rather than assumed untouched.

            If the rollback itself fails the cluster is left degraded, and a
            log line is no use to a caller that has to decide what to do. The
            ``FlashSystemError`` raised in that case carries
            ``unrestored_mappings``, the mappings that may still be missing,
            and ``detach_error``, the failure that started it.

        """
        # Tested against None, not truthiness: hosts=[] has to mean "nothing
        # selected" and fail, not fall through to the default and take the
        # whole cluster's mappings with it.
        selectors = [host is not None, hosts is not None, bool(all_hosts)]
        if sum(selectors) > 1:
            raise FlashSystemError(
                "detach_lun takes at most one of host, hosts or all_hosts"
            )
        if host is not None and not host:
            raise FlashSystemError("detach_lun was given an empty host name")
        if hosts is not None and not hosts:
            raise FlashSystemError(
                "detach_lun was given an empty hosts list; omit the argument "
                "to detach this cluster's hosts, or pass all_hosts=True to "
                "detach every host"
            )

        present = self.get_mappings(wwn, mutating=True)
        if host is not None:
            mappings = [m for m in present if m["host_name"] == host]
            scope = f"host {host!r}"
        elif hosts is not None:
            wanted = set(hosts)
            mappings = [m for m in present if m["host_name"] in wanted]
            scope = f"hosts {sorted(wanted)}"
        elif all_hosts:
            mappings = list(present)
            scope = "every host"
        else:
            mappings = self.mappings_for_cluster(present)
            scope = f"hosts of cluster {self.host_prefix!r}"

        if not mappings:
            raise FlashSystemError(
                f"Volume with WWN {normalize_wwn(wwn)} has no mapping to "
                f"{scope} to detach; it is mapped to "
                f"{sorted(m['host_name'] for m in present)}"
            )

        log.info(
            "Detaching %d of %d mapping(s), scoped to %s",
            len(mappings),
            len(present),
            scope,
        )

        # Record each removal as it happens, so a failure part way through can
        # put back what was already taken rather than leaving the volume half
        # unmapped.
        removed = []
        try:
            for mapping in mappings:
                self._run(
                    f"svctask rmvdiskhostmap "
                    f"-host {self._safe(mapping['host_name'])} "
                    f"{self._safe(mapping['volume_name'])}"
                )
                removed.append(mapping)
                log.info(
                    "Detached volume %s from host %s (was SCSI id %s)",
                    mapping["volume_name"],
                    mapping["host_name"],
                    mapping["scsi_id"],
                )
        except Exception as ex:
            # Recovery works from the full intended set, not from `removed`.
            # The command that just failed may still have reached the array -
            # an SSH drop after it was accepted looks identical from here - so
            # the host it names is in doubt and `removed` does not list it.
            # _restore_missing re-reads the array and puts back whatever is
            # actually gone, which settles that doubt without guessing.
            log.error(
                "Detach failed part way through after removing %d of %d "
                "mapping(s); restoring from the array's own view",
                len(removed),
                len(mappings),
            )
            try:
                self._restore_missing(wwn, mappings)
            except Exception as restore_ex:
                failure = FlashSystemError(
                    f"Detach of volume with WWN {normalize_wwn(wwn)} failed "
                    f"and the mappings could not be put back. The volume may "
                    f"still be unmapped from "
                    f"{sorted(m['host_name'] for m in mappings)}; check the "
                    f"array before this cluster is used again. The detach "
                    f"itself failed with: {ex}"
                )
                # The caller cannot act on a log line. Carrying the records
                # means a fixture can retry the restore or fail the session.
                failure.unrestored_mappings = mappings
                failure.detach_error = ex
                raise failure from restore_ex
            raise

        untouched = [m for m in present if m not in removed]
        try:
            self.verify_detached(wwn, removed, remaining=untouched)
        except Exception as ex:
            # Verification runs after the unmaps, outside the rollback above.
            # A failure here is the worst case for the caller: the volume is
            # detached, no `removed` list ever reaches them, and so no
            # `finally` of theirs can put it back. Restore before propagating.
            log.error(
                "Detach verification failed; restoring the %d mapping(s) that "
                "were removed",
                len(removed),
            )
            try:
                self._restore_missing(wwn, removed)
            except Exception as restore_ex:
                failure = FlashSystemError(
                    f"Detach of volume with WWN {normalize_wwn(wwn)} could not "
                    f"be verified and the mappings could not be put back. The "
                    f"volume may still be unmapped from "
                    f"{sorted(m['host_name'] for m in removed)}; check the "
                    f"array before this cluster is used again. Verification "
                    f"failed with: {ex}"
                )
                failure.unrestored_mappings = removed
                failure.detach_error = ex
                raise failure from restore_ex
            raise

        return removed

    def _restore_missing(self, wwn, mappings):
        """
        Put back whichever of ``mappings`` the array no longer holds.

        Re-reads before restoring rather than restoring blindly, because the
        caller is allowed to have re-attached some of them already and mapping
        a host that already has the volume is an array error, not a no-op.

        Args:
            wwn (str): Volume WWN.
            mappings (list): The mappings that should be in place.

        Returns:
            list: Mappings whose host is mapped at a SCSI id other than the
                recorded one. These are left as they are - unmapping a live
                mapping to put a near-identical one back risks more than the
                drift does - so it is for the caller to decide how loudly to
                complain about them.

        """
        if self.dry_run:
            self.attach_lun(wwn, mappings=mappings)
            return []

        current = {m["host_name"]: m["scsi_id"] for m in self.get_mappings(wwn)}

        missing = [m for m in mappings if m["host_name"] not in current]
        if missing:
            log.info("Restoring %d mapping(s)", len(missing))
            self.attach_lun(wwn, mappings=missing)

        # Only mappings that carried an id in can drift: attach_lun lets the
        # array choose when scsi_id is empty, so there is nothing to compare.
        return [
            m
            for m in mappings
            if m["host_name"] in current
            and m["scsi_id"]
            and current[m["host_name"]] != m["scsi_id"]
        ]

    def verify_detached(self, wwn, removed, remaining=None):
        """
        Confirm the array really dropped the mappings it said it dropped.

        ``svctask rmvdiskhostmap`` returning no error is not proof: the CLI
        reports per-command success, so a mapping that survives a partial
        reconcile would otherwise be read as a clean detach and the test would
        go on to assert against a LUN the host can still see.

        Checking what is left behind matters as much as what went: under
        Metro-DR the peer cluster's mappings are what the workload fails over
        onto, so losing one of those silently is the worse failure of the two.

        Args:
            wwn (str): Volume WWN.
            removed (list): Mappings that should now be gone.
            remaining (list): Mappings that should still be in place. Skipped
                when None.

        Raises:
            FlashSystemError: If a removed mapping is still present, or an
                untouched one has disappeared.

        """
        if self.dry_run:
            log.info("[dry-run] not verifying the detach, nothing was removed")
            return

        current = {m["host_name"] for m in self.get_mappings(wwn)}

        survived = sorted({m["host_name"] for m in removed} & current)
        if survived:
            raise FlashSystemError(
                f"The array accepted the unmap but volume with WWN "
                f"{normalize_wwn(wwn)} is still mapped to {survived}"
            )

        if remaining is not None:
            lost = sorted({m["host_name"] for m in remaining} - current)
            if lost:
                raise FlashSystemError(
                    f"Detaching volume with WWN {normalize_wwn(wwn)} also "
                    f"removed mappings that should have been left alone: "
                    f"{lost}"
                )

        log.info(
            "Verified: %d mapping(s) gone, %d left in place",
            len(removed),
            len(current),
        )

    @contextmanager
    def detached_lun(self, wwn, **kwargs):
        """
        Detach a LUN for the duration of a block, then put it back.

        The restore runs in a ``finally``, so a test that raises part way
        through - or is interrupted - still hands the cluster back with its
        LUN. Leaving a site unmapped is not a failure the next test recovers
        from on its own.

        Args:
            wwn (str): Volume WWN.
            **kwargs: Passed to :meth:`detach_lun` (``host``, ``hosts`` or
                ``all_hosts``).

        Yields:
            list: The mappings that were removed.

        Raises:
            FlashSystemError: If the restore fails, or if the block completed
                but a host came back at a different SCSI id than it had.

        Note:
            Nothing raised while cleaning up can displace an exception from
            the block itself. That exception is the diagnosis the caller came
            for, and a restore problem reported in its place would send them
            looking at the array instead of at their own failure. When the
            block has already failed, cleanup trouble is logged at error
            level and the original propagates.

        """
        removed = self.detach_lun(wwn, **kwargs)
        block_failed = False
        try:
            yield removed
        except BaseException:
            # BaseException, not Exception: a Ctrl-C or a timeout killing the
            # test is precisely when the LUN most needs putting back, and it
            # is also the failure the caller has to be shown.
            block_failed = True
            raise
        finally:
            try:
                drifted = self._restore_missing(wwn, removed)
            except Exception:
                if not block_failed:
                    raise
                log.exception(
                    "Could not restore the mappings for volume with WWN %s "
                    "while unwinding a failed block; it may still be detached "
                    "from %s",
                    normalize_wwn(wwn),
                    [m["host_name"] for m in removed],
                )
            else:
                if drifted:
                    detail = ", ".join(
                        f"{m['host_name']} was SCSI id {m['scsi_id']}" for m in drifted
                    )
                    message = (
                        f"Volume with WWN {normalize_wwn(wwn)} came back at a "
                        f"different SCSI id than it was detached at: {detail}. "
                        f"The mapping was left as the array has it."
                    )
                    if block_failed:
                        log.error(message)
                    else:
                        raise FlashSystemError(message)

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
        volume = self.get_volume(wwn, mutating=True)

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

        self.verify_attached(wwn, mappings)
        return mappings

    def verify_attached(self, wwn, mappings):
        """
        Confirm the mappings are back, on the SCSI ids they were on before.

        A restore that lands on a different SCSI id is worse than one that
        fails outright: the host sees a new device rather than the one it
        lost, and the test reads that as the product renumbering a LUN during
        failover. So the id is checked, not just the host.

        The volume's own status is checked too, because a mapping can be
        present while the volume behind it is offline, which looks like a
        successful restore right up until the host tries to do I/O.

        Args:
            wwn (str): Volume WWN.
            mappings (list): Mappings that should now exist.

        Raises:
            FlashSystemError: If a mapping is missing, landed on a different
                SCSI id, or the volume is not online.

        """
        if self.dry_run:
            log.info("[dry-run] not verifying the attach, nothing was mapped")
            return

        volume = self.get_volume(wwn)
        status = volume.get("status")
        if status and status != "online":
            raise FlashSystemError(
                f"Volume {volume['name']} is mapped but its status is "
                f"{status!r}, not 'online'"
            )

        current = {m["host_name"]: m["scsi_id"] for m in self.get_mappings(wwn)}

        missing = sorted(
            m["host_name"] for m in mappings if m["host_name"] not in current
        )
        if missing:
            raise FlashSystemError(
                f"The array accepted the mapping but volume {volume['name']} "
                f"is not mapped to {missing}"
            )

        # Only meaningful for mappings that carried an id in; attach_lun(host=...)
        # with no scsi_id deliberately lets the array choose.
        moved = [
            f"{m['host_name']}: asked for {m['scsi_id']}, got "
            f"{current[m['host_name']]}"
            for m in mappings
            if m.get("scsi_id") not in (None, "")
            and str(current[m["host_name"]]) != str(m["scsi_id"])
        ]
        if moved:
            raise FlashSystemError(
                f"Volume {volume['name']} came back on different SCSI id(s): "
                f"{'; '.join(moved)}"
            )

        log.info(
            "Verified: volume %s is %s and mapped to %s",
            volume["name"],
            status or "present",
            sorted(m["host_name"] for m in mappings),
        )
