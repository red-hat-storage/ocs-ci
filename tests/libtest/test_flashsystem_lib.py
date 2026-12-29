"""
Exercise ocs_ci.utility.flashsystem against a real FlashSystem array.

This is the dress rehearsal for the MDR failover tests that will detach a LUN
at the array. Run it with ``san_array_dry_run: true`` first: the ``svcinfo``
lookups and the PBHA scope check run for real, so the test proves the array is
reachable, the partition resolves, the WWN maps to a volume and the mapping
carries a SCSI id, while no ``svctask`` ever reaches the array.

This file discovers its own LUN from the cluster's CNSA LocalDisks, so it has
nothing environment-specific baked in. A real failover testcase does the
opposite and names the WWN it wants, passing it straight to the library.

Requires ``data/san_details.yaml`` (or any conf) to supply::

    ENV_DATA:
      san_array_host: <array management IP>
      san_array_username: <user>
      san_array_password: <password>
      san_array_partition: <PBHA storage partition>
      san_array_dry_run: true
      # optional, defaults to cluster_name
      san_array_host_prefix: <array host name prefix for this cluster>

The array's SSH host key has to be known before the first run, since the
password is only sent to an endpoint that can prove its identity. Print the
key's fingerprint and check it against the one the array reports under
Settings -> Security before you append it, because keyscan trusts whatever
answers on the network::

    ssh-keyscan -p 22 <array management IP> > /tmp/array.key
    ssh-keygen -lf /tmp/array.key          # compare with the array's own
    cat /tmp/array.key >> ~/.ssh/known_hosts

The two tests that unmap a LUN are skipped unless ``san_array_dry_run`` is
set explicitly, so a config that simply omits it cannot detach a live LUN by
default.

Run::

    run-ci -m libtest --ocsci-conf conf/ocsci/<cluster>.yaml \\
        --ocsci-conf data/san_details.yaml \\
        tests/libtest/test_flashsystem_lib.py --cluster-name <name> \\
        --cluster-path <path>
"""

import logging

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.testlib import libtest
from ocs_ci.ocs.exceptions import FlashSystemError
from ocs_ci.utility.flashsystem import FlashSystem, get_localdisk_wwns

log = logging.getLogger(__name__)


def by_host(mappings):
    """
    Order mappings by host name so comparisons do not depend on the array.

    ``lsvdiskhostmap`` makes no ordering promise, so comparing the raw lists
    would let a reordered reply read as a changed mapping set.

    Args:
        mappings (list): Mapping dicts.

    Returns:
        list: The same mappings, sorted by host name.

    """
    return sorted(mappings, key=lambda m: m["host_name"])


@pytest.fixture
def flashsystem():
    """
    Yield a connected FlashSystem session built from ENV_DATA.
    """
    if not config.ENV_DATA.get("san_array_host"):
        pytest.skip("ENV_DATA['san_array_host'] is not set, pass data/san_details.yaml")
    with FlashSystem() as array:
        yield array


@pytest.fixture
def allow_live_mutation(flashsystem):
    """
    Refuse to unmap a live LUN unless the config says so in as many words.

    ``dry_run`` defaults to False, so a conf that simply forgets the key would
    otherwise detach a real LUN on a shared array. Live is a fine choice, but
    it has to be a choice.
    """
    if not flashsystem.dry_run and "san_array_dry_run" not in config.ENV_DATA:
        pytest.skip(
            "This test unmaps a real LUN and ENV_DATA['san_array_dry_run'] is "
            "unset. Set it explicitly: true to rehearse, false to accept the "
            "unmap."
        )


@pytest.fixture
def wwn():
    """
    Yield the WWN of a LUN discovered from this cluster's CNSA LocalDisks.
    """
    discovered = get_localdisk_wwns()
    if not discovered:
        pytest.skip("No CNSA LocalDisk on this cluster to exercise the library with")
    name, value = sorted(discovered.items())[0]
    log.info("Exercising LocalDisk %s, WWN %s", name, value)
    return value


@libtest
class TestFlashSystemLib:
    """
    Validate the FlashSystem library against a live array.
    """

    def test_localdisk_wwns_are_readable(self):
        """
        LocalDisk names yield usable WWNs.

        ``spec.device`` is a transient ``/dev/dm-*`` name, so the whole
        library depends on the WWN being recoverable from the resource name.
        """
        discovered = get_localdisk_wwns()
        log.info("LocalDisks on this cluster: %s", discovered)
        assert discovered, "no LocalDisk yielded a WWN"

    def test_partition_resolves(self, flashsystem):
        """
        The configured PBHA partition exists and reports its HA state.
        """
        status = flashsystem.get_ha_status()
        log.info("Partition %s: %s", flashsystem.partition, status)
        assert status.get("id"), "lspartition row has no id"

    def test_cli_column_sets(self, flashsystem):
        """
        Record which columns this code level exposes.

        The scope check and the SCSI id restore both depend on columns that
        are not guaranteed across code levels, so log what we actually get
        before a failover test starts relying on them.
        """
        volumes = flashsystem._list("svcinfo lsvdisk -delim :")
        hosts = flashsystem._list("svcinfo lshost -delim :")
        log.info("lsvdisk columns: %s", sorted(volumes[0]) if volumes else [])
        log.info("lshost columns: %s", sorted(hosts[0]) if hosts else [])
        log.info("%d volume(s), %d host(s)", len(volumes), len(hosts))
        assert volumes, "lsvdisk returned no volumes"

    def test_volume_lookup_by_wwn(self, flashsystem, wwn):
        """
        The WWN resolves to a volume inside the configured partition.
        """
        volume = flashsystem.get_volume(wwn)
        log.info(
            "WWN %s is volume %s (id %s) in volume group %s",
            wwn,
            volume.get("name"),
            volume.get("id"),
            volume.get("volume_group_name"),
        )
        assert volume.get("name")

    def test_volume_is_mapped(self, flashsystem, wwn):
        """
        The LUN has at least one host mapping, each carrying a SCSI id.
        """
        mappings = flashsystem.get_mappings(wwn)
        assert mappings, f"WWN {wwn} is not mapped to any host"
        for mapping in mappings:
            log.info(
                "mapped to host %s at SCSI id %s",
                mapping["host_name"],
                mapping["scsi_id"],
            )
            assert mapping["scsi_id"], (
                f"mapping to {mapping['host_name']} has no SCSI id, so "
                f"attach_lun cannot restore it"
            )

    def test_detach_is_scoped_to_this_cluster(self, flashsystem, wwn):
        """
        The default detach scope never reaches the peer cluster's hosts.

        A Metro-DR failover has to leave the peer holding the LUN, so this is
        the property that makes the library safe to point at a shared array.

        The expected set is spelled out here rather than taken as the
        complement of what the library selected. Deriving the peer from the
        selection would make the test agree with any rule the library used,
        including a wrong one.
        """
        prefix = flashsystem.host_prefix
        present = flashsystem.get_mappings(wwn)

        # The boundary rule, written out independently of the library: a host
        # belongs to this cluster when it is the prefix or the prefix followed
        # by a separator. 'metro-dr-node1' is not a host of 'metro'.
        mine = sorted(
            m["host_name"]
            for m in present
            if m["host_name"] == prefix or m["host_name"].startswith(f"{prefix}-")
        )
        peer = sorted(m["host_name"] for m in present if m["host_name"] not in mine)

        scoped = sorted(
            m["host_name"] for m in flashsystem.mappings_for_cluster(present)
        )
        log.info(
            "%d of %d mapping(s) belong to %s: %s; peer keeps %s",
            len(scoped),
            len(present),
            prefix,
            scoped,
            peer,
        )

        assert mine, (
            f"no mapped host belongs to {prefix!r}; set ENV_DATA "
            f"san_array_host_prefix to match "
            f"{sorted(m['host_name'] for m in present)}"
        )
        assert scoped == mine, (
            f"detach scope disagrees with the host names: library chose "
            f"{scoped}, the names say {mine}"
        )
        assert not set(scoped) & set(peer), (
            f"the detach scope reaches hosts outside {prefix!r}: "
            f"{sorted(set(scoped) & set(peer))}"
        )

    def test_prefix_does_not_reach_a_similarly_named_cluster(self, flashsystem):
        """
        Scoping by prefix stops at the name boundary.

        ``mdrfaautoc1`` must not pull in ``mdrfaautoc11``'s hosts. The guard is
        the ``-`` separator, which is the only thing standing between a scoped
        detach and the peer cluster on a shared array.
        """
        prefix = flashsystem.host_prefix
        sample = [
            {"host_name": f"{prefix}-n1"},
            {"host_name": f"{prefix}1-n1"},
            {"host_name": f"{prefix}x"},
            {"host_name": prefix},
        ]
        scoped = [m["host_name"] for m in flashsystem.mappings_for_cluster(sample)]
        log.info("prefix %r selected %s out of %s", prefix, scoped, sample)
        assert scoped == [f"{prefix}-n1", prefix]

    def test_empty_selection_is_refused(self, flashsystem, wwn):
        """
        An empty host list must fail, not fall through to the whole cluster.

        ``hosts=[]`` reads as "nothing selected". Treating it as "unspecified"
        would quietly unmap every host of the local cluster, which is the one
        mistake a caller cannot see in the arguments they passed.
        """
        with pytest.raises(FlashSystemError, match="empty hosts list"):
            flashsystem.detach_lun(wwn, hosts=[])
        with pytest.raises(FlashSystemError, match="empty host name"):
            flashsystem.detach_lun(wwn, host="")

    def test_detach_attach_round_trip(self, flashsystem, wwn, allow_live_mutation):
        """
        Detaching and re-attaching leaves the LUN mapped exactly as before.

        Uses the ``detached_lun`` context manager, which is how a failover
        test should take a LUN away: the restore is in a ``finally``, so an
        assertion inside the block cannot leave the cluster unmapped.

        Under dry run this still exercises the lookups and scope checks and
        logs the ``svctask`` commands a failover test would issue.
        """
        before = flashsystem.get_mappings(wwn)
        expected = flashsystem.mappings_for_cluster(before)

        with flashsystem.detached_lun(wwn) as removed:
            assert by_host(removed) == by_host(expected), (
                f"detach_lun went outside this cluster: removed "
                f"{[m['host_name'] for m in removed]}, expected "
                f"{[m['host_name'] for m in expected]}"
            )
            if not flashsystem.dry_run:
                still_mapped = {m["host_name"] for m in flashsystem.get_mappings(wwn)}
                detached = {m["host_name"] for m in removed}
                assert (
                    not still_mapped & detached
                ), "LUN is still mapped to a detached host"
                peer = {m["host_name"] for m in before} - detached
                assert still_mapped == peer, (
                    f"the peer cluster lost mappings too: expected "
                    f"{sorted(peer)}, found {sorted(still_mapped)}"
                )

        if not flashsystem.dry_run:
            after = flashsystem.get_mappings(wwn)
            assert by_host(after) == by_host(
                before
            ), f"mappings changed: {before} -> {after}"

    def test_detached_lun_restores_after_a_failure(
        self, flashsystem, wwn, allow_live_mutation
    ):
        """
        The context manager puts the LUN back even when the block raises.

        This is the property the failover tests depend on - a crashing test
        must not be the reason the next one has no storage.
        """
        before = flashsystem.get_mappings(wwn)

        with pytest.raises(RuntimeError, match="deliberate"):
            with flashsystem.detached_lun(wwn):
                raise RuntimeError("deliberate failure inside the detached block")

        if not flashsystem.dry_run:
            after = flashsystem.get_mappings(wwn)
            assert by_host(after) == by_host(before), (
                f"the LUN was not restored after a failing block: "
                f"{before} -> {after}"
            )

    def test_partial_detach_restores_the_host_it_is_unsure_about(
        self, flashsystem, wwn, monkeypatch
    ):
        """
        A failed unmap command does not mean the array ignored it.

        SSH can drop after the array accepted ``rmvdiskhostmap``, so the host
        named by the failing command is in doubt. Rolling back only the
        removals the loop managed to record would leave exactly that host
        unmapped, which is the one case nobody goes looking for.

        Dry run only: the failure is injected into the CLI layer, so letting
        it run live would mean a half-detached LUN on a shared array.
        """
        if not flashsystem.dry_run:
            pytest.skip("Injecting a CLI failure would half-detach a live LUN")

        targets = flashsystem.mappings_for_cluster(flashsystem.get_mappings(wwn))
        if len(targets) < 2:
            pytest.skip("Need at least two mappings to fail part way through")

        failing_host = targets[1]["host_name"]
        real_run = flashsystem._run
        remapped = []

        def flaky_run(command):
            if command.startswith("svctask rmvdiskhostmap") and failing_host in command:
                raise FlashSystemError("the session dropped mid-unmap")
            if command.startswith("svctask mkvdiskhostmap"):
                remapped.append(command)
            return real_run(command)

        monkeypatch.setattr(flashsystem, "_run", flaky_run)

        with pytest.raises(FlashSystemError, match="dropped mid-unmap"):
            flashsystem.detach_lun(wwn)

        restored = " ".join(remapped)
        for mapping in targets:
            assert f"-host {mapping['host_name']} " in restored, (
                f"{mapping['host_name']} was not restored after the partial "
                f"detach; only these were put back: {remapped}"
            )
        assert f"-host {failing_host} " in restored, (
            f"the host whose unmap failed ({failing_host}) was assumed "
            f"untouched instead of being re-read and restored"
        )

    def test_a_failing_restore_does_not_hide_the_block_failure(
        self, flashsystem, wwn, monkeypatch
    ):
        """
        Cleanup trouble must not displace the exception from the block.

        An exception raised in a ``finally`` replaces the one travelling
        through it. If a broken restore did that, a failing failover test
        would report an array problem and send the reader looking at the
        storage instead of at the assertion that actually failed.

        The restore itself is stubbed out, so this only runs under dry run -
        letting it loose against a live array is how you leave a LUN
        unmapped for real.
        """
        if not flashsystem.dry_run:
            pytest.skip("Stubbing the restore would leave a live LUN unmapped")

        def exploding_restore(*_args, **_kwargs):
            raise FlashSystemError("restore could not reach the array")

        monkeypatch.setattr(flashsystem, "_restore_missing", exploding_restore)

        # The block fails: its exception wins, the restore failure is logged.
        with pytest.raises(RuntimeError, match="deliberate"):
            with flashsystem.detached_lun(wwn):
                raise RuntimeError("deliberate failure inside the detached block")

        # The block succeeds: now there is nothing to hide, so the restore
        # failure has to surface rather than pass silently.
        with pytest.raises(FlashSystemError, match="could not reach the array"):
            with flashsystem.detached_lun(wwn):
                pass
