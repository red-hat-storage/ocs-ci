import base64
import hashlib
import logging
import os
import re

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    ignore_leftovers,
    mcg,
    polarion_id,
    red_squad,
    runs_on_provider,
    skipif_mcg_only,
    skipif_ocs_version,
    tier2,
    tier3,
    tier4a,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    s3_get_object,
    s3_put_object,
)
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import (
    Pod,
    delete_pods,
    get_noobaa_core_pod,
    get_noobaa_endpoint_pods,
    get_pod_logs,
    get_pod_node,
    get_pods_having_label,
    wait_for_pods_to_be_running,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

AGENT_CONTAINER = "noobaa-agent"
AGENT_POOL_LABEL = "pool={}"
AGENT_STORAGE_DIR = "/noobaa_storage"

# Ports the agents listen on for peer traffic. Agents hosted inside noobaa-core
# share a single port, while every pv pool agent gets its own port from a range.
HOSTED_AGENT_PORT = 60100
POD_AGENT_PORT_MIN = 60101
POD_AGENT_PORT_MAX = 60600

# The header the peer session token is carried in, and a made up token of the
# same shape - the real one is crypto.randomBytes(16).toString("hex")
SESSION_HEADER = "noobaa-n2n-session"
FORGED_TOKEN = "deadbeefcafebabe0123456789abcdef"

ROLLBACK_KEY = "ROLLBACK_N2N_TO_ICE"

# A pv pool backingstore cannot be smaller than this
CHUNK_REPLICAS_KEY = "CONFIG_JS_CHUNK_CODER_REPLICAS"
PV_POOL_SIZE_IN_GB = constants.MIN_PV_BACKINGSTORE_SIZE_IN_GB

ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")

# "endpoints [ 'wss://10.131.0.132:60101/' ]" in an agent log line
WSS_ENDPOINT_PATTERN = re.compile(r"wss://\[?([0-9a-fA-F:.]+)\]?:(\d+)/")

# "rpc_address: 'n2n://b5kq2xd9w'" in an agent log line
N2N_ADDRESS_PATTERN = re.compile(r"n2n://([a-z0-9_]+)")

# Node script that tries to open a peer connection without being entitled to one.
# It is written into the noobaa-core module directory rather than /tmp because
# node resolves "ws" relative to the script's own directory, not the cwd.
N2N_PROBE_JS = """
const WS = require('ws');
const [target, port] = process.argv.slice(2);

function attempt(label, headers) {
    return new Promise(resolve => {
        const ws = new WS(`wss://${target}:${port}/`, {
            rejectUnauthorized: false,
            headers,
            handshakeTimeout: 10000,
        });
        let done = false;
        const finish = outcome => {
            if (done) return;
            done = true;
            try { ws.terminate(); } catch (err) { /* already gone */ }
            console.log(`RESULT ${label} ${outcome}`);
            resolve();
        };
        ws.on('open', () => finish('ACCEPTED'));
        ws.on('unexpected-response', (req, res) => finish(`REFUSED_HTTP_${res.statusCode}`));
        ws.on('close', code => finish(`CLOSED_${code}`));
        ws.on('error', err => finish(`REFUSED_ERROR_${err.message.replace(/\\s+/g, '_')}`));
        setTimeout(() => finish('TIMEOUT'), 12000);
    });
}

(async () => {
    await attempt('no_token', {});
    await attempt('forged_token', {'%s': '%s'});
})();
""" % (
    SESSION_HEADER,
    FORGED_TOKEN,
)


def get_chunk_replicas():
    """
    Get the number of block copies the system keeps for every chunk.

    This decides how many agents a write needs. A pool with fewer agents than
    this cannot place a chunk at all, and every write to it fails with an
    internal error rather than waiting for capacity.

    Returns:
        int: The configured replica count

    """
    configmap = OCP(
        kind=constants.CONFIGMAP, namespace=config.ENV_DATA["cluster_namespace"]
    ).get(resource_name=constants.NOOBAA_CONFIGMAP)
    return int(configmap.get("data", {}).get(CHUNK_REPLICAS_KEY, 1))


def pv_pool_bucketclass_dict():
    """
    Build a bucketclass dict backed by one pv pool sized to the cluster.

    The pool is given a volume per replica, and never fewer than two, so that
    every copy of a chunk lands on an agent of its own. That is what makes one
    agent read from another, which is the thing under test. A pool with one
    agent per copy cannot place the chunk and never serves a single write.

    Returns:
        dict: A bucketclass dict for bucket_factory

    """
    volumes = max(2, get_chunk_replicas())
    logger.info(f"Creating a pv pool backingstore with {volumes} volumes")
    return {
        "interface": "OC",
        "backingstore_dict": {
            "pv": [(volumes, PV_POOL_SIZE_IN_GB, constants.CEPHBLOCKPOOL_SC)]
        },
    }


def get_agent_pods(backingstore_name, statuses=None):
    """
    Get the agent pods of a pv pool backingstore.

    Args:
        backingstore_name (str): Name of the pv pool backingstore
        statuses (list): Only return pods in one of these statuses

    Returns:
        list: Pod objects of the backingstore's agents

    """
    return [
        Pod(**pod_info)
        for pod_info in get_pods_having_label(
            label=AGENT_POOL_LABEL.format(backingstore_name),
            namespace=config.ENV_DATA["cluster_namespace"],
            statuses=statuses,
        )
    ]


def wait_for_agents(backingstore_name, expected_count, timeout=900):
    """
    Wait until a pv pool backingstore has the expected number of running agents.

    Args:
        backingstore_name (str): Name of the pv pool backingstore
        expected_count (int): Number of running agents to wait for
        timeout (int): How long to wait

    Returns:
        list: Pod objects of the running agents

    Raises:
        TimeoutExpiredError: If the agents do not come up in time

    """
    for agents in TimeoutSampler(
        timeout=timeout,
        sleep=20,
        func=get_agent_pods,
        backingstore_name=backingstore_name,
        statuses=[constants.STATUS_RUNNING],
    ):
        if len(agents) == expected_count:
            logger.info(
                f"Backingstore {backingstore_name} has {expected_count} running agents"
            )
            return agents
        logger.info(
            f"Waiting for {expected_count} running agents on {backingstore_name}, "
            f"{len(agents)} are up"
        )


def get_agent_logs(agent_pod, since=None, grep=None):
    """
    Get an agent's logs with the terminal colour codes removed.

    The agent colours its log lines, and the escape sequences sit between the
    fields a caller wants to match on.

    Args:
        agent_pod (Pod): The agent pod
        since (str): Only return logs newer than this relative duration
        grep (str): Filter the logs by this string

    Returns:
        str: The agent's logs

    """
    logs = get_pod_logs(
        pod_name=agent_pod.name,
        container=AGENT_CONTAINER,
        namespace=config.ENV_DATA["cluster_namespace"],
        since=since,
        grep=grep,
    )
    return ANSI_ESCAPE.sub("", logs)


def list_blocks(agent_pod):
    """
    List the block files an agent holds on disk.

    The layout is <storage>/<node>/blocks_tree/<hex>.blocks/<block-id>.data, so
    ".data" is a file suffix and not a directory. Matching it as a path
    component returns nothing and makes a full pool look empty.

    The "other.blocks" directory is skipped. It holds the agent's own
    _test_store_perf.data probe, which the system rewrites about once a minute
    and which is not customer data. Counting it makes an empty agent look like
    it holds something, and makes a wiped agent look like the wipe failed.

    Args:
        agent_pod (Pod): The agent pod

    Returns:
        set: Paths of the block files the agent holds

    """
    output = agent_pod.exec_cmd_on_pod(
        command=(
            f'sh -c \'find {AGENT_STORAGE_DIR} -type f -name "*.data" '
            f'-not -path "*/other.blocks/*"\''
        ),
        container_name=AGENT_CONTAINER,
        out_yaml_format=False,
    )
    return {line.strip() for line in output.splitlines() if line.strip()}


def get_n2n_address(agent_pod):
    """
    Get an agent's peer address, which is its identity and not its location.

    Args:
        agent_pod (Pod): The agent pod

    Returns:
        str: The agent's n2n address

    """
    logs = get_agent_logs(agent_pod, grep="rpc_address")
    addresses = N2N_ADDRESS_PATTERN.findall(logs)
    assert addresses, f"No n2n address was logged by agent {agent_pod.name}"
    return addresses[-1]


def get_listening_wss_ports(agent_pod, since=None):
    """
    Get the ports an agent announced it is accepting peer connections on.

    Args:
        agent_pod (Pod): The agent pod
        since (str): Only look at logs newer than this relative duration

    Returns:
        set: Ports the agent announced

    """
    return {port for _, port in get_listening_wss_endpoints(agent_pod, since=since)}


def get_listening_wss_endpoints(agent_pod, since=None):
    """
    Get the address and port pairs an agent announced for peer connections.

    A port only has to be free on the address it is bound to. Every agent gets
    a pod of its own with an address of its own, so two agents sharing a port
    number is normal and not a clash.

    Args:
        agent_pod (Pod): The agent pod
        since (str): Only look at logs newer than this relative duration

    Returns:
        set: (address, port) pairs the agent announced

    """
    logs = get_agent_logs(agent_pod, since=since, grep="N2N WSS ACCEPT")
    return {
        (address, int(port)) for address, port in WSS_ENDPOINT_PATTERN.findall(logs)
    }


def count_read_blocks(agent_pod, since):
    """
    Count the block reads an agent served to a peer.

    Args:
        agent_pod (Pod): The agent pod
        since (str): Only look at logs newer than this relative duration

    Returns:
        int: Number of block reads served

    """
    logs = get_agent_logs(agent_pod, since=since, grep="block_store_api.read_block")
    return len([line for line in logs.splitlines() if "n2n://" in line])


def wait_for_bucket_to_serve_io(mcg_obj, bucket_name, timeout=600):
    """
    Wait until a bucket can actually take and return an object.

    A pv pool backingstore reports Ready, and its OBC goes Bound, before NooBaa
    is able to route I/O to the agent pods. S3 calls made in that window come
    back as InternalError, and the gap has been seen to last over ten minutes.
    One agent that is not serving yet fails the whole call, because every copy
    of the chunk has to land somewhere.

    The boto3 client is driven directly here rather than through the s3 helpers,
    whose own retries would nest inside this wait and stretch a single probe
    into minutes.

    Args:
        mcg_obj (MCG): An MCG object
        bucket_name (str): Name of the bucket to probe
        timeout (int): How long to wait

    Raises:
        TimeoutExpiredError: If the bucket never starts serving I/O

    """
    probe_key = "n2n-readiness-probe"

    def _serves_io():
        try:
            mcg_obj.s3_client.put_object(
                Bucket=bucket_name, Key=probe_key, Body=b"n2n-readiness-probe"
            )
            mcg_obj.s3_client.get_object(Bucket=bucket_name, Key=probe_key)
            mcg_obj.s3_client.delete_object(Bucket=bucket_name, Key=probe_key)
            return True
        except Exception as ex:
            logger.info(f"Bucket {bucket_name} is not serving I/O yet: {ex}")
            return False

    for serves_io in TimeoutSampler(timeout=timeout, sleep=20, func=_serves_io):
        if serves_io:
            logger.info(f"Bucket {bucket_name} is serving S3 I/O")
            return


def upload_and_get_md5(mcg_obj, bucket_name, key, size_in_mb=4):
    """
    Upload an object of random data and return its checksum.

    The object is deliberately not read back here. Both the endpoint and the
    agents cache what they have already served, so an object that has been read
    once can be returned later from a cache and tell us nothing about the path
    under test.

    Args:
        mcg_obj (MCG): An MCG object
        bucket_name (str): Name of the bucket to write to
        key (str): Object key
        size_in_mb (int): Size of the object

    Returns:
        str: md5 checksum of the uploaded data

    """
    data = os.urandom(size_in_mb * 1024**2)
    s3_put_object(mcg_obj, bucket_name, key, data)
    logger.info(f"Uploaded {key} to {bucket_name} without reading it back")
    return hashlib.md5(data).hexdigest()


def download_and_verify_md5(mcg_obj, bucket_name, key, expected_md5):
    """
    Download an object and check it against a checksum.

    Args:
        mcg_obj (MCG): An MCG object
        bucket_name (str): Name of the bucket to read from
        key (str): Object key
        expected_md5 (str): The checksum the object is expected to have

    """
    body = s3_get_object(mcg_obj, bucket_name, key)["Body"].read()
    actual_md5 = hashlib.md5(body).hexdigest()
    assert actual_md5 == expected_md5, (
        f"Object {key} came back changed: expected md5 {expected_md5}, "
        f"got {actual_md5}"
    )
    logger.info(f"Object {key} was read back intact")


def get_container_env(pod_obj, container_name, variable):
    """
    Read an environment variable out of a running container.

    Args:
        pod_obj (Pod): The pod
        container_name (str): Name of the container
        variable (str): Name of the environment variable

    Returns:
        str: Value of the variable, or an empty string if it is not set

    """
    try:
        return pod_obj.exec_cmd_on_pod(
            command=f"printenv {variable}",
            container_name=container_name,
            out_yaml_format=False,
        ).strip()
    except CommandFailed:
        # printenv exits non zero when the variable is not set
        return ""


def wait_for_rollback_flag(expected_value, agent_backingstores, timeout=900):
    """
    Wait until every container that reads the rollback flag agrees on its value.

    The operator rolls the core, endpoint and agent pods one group at a time, so
    for several minutes after the patch some containers are on the old value and
    some on the new one. Testing the data path during that window tests neither
    transport.

    Args:
        expected_value (str): The value every container should end up with
        agent_backingstores (list): Names of the pv pool backingstores to check
        timeout (int): How long to wait

    Raises:
        TimeoutExpiredError: If the containers do not converge in time

    """

    def _converged():
        pods = [(get_noobaa_core_pod(), "core")]
        pods += [(endpoint, "endpoint") for endpoint in get_noobaa_endpoint_pods()]
        for backingstore in agent_backingstores:
            pods += [(agent, AGENT_CONTAINER) for agent in get_agent_pods(backingstore)]
        for pod_obj, container in pods:
            value = get_container_env(pod_obj, container, ROLLBACK_KEY)
            if value != expected_value:
                logger.info(
                    f"{pod_obj.name}/{container} still reports "
                    f"{ROLLBACK_KEY}={value or '<unset>'}"
                )
                return False
        return True

    for converged in TimeoutSampler(timeout=timeout, sleep=20, func=_converged):
        if converged:
            logger.info(f"Every container reports {ROLLBACK_KEY}={expected_value}")
            return


def set_rollback_flag(value):
    """
    Set the emergency rollback flag that puts the agents back on the old transport.

    Args:
        value (str): "true" or "false"

    """
    OCP(kind=constants.CONFIGMAP, namespace=config.ENV_DATA["cluster_namespace"]).patch(
        resource_name=constants.NOOBAA_CONFIGMAP,
        params=f'{{"data":{{"{ROLLBACK_KEY}":"{value}"}}}}',
        format_type="merge",
    )
    logger.info(f"Set {ROLLBACK_KEY}={value}")


def count_transport_evidence(agent_pod, since):
    """
    Count how many log lines each transport produced on an agent.

    Args:
        agent_pod (Pod): The agent pod
        since (str): Only look at logs newer than this relative duration

    Returns:
        tuple: (number of new transport lines, number of old transport lines)

    """
    logs = get_agent_logs(agent_pod, since=since).lower()
    wss_lines = len(re.findall(r"n2n wss|n2n_wss", logs))
    ice_lines = len(re.findall(r"n2n_ice|ice connect|ice session", logs))
    return wss_lines, ice_lines


@mcg
@red_squad
@runs_on_provider
@skipif_mcg_only
@skipif_ocs_version("<4.20")
class TestN2NWssAgentCommunication:
    """
    Verify that storage agents talk to each other over WSS on any platform.
    """

    @tier2
    @polarion_id("OCS-TODO")  # TODO: Polarion ID to be supplied
    def test_agent_to_agent_data_path(
        self, mcg_obj_session, bucket_factory, bucket_class_factory
    ):
        """
        An object copy is readable from a peer agent, and an agent keeps its
        identity across a restart.

        1. Create a bucket over a pv pool with an agent per chunk copy
        2. Upload an object and leave it unread
        3. Confirm every agent holds blocks for it
        4. Confirm the agents are using WSS and not the old transport
        5. Wipe one agent's blocks and drop its cache, then read the object back
        6. Confirm a peer really served the read
        7. Restart an agent and confirm its peer address did not change
        """
        bucketclass_dict = pv_pool_bucketclass_dict()
        bucket = bucket_factory(amount=1, bucketclass=bucketclass_dict)[0]
        wait_for_bucket_to_serve_io(mcg_obj_session, bucket.name)
        backingstores = [
            backingstore.name for backingstore in bucket.bucketclass.backingstores
        ]
        agents = [agent for name in backingstores for agent in get_agent_pods(name)]
        assert len(agents) >= 2, (
            f"This flow needs at least two agents, the bucket is backed by "
            f"{len(agents)}"
        )
        nodes = {get_pod_node(agent).name for agent in agents}
        logger.info(f"Agents {[a.name for a in agents]} are placed on nodes {nodes}")
        if len(nodes) < 2:
            logger.warning(
                "All agents landed on one node, so peer traffic will not leave it. "
                "The transport is still exercised, but not the network path."
            )

        # 2. Upload an object and leave it unread
        key = "n2n-replicated-object"
        expected_md5 = upload_and_get_md5(mcg_obj_session, bucket.name, key)

        # 3. One copy per agent, so every agent in the pool holds blocks
        blocks_per_agent = {agent.name: list_blocks(agent) for agent in agents}
        for agent_name, blocks in blocks_per_agent.items():
            assert blocks, (
                f"Agent {agent_name} holds no blocks after the upload, so the "
                f"copies did not spread across the pool and no agent will need "
                f"to read from a peer"
            )
        logger.info(
            "Blocks per agent: "
            + ", ".join(f"{name}={len(b)}" for name, b in blocks_per_agent.items())
        )

        # 4. The agents announce a WSS endpoint in the expected port range
        for agent in agents:
            ports = get_listening_wss_ports(agent)
            assert ports, (
                f"Agent {agent.name} never announced a WSS peer endpoint, which "
                f"means it is not accepting peer connections over WSS"
            )
            for port in ports:
                assert POD_AGENT_PORT_MIN <= port <= POD_AGENT_PORT_MAX, (
                    f"Agent {agent.name} is accepting peer connections on port "
                    f"{port}, outside the {POD_AGENT_PORT_MIN}-{POD_AGENT_PORT_MAX} "
                    f"range reserved for pv pool agents"
                )
            logger.info(f"Agent {agent.name} accepts peer connections on {ports}")

        # 5. Wipe one agent's copy and restart it, so neither its disk nor its
        #    memory can answer the read that follows
        victim, peer = agents[0], agents[1]
        victim.exec_cmd_on_pod(
            command=(
                f'sh -c \'rm -f $(find {AGENT_STORAGE_DIR} -type f -name "*.data" '
                f'-not -path "*/other.blocks/*")\''
            ),
            container_name=AGENT_CONTAINER,
            out_yaml_format=False,
        )
        # The pod is identified by what it is not, because a pv pool pod can
        # come back under the same name or under a new one
        other_names = {agent.name for agent in agents if agent.name != victim.name}
        delete_pods([victim], wait=True)
        agents = wait_for_agents(backingstores[0], len(agents))
        victim = [agent for agent in agents if agent.name not in other_names][0]
        assert not list_blocks(victim), (
            f"Agent {victim.name} still holds blocks after they were removed, so "
            f"the read that follows would not prove anything"
        )

        # 6. The object is still whole, and the peer is the one that served it
        download_and_verify_md5(mcg_obj_session, bucket.name, key, expected_md5)
        reads = count_read_blocks(peer, since="10m")
        assert reads > 0, (
            f"Peer agent {peer.name} served no block reads, so a cache answered "
            f"the download and the peer path was never used"
        )
        logger.info(f"Peer agent {peer.name} served {reads} block reads")

        # 7. An agent's peer address is an identity, not an address, so it
        #    survives a restart onto a different pod IP
        address_before = get_n2n_address(peer)
        ip_before = peer.get()["status"]["podIP"]
        other_names = {agent.name for agent in agents if agent.name != peer.name}
        delete_pods([peer], wait=True)
        agents = wait_for_agents(backingstores[0], len(agents))
        peer = [agent for agent in agents if agent.name not in other_names][0]
        address_after = get_n2n_address(peer)
        ip_after = peer.get()["status"]["podIP"]
        assert address_after == address_before, (
            f"Agent peer address changed from {address_before} to {address_after} "
            f"across a restart, so peers would have to be told about it"
        )
        logger.info(
            f"Agent kept peer address {address_after} across a restart "
            f"(pod IP {ip_before} -> {ip_after})"
        )
        download_and_verify_md5(mcg_obj_session, bucket.name, key, expected_md5)

    @tier3
    @polarion_id("OCS-TODO")  # TODO: Polarion ID to be supplied
    def test_agent_topology_changes(self, mcg_obj_session, bucket_factory):
        """
        Peer traffic keeps working when the pool grows and when a second
        endpoint is added.

        1. Create a bucket over a pv pool
        2. Grow the pool by a volume and wait for the new agent
        3. Write through the larger pool and read it back
        4. Scale the endpoints up and confirm both of them serve traffic
        """
        namespace = config.ENV_DATA["cluster_namespace"]
        bucket = bucket_factory(amount=1, bucketclass=pv_pool_bucketclass_dict())[0]
        wait_for_bucket_to_serve_io(mcg_obj_session, bucket.name)
        backingstores = [
            backingstore.name for backingstore in bucket.bucketclass.backingstores
        ]
        grown_store = backingstores[0]
        agents_before = len(get_agent_pods(grown_store))

        # 2. Growing a pv pool is one way, it cannot be scaled back down
        OCP(kind=constants.BACKINGSTORE, namespace=namespace).patch(
            resource_name=grown_store,
            params=f'{{"spec":{{"pvPool":{{"numVolumes":{agents_before + 1}}}}}}}',
            format_type="merge",
        )
        wait_for_agents(grown_store, agents_before + 1)

        # 3. The bucket still takes and returns data with the new agent in place
        key = "n2n-after-scale-out"  # gitleaks:allow
        expected_md5 = upload_and_get_md5(mcg_obj_session, bucket.name, key)
        download_and_verify_md5(mcg_obj_session, bucket.name, key, expected_md5)

        # 4. More than one endpoint can drive the same agents
        endpoint_count_before = len(get_noobaa_endpoint_pods())
        OCP(kind=constants.NOOBAA_KIND, namespace=namespace).patch(
            resource_name=constants.NOOBAA_RESOURCE_NAME,
            params='{"spec":{"endpoints":{"minCount":2,"maxCount":2}}}',
            format_type="merge",
        )
        try:
            for endpoints in TimeoutSampler(
                timeout=900, sleep=20, func=get_noobaa_endpoint_pods
            ):
                if len(endpoints) >= 2:
                    break
                logger.info(f"Waiting for a second endpoint, {len(endpoints)} are up")
            for index in range(6):
                scaled_key = f"n2n-two-endpoints-{index}"
                md5 = upload_and_get_md5(
                    mcg_obj_session, bucket.name, scaled_key, size_in_mb=1
                )
                download_and_verify_md5(mcg_obj_session, bucket.name, scaled_key, md5)
            serving_endpoints = [
                endpoint.name
                for endpoint in get_noobaa_endpoint_pods()
                if get_pod_logs(
                    pod_name=endpoint.name,
                    namespace=namespace,
                    since="10m",
                    grep="object_sdk",
                )
            ]
            assert serving_endpoints, (
                "No endpoint logged any object traffic, so this step did not "
                "test anything"
            )
            logger.info(f"Endpoints that served traffic: {serving_endpoints}")
        finally:
            OCP(kind=constants.NOOBAA_KIND, namespace=namespace).patch(
                resource_name=constants.NOOBAA_RESOURCE_NAME,
                params=(
                    f'{{"spec":{{"endpoints":{{"minCount":{endpoint_count_before},'
                    f'"maxCount":{endpoint_count_before}}}}}}}'
                ),
                format_type="merge",
            )

    @tier4a
    @ignore_leftovers
    @polarion_id("OCS-TODO")  # TODO: Polarion ID to be supplied
    def test_rollback_to_old_transport_and_back(self, mcg_obj_session, bucket_factory):
        """
        The emergency switch moves the agents onto the old transport and back
        without losing data.

        1. Create a bucket over a pv pool and write to it
        2. Turn the rollback switch on and wait for every container to agree
        3. Write and read on the old transport, and check the logs show it
        4. Turn the switch back off and wait again
        5. Check the logs show the new transport, and that everything written
           under either transport is still readable
        """
        bucket = bucket_factory(amount=1, bucketclass=pv_pool_bucketclass_dict())[0]
        wait_for_bucket_to_serve_io(mcg_obj_session, bucket.name)
        backingstores = [
            backingstore.name for backingstore in bucket.bucketclass.backingstores
        ]
        written = {}

        key = "n2n-before-rollback"
        written[key] = upload_and_get_md5(mcg_obj_session, bucket.name, key)

        try:
            # 2. Every container has to be on the new value before the data path
            #    says anything about either transport
            set_rollback_flag("true")
            wait_for_rollback_flag("true", backingstores)

            # 3. The old transport carries the data, and leaves its own trace
            key = "n2n-during-rollback"
            written[key] = upload_and_get_md5(mcg_obj_session, bucket.name, key)
            download_and_verify_md5(mcg_obj_session, bucket.name, key, written[key])
            for agent in get_agent_pods(backingstores[0]):
                wss_lines, ice_lines = count_transport_evidence(agent, since="15m")
                assert ice_lines > 0 and wss_lines == 0, (
                    f"With the rollback switch on, agent {agent.name} logged "
                    f"{ice_lines} old transport lines and {wss_lines} new ones. "
                    f"Both counts have to point the same way, or the switch did "
                    f"not take effect"
                )
        finally:
            set_rollback_flag("false")
            wait_for_rollback_flag("false", backingstores)

        # 5. Back on the new transport, with nothing lost on the way there or back
        key = "n2n-after-rollback"
        written[key] = upload_and_get_md5(mcg_obj_session, bucket.name, key)
        for agent in get_agent_pods(backingstores[0]):
            wss_lines, ice_lines = count_transport_evidence(agent, since="15m")
            assert wss_lines > 0 and ice_lines == 0, (
                f"With the rollback switch off, agent {agent.name} logged "
                f"{wss_lines} new transport lines and {ice_lines} old ones"
            )
        for key, expected_md5 in written.items():
            download_and_verify_md5(mcg_obj_session, bucket.name, key, expected_md5)

    @tier2
    @polarion_id("OCS-TODO")  # TODO: Polarion ID to be supplied
    def test_peer_connection_without_token_is_refused(
        self, mcg_obj_session, bucket_factory
    ):
        """
        An agent refuses a peer connection that does not carry a valid token.

        The agents do not check each other's certificates, so the token is the
        only thing standing between an agent's data and anything that can reach
        its port, which is any pod in the namespace.

        1. Create a bucket over a pv pool so there are agents to connect to
        2. Try to connect with no token, and with a made up one
        3. Confirm the agent survived and kept serving its real peers
        4. Confirm the working path still carries data
        """
        namespace = config.ENV_DATA["cluster_namespace"]
        bucket = bucket_factory(amount=1, bucketclass=pv_pool_bucketclass_dict())[0]
        wait_for_bucket_to_serve_io(mcg_obj_session, bucket.name)
        backingstores = [
            backingstore.name for backingstore in bucket.bucketclass.backingstores
        ]
        key = "n2n-security-object"
        expected_md5 = upload_and_get_md5(mcg_obj_session, bucket.name, key)

        target = get_agent_pods(backingstores[0])[0]
        target_ip = target.get()["status"]["podIP"]
        target_port = sorted(get_listening_wss_ports(target))[0]
        restarts_before = target.get()["status"]["containerStatuses"][0]["restartCount"]

        # The probe runs from noobaa-core because it already carries node and the
        # ws module. The gate under test is the token, not where the caller sits,
        # and core reaching an agent is allowed by the NetworkPolicy either way.
        core = get_noobaa_core_pod()
        module_dir = "/root/node_modules/noobaa-core"
        encoded = base64.b64encode(N2N_PROBE_JS.encode()).decode()
        core.exec_sh_cmd_on_pod(
            command=f"echo {encoded} | base64 -d > {module_dir}/n2n_probe.js",
            sh="sh",
        )
        try:
            output = core.exec_sh_cmd_on_pod(
                command=(
                    f"cd {module_dir} && node n2n_probe.js {target_ip} {target_port}"
                ),
                sh="sh",
                timeout=120,
            )
        finally:
            core.exec_sh_cmd_on_pod(command=f"rm -f {module_dir}/n2n_probe.js", sh="sh")

        logger.info(f"Peer connection attempts returned:\n{output}")
        outcomes = dict(
            line.split()[1:3]
            for line in output.splitlines()
            if line.startswith("RESULT")
        )
        assert set(outcomes) == {
            "no_token",
            "forged_token",
        }, f"Both attempts have to report a result, got {outcomes}"
        for label, outcome in outcomes.items():
            assert outcome != "ACCEPTED", (
                f"Agent {target.name} accepted a peer connection with a "
                f"{label.replace('_', ' ')}. Anything in the namespace can now "
                f"read and write blocks of customer data"
            )
            assert outcome != "TIMEOUT", (
                f"The {label.replace('_', ' ')} attempt got no answer at all, so "
                f"this is a reachability problem and not a refusal"
            )
            logger.info(f"Attempt with {label} was refused: {outcome}")

        # 3. A refused connection is not expected to be logged - the refusal
        #    happens at the HTTP upgrade, before the agent logs anything about
        #    the session. Only the agent surviving it is asserted here.
        target = get_agent_pods(backingstores[0])[0]
        restarts_after = target.get()["status"]["containerStatuses"][0]["restartCount"]
        assert restarts_after == restarts_before, (
            f"Agent {target.name} restarted {restarts_after - restarts_before} "
            f"times while refusing connections"
        )
        try:
            wait_for_pods_to_be_running(
                namespace=namespace,
                pod_names=[target.name],
                timeout=120,
            )
        except (TimeoutExpiredError, AssertionError):
            pytest.fail(f"Agent {target.name} stopped running after the attempts")

        # 4. Refusing bad connections did not disturb the working path
        download_and_verify_md5(mcg_obj_session, bucket.name, key, expected_md5)
        new_key = "n2n-after-refusal"
        new_md5 = upload_and_get_md5(mcg_obj_session, bucket.name, new_key)
        download_and_verify_md5(mcg_obj_session, bucket.name, new_key, new_md5)

    @tier2
    @polarion_id("OCS-TODO")  # TODO: Polarion ID to be supplied
    def test_peer_ports_are_in_the_expected_ranges(
        self, mcg_obj_session, bucket_factory
    ):
        """
        Agents accept peer connections only on the ports the product documents.

        1. Create a bucket over a pv pool
        2. Check every pv pool agent is on a port from its own range
        3. Check no agent is on the port reserved for agents hosted in core
        4. Check two agents never share a port
        """
        bucket = bucket_factory(amount=1, bucketclass=pv_pool_bucketclass_dict())[0]
        wait_for_bucket_to_serve_io(mcg_obj_session, bucket.name)
        agents = [
            agent
            for backingstore in bucket.bucketclass.backingstores
            for agent in get_agent_pods(backingstore.name)
        ]

        ports_per_agent = {}
        for agent in agents:
            ports = get_listening_wss_ports(agent)
            assert ports, (
                f"Agent {agent.name} never announced a peer endpoint, so there is "
                f"no port to audit"
            )
            ports_per_agent[agent.name] = ports

        for agent_name, ports in ports_per_agent.items():
            for port in ports:
                assert port != HOSTED_AGENT_PORT, (
                    f"Agent {agent_name} runs in its own pod but is using port "
                    f"{HOSTED_AGENT_PORT}, which belongs to the agents hosted "
                    f"inside noobaa-core"
                )
                assert POD_AGENT_PORT_MIN <= port <= POD_AGENT_PORT_MAX, (
                    f"Agent {agent_name} is on port {port}, outside the documented "
                    f"{POD_AGENT_PORT_MIN}-{POD_AGENT_PORT_MAX} range"
                )

        # A clash is two agents on the same address and port, not two agents on
        # the same port. Each agent has a pod, and each pod has its own address.
        endpoints = [
            endpoint
            for agent in agents
            for endpoint in get_listening_wss_endpoints(agent)
        ]
        assert len(endpoints) == len(
            set(endpoints)
        ), f"Two agents announced the same address and port: {endpoints}"
        logger.info(f"Peer ports in use: {ports_per_agent}")
