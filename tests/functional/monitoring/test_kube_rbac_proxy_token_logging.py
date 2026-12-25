import logging

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    magenta_squad,
    polarion_id,
    skipif_external_mode,
    skipif_managed_service,
    skipif_ocs_version,
    tier2,
)
from ocs_ci.framework.testlib import ManageTest
from ocs_ci.helpers.helpers import create_sa_token, curl_url_from_pod
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import UnexpectedBehaviour
from ocs_ci.ocs.resources.pod import (
    get_container_arg_value,
    get_container_restart_count,
    get_containers_names_by_pod,
    get_pod_logs,
    get_pod_objs_having_label,
)
from ocs_ci.utility.utils import find_pattern_matches_in_text
from ocs_ci.utility.version import VERSION_4_19, get_ocs_version_from_csv

log = logging.getLogger(__name__)

KUBE_RBAC_PROXY_MAIN_CONTAINER = "kube-rbac-proxy-main"
KUBE_RBAC_PROXY_SELF_CONTAINER = "kube-rbac-proxy-self"
EXPECTED_EXPORTER_CONTAINERS = {
    KUBE_RBAC_PROXY_MAIN_CONTAINER,
    KUBE_RBAC_PROXY_SELF_CONTAINER,
    constants.OCS_METRICS_EXPORTER_CONTAINER,
}
KUBE_RBAC_PROXY_CONTAINERS = (
    KUBE_RBAC_PROXY_MAIN_CONTAINER,
    KUBE_RBAC_PROXY_SELF_CONTAINER,
)
KUBE_RBAC_PROXY_LISTEN_ADDRESS_ARG = "--secure-listen-address"
KUBE_RBAC_PROXY_VERBOSITY_ARG = "--v"
# Highest allowed kube-rbac-proxy verbosity. Up to ODF 4.19 the verbosity is
# lowered to 2, newer versions run with 10, and mask the tokens in the logs.
KUBE_RBAC_PROXY_MAX_VERBOSITY_UP_TO_4_19 = 2
KUBE_RBAC_PROXY_MAX_VERBOSITY_ABOVE_4_19 = 10
PROMETHEUS_SERVICE_ACCOUNT = "prometheus-k8s"
# Patterns of leaked bearer tokens. The values that kube-rbac-proxy masks
# with "<masked>" are not a leak.
BEARER_TOKEN_LEAK_PATTERNS = {
    "jwt": r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*",
    "authorization_header": r"Authorization: Bearer (?!<masked>)\S+",
    "tokenreview_token": r'"token":"(?!<masked>)[^"]+"',
}


def get_max_kube_rbac_proxy_verbosity(odf_version=None):
    """
    Get the highest allowed verbosity of the kube-rbac-proxy containers.

    Args:
        odf_version (semantic_version.base.Version): Major and minor ODF
            version. If not provided, the installed ODF version is used.

    Returns:
        int: 2 for ODF 4.18 and 4.19, 10 for ODF 4.20 and 4.21

    """
    odf_version = odf_version or get_ocs_version_from_csv(only_major_minor=True)
    if odf_version <= VERSION_4_19:
        return KUBE_RBAC_PROXY_MAX_VERBOSITY_UP_TO_4_19
    return KUBE_RBAC_PROXY_MAX_VERBOSITY_ABOVE_4_19


def get_containers_arg_values(pod_obj, container_names, arg_name):
    """
    Get the value of a command line argument for each of the given containers.

    Args:
        pod_obj (Pod): Pod object
        container_names (iterable): Names of the containers in the pod
        arg_name (str): Name of the argument, including the leading dashes

    Returns:
        dict: Container names mapped to the value of the argument, or None if
            the argument is not set for the container

    """
    return {
        container_name: get_container_arg_value(pod_obj, container_name, arg_name)
        for container_name in container_names
    }


def send_authenticated_requests_to_containers(pod_obj, container_names, bearer_token):
    """
    Send an authenticated metrics request to the secure listen address of each
    of the given kube-rbac-proxy containers. The requests are sent with curl
    from the ocs-metrics-exporter container of the same pod.

    Args:
        pod_obj (Pod): ocs-metrics-exporter pod object
        container_names (iterable): Names of the kube-rbac-proxy containers
        bearer_token (str): Bearer token to authenticate the requests with

    Returns:
        dict: Container names mapped to a tuple of the port that was requested
            and the HTTP status code of the response

    Raises:
        UnexpectedBehaviour: If a container has no secure listen address

    """
    responses = {}
    for container_name in container_names:
        listen_address = get_container_arg_value(
            pod_obj, container_name, KUBE_RBAC_PROXY_LISTEN_ADDRESS_ARG
        )
        if not listen_address:
            raise UnexpectedBehaviour(
                f"{KUBE_RBAC_PROXY_LISTEN_ADDRESS_ARG} is not set for "
                f"{container_name} in {pod_obj.name}"
            )
        port = listen_address.rsplit(":", 1)[1]
        status_code = curl_url_from_pod(
            pod_obj,
            f"https://127.0.0.1:{port}{constants.OCS_METRICS_EXPORTER_METRICS_PATH}",
            container_name=constants.OCS_METRICS_EXPORTER_CONTAINER,
            bearer_token=bearer_token,
        )
        responses[container_name] = (port, status_code)
    return responses


def collect_containers_logs(pod_obj, container_names, namespace):
    """
    Collect the current logs of each of the given containers, and the previous
    logs of the containers that were restarted.

    Args:
        pod_obj (Pod): Pod object
        container_names (iterable): Names of the containers in the pod
        namespace (str): Namespace of the pod

    Returns:
        dict: Tuples of the container name and the log type ("current" or
            "previous") mapped to the log

    """
    logs = {}
    for container_name in container_names:
        logs[(container_name, "current")] = get_pod_logs(
            pod_name=pod_obj.name,
            container=container_name,
            namespace=namespace,
            suppress_stdout_log=True,
        )
        if get_container_restart_count(pod_obj, container_name):
            logs[(container_name, "previous")] = get_pod_logs(
                pod_name=pod_obj.name,
                container=container_name,
                namespace=namespace,
                previous=True,
                suppress_stdout_log=True,
            )
        else:
            log.info(f"{container_name} was not restarted, no previous logs to collect")
    for (container_name, log_type), container_log in logs.items():
        log.info(
            f"Collected {log_type} logs of {container_name}: "
            f"{len(container_log.splitlines())} lines"
        )
    return logs


@magenta_squad
@tier2
@skipif_external_mode
@skipif_managed_service
@skipif_ocs_version(">=4.22")
class TestKubeRbacProxyTokenLogging(ManageTest):
    """
    Verify that the kube-rbac-proxy sidecar containers of the
    ocs-metrics-exporter pod do not log service account bearer tokens.

    Tested versions:
    - ODF 4.18 and 4.19: 3 containers, kube-rbac-proxy verbosity 2
    - ODF 4.20 and 4.21: 3 containers, kube-rbac-proxy verbosity 10, tokens
      are masked in the logs
    - ODF 4.22 and newer (including 5.0 and 5.1): skipped, the
      ocs-metrics-exporter pod has no kube-rbac-proxy containers there, so no
      token can be logged

    Bugs: DFBUGS-7010 (4.18), DFBUGS-7829 (4.19 backport)
    """

    @polarion_id("OCS-8475")
    def test_no_bearer_token_in_kube_rbac_proxy_logs(self):
        """
        Verify no bearer token is logged by the kube-rbac-proxy-main and
        kube-rbac-proxy-self containers of the ocs-metrics-exporter pod.

        Steps:
        1. Get the ocs-metrics-exporter pod and verify it is Running with
           3 containers.
        2. Verify kube-rbac-proxy verbosity (--v) is not above 2 in both
           proxy containers for ODF 4.18 and 4.19, and not above 10 for
           ODF 4.20 and 4.21.
        3. Generate authenticated scrape traffic against both proxies using
           a prometheus-k8s service account token.
        4. Collect the current logs of both proxy containers, and the
           previous logs of the containers that were restarted.
        5. Verify the logs are not empty and contain no JWT, no unmasked
           "Authorization: Bearer" value and no unmasked token in the
           TokenReview request or response bodies.

        """
        namespace = config.ENV_DATA["cluster_namespace"]

        log.test_step(
            "Get the ocs-metrics-exporter pod and verify it is Running with "
            "3 containers"
        )
        exporter_pods = get_pod_objs_having_label(
            constants.OCS_METRICS_EXPORTER,
            namespace=namespace,
            statuses=[constants.STATUS_RUNNING],
        )
        log.assertion(
            f"Running ocs-metrics-exporter pods: expected=1, "
            f"actual={len(exporter_pods)}"
        )
        assert len(exporter_pods) == 1, (
            f"Expected exactly one Running ocs-metrics-exporter pod, "
            f"found {len(exporter_pods)}"
        )
        exporter_pod = exporter_pods[0]
        container_names = get_containers_names_by_pod(exporter_pod)
        log.assertion(
            f"ocs-metrics-exporter containers: "
            f"expected={sorted(EXPECTED_EXPORTER_CONTAINERS)}, "
            f"actual={sorted(container_names)}"
        )
        assert container_names == EXPECTED_EXPORTER_CONTAINERS, (
            f"Unexpected containers in {exporter_pod.name}: "
            f"expected={sorted(EXPECTED_EXPORTER_CONTAINERS)}, "
            f"actual={sorted(container_names)}"
        )

        max_verbosity = get_max_kube_rbac_proxy_verbosity()
        log.test_step(
            f"Verify kube-rbac-proxy verbosity ({KUBE_RBAC_PROXY_VERBOSITY_ARG}) "
            f"is not above {max_verbosity} in both proxy containers"
        )
        verbosities = get_containers_arg_values(
            exporter_pod, KUBE_RBAC_PROXY_CONTAINERS, KUBE_RBAC_PROXY_VERBOSITY_ARG
        )
        for container_name, verbosity in verbosities.items():
            log.assertion(
                f"{container_name} verbosity: "
                f"expected<={max_verbosity}, actual={verbosity}"
            )
            assert verbosity is not None, (
                f"{KUBE_RBAC_PROXY_VERBOSITY_ARG} is not set for "
                f"{container_name} in {exporter_pod.name}"
            )

            assert int(verbosity) <= max_verbosity, (
                f"{container_name} in {exporter_pod.name} runs with "
                f"{KUBE_RBAC_PROXY_VERBOSITY_ARG}={verbosity}, expected "
                f"<={max_verbosity}; high verbosity logs request headers "
                f"and TokenReview bodies"
            )

        log.test_step(
            "Generate authenticated scrape traffic against both "
            "kube-rbac-proxy containers"
        )
        bearer_token = create_sa_token(
            sa_name=PROMETHEUS_SERVICE_ACCOUNT,
            namespace=constants.OPENSHIFT_MONITORING_NAMESPACE,
        )
        responses = send_authenticated_requests_to_containers(
            exporter_pod, KUBE_RBAC_PROXY_CONTAINERS, bearer_token
        )
        for container_name, (port, status_code) in responses.items():
            log.assertion(
                f"{container_name} port {port} HTTP status: "
                f"expected=200, actual={status_code}"
            )
            assert status_code == 200, (
                f"Authenticated request to {container_name} on port {port} "
                f"returned HTTP {status_code}, expected 200"
            )

        log.test_step(
            "Collect the current logs of both kube-rbac-proxy containers, "
            "and the previous logs of the containers that were restarted"
        )
        proxy_logs = collect_containers_logs(
            exporter_pod, KUBE_RBAC_PROXY_CONTAINERS, namespace
        )

        log.test_step(
            "Verify the logs are not empty and contain no JWT, no raw "
            "Authorization Bearer value and no unmasked TokenReview token"
        )
        for (container_name, log_type), container_log in proxy_logs.items():
            log.assertion(
                f"{container_name} {log_type} logs are not empty: "
                f"lines={len(container_log.splitlines())}"
            )
            assert container_log.strip(), (
                f"The {log_type} logs of {container_name} are empty, the "
                f"traffic from the previous step was not logged, so the "
                f"absence of tokens cannot be verified"
            )
            leaks = find_pattern_matches_in_text(
                container_log, BEARER_TOKEN_LEAK_PATTERNS
            )
            log.assertion(
                f"{container_name} {log_type} logs token leaks "
                f"(pattern: line numbers): expected={{}}, actual={leaks}"
            )
            assert not leaks, (
                f"Bearer tokens are logged in the {log_type} logs of "
                f"{container_name} in {exporter_pod.name} (pattern: line "
                f"numbers): {leaks}"
            )
