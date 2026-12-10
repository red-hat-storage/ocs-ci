import logging
import re
import time
import yaml
import json
from collections import Counter

import requests

from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility import templating
from ocs_ci.ocs.utils import get_pod_name_by_pattern
from ocs_ci.ocs import constants, defaults
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.resources.pvc import get_all_pvcs, PVC
from ocs_ci.ocs.resources.pod import get_pod_obj, get_pod_logs, get_pods_having_label
from ocs_ci.helpers import helpers
import ocs_ci.utility.prometheus
from ocs_ci.ocs.exceptions import (
    UnexpectedBehaviour,
    ServiceUnavailable,
    CommandFailed,
)
from ocs_ci.utility.retry import retry
from ocs_ci.ocs import metrics
from ocs_ci.framework import config

logger = logging.getLogger(__name__)


def create_configmap_cluster_monitoring_pod(sc_name=None, telemeter_server_url=None):
    """
    Create a configmap named cluster-monitoring-config based on the arguments.

    Args:
        sc_name (str): Name of the storage class which will be used for
            persistent storage needs of OCP Prometheus and Alert Manager.
            If not defined, the related options won't be present in the
            monitoring config map and the default (non persistent) storage
            will be used for OCP Prometheus and Alert Manager.
        telemeter_server_url (str): URL of Telemeter server where telemeter
            client (running in the cluster) will send it's telemetry data. If
            not defined, related option won't be present in the monitoring
            config map and the default (production) telemeter server will
            receive the metrics data.
    """
    logger.info("Creating configmap cluster-monitoring-config")
    config_map = templating.load_yaml(constants.CONFIGURE_PVC_ON_MONITORING_POD)
    config_data = yaml.safe_load(config_map["data"]["config.yaml"])
    if sc_name is not None:
        logger.info(
            f"Setting {sc_name} as storage backed for Prometheus and Alertmanager"
        )
        config_data["prometheusK8s"]["volumeClaimTemplate"]["spec"][
            "storageClassName"
        ] = sc_name
        config_data["alertmanagerMain"]["volumeClaimTemplate"]["spec"][
            "storageClassName"
        ] = sc_name
    else:
        del config_data["prometheusK8s"]
        del config_data["alertmanagerMain"]
    if telemeter_server_url is not None:
        logger.info(f"Setting {telemeter_server_url} as telemeter server url")
        config_data["telemeterClient"] = {}
        config_data["telemeterClient"]["telemeterServerURL"] = telemeter_server_url
    config_data = yaml.dump(config_data)
    config_map["data"]["config.yaml"] = config_data
    ocp = OCP("v1", "ConfigMap", defaults.OCS_MONITORING_NAMESPACE)
    config_map_exists = False
    try:
        ocp.get(resource_name="cluster-monitoring-config")
        logger.info(
            "In case the cluster-monitoring-config already exists, we need only apply the data!"
        )
        config_map_exists = True
        config_map_obj = OCS(**config_map)
        config_map_obj.apply(**config_map)
        logger.info("Successfully updated configmap cluster-monitoring-config")
    except CommandFailed:
        pass
    if not config_map_exists:
        assert helpers.create_resource(**config_map)
        logger.info("Successfully created configmap cluster-monitoring-config")
    assert ocp.get(resource_name="cluster-monitoring-config")


@retry((AssertionError, CommandFailed), tries=30, delay=10, backoff=1)
def validate_pvc_created_and_bound_on_monitoring_pods():
    """
    Validate pvc's created and bound in state
    on monitoring pods

    Raises:
        AssertionError: If no PVC are created or if any PVC are not
            in the Bound state

    """
    logger.info("Verify pvc are created")
    pvc_list = get_all_pvcs(namespace=defaults.OCS_MONITORING_NAMESPACE)
    pvc_names = [pvc["metadata"]["name"] for pvc in pvc_list["items"]]
    logger.info(
        f"PVC list in {defaults.OCS_MONITORING_NAMESPACE} namespace: {pvc_names}"
    )

    assert pvc_list[
        "items"
    ], f"No PVC created in {defaults.OCS_MONITORING_NAMESPACE} namespace"

    # Check all pvc's are in bound state
    for pvc in pvc_list["items"]:
        assert (
            pvc["status"]["phase"] == constants.STATUS_BOUND
        ), f"PVC {pvc['metadata']['name']} is not Bound"
    logger.info("Verified: Created PVCs are in Bound state.")


def validate_pvc_are_mounted_on_monitoring_pods(pod_list):
    """
    Validate created pvc are mounted on monitoring pods

    Args:
        pod_list (list): List of the pods where pvc are mounted

    """
    for pod in pod_list:
        pod_obj = get_pod_obj(
            name=pod.name, namespace=defaults.OCS_MONITORING_NAMESPACE
        )
        mount_point = pod_obj.exec_cmd_on_pod(
            command="df -kh",
            out_yaml_format=False,
        )
        assert "/dev/rbd" in mount_point, f"pvc is not mounted on pod {pod.name}"
    logger.info("Verified all pvc are mounted on monitoring pods")


def get_list_pvc_objs_created_on_monitoring_pods():
    """
    Returns list of pvc objects created on monitoring pods

    Returns:
        list: List of pvc objs

    """
    pvc_list = get_all_pvcs(namespace=defaults.OCS_MONITORING_NAMESPACE)
    ocp_pvc_obj = OCP(kind=constants.PVC, namespace=defaults.OCS_MONITORING_NAMESPACE)
    pvc_obj_list = []
    for pvc in pvc_list["items"]:
        pvc_dict = ocp_pvc_obj.get(resource_name=pvc.get("metadata").get("name"))
        pvc_obj = PVC(**pvc_dict)
        pvc_obj_list.append(pvc_obj)
    return pvc_obj_list


@retry(ServiceUnavailable, tries=60, delay=3, backoff=1)
def get_metrics_persistentvolumeclaims_info(threading_lock):
    """
    Returns the created pvc information on prometheus pod

    Args:
        threading_lock (threading.RLock): A lock to prevent multiple threads calling 'oc' command at the same time

    Returns:
        response.content (dict): The pvc metrics collected on prometheus pod

    """

    prometheus = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)
    response = prometheus.get(
        "query?query=kube_pod_spec_volumes_persistentvolumeclaims_info"
    )
    if response.status_code == 503:
        raise ServiceUnavailable("Failed to handle the request")
    return json.loads(response.content.decode("utf-8"))


@retry(UnexpectedBehaviour, tries=60, delay=3, backoff=1)
def check_pvcdata_collected_on_prometheus(pvc_name, threading_lock):
    """
    Checks whether initially pvc related data is collected on pod

    Args:
        pvc_name (str): Name of the pvc
        threading_lock (threading.RLock): A lock to prevent multiple threads calling 'oc' command at the same time

    Returns:
        True on success, raises UnexpectedBehaviour on failures

    """
    logger.info(
        f"Verify for created pvc {pvc_name} related data is collected on prometheus pod"
    )
    pvcs_data = get_metrics_persistentvolumeclaims_info(threading_lock=threading_lock)
    list_pvcs_data = pvcs_data.get("data").get("result")
    pvc_list = [
        pvc
        for pvc in list_pvcs_data
        if pvc_name == pvc.get("metric").get("persistentvolumeclaim")
    ]
    if not pvc_list:
        raise UnexpectedBehaviour(
            f"On prometheus pod for created pvc {pvc_name} related data is not found"
        )
    logger.info(
        f"Created pvc {pvc_name} data {pvc_list} is collected on prometheus pod"
    )
    return True


def check_ceph_health_status_metrics_on_prometheus(mgr_pod, threading_lock):
    """
    Check ceph health status metric is collected on prometheus pod

    Args:
        mgr_pod (str): Name of the mgr pod
        threading_lock (obj): Threading lock object to ensure only one thread is making 'oc' calls

    Returns:
        bool: True on success, false otherwise

    """
    prometheus = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)
    response = prometheus.get("query?query=ceph_health_status")
    ceph_health_metric = json.loads(response.content.decode("utf-8"))
    return bool(
        [
            mgr_pod
            for health_status in ceph_health_metric.get("data").get("result")
            if mgr_pod == health_status.get("metric").get("pod")
        ]
    )


@retry(AssertionError, tries=20, delay=3, backoff=1)
def prometheus_health_check(name=constants.MONITORING, kind=constants.CLUSTER_OPERATOR):
    """
    Return true if the prometheus cluster is healthy

    Args:
        name (str) : Name of the resources
        kind (str): Kind of the resource

    Returns:
        bool : True on prometheus health is ok, false otherwise

    """
    ocp_obj = OCP(kind=kind)
    health_info = ocp_obj.get(resource_name=name)
    health_conditions = health_info.get("status").get("conditions")

    # Check prometheus is degraded
    # If degraded, degraded value will be True, AVAILABLE is False
    available = False
    degraded = True
    for i in health_conditions:
        if {("type", "Available"), ("status", "True")}.issubset(set(i.items())):
            logger.info("Prometheus cluster available value is set true")
            available = True
        if {("status", "False"), ("type", "Degraded")}.issubset(set(i.items())):
            logger.info("Prometheus cluster degraded value is set false")
            degraded = False

    if available and not degraded:
        logger.info("Prometheus health cluster is OK")
        return True

    logger.error(f"Prometheus cluster is degraded {health_conditions}")
    return False


def check_ceph_metrics_available(threading_lock):
    """
    Check that all healthy ceph metrics are available.

    Args:
        threading_lock (threading.RLock): A lock to use for thread safety 'oc' calls

    Returns:
        bool: True on success, false otherwise

    """
    logger.info("check ceph metrics available")
    # Check ceph metrics available
    prometheus = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)
    list_of_metrics_without_results = metrics.get_missing_metrics(
        prometheus,
        metrics.ceph_metrics_healthy,
        current_platform=config.ENV_DATA["platform"].lower(),
    )
    return list_of_metrics_without_results == []


def check_if_monitoring_stack_exists():
    """
    Check if monitoring is configured on the cluster with ODF backed PVCs

    Returns:
        bool: True if monitoring is configured on the cluster, false otherwise

    """
    logger.info("Checking if monitoring stack exists on the cluster")
    # Validate the pvc are created and bound
    logger.info("Verify pvc are created")
    pvc_list = get_all_pvcs(namespace=defaults.OCS_MONITORING_NAMESPACE)
    pvc_names = [pvc["metadata"]["name"] for pvc in pvc_list["items"]]
    if pvc_names:
        logger.info("Monitoring stack already exists on the cluster")
        return True
    else:
        logger.info("Monitoring stack is not configured on the cluster")
        return False


def get_prometheus_response(api, query) -> dict:
    """
    Get the response from Prometheus based on the provided query

    Args:
        api (PrometheusAPI): A PrometheusAPI object
        query (str): The Prometheus query string

    Returns:
        dict: A dictionary representing the parsed JSON response from Prometheus
    """
    resp = api.get("query", payload={"query": query})
    if resp.ok:
        logger.debug(query)
        logger.debug(resp.text)
        return json.loads(resp.text)


def get_pvc_namespace_metrics(threading_lock):
    """
    Get PVC and Namespace metrics from Prometheus.

    Args:
        threading_lock (threading.RLock): A lock to use for thread safety 'oc' calls

    Returns:
        dict: A dictionary containing the PVC and Namespace metrics data
    """

    api = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)

    pvc_namespace = {}

    logger.info("Get PVC namespace data from Prometheus")

    # use get_prometheus_response to store the response text to a dict
    pvc_namespace["PVC_NAMESPACES_BY_USED"] = get_prometheus_response(
        api,
        constants.PVC_NAMESPACES_BY_USED,
    )
    pvc_namespace["PVC_NAMESPACES_TOTAL_USED"] = get_prometheus_response(
        api,
        f"sum({constants.PVC_NAMESPACES_BY_USED})",
    )

    # convert the values from string to dict
    pvc_namespace = {
        key: json.loads(value) if isinstance(value, str) else value
        for key, value in pvc_namespace.items()
    }

    # convert dict to json and print it with pretty format
    logger.info(json.dumps(pvc_namespace, indent=4))
    return pvc_namespace


def get_ceph_capacity_metrics(threading_lock):
    """
    Get CEPH capacity breakdown data from Prometheus, return all response texts collected to a dict
    Use the queries from ceph-storage repo:
    https://github.com/red-hat-storage/odf-console/blob/master/packages/ocs/queries/ceph-storage.ts

    To get the data use format similar to:
        data.get('PROJECTS_TOTAL_USED').get('data').get('result')[0].get('value')

    Returns:
        dict: A dictionary containing the CEPH capacity breakdown data
    """
    api = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)

    ceph_capacity = {}
    logger.info("Get CEPH capacity breakdown data from Prometheus")

    # use get_prometheus_response to store the response text to a dict
    ceph_capacity["PROJECTS_TOTAL_USED"] = get_prometheus_response(
        api,
        "sum(sum(topk by (namespace,persistentvolumeclaim) (1, kubelet_volume_stats_used_bytes) * "
        "on (namespace,persistentvolumeclaim) group_left(storageclass, provisioner) (kube_persistentvolumeclaim_info * "
        "on (storageclass)  group_left(provisioner) "
        "kube_storageclass_info {provisioner=~'(.*rbd.csi.ceph.com)|(.*cephfs.csi.ceph.com)|(ceph.rook.io/block)'})) "
        "by (namespace))",
    )
    ceph_capacity["STORAGE_CLASSES_BY_USED"] = get_prometheus_response(
        api, constants.STORAGE_CLASSES_BY_USED
    )
    ceph_capacity["STORAGE_CLASSES_TOTAL_USED"] = get_prometheus_response(
        api,
        f"sum({constants.STORAGE_CLASSES_BY_USED})",
    )
    ceph_capacity["PODS_BY_USED"] = get_prometheus_response(api, constants.PODS_BY_USED)
    ceph_capacity["PODS_TOTAL_USED"] = get_prometheus_response(
        api,
        f"sum({constants.PODS_BY_USED})",
    )
    ceph_capacity["CEPH_CAPACITY_TOTAL"] = get_prometheus_response(
        api, "ceph_cluster_total_bytes"
    )
    ceph_capacity["CEPH_CAPACITY_USED"] = get_prometheus_response(
        api,
        "max(ceph_pool_max_avail * on (pool_id) group_left(name)ceph_pool_metadata{name=~'(.*file.*)|(.*block.*)'})",
    )

    # convert the values from string to dict
    ceph_capacity = {
        key: json.loads(value) if isinstance(value, str) else value
        for key, value in ceph_capacity.items()
    }

    # convert dict to json and print it with pretty format
    logger.info(json.dumps(ceph_capacity, indent=4))
    return ceph_capacity


def validate_no_prometheus_rule_failures(threading_lock=None):
    """
    Check that there is no PrometheusRuleFailures alert in OCP Prometheus or
    many-to-many matching errors in Prometheus logs (more in DFBUGS-2571).

    Args:
        threading_lock (threading.RLock): A lock to prevent multiple threads calling 'oc' command at the same time

    Returns:
        bool: True if no error is found

    """
    # any check with state False will fail the test
    test_results = {}

    prometheus = ocs_ci.utility.prometheus.PrometheusAPI(threading_lock=threading_lock)
    alerts_response = prometheus.get(
        "alerts", payload={"silenced": False, "inhibited": False}
    )
    test_results["alert-msg-ok-check"] = alerts_response.ok is True
    alerts = alerts_response.json()["data"]["alerts"]
    logger.info(f"Prometheus Alerts: {alerts}")
    test_results[f"{constants.ALERT_PROMETHEUSRULEFAILURES}-present-check"] = (
        constants.ALERT_PROMETHEUSRULEFAILURES
        not in [alert["labels"]["alertname"] for alert in alerts]
    )
    prometheus_pods = get_pod_name_by_pattern(
        defaults.PROMETHEUS_ROUTE, constants.MONITORING_NAMESPACE
    )
    for pod_name in prometheus_pods:
        logger.info(f"Checking logs of pod {pod_name}")
        matching_logs = get_pod_logs(
            pod_name=pod_name,
            namespace=constants.MONITORING_NAMESPACE,
            grep="many-to-many matching not allowed",
            case_senitive=False,
            first_match_only=True,
            return_empty_string=True,
        )
        # If grep returns non-empty string, the error is present
        if matching_logs.strip():
            test_results[f"many-to-many-error-present-{pod_name}-check"] = False
        else:
            test_results[f"many-to-many-error-present-{pod_name}-check"] = True

    logger.info(f"prometheus rule failures check: {test_results}")
    return all(test_results.values())


def get_cr_status_phase_series(prometheus, namespace=None):
    """
    Get the per-resource status phase series exposed by the OCS metrics
    exporter for the resources of a namespace.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        namespace (str): Namespace of the resources. A series which names no
            namespace at all is kept, so that the checks on the labels see it.

    Returns:
        list: Series as dicts with the keys metric (str), labels (dict) and
            value (int)

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    result = prometheus.query(
        f'{{__name__=~"ocs_.*_status_phase",'
        f'job="{constants.OCS_METRICS_EXPORTER_JOB}"}}',
        log_debug=True,
    )
    series = [
        {
            "metric": item["metric"]["__name__"],
            "labels": item["metric"],
            "value": int(float(item["value"][1])),
        }
        for item in result
        if is_in_namespace(item["metric"], namespace)
    ]
    logger.info(f"Found {len(series)} status phase series in namespace {namespace}")
    logger.debug(f"Status phase series: {series}")
    return series


def get_metric_descriptions(prometheus, metric_names):
    """
    Get the HELP text of metrics from the Prometheus metadata API, asking for
    the given metrics only.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        metric_names (list): Names of the metrics

    Returns:
        dict: Metric name mapped to its HELP text, None for a metric which
            Prometheus holds no metadata for

    """
    # The metadata endpoint returns every metric at once, so it is read once
    # rather than once per metric
    metadata = prometheus.get("metadata").json()["data"]
    help_texts = {}
    for name in metric_names:
        entries = metadata.get(name)
        if not entries:
            logger.debug(f"No metadata found for metric {name}")
        help_texts[name] = entries[0]["help"] if entries else None
    return help_texts


def parse_metric_help_phase_mapping(help_text):
    """
    Read the value to phase mapping from the HELP text of a status phase
    metric, which looks like
    "CephBlockPool Status Phase. 0=Connecting, 1=Connected, 2=Failure, 3=Ready".

    Args:
        help_text (str): HELP text of the metric, may be None

    Returns:
        dict: Metric value mapped to the phase the HELP text names for it,
            empty if the text holds no mapping

    """
    return {
        int(value): phase.strip().rstrip(".")
        for value, phase in re.findall(r"(\d+)=([^,]+)", help_text or "")
    }


def validate_metric_phase_mapping(item, help_text):
    """
    Compare the HELP text of a status phase metric with the values the alert
    and the resource table rely on.

    Args:
        item (CrStatusPhase): Row of the resource table
        help_text (str): HELP text of the metric, None if Prometheus holds no
            metadata for it

    Returns:
        list: Problem descriptions, empty if the HELP text names the failure
            value and the healthy value as expected

    """
    phases = parse_metric_help_phase_mapping(help_text)
    source = "Prometheus metadata API"
    problems = []
    for value, expected in (
        (constants.CR_STATUS_PHASE_FAILURE_VALUE, item.help_phase),
        (item.healthy_value, constants.STATUS_READY),
    ):
        if phases.get(value) != expected:
            problems.append(
                build_validation_error_message(
                    source,
                    f"{item.metric} HELP text for value {value}",
                    expected,
                    f"{phases.get(value)} (HELP: {help_text})",
                )
            )
    return problems


def get_resource_states(kind, field, namespace=None, section="status"):
    """
    Get the state every deployed resource of the kind reports.

    Args:
        kind (str): Kind of the resource
        field (str): Field of the section holding the state, for example phase
        namespace (str): Namespace of the resources
        section (str): Section of the resource holding the field, status or
            spec

    Returns:
        dict: Resource name mapped to the value of the field, empty if no
            resource of the kind is deployed or the cluster does not know the
            kind at all

    Raises:
        CommandFailed: If the resources cannot be read for any other reason,
            for example the API server is not reachable

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    try:
        resources = OCP(kind=kind, namespace=namespace).get(silent=True)
    except CommandFailed as exc:
        if "doesn't have a resource type" not in str(exc):
            raise
        logger.debug(f"The cluster does not know the kind {kind}: {exc}")
        return {}
    states = {
        resource["metadata"]["name"]: resource.get(section, {}).get(field)
        for resource in (resources or {}).get("items", [])
    }
    logger.debug(f"{kind} {section}.{field} in {namespace}: {states}")
    return states


def find_unhealthy_resources(kind, states, healthy_values, required):
    """
    Find the resources of a kind which are not in a healthy state.

    Args:
        kind (str): Kind of the resources
        states (dict): Resource name mapped to its state, as returned by
            get_resource_states
        healthy_values (tuple): States which count as healthy for the kind
        required (bool): True if the kind has to be deployed, for example a
            Day-1 kind on a deployment which is not MCG-only

    Returns:
        dict: What is wrong, by "kind" for a required kind which is not
            deployed and by "kind/name" for a resource in an unhealthy state.
            Empty if everything is healthy or the kind is optional and absent.

    """
    if not states:
        return {kind: "kind is not deployed"} if required else {}
    return {
        f"{kind}/{name}": state
        for name, state in states.items()
        if state not in healthy_values
    }


def build_alert_rules_by_name(rules, key, source):
    """
    Index alerting rules by their alert name.

    Args:
        rules (list): Rules as dicts
        key (str): Key of the rule holding the alert name, alert in a
            PrometheusRule and name in the Prometheus rules API
        source (str): Where the rules come from, for the error message

    Returns:
        dict: Alert name mapped to the rule

    Raises:
        UnexpectedBehaviour: If two rules have the same alert name, which a
            dict would hide by keeping the last one

    """
    indexed = {}
    for rule in rules:
        name = rule[key]
        if name in indexed:
            raise UnexpectedBehaviour(
                f"[{source}] alert {name} is defined more than once in group "
                f"{constants.CR_STATUS_PHASE_ALERTS_GROUP}"
            )
        indexed[name] = rule
    return indexed


def build_validation_error_message(source, subject, expected, actual):
    """
    Format a failed check so that the log shows where the actual value was
    read from and how it differs from the expected one.

    Args:
        source (str): Where the actual value comes from, for example
            PrometheusRule, Prometheus rules API or exporter series
        subject (str): What was checked
        expected (object): Expected value
        actual (object): Actual value

    Returns:
        str: The problem description

    """
    return f"[{source}] {subject}: expected={expected}, actual={actual}"


def get_resource_namespace_from_labels(labels):
    """
    Get the namespace of the resource a status phase series describes.

    Args:
        labels (dict): Labels of the series

    Returns:
        str: Value of the exported_namespace label, which Prometheus sets when
            the exporter reports a namespace of its own, otherwise of the
            namespace label. None if the series has neither.

    """
    return labels.get("exported_namespace") or labels.get("namespace")


def is_in_namespace(labels, namespace):
    """
    Args:
        labels (dict): Labels of a series or an alert
        namespace (str): Namespace of the resources under test

    Returns:
        bool: False if the labels name another namespace. True if they name
            this one or none, so that a missing label is reported by the checks
            on the labels rather than hidden by the filter.

    """
    return get_resource_namespace_from_labels(labels) in (None, namespace)


def find_missing_and_unexpected_series(before, after):
    """
    Compare two sets of series, as returned by a function listing them in a
    comparable form, regardless of their order.

    Args:
        before (list): Series before
        after (list): Series after

    Returns:
        tuple: The series missing from after and the series only after has,
            both sorted

    """
    missing = Counter(before) - Counter(after)
    unexpected = Counter(after) - Counter(before)
    return (
        sorted(missing.elements(), key=str),
        sorted(unexpected.elements(), key=str),
    )


def find_storage_cluster_problems(phase, conditions, expected_conditions):
    """
    Compare the phase and the conditions of the StorageCluster with the healthy
    ones.

    Args:
        phase (str): Phase of the StorageCluster, None if it could not be read
        conditions (list): Conditions as dicts with the keys type, status,
            reason and message
        expected_conditions (dict): Condition type mapped to its healthy status

    Returns:
        list: Problem descriptions, empty if the StorageCluster is healthy

    """
    source = "StorageCluster status"
    problems = []
    if phase != constants.STATUS_READY:
        problems.append(
            build_validation_error_message(
                source,
                "phase",
                constants.STATUS_READY,
                (
                    phase
                    if phase is not None
                    else "not readable, the oc error is in the log"
                ),
            )
        )
    by_type = {condition.get("type"): condition for condition in conditions}
    for condition_type, status in expected_conditions.items():
        condition = by_type.get(condition_type)
        if condition is None:
            actual = "condition not reported"
        elif condition.get("status") != status:
            actual = (
                f"{condition.get('status')} (reason={condition.get('reason')}, "
                f"message={condition.get('message')})"
            )
        else:
            continue
        problems.append(
            build_validation_error_message(
                source, f"condition {condition_type}", status, actual
            )
        )
    return problems


def find_alert_rule_problems(item, cr_rule, loaded_rule, expression):
    """
    Compare an alert rule, as defined in the PrometheusRule and as loaded by
    Prometheus, with the specification.

    Args:
        item (CrStatusPhase): Row of the resource table
        cr_rule (dict): The rule in the PrometheusRule
        loaded_rule (dict): The rule in the Prometheus rules API
        expression (str): PromQL expression the rule is expected to have

    Returns:
        list: Problem descriptions, empty if the rule is as specified

    """
    alert = item.alert
    api = "Prometheus rules API"
    pending_seconds = constants.CR_STATUS_PHASE_ALERT_FOR_SECONDS
    problems = []
    for source, actual in (
        ("PrometheusRule", cr_rule["expr"]),
        (api, loaded_rule["query"]),
    ):
        if " ".join(actual.split()) != expression:
            problems.append(
                build_validation_error_message(
                    source, f"{alert} expression", expression, " ".join(actual.split())
                )
            )
    # The duration is compared rather than the "for" text of the PrometheusRule,
    # because 10m and 600s are the same duration
    if loaded_rule["duration"] != pending_seconds:
        problems.append(
            build_validation_error_message(
                api,
                f"{alert} duration in seconds",
                pending_seconds,
                loaded_rule["duration"],
            )
        )
    severity = loaded_rule["labels"].get("severity")
    if severity != item.severity:
        problems.append(
            build_validation_error_message(
                api, f"{alert} severity label", item.severity, severity
            )
        )
    annotations = loaded_rule["annotations"]
    missing = [
        key
        for key in ("description", "message", "runbook_url", "severity_level")
        if not annotations.get(key)
    ]
    if missing:
        problems.append(
            build_validation_error_message(
                api,
                f"{alert} annotations",
                "description, message, runbook_url and severity_level set",
                f"missing {missing}",
            )
        )
    if (
        "severity_level" not in missing
        and annotations["severity_level"] != item.severity
    ):
        problems.append(
            build_validation_error_message(
                api,
                f"{alert} severity_level annotation",
                item.severity,
                annotations["severity_level"],
            )
        )
    runbook = f"{constants.CR_STATUS_PHASE_RUNBOOK_BASE_URL}/{alert}.md"
    if annotations.get("runbook_url") != runbook:
        problems.append(
            build_validation_error_message(
                api, f"{alert} runbook_url", runbook, annotations.get("runbook_url")
            )
        )
    if loaded_rule["health"] != "ok" or loaded_rule.get("lastError"):
        problems.append(
            build_validation_error_message(
                api,
                f"{alert} health and lastError",
                "ok and no error",
                f"{loaded_rule['health']} and {loaded_rule.get('lastError')}",
            )
        )
    return problems


def find_series_identity_problems(item, series, resource_names, expected_parents=None):
    """
    Compare the labels which identify the resources in the series of one
    status phase metric with the resources deployed on the cluster.

    Most series name the resource in the name label. The series of a resource
    owned by another one carry the name of the parent in the name label and
    the name of the resource in item.identity_label.

    Args:
        item (CrStatusPhase): Row of the resource table
        series (list): Series of the metric, as returned by
            get_cr_status_phase_series
        resource_names (list): Names of the deployed resources of the kind
        expected_parents (dict): Name of an owned resource mapped to the name
            of its parent, as its spec states it. Not needed for kinds which
            are not owned by another resource.

    Returns:
        list: Problem descriptions, empty if the series match the resources

    """
    label = item.identity_label or "name"
    source = "exporter series"
    reported = sorted((entry["labels"].get(label) for entry in series), key=str)
    expected = sorted(resource_names)
    problems = []
    if reported != expected:
        problems.append(
            build_validation_error_message(
                source,
                f"{item.metric} label {label}",
                expected,
                f"{reported}, missing {sorted(set(expected) - set(reported))}, "
                f"unexpected {sorted(set(reported) - set(expected), key=str)}",
            )
        )
    if not item.identity_label:
        return problems
    for entry in series:
        labels = entry["labels"]
        identity = labels.get(label)
        parent = labels.get("name")
        if (
            identity in (expected_parents or {})
            and parent != expected_parents[identity]
        ):
            problems.append(
                build_validation_error_message(
                    source,
                    f"{item.metric} parent of {identity}",
                    expected_parents[identity],
                    parent,
                )
            )
    return problems


def get_cr_status_phase_rules(prometheus):
    """
    Get the alerting rules of the CR status phase group from Prometheus.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object

    Returns:
        dict: Alert name mapped to the rule as returned by the Prometheus rules
            API (health, state, duration, lastError, labels, annotations,
            query), empty if the group is not loaded

    """
    response = prometheus.get("rules", payload={"type": "alert"})
    groups = response.json()["data"]["groups"]
    rules = {}
    for group in groups:
        if group["name"] == constants.CR_STATUS_PHASE_ALERTS_GROUP:
            rules.update(
                build_alert_rules_by_name(
                    group["rules"], "name", "Prometheus rules API"
                )
            )
    logger.info(
        f"Found {len(rules)} rules in group {constants.CR_STATUS_PHASE_ALERTS_GROUP}"
    )
    logger.debug(f"CR status phase rules: {rules}")
    return rules


def get_cr_status_phase_alerts(prometheus, namespace=None):
    """
    Get the CR status phase alerts which are pending or firing.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        namespace (str): Namespace of the resources the alerts are about

    Returns:
        list: Alerts as returned by the Prometheus alerts API

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    alert_names = {item.alert for item in metrics.CR_STATUS_PHASES}
    response = prometheus.get("alerts")
    alerts = [
        alert
        for alert in response.json()["data"]["alerts"]
        if alert["labels"].get("alertname") in alert_names
        and is_in_namespace(alert["labels"], namespace)
    ]
    logger.debug(f"Found {len(alerts)} pending or firing CR status phase alerts")
    logger.debug(f"CR status phase alerts: {alerts}")
    return alerts


def get_resource_alerts(prometheus, alert_name, name, state, namespace=None):
    """
    Get the alerts of one resource. Alerts of other resources which share the
    alert name are left out, so that a failure elsewhere does not count.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        alert_name (str): Name of the alert
        name (str): Value of the name label identifying the resource, None for
            every resource
        state (str): pending or firing, None for both
        namespace (str): Namespace of the resource

    Returns:
        list: Alerts as returned by the Prometheus alerts API

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    labels = {"name": name} if name else {}
    alerts = prometheus.get_alerts_by_labels(alert_name, labels)
    return [
        alert
        for alert in alerts
        if is_in_namespace(alert["labels"], namespace)
        and (state is None or alert.get("state") == state)
    ]


def get_cr_status_phase_alert_history(prometheus, window, namespace=None):
    """
    Get the CR status phase alerts which were pending or firing at any time in
    the last seconds, which a check of the current alerts can miss when an
    alert comes and goes between two checks.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        window (int): Number of seconds to look back
        namespace (str): Namespace of the resources the alerts are about

    Returns:
        list: Labels of the alerts, one per alert and state

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    alert_names = "|".join(sorted(item.alert for item in metrics.CR_STATUS_PHASES))
    result = prometheus.query(
        f'count_over_time(ALERTS{{alertname=~"{alert_names}"}}[{int(window)}s])',
        log_debug=True,
    )
    history = [
        item["metric"] for item in result if is_in_namespace(item["metric"], namespace)
    ]
    logger.debug(f"CR status phase alerts in the last {int(window)}s: {history}")
    return history


def get_cr_status_phases(namespace=None):
    """
    Get the CR phase of the deployed resources of every kind that has a status
    phase metric. Kinds which are not deployed are left out.

    Args:
        namespace (str): Namespace of the resources

    Returns:
        dict: Kind mapped to a dict of resource name and its status.phase,
            None for a resource which reports no phase

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    phases = {}
    for item in metrics.CR_STATUS_PHASES:
        kind_phases = get_resource_states(item.kind, "phase", namespace)
        if kind_phases:
            phases[item.kind] = kind_phases
    logger.info(f"Deployed kinds with a status phase metric: {list(phases)}")
    logger.debug(f"CR phases: {phases}")
    return phases


def verify_ocs_metrics_exporter(namespace=None):
    """
    Verify that the OCS metrics exporter pods are running and that the
    ServiceMonitor scrapes its main port.

    Args:
        namespace (str): Namespace of the exporter

    Raises:
        UnexpectedBehaviour: If there is no running exporter pod or the
            ServiceMonitor does not scrape the main port

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    pods = get_pods_having_label(constants.OCS_METRICS_EXPORTER, namespace)
    not_running = [
        pod["metadata"]["name"]
        for pod in pods
        if pod["status"]["phase"] != constants.STATUS_RUNNING
    ]
    if not pods or not_running:
        raise UnexpectedBehaviour(
            f"OCS metrics exporter pods found: {len(pods)}, not running: {not_running}"
        )
    service_monitor = OCP(
        kind=constants.SERVICE_MONITORS,
        namespace=namespace,
        resource_name=constants.OCS_METRICS_EXPORTER_CONTAINER,
    ).get()
    ports = [
        endpoint.get("port")
        for endpoint in service_monitor["spec"].get("endpoints", [])
    ]
    logger.debug(f"ServiceMonitor ports: {ports}")
    if constants.OCS_METRICS_EXPORTER_HTTPS_MAIN_PORT_NAME not in ports:
        raise UnexpectedBehaviour(
            f"ServiceMonitor {constants.OCS_METRICS_EXPORTER_CONTAINER} does not "
            f"scrape port {constants.OCS_METRICS_EXPORTER_HTTPS_MAIN_PORT_NAME}, "
            f"ports: {ports}"
        )
    logger.info(f"OCS metrics exporter pods running: {len(pods)}")


def get_cr_status_phase_rules_from_cr(namespace=None):
    """
    Get the rules of the CR status phase group from the PrometheusRule CR.

    Args:
        namespace (str): Namespace of the PrometheusRule

    Returns:
        dict: Alert name mapped to the rule definition, empty if the group is
            not defined in the PrometheusRule

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    prometheus_rule = OCP(
        kind=constants.PROMETHEUS_RULE,
        namespace=namespace,
        resource_name=constants.OCS_PROMETHEUS_RULES_NAME,
    ).get()
    rules = {}
    for group in prometheus_rule["spec"]["groups"]:
        if group["name"] == constants.CR_STATUS_PHASE_ALERTS_GROUP:
            rules.update(
                build_alert_rules_by_name(group["rules"], "alert", "PrometheusRule")
            )
    logger.info(
        f"Found {len(rules)} rules in the {constants.OCS_PROMETHEUS_RULES_NAME}"
    )
    logger.debug(f"PrometheusRule rules: {rules}")
    return rules


@retry(ServiceUnavailable, tries=5, delay=10, backoff=1)
def check_runbook_url(url):
    """
    Check that a runbook URL is reachable.

    Args:
        url (str): Runbook URL

    Raises:
        ServiceUnavailable: If the host keeps answering with a server error
        UnexpectedBehaviour: If the URL does not answer with HTTP 200

    """
    response = requests.get(url, timeout=60)
    logger.debug(f"Runbook {url} answered HTTP {response.status_code}")
    if response.status_code >= 500:
        raise ServiceUnavailable(f"Runbook {url} answered HTTP {response.status_code}")
    if response.status_code != 200:
        raise UnexpectedBehaviour(f"Runbook {url} answered HTTP {response.status_code}")


def verify_no_cr_status_phase_alerts(prometheus, duration, interval=60):
    """
    Verify that none of the CR status phase alerts is pending or firing for the
    given time.

    Args:
        prometheus (PrometheusAPI): A PrometheusAPI object
        duration (int): Number of seconds to observe
        interval (int): Number of seconds between two checks

    Raises:
        UnexpectedBehaviour: If any CR status phase alert is pending or firing

    """
    start_time = time.time()
    end_time = start_time + duration
    while True:
        alerts = get_cr_status_phase_alerts(prometheus)
        if alerts:
            raise UnexpectedBehaviour(
                f"CR status phase alerts are active: "
                f"{[alert['labels']['alertname'] for alert in alerts]}"
            )
        if time.time() >= end_time:
            break
        time.sleep(interval)
    # An alert which came and went between two checks is not seen above
    history = get_cr_status_phase_alert_history(prometheus, time.time() - start_time)
    if history:
        raise UnexpectedBehaviour(
            f"CR status phase alerts were pending or firing during the "
            f"observation: {[labels['alertname'] for labels in history]}"
        )
    logger.info(f"No CR status phase alerts were active for {duration} seconds")


def set_cr_status_phase(kind, name, phase, namespace=None):
    """
    Set the status phase of a resource through its status subresource.

    The operator owning the resource rewrites the phase on its next reconcile,
    and the write itself is an update event which wakes that operator up, so
    the operator has to be scaled down first for the phase to hold.

    Args:
        kind (str): Kind of the resource, for example CephCluster
        name (str): Name of the resource
        phase (str): Phase to write, for example Failure
        namespace (str): Namespace of the resource

    Raises:
        CommandFailed: If the resource does not exist or the patch is rejected

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    payload = json.dumps({"status": {"phase": phase}}, separators=(",", ":"))
    OCP(kind=kind, namespace=namespace).exec_oc_cmd(
        f"patch {kind} {name} --subresource=status --type=merge -p '{payload}'",
        out_yaml_format=False,
    )
    logger.info(f"Set the status phase of {kind} {name} to {phase}")
