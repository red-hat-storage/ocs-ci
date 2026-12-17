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


def get_cr_status_phase_series(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI, namespace: str = None
) -> list[dict]:
    """
    Get the status phase metrics reported by the OCS metrics exporter.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        namespace (str): Namespace of the resources. Default is the cluster
            namespace.

    Returns:
        list: One dict per series, with the keys "metric", "labels" and "value"

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    result = prometheus.query(
        f'{{__name__=~"ocs_.*_status_phase",'
        f'job="{constants.OCS_METRICS_EXPORTER_JOB}"}}',
        log_debug=True,
    )
    # A series with no namespace label is kept, so the label checks can report it.
    # Prometheus sets exported_namespace when the exporter reports its own namespace.
    series = [
        {
            "metric": item["metric"]["__name__"],
            "labels": item["metric"],
            "value": int(float(item["value"][1])),
        }
        for item in result
        if (item["metric"].get("exported_namespace") or item["metric"].get("namespace"))
        in (None, namespace)
    ]
    logger.info(f"Found {len(series)} status phase series in namespace {namespace}")
    logger.debug(f"Status phase series: {series}")
    return series


def get_metric_help_texts(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI, metric_names: list[str]
) -> dict[str, list[str]]:
    """
    Get the HELP texts of the given metrics from Prometheus.

    Prometheus lists each different HELP text of a metric once. A metric has
    more than one text when its sources do not agree, for example two exporter
    pods.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        metric_names (list): Names of the metrics

    Returns:
        dict: Metric name and the list of its HELP texts. The list is empty if
            Prometheus has no metadata for the metric.

    Raises:
        UnexpectedBehaviour: If the request fails or the response is not in the
            expected format

    """
    # The API returns every metric at once, so it is read only once
    metadata = _read_prometheus_data(
        prometheus.get("metadata"), "Prometheus metadata API", expected_type=dict
    )
    help_texts = {}
    for name in metric_names:
        entries = metadata.get(name) or []
        if not entries:
            logger.debug(f"No metadata found for metric {name}")
        help_texts[name] = [entry["help"] for entry in entries]
    return help_texts


def parse_metric_help_phase_mapping(help_text: str) -> dict[int, str]:
    """
    Read the value-to-phase mapping from the HELP text of a status phase metric.

    Example of a HELP text:
    "CephBlockPool Status Phase. 0=Connecting, 1=Connected, 2=Failure, 3=Ready"

    Args:
        help_text (str): HELP text of the metric. It can be None.

    Returns:
        dict: Metric value and its phase. Empty if the text has no mapping.

    """
    return {
        int(value): phase.strip().rstrip(".")
        for value, phase in re.findall(r"(\d+)=([^,]+)", help_text or "")
    }


def validate_metric_phase_mapping(
    item: metrics.CrStatusPhase, help_text: str
) -> list[str]:
    """
    Check that the HELP text of a metric names the failure phase and the
    healthy phase that the alert and the resource table expect.

    Args:
        item (CrStatusPhase): Row of the resource table
        help_text (str): HELP text of the metric. None if Prometheus has none.

    Returns:
        list: Error messages. Empty if the HELP text is correct.

    """
    phase_by_value = parse_metric_help_phase_mapping(help_text)
    logger.info(f"{item.metric} HELP text: {help_text!r}, mapping: {phase_by_value}")
    validation_errors = []
    for value, expected_phase in (
        (constants.CR_STATUS_PHASE_FAILURE_VALUE, item.help_phase),
        (item.healthy_value, constants.STATUS_READY),
    ):
        actual_phase = phase_by_value.get(value)
        passed = actual_phase == expected_phase
        logger.assertion(
            f"{item.metric} HELP text for value {value}: "
            f"expected={expected_phase}, actual={actual_phase}, passed={passed}"
        )
        if not passed:
            validation_errors.append(
                format_validation_error(
                    "Prometheus metadata API",
                    f"{item.metric} HELP text for value {value}",
                    expected_phase,
                    f"{actual_phase} (HELP: {help_text})",
                )
            )
    return validation_errors


def get_resource_field_by_name(
    kind: str, field: str, namespace: str = None, section: str = "status"
) -> dict:
    """
    Get one field of every deployed resource of a kind.

    Args:
        kind (str): Kind of the resource, for example CephCluster
        field (str): Field to read, for example phase
        namespace (str): Namespace of the resources. Default is the cluster
            namespace.
        section (str): Section of the resource that holds the field, "status"
            or "spec"

    Returns:
        dict: Resource name and the value of its field. Empty if no resource
            of the kind is deployed or the cluster does not know the kind.

    Raises:
        CommandFailed: If the resources cannot be read for another reason, for
            example when the API server is not reachable

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    try:
        resources = OCP(kind=kind, namespace=namespace).get(silent=True)
    except CommandFailed as exc:
        if "doesn't have a resource type" not in str(exc):
            raise
        logger.debug(f"The cluster does not know the kind {kind}: {exc}")
        return {}
    values = {
        resource["metadata"]["name"]: resource.get(section, {}).get(field)
        for resource in (resources or {}).get("items", [])
    }
    logger.debug(f"{kind} {section}.{field} in {namespace}: {values}")
    return values


def get_unhealthy_resources(
    kind: str, states: dict, healthy_values: tuple, required: bool
) -> dict:
    """
    Get the resources of a kind that are not healthy.

    Args:
        kind (str): Kind of the resources
        states (dict): Resource name and its state, from get_resource_field_by_name
        healthy_values (tuple): States that count as healthy for this kind
        required (bool): True if this kind must be deployed

    Returns:
        dict: "kind" if a required kind is not deployed, and "kind/name" for each
            resource in an unhealthy state. Empty if everything is healthy, or
            the kind is optional and not deployed.

    """
    if not states:
        return {kind: "kind is not deployed"} if required else {}
    return {
        f"{kind}/{name}": state
        for name, state in states.items()
        if state not in healthy_values
    }


def index_alert_rules_by_name(rules: list[dict], key: str, source: str) -> dict:
    """
    Put alert rules in a dict, with the alert name as the key.

    Args:
        rules (list): Alert rules
        key (str): Key that holds the alert name in a rule. It is "alert" in a
            PrometheusRule and "name" in the Prometheus rules API.
        source (str): Where the rules come from, used in the error message

    Returns:
        dict: Alert name and its rule

    Raises:
        UnexpectedBehaviour: If two rules have the same alert name

    """
    rules_by_name = {}
    for rule in rules:
        name = rule[key]
        if name in rules_by_name:
            raise UnexpectedBehaviour(
                f"[{source}] alert {name} is defined more than once in group "
                f"{constants.CR_STATUS_PHASE_ALERTS_GROUP}"
            )
        rules_by_name[name] = rule
    return rules_by_name


def format_validation_error(
    source: str, subject: str, expected: object, actual: object
) -> str:
    """
    Make the error message of a failed check.

    Args:
        source (str): Where the actual value was read, for example
            "PrometheusRule" or "exporter series"
        subject (str): What was checked
        expected (object): Expected value
        actual (object): Actual value

    Returns:
        str: The error message

    """
    return f"[{source}] {subject}: expected={expected}, actual={actual}"


def get_series_differences(before: list, after: list) -> tuple[list, list]:
    """
    Compare two lists of series. The order does not matter, but a series that
    appears twice must appear twice in both lists.

    Args:
        before (list): Series before
        after (list): Series after

    Returns:
        tuple: The series missing from "after", and the series that only "after"
            has. Both lists are sorted.

    """
    missing = Counter(before) - Counter(after)
    unexpected = Counter(after) - Counter(before)
    return (
        sorted(missing.elements(), key=str),
        sorted(unexpected.elements(), key=str),
    )


def validate_storage_cluster_status(
    phase: str, conditions: list[dict], expected_conditions: dict[str, str]
) -> list[str]:
    """
    Check the phase and the conditions of the StorageCluster.

    Args:
        phase (str): Phase of the StorageCluster. None if it could not be read.
        conditions (list): Conditions, each a dict with "type", "status",
            "reason" and "message"
        expected_conditions (dict): Condition type and the status it should have

    Returns:
        list: Error messages. Empty if the StorageCluster is healthy.

    """
    source = "StorageCluster status"
    validation_errors = []

    phase_passed = phase == constants.STATUS_READY
    logger.assertion(
        f"StorageCluster phase: expected={constants.STATUS_READY}, "
        f"actual={phase}, passed={phase_passed}"
    )
    if not phase_passed:
        validation_errors.append(
            format_validation_error(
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

    condition_by_type = {condition.get("type"): condition for condition in conditions}
    for condition_type, expected_status in expected_conditions.items():
        condition = condition_by_type.get(condition_type)
        if condition is None:
            actual_status = "condition not reported"
            details = actual_status
        else:
            actual_status = condition.get("status")
            details = (
                f"{actual_status} (reason={condition.get('reason')}, "
                f"message={condition.get('message')})"
            )
        passed = actual_status == expected_status
        logger.assertion(
            f"StorageCluster condition {condition_type}: "
            f"expected={expected_status}, actual={actual_status}, passed={passed}"
        )
        if not passed:
            validation_errors.append(
                format_validation_error(
                    source, f"condition {condition_type}", expected_status, details
                )
            )
    return validation_errors


def validate_alert_rule_configuration(
    item: metrics.CrStatusPhase, cr_rule: dict, loaded_rule: dict, expression: str
) -> list[str]:
    """
    Check one alert rule against the specification: expression, pending time,
    severity, annotations, runbook URL and health.

    Args:
        item (CrStatusPhase): Row of the resource table
        cr_rule (dict): The rule in the PrometheusRule
        loaded_rule (dict): The rule in the Prometheus rules API
        expression (str): PromQL expression the rule should have

    Returns:
        list: Error messages. Empty if the rule is correct.

    """
    return (
        _validate_rule_expression_and_duration(
            item.alert, cr_rule, loaded_rule, expression
        )
        + _validate_rule_severity_and_annotations(item, loaded_rule)
        + _validate_rule_health(item.alert, loaded_rule)
    )


def _validate_rule_expression_and_duration(
    alert: str, cr_rule: dict, loaded_rule: dict, expression: str
) -> list[str]:
    """
    Check the expression of a rule, in the PrometheusRule and in Prometheus,
    and the time the alert stays pending.

    Args:
        alert (str): Name of the alert
        cr_rule (dict): The rule in the PrometheusRule
        loaded_rule (dict): The rule in the Prometheus rules API
        expression (str): PromQL expression the rule should have

    Returns:
        list: Error messages. Empty if both are correct.

    """
    validation_errors = []
    for source, rule_expression in (
        ("PrometheusRule", cr_rule["expr"]),
        ("Prometheus rules API", loaded_rule["query"]),
    ):
        actual = " ".join(rule_expression.split())
        passed = actual == expression
        logger.assertion(
            f"{alert} expression in {source}: "
            f"expected={expression}, actual={actual}, passed={passed}"
        )
        if not passed:
            validation_errors.append(
                format_validation_error(
                    source, f"{alert} expression", expression, actual
                )
            )

    # The duration in seconds is compared, because the "for" text of the
    # PrometheusRule can be written in different ways: 10m and 600s are the same
    expected_seconds = constants.CR_STATUS_PHASE_ALERT_FOR_SECONDS
    actual_seconds = loaded_rule["duration"]
    passed = actual_seconds == expected_seconds
    logger.assertion(
        f"{alert} duration in seconds: "
        f"expected={expected_seconds}, actual={actual_seconds}, passed={passed}"
    )
    if not passed:
        validation_errors.append(
            format_validation_error(
                "Prometheus rules API",
                f"{alert} duration in seconds",
                expected_seconds,
                actual_seconds,
            )
        )
    return validation_errors


def _validate_rule_severity_and_annotations(
    item: metrics.CrStatusPhase, loaded_rule: dict
) -> list[str]:
    """
    Check the severity label and the annotations of a rule loaded by Prometheus.

    Args:
        item (CrStatusPhase): Row of the resource table
        loaded_rule (dict): The rule in the Prometheus rules API

    Returns:
        list: Error messages. Empty if the labels and annotations are correct.

    """
    alert = item.alert
    source = "Prometheus rules API"
    validation_errors = []

    actual_severity = loaded_rule["labels"].get("severity")
    passed = actual_severity == item.severity
    logger.assertion(
        f"{alert} severity label: "
        f"expected={item.severity}, actual={actual_severity}, passed={passed}"
    )
    if not passed:
        validation_errors.append(
            format_validation_error(
                source, f"{alert} severity label", item.severity, actual_severity
            )
        )

    annotations = loaded_rule["annotations"]
    missing_annotations = [
        key
        for key in ("description", "message", "runbook_url", "severity_level")
        if not annotations.get(key)
    ]
    logger.assertion(
        f"{alert} annotations: expected=description, message, runbook_url and "
        f"severity_level set, actual=missing {missing_annotations}, "
        f"passed={not missing_annotations}"
    )
    if missing_annotations:
        validation_errors.append(
            format_validation_error(
                source,
                f"{alert} annotations",
                "description, message, runbook_url and severity_level set",
                f"missing {missing_annotations}",
            )
        )

    # A missing severity_level is already reported above
    if "severity_level" not in missing_annotations:
        actual_level = annotations["severity_level"]
        passed = actual_level == item.severity
        logger.assertion(
            f"{alert} severity_level annotation: "
            f"expected={item.severity}, actual={actual_level}, passed={passed}"
        )
        if not passed:
            validation_errors.append(
                format_validation_error(
                    source,
                    f"{alert} severity_level annotation",
                    item.severity,
                    actual_level,
                )
            )

    expected_runbook = f"{constants.CR_STATUS_PHASE_RUNBOOK_BASE_URL}/{alert}.md"
    actual_runbook = annotations.get("runbook_url")
    passed = actual_runbook == expected_runbook
    logger.assertion(
        f"{alert} runbook_url: "
        f"expected={expected_runbook}, actual={actual_runbook}, passed={passed}"
    )
    if not passed:
        validation_errors.append(
            format_validation_error(
                source, f"{alert} runbook_url", expected_runbook, actual_runbook
            )
        )
    return validation_errors


def _validate_rule_health(alert: str, loaded_rule: dict) -> list[str]:
    """
    Check that Prometheus evaluates a rule without an error.

    Args:
        alert (str): Name of the alert
        loaded_rule (dict): The rule in the Prometheus rules API

    Returns:
        list: Error messages. Empty if the rule is healthy.

    """
    health = loaded_rule["health"]
    last_error = loaded_rule.get("lastError")
    passed = health == "ok" and not last_error
    logger.assertion(
        f"{alert} health: expected=ok and no error, "
        f"actual={health} and {last_error}, passed={passed}"
    )
    if passed:
        return []
    return [
        format_validation_error(
            "Prometheus rules API",
            f"{alert} health and lastError",
            "ok and no error",
            f"{health} and {last_error}",
        )
    ]


def validate_metric_resource_identity(
    item: metrics.CrStatusPhase,
    series: list[dict],
    resource_names: list[str],
    expected_parents: dict[str, str] = None,
) -> list[str]:
    """
    Check that the series of one metric name exactly the resources deployed on
    the cluster.

    Most series name the resource in the "name" label. A resource owned by
    another one has the name of its parent in the "name" label, and its own name
    in the label item.identity_label.

    Args:
        item (CrStatusPhase): Row of the resource table
        series (list): Series of the metric, from get_cr_status_phase_series
        resource_names (list): Names of the deployed resources of the kind
        expected_parents (dict): Name of an owned resource and the name of its
            parent, as the spec of the resource says. Only needed for owned
            resources.

    Returns:
        list: Error messages. Empty if the series match the resources.

    """
    label = item.identity_label or "name"
    source = "exporter series"
    reported_names = sorted((entry["labels"].get(label) for entry in series), key=str)
    expected_names = sorted(resource_names)
    validation_errors = []

    passed = reported_names == expected_names
    logger.assertion(
        f"{item.metric} label {label}: "
        f"expected={expected_names}, actual={reported_names}, passed={passed}"
    )
    if not passed:
        validation_errors.append(
            format_validation_error(
                source,
                f"{item.metric} label {label}",
                expected_names,
                f"{reported_names}, "
                f"missing {sorted(set(expected_names) - set(reported_names))}, "
                f"unexpected {sorted(set(reported_names) - set(expected_names), key=str)}",
            )
        )

    if not item.identity_label:
        return validation_errors
    for entry in series:
        resource_name = entry["labels"].get(label)
        parent_name = entry["labels"].get("name")
        if resource_name not in (expected_parents or {}):
            continue
        expected_parent = expected_parents[resource_name]
        passed = parent_name == expected_parent
        logger.assertion(
            f"{item.metric} parent of {resource_name}: "
            f"expected={expected_parent}, actual={parent_name}, passed={passed}"
        )
        if not passed:
            validation_errors.append(
                format_validation_error(
                    source,
                    f"{item.metric} parent of {resource_name}",
                    expected_parent,
                    parent_name,
                )
            )
    return validation_errors


def _read_prometheus_data(
    response: requests.Response,
    source: str,
    key: str = None,
    expected_type: type = None,
) -> object:
    """
    Read the "data" part of a Prometheus API response.

    Args:
        response (requests.Response): Response of the Prometheus API
        source (str): Where the response comes from, used in the error message
        key (str): Key inside "data" to return. None returns all of "data".
        expected_type (type): Type the returned value must have, for example
            list. None means the type is not checked.

    Returns:
        object: The data, or the value of the key inside it

    Raises:
        UnexpectedBehaviour: If the request failed, or the response is not in
            the expected format or has a value of the wrong type

    """
    if not response.ok:
        raise UnexpectedBehaviour(
            f"[{source}] the request failed with HTTP {response.status_code}: "
            f"{response.text}"
        )
    where = f"data.{key}" if key else "data"
    try:
        data = response.json()["data"]
        value = data if key is None else data[key]
    except (ValueError, KeyError, TypeError) as exc:
        raise UnexpectedBehaviour(
            f"[{source}] the response does not have the expected structure "
            f"({where}): {exc!r}"
        ) from exc
    if expected_type is not None and not isinstance(value, expected_type):
        raise UnexpectedBehaviour(
            f"[{source}] {where} should be a {expected_type.__name__}, "
            f"found {type(value).__name__}: {value!r}"
        )
    return value


def _index_status_phase_group_rules(
    groups: list[dict], rule_name_key: str, source: str
) -> dict:
    """
    Put the rules of the CR status phase group in a dict, with the alert name as
    the key. If several groups have this name, all their rules are used, so an
    alert defined twice is reported instead of silently replaced.

    Args:
        groups (list): Rule groups, each a dict with "name" and "rules"
        rule_name_key (str): Key that holds the alert name in a rule
        source (str): Where the groups come from, used in the error message

    Returns:
        dict: Alert name and its rule. Empty if the group is not found.

    Raises:
        UnexpectedBehaviour: If an alert is defined more than once

    """
    rules = [
        rule
        for group in groups
        if group["name"] == constants.CR_STATUS_PHASE_ALERTS_GROUP
        for rule in group["rules"]
    ]
    return index_alert_rules_by_name(rules, rule_name_key, source)


def get_alert_rules_from_prometheus(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI,
) -> dict:
    """
    Get the CR status phase alert rules that Prometheus has loaded.

    Args:
        prometheus (PrometheusAPI): Prometheus client

    Returns:
        dict: Alert name and its rule, as the Prometheus rules API returns it.
            Empty if the group is not loaded.

    Raises:
        UnexpectedBehaviour: If the request fails, the response is not in the
            expected format or an alert is defined more than once

    """
    source = "Prometheus rules API"
    response = prometheus.get("rules", payload={"type": "alert"})
    rules = _index_status_phase_group_rules(
        _read_prometheus_data(response, source, "groups", list), "name", source
    )
    logger.info(
        f"Prometheus loaded {len(rules)} rules in group "
        f"{constants.CR_STATUS_PHASE_ALERTS_GROUP}: {sorted(rules)}"
    )
    logger.debug(f"CR status phase rules: {rules}")
    return rules


def get_active_cr_status_phase_alerts(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI, namespace: str = None
) -> list[dict]:
    """
    Get the CR status phase alerts that are pending or firing.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        namespace (str): Namespace of the resources. Default is the cluster
            namespace.

    Returns:
        list: Alerts, as the Prometheus alerts API returns them

    Raises:
        UnexpectedBehaviour: If the request fails or the response is not in the
            expected format

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    alert_names = {item.alert for item in metrics.CR_STATUS_PHASES}
    response = prometheus.get("alerts")
    alerts = [
        alert
        for alert in _read_prometheus_data(
            response, "Prometheus alerts API", "alerts", list
        )
        if alert["labels"].get("alertname") in alert_names
        and (
            alert["labels"].get("exported_namespace")
            or alert["labels"].get("namespace")
        )
        in (None, namespace)
    ]
    logger.debug(f"Found {len(alerts)} pending or firing CR status phase alerts")
    logger.debug(f"CR status phase alerts: {alerts}")
    return alerts


def get_resource_alerts(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI,
    alert_name: str,
    name: str,
    state: str,
    namespace: str = None,
) -> list[dict]:
    """
    Get the alerts of one resource. Alerts of other resources with the same
    alert name are left out.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        alert_name (str): Name of the alert
        name (str): Value of the "name" label of the resource. None means all
            resources.
        state (str): "pending" or "firing". None means both.
        namespace (str): Namespace of the resource. Default is the cluster
            namespace.

    Returns:
        list: Alerts, as the Prometheus alerts API returns them

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    labels = {"name": name} if name else {}
    alerts = prometheus.get_alerts_by_labels(alert_name, labels)
    return [
        alert
        for alert in alerts
        if (
            alert["labels"].get("exported_namespace")
            or alert["labels"].get("namespace")
        )
        in (None, namespace)
        and (state is None or alert.get("state") == state)
    ]


def get_cr_status_phase_alert_history(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI,
    window: float,
    namespace: str = None,
    end_time: float = None,
) -> list[dict]:
    """
    Get the CR status phase alerts that were pending or firing at any time in
    the last seconds. This finds an alert that came and went between two checks
    of the current alerts.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        window (float): Number of seconds to look back from end_time
        namespace (str): Namespace of the resources. Default is the cluster
            namespace.
        end_time (float): Unix time at which the look back ends. Default is
            the time of the query. Set it when the query runs later than the
            period that is checked.

    Returns:
        list: Labels of the alerts, one per alert and state

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    alert_names = "|".join(sorted(item.alert for item in metrics.CR_STATUS_PHASES))
    # The window is given in milliseconds and rounded up, so the start of the
    # period is not cut off
    window_ms = int(window * 1000) + 1
    result = prometheus.query(
        f'count_over_time(ALERTS{{alertname=~"{alert_names}"}}[{window_ms}ms])',
        timestamp=end_time,
        log_debug=True,
    )
    history = [
        item["metric"]
        for item in result
        if (item["metric"].get("exported_namespace") or item["metric"].get("namespace"))
        in (None, namespace)
    ]
    logger.debug(f"CR status phase alerts in the last {window:.0f}s: {history}")
    return history


def get_cr_status_phases(namespace: str = None) -> dict[str, dict]:
    """
    Get the phase of the deployed resources, for every kind that has a status
    phase metric. Kinds that are not deployed are left out.

    Args:
        namespace (str): Namespace of the resources. Default is the cluster
            namespace.

    Returns:
        dict: Kind and a dict of resource name and its phase. The phase is None
            for a resource that reports no phase.

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    phases = {}
    for item in metrics.CR_STATUS_PHASES:
        kind_phases = get_resource_field_by_name(item.kind, "phase", namespace)
        if kind_phases:
            phases[item.kind] = kind_phases
    logger.info(f"Deployed kinds with a status phase metric: {list(phases)}")
    logger.debug(f"CR phases: {phases}")
    return phases


def verify_ocs_metrics_exporter(namespace: str = None) -> None:
    """
    Check that the OCS metrics exporter pods are running and that the
    ServiceMonitor scrapes the main port of the exporter.

    Args:
        namespace (str): Namespace of the exporter. Default is the cluster
            namespace.

    Raises:
        UnexpectedBehaviour: If no exporter pod is running, or the ServiceMonitor
            does not scrape the main port

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    pods = get_pods_having_label(constants.OCS_METRICS_EXPORTER, namespace)
    pod_phases = {pod["metadata"]["name"]: pod["status"]["phase"] for pod in pods}
    not_running = [
        name for name, phase in pod_phases.items() if phase != constants.STATUS_RUNNING
    ]
    pods_passed = bool(pods) and not not_running
    logger.assertion(
        f"OCS metrics exporter pods: expected=at least 1, all "
        f"{constants.STATUS_RUNNING}, actual={pod_phases}, passed={pods_passed}"
    )
    if not pods_passed:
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
    port_name = constants.OCS_METRICS_EXPORTER_HTTPS_MAIN_PORT_NAME
    logger.assertion(
        f"ServiceMonitor {constants.OCS_METRICS_EXPORTER_CONTAINER} ports: "
        f"expected to include {port_name}, actual={ports}, passed={port_name in ports}"
    )
    if port_name not in ports:
        raise UnexpectedBehaviour(
            f"ServiceMonitor {constants.OCS_METRICS_EXPORTER_CONTAINER} does not "
            f"scrape port {port_name}, ports: {ports}"
        )


def get_alert_rules_from_prometheusrule_cr(namespace: str = None) -> dict:
    """
    Get the CR status phase alert rules from the PrometheusRule resource.

    Args:
        namespace (str): Namespace of the PrometheusRule. Default is the cluster
            namespace.

    Returns:
        dict: Alert name and its rule. Empty if the PrometheusRule does not have
            the group.

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    prometheus_rule = OCP(
        kind=constants.PROMETHEUS_RULE,
        namespace=namespace,
        resource_name=constants.OCS_PROMETHEUS_RULES_NAME,
    ).get()
    rules = _index_status_phase_group_rules(
        prometheus_rule["spec"]["groups"], "alert", "PrometheusRule"
    )
    logger.info(
        f"The PrometheusRule {constants.OCS_PROMETHEUS_RULES_NAME} has "
        f"{len(rules)} rules in group {constants.CR_STATUS_PHASE_ALERTS_GROUP}: "
        f"{sorted(rules)}"
    )
    logger.debug(f"PrometheusRule rules: {rules}")
    return rules


@retry(ServiceUnavailable, tries=5, delay=10, backoff=1)
def verify_runbook_url_is_reachable(url: str) -> None:
    """
    Check that a runbook URL answers with HTTP 200.

    Args:
        url (str): Runbook URL

    Raises:
        ServiceUnavailable: If the server answers with an error (HTTP 500 or
            above). The check is repeated before it fails.
        UnexpectedBehaviour: If the URL answers with another status than 200

    """
    response = requests.get(url, timeout=60)
    logger.assertion(
        f"Runbook {url}: expected=HTTP 200, actual=HTTP {response.status_code}, "
        f"passed={response.status_code == 200}"
    )
    if response.status_code >= 500:
        raise ServiceUnavailable(f"Runbook {url} answered HTTP {response.status_code}")
    if response.status_code != 200:
        raise UnexpectedBehaviour(f"Runbook {url} answered HTTP {response.status_code}")


def verify_no_cr_status_phase_alerts(
    prometheus: ocs_ci.utility.prometheus.PrometheusAPI,
    duration: int,
    interval: int = 60,
) -> None:
    """
    Check that no CR status phase alert is pending or firing for some time.

    The alerts are checked every "interval" seconds. At the end, the alert
    history of the whole time is checked too, to find an alert that came and
    went between two checks.

    Args:
        prometheus (PrometheusAPI): Prometheus client
        duration (int): Number of seconds to watch
        interval (int): Number of seconds between two checks

    Raises:
        UnexpectedBehaviour: If a CR status phase alert is pending or firing

    """
    start_time = time.time()
    end_time = start_time + duration
    number_of_checks = 0
    while True:
        active_alerts = get_active_cr_status_phase_alerts(prometheus)
        number_of_checks += 1
        active_alert_names = [alert["labels"]["alertname"] for alert in active_alerts]
        logger.debug(f"Check {number_of_checks}: active alerts {active_alert_names}")
        if active_alerts:
            raise UnexpectedBehaviour(
                f"CR status phase alerts are active: {active_alert_names}"
            )
        if time.time() >= end_time:
            break
        time.sleep(interval)

    # The history is read for exactly the period that was watched, even if the
    # query reaches Prometheus a few seconds later
    watch_end_time = time.time()
    watched_seconds = watch_end_time - start_time
    alert_history = get_cr_status_phase_alert_history(
        prometheus, watched_seconds, end_time=watch_end_time
    )
    history_alert_names = [labels["alertname"] for labels in alert_history]
    logger.assertion(
        f"CR status phase alerts in the Prometheus history of the last "
        f"{watched_seconds:.0f}s: expected=[], actual={history_alert_names}, "
        f"passed={not alert_history}"
    )
    if alert_history:
        raise UnexpectedBehaviour(
            f"CR status phase alerts were pending or firing during the "
            f"observation: {history_alert_names}"
        )
    logger.info(
        f"No CR status phase alert was pending or firing for {watched_seconds:.0f} "
        f"seconds: {number_of_checks} checks, one every {interval} seconds, and "
        f"the alert history"
    )


def set_cr_status_phase(
    kind: str, name: str, phase: str, namespace: str = None
) -> None:
    """
    Set the status phase of a resource.

    The operator that owns the resource writes the phase again when it
    reconciles, and this write wakes the operator up. So scale the operator down
    first, or the phase will not stay.

    Args:
        kind (str): Kind of the resource, for example CephCluster
        name (str): Name of the resource
        phase (str): Phase to write, for example Failure
        namespace (str): Namespace of the resource. Default is the cluster
            namespace.

    Raises:
        CommandFailed: If the resource does not exist or the change is rejected

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    payload = json.dumps({"status": {"phase": phase}}, separators=(",", ":"))
    OCP(kind=kind, namespace=namespace).exec_oc_cmd(
        f"patch {kind} {name} --subresource=status --type=merge -p '{payload}'",
        out_yaml_format=False,
    )
    logger.info(f"Set the status phase of {kind} {name} to {phase}")
