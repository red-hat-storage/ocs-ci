import logging
from collections import defaultdict

import pytest
from requests.exceptions import RequestException

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    blue_squad,
    polarion_id,
    runs_on_provider,
    skipif_disconnected_cluster,
    skipif_ocs_version,
    tier1,
    tier2,
    tier4a,
    ui,
)
from ocs_ci.ocs import constants, metrics, monitoring
from ocs_ci.ocs.exceptions import (
    ServiceUnavailable,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.resources import pod
from ocs_ci.ocs.resources.storage_cluster import (
    get_storage_cluster_conditions,
    get_storage_cluster_phase,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


def expected_alert_expression(item):
    """
    Get the PromQL expression that the alert of a resource should have.

    Every alert except the CephCluster one is silenced while the CephCluster
    of the same namespace is in failure.

    Args:
        item (CrStatusPhase): Row of the resource table

    Returns:
        str: The expression

    """
    job = constants.OCS_METRICS_EXPORTER_JOB
    failure = constants.CR_STATUS_PHASE_FAILURE_VALUE
    expression = f'{item.metric}{{job="{job}"}} == {failure}'
    if item.kind == constants.CEPH_CLUSTER:
        return expression

    cephcluster_metric = next(
        (
            row.metric
            for row in metrics.CR_STATUS_PHASES
            if row.kind == constants.CEPH_CLUSTER
        ),
        None,
    )
    if cephcluster_metric is None:
        pytest.fail(
            f"metrics.CR_STATUS_PHASES has no {constants.CEPH_CLUSTER} row, so "
            f"the expression of {item.alert} cannot be built"
        )
    return (
        f'{expression} unless on (namespace) {cephcluster_metric}{{job="{job}"}} '
        f"== {failure}"
    )


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_managed_resources_are_healthy():
    """
    Test that the resources managed by the StorageCluster are deployed and
    healthy. A resource that must be deployed fails the test when it is missing.
    An optional resource is only checked when it is deployed.

    On an MCG-only deployment only NooBaa must be deployed. When CephFS is
    disabled, the CephFilesystem and its SubVolumeGroup are optional.

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    mcg_only = config.ENV_DATA.get("mcg_only_deployment")
    cephfs_disabled = config.COMPONENTS.get("disable_cephfs", False)
    cephfs_kinds = ("CephFilesystem", "CephFilesystemSubVolumeGroup")
    # Resources that have no status phase metric: kind, field with the state
    # and the states that are healthy
    resources_without_metric = (
        (
            constants.CEPHOBJECTSTORE,
            "phase",
            (constants.STATUS_READY, constants.STATUS_CONNECTED),
        ),
        (constants.STORAGECONSUMER, "state", (constants.STATUS_READY,)),
        (constants.STORAGECLIENT, "phase", (constants.STATUS_CONNECTED,)),
    )

    logger.test_step("Read the state of the resources managed by the StorageCluster")
    cr_status_phases = monitoring.get_cr_status_phases(namespace)
    # Each row is: kind, state of every resource of the kind, healthy states and
    # whether the kind must be deployed
    kinds_to_check = []
    for item in metrics.CR_STATUS_PHASES:
        required = item.day1
        if mcg_only:
            required = item.kind == constants.NOOBAA_KIND
        elif cephfs_disabled and item.kind in cephfs_kinds:
            required = False
        kinds_to_check.append(
            (
                item.kind,
                cr_status_phases.get(item.kind),
                (constants.STATUS_READY,),
                required,
            )
        )
    for kind, field, healthy_values in resources_without_metric:
        states = monitoring.get_resource_field_by_name(kind, field, namespace)
        kinds_to_check.append((kind, states, healthy_values, False))

    logger.test_step("Verify the resources are healthy")
    missing_resources = []
    unhealthy_resources = {}
    for kind, states, healthy_values, required in kinds_to_check:
        unhealthy = monitoring.get_unhealthy_resources(
            kind, states, healthy_values, required
        )
        unhealthy_resources.update(unhealthy)
        logger.debug(f"Resource check - kind={kind}, states={states}, healthy_values={healthy_values}, required={required}")
        if states:
            logger.assertion(
                f"{kind} state: expected one of {healthy_values}, "
                f"actual={states}, passed={not unhealthy}"
            )
            continue
        missing_resources.append(kind)
        if required:
            logger.assertion(
                f"{kind}: expected=deployed (required), actual=not deployed, "
                f"passed=False"
            )
        else:
            logger.info(f"{kind} is optional and not deployed, so it is not checked")
    logger.info(f"Kinds that are not deployed on this cluster: {missing_resources}")
    logger.assertion(
        f"Unhealthy resources: expected={{}}, actual={unhealthy_resources}"
    )
    assert (
        not unhealthy_resources
    ), f"Managed resources are not healthy: {unhealthy_resources}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_storage_cluster_is_healthy():
    """
    Test that the StorageCluster is Ready and has the healthy conditions.

    Together with test_managed_resources_are_healthy, this checks that the
    StorageCluster and the resources it manages agree while all are healthy.

    """
    namespace = config.ENV_DATA["cluster_namespace"]

    logger.test_step("Read the StorageCluster phase and conditions")
    phase = get_storage_cluster_phase(namespace)
    conditions = get_storage_cluster_conditions(namespace)
    logger.info(
        f"StorageCluster phase: {phase}, conditions: "
        f"{[(condition.get('type'), condition.get('status')) for condition in conditions]}"
    )

    logger.test_step("Verify the StorageCluster phase and conditions")
    expected_conditions = {
        constants.CONDITION_RECONCILE_COMPLETE: "True",
        constants.STATUS_AVAILABLE: "True",
        "Upgradeable": "True",
        constants.STATUS_PROGRESSING: "False",
        "Degraded": "False",
    }
    logger.debug(f"StorageCluster validation - phase={phase}, expected_conditions={expected_conditions}")
    validation_errors = monitoring.validate_storage_cluster_status(
        phase, conditions, expected_conditions
    )
    logger.assertion(
        f"StorageCluster validation errors: expected=[], actual={validation_errors}"
    )
    assert (
        not validation_errors
    ), f"The StorageCluster is not healthy: {validation_errors}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_status_phase_metrics(cr_status_phase_prometheus):
    """
    Test the status phase metrics of the OCS metrics exporter. For every metric
    it checks that:
    - there is one series for each deployed resource, and no other series
    - the series have the right job, namespace and value
    - the series name the right resources
    - the HELP text gives the phases that the alerts rely on

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    cr_status_phases = monitoring.get_cr_status_phases(namespace)

    logger.test_step("Verify the OCS metrics exporter is running")
    monitoring.verify_ocs_metrics_exporter(namespace)

    logger.test_step("Read the status phase series and their HELP text")
    all_series = monitoring.get_cr_status_phase_series(
        cr_status_phase_prometheus, namespace
    )
    metric_help_texts = monitoring.get_metric_help_texts(
        cr_status_phase_prometheus, [item.metric for item in metrics.CR_STATUS_PHASES]
    )
    series_by_metric = defaultdict(list)
    for entry in all_series:
        series_by_metric[entry["metric"]].append(entry)

    logger.test_step("Verify the status phase metrics")
    validation_errors = []
    for item in metrics.CR_STATUS_PHASES:
        deployed_resources = cr_status_phases.get(item.kind, {})
        series = series_by_metric[item.metric]

        expected_count = (
            f"{len(deployed_resources)} ({item.kind} {sorted(deployed_resources)})"
        )
        count_passed = len(series) == len(deployed_resources)
        logger.debug(f"Metric {item.metric}: expected_count={expected_count}, actual_count={len(series)}")
        logger.assertion(
            f"{item.metric} series count: expected={expected_count}, "
            f"actual={len(series)}, passed={count_passed}"
        )
        if not count_passed:
            validation_errors.append(
                monitoring.format_validation_error(
                    "exporter series",
                    f"{item.metric} series count",
                    expected_count,
                    len(series),
                )
            )

        if deployed_resources:
            for entry in series:
                labels = entry["labels"]
                resource_name = labels.get(item.identity_label or "name")
                # Prometheus sets exported_namespace when the exporter reports
                # a namespace of its own, otherwise the namespace label is used
                series_namespace = labels.get("exported_namespace") or labels.get(
                    "namespace"
                )
                series_errors = [
                    monitoring.format_validation_error(
                        "exporter series",
                        f"{item.metric} {check} of {resource_name}",
                        expected,
                        actual,
                    )
                    for check, expected, actual in (
                        ("job", constants.OCS_METRICS_EXPORTER_JOB, labels.get("job")),
                        ("namespace", namespace, series_namespace),
                        ("value", item.healthy_value, entry["value"]),
                    )
                    if actual != expected
                ]
                logger.debug(f"Series validation - metric={item.metric}, resource={resource_name}, value={entry['value']}, errors={len(series_errors)}")
                logger.assertion(
                    f"{item.metric} series of {resource_name}: "
                    f"job={labels.get('job')}, namespace={series_namespace}, "
                    f"value={entry['value']}, expected job="
                    f"{constants.OCS_METRICS_EXPORTER_JOB}, namespace={namespace}, "
                    f"value={item.healthy_value}, passed={not series_errors}"
                )
                validation_errors.extend(series_errors)

            expected_parents = (
                monitoring.get_resource_field_by_name(
                    item.kind, item.parent_spec_field, namespace, section="spec"
                )
                if item.parent_spec_field
                else None
            )
            validation_errors.extend(
                monitoring.validate_metric_resource_identity(
                    item,
                    series,
                    list(deployed_resources),
                    expected_parents=expected_parents,
                )
            )

        # Prometheus may have no HELP text for a metric that has no series. The
        # text is checked when the kind is deployed or when Prometheus has it.
        # Every text is checked, because a metric has more than one when its
        # sources do not agree.
        help_texts = metric_help_texts[item.metric]
        if help_texts:
            for help_text in help_texts:
                validation_errors.extend(
                    monitoring.validate_metric_phase_mapping(item, help_text)
                )
        elif deployed_resources:
            validation_errors.extend(
                monitoring.validate_metric_phase_mapping(item, None)
            )
        else:
            logger.info(
                f"{item.metric}: {item.kind} is not deployed and Prometheus has "
                f"no HELP text for it, so the HELP text is not checked"
            )
    logger.assertion(
        f"Metric validation errors: expected=[], actual={validation_errors}"
    )
    assert not validation_errors, f"Status phase metrics are wrong: {validation_errors}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_alert_rules(cr_status_phase_prometheus):
    """
    Test that the PrometheusRule has exactly the status phase alerts, that
    Prometheus loaded them as specified, and that none of them is active.

    """
    namespace = config.ENV_DATA["cluster_namespace"]

    logger.test_step("Read the alert rules from the PrometheusRule and Prometheus")
    rules_in_cr = monitoring.get_alert_rules_from_prometheusrule_cr(namespace)
    rules_in_prometheus = monitoring.get_alert_rules_from_prometheus(
        cr_status_phase_prometheus
    )

    logger.test_step("Verify the PrometheusRule and Prometheus have the same alerts")
    expected_alerts = sorted(item.alert for item in metrics.CR_STATUS_PHASES)
    logger.assertion(
        f"Alerts: expected={expected_alerts}, PrometheusRule={sorted(rules_in_cr)}, "
        f"loaded by Prometheus={sorted(rules_in_prometheus)}"
    )
    assert (
        sorted(rules_in_cr) == expected_alerts
    ), f"The PrometheusRule has {sorted(rules_in_cr)}, expected {expected_alerts}"
    assert (
        sorted(rules_in_prometheus) == expected_alerts
    ), f"Prometheus loaded {sorted(rules_in_prometheus)}, expected {expected_alerts}"

    logger.test_step("Verify every alert rule is as specified")
    validation_errors = []
    for item in metrics.CR_STATUS_PHASES:
        logger.debug(f"Validating alert rule configuration for {item.alert}")
        validation_errors.extend(
            monitoring.validate_alert_rule_configuration(
                item,
                rules_in_cr[item.alert],
                rules_in_prometheus[item.alert],
                expected_alert_expression(item),
            )
        )
    logger.assertion(
        f"Alert rule validation errors: expected=[], actual={validation_errors}"
    )
    assert not validation_errors, f"The alert rules are wrong: {validation_errors}"

    logger.test_step("Verify no status phase alert is active")
    active_alerts = monitoring.get_active_cr_status_phase_alerts(
        cr_status_phase_prometheus, namespace
    )
    active_alert_details = [
        (alert["labels"]["alertname"], alert["labels"].get("name"), alert["state"])
        for alert in active_alerts
    ]
    logger.debug(f"Active alerts query returned {len(active_alerts)} alerts")
    logger.assertion(
        f"Pending or firing alerts (name, resource, state): expected=[], "
        f"actual={active_alert_details}"
    )
    assert (
        not active_alerts
    ), f"Status phase alerts are active on a healthy cluster: {active_alert_details}"


@blue_squad
@tier2
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@skipif_disconnected_cluster
@runs_on_provider
@ui
@pytest.mark.parametrize("item", metrics.CR_STATUS_PHASES, ids=lambda item: item.alert)
def test_alerting_rule_details_page(setup_ui, item):
    """
    Test that the console lists the alerting rule of a status phase alert, and
    that its details page links to the runbook of the alert.

    """
    # Imported here so that a broken UI package fails only this test, not the
    # collection of the whole module
    from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator

    expected_runbook = f"{constants.CR_STATUS_PHASE_RUNBOOK_BASE_URL}/{item.alert}.md"
    logger.debug(f"Testing alert {item.alert} runbook: expected={expected_runbook}")

    logger.test_step(f"Open the alerting rule details page of {item.alert}")
    alerting_rules_page = PageNavigator().navigate_alerting_page().nav_alerting_rules()
    alert_details_page = alerting_rules_page.navigate_alerting_rule_details(item.alert)

    logger.test_step(f"Read the runbook link of {item.alert}")
    runbook_link = alert_details_page.get_runbook_link()
    logger.debug(f"Retrieved runbook link: {runbook_link}")
    alert_details_page.navigate_backward()

    logger.assertion(
        f"{item.alert} runbook link: expected={expected_runbook}, "
        f"actual={runbook_link}, passed={runbook_link == expected_runbook}"
    )
    assert runbook_link == expected_runbook, (
        f"The details page of {item.alert} shows the runbook link {runbook_link}, "
        f"expected {expected_runbook}"
    )


@blue_squad
@tier2
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@skipif_disconnected_cluster
@runs_on_provider
def test_alert_runbooks_are_reachable(cr_status_phase_prometheus):
    """
    Test that the runbook of every status phase alert can be opened. The
    runbooks are on github.com, so this needs a cluster that is connected to the
    internet. test_alert_rules checks only the URL text.

    """
    logger.test_step("Read the alert rules from Prometheus")
    rules_in_prometheus = monitoring.get_alert_rules_from_prometheus(
        cr_status_phase_prometheus
    )

    logger.test_step("Open the runbook of every status phase alert")
    validation_errors = []
    for item in metrics.CR_STATUS_PHASES:
        rule = rules_in_prometheus.get(item.alert)
        url = rule["annotations"].get("runbook_url") if rule else None
        logger.debug(f"Checking runbook URL for {item.alert}: url={url}")
        if not url:
            logger.assertion(
                f"{item.alert} runbook_url: expected=a runbook URL, "
                f"actual={'no rule loaded' if rule is None else 'no annotation'}, "
                f"passed=False"
            )
            validation_errors.append(
                monitoring.format_validation_error(
                    "Prometheus rules API",
                    f"{item.alert} runbook_url",
                    "a runbook URL",
                    "no rule loaded" if rule is None else "no runbook_url annotation",
                )
            )
            continue
        # Only open the URL that the alert is expected to have
        expected_url = f"{constants.CR_STATUS_PHASE_RUNBOOK_BASE_URL}/{item.alert}.md"
        if url != expected_url:
            logger.assertion(
                f"{item.alert} runbook_url: expected={expected_url}, "
                f"actual={url}, passed=False, so the URL is not opened"
            )
            validation_errors.append(
                monitoring.format_validation_error(
                    "Prometheus rules API",
                    f"{item.alert} runbook_url",
                    expected_url,
                    url,
                )
            )
            continue
        logger.info(f"Opening the runbook of {item.alert}")
        try:
            logger.debug(f"Attempting to reach runbook URL: {url}")
            monitoring.verify_runbook_url_is_reachable(url)
            logger.debug(f"Successfully reached runbook URL for {item.alert}")
        except (UnexpectedBehaviour, ServiceUnavailable, RequestException) as exc:
            logger.debug(f"Failed to reach runbook for {item.alert}: {type(exc).__name__}")
            validation_errors.append(
                monitoring.format_validation_error(
                    "runbook URL", f"{item.alert} {url}", "HTTP 200", exc
                )
            )
    logger.assertion(
        f"Runbook validation errors (of {len(metrics.CR_STATUS_PHASES)} runbooks): "
        f"expected=[], actual={validation_errors}"
    )
    assert not validation_errors, f"Runbooks cannot be opened: {validation_errors}"


@blue_squad
@tier4a
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_metrics_after_exporter_restart(cr_status_phase_prometheus):
    """
    Test that after the OCS metrics exporter pods are restarted, the status
    phase metrics are the same as before: no series lost, added or repeated,
    and no value or resource name changed.

    """
    namespace = config.ENV_DATA["cluster_namespace"]

    def series_keys(series=None):
        # Describe every series by its metric, resource labels, namespace and
        # value. The pod and instance labels are left out on purpose, because
        # they change when the pod is restarted. The list is sorted by text
        # because a missing label is None, which cannot be sorted with strings.
        if series is None:
            series = monitoring.get_cr_status_phase_series(
                cr_status_phase_prometheus, namespace
            )
        return sorted(
            (
                (
                    entry["metric"],
                    entry["labels"].get("name"),
                    entry["labels"].get("rados_namespace"),
                    entry["labels"].get("subvolume_group"),
                    entry["labels"].get("exported_namespace")
                    or entry["labels"].get("namespace"),
                    entry["value"],
                )
                for entry in series
            ),
            key=str,
        )

    def series_keys_from_new_pods():
        # Right after the restart, Prometheus can still return the series of
        # the old pods. A series with the pod label of an old pod does not count.
        series = monitoring.get_cr_status_phase_series(
            cr_status_phase_prometheus, namespace
        )
        old_series = [
            entry
            for entry in series
            if entry["labels"].get("pod") in pod_names_before_restart
            and entry["labels"].get("pod") not in pod_names_after_restart
        ]
        if old_series:
            logger.debug(
                f"{len(old_series)} series are not from the new exporter pods yet"
            )
            return None
        return series_keys(series)

    logger.test_step("Read the exporter pods and the status phase metrics")
    exporter_pods = pod.get_pods_having_label(constants.OCS_METRICS_EXPORTER, namespace)
    pod_names_before_restart = [
        exporter["metadata"]["name"] for exporter in exporter_pods
    ]
    logger.debug(f"Exporter pods before restart: {pod_names_before_restart}")
    logger.assertion(
        f"Exporter pods before the restart: expected=at least 1, "
        f"actual={pod_names_before_restart}"
    )
    assert pod_names_before_restart, (
        f"No exporter pod with the label {constants.OCS_METRICS_EXPORTER} was "
        f"found in {namespace}, so there is nothing to restart"
    )
    metrics_before_restart = series_keys()
    logger.assertion(
        f"Status phase series before the restart in {namespace}: "
        f"expected=at least 1, actual={len(metrics_before_restart)}"
    )
    logger.debug(f"Number of metrics before restart: {len(metrics_before_restart)}")
    logger.info(f"Metrics before the restart: {metrics_before_restart}")
    assert metrics_before_restart, (
        f"The exporter has no status phase series in {namespace} before the "
        "restart, so the restart cannot be checked. The exporter, its "
        "ServiceMonitor or the Prometheus scrape is broken"
    )

    logger.test_step("Restart the OCS metrics exporter pods")
    logger.debug(f"Deleting exporter pods: {pod_names_before_restart}")
    pod.delete_pods(
        [pod.get_pod_obj(name, namespace) for name in pod_names_before_restart],
        wait=True,
    )
    assert pod.wait_for_pods_by_label_count(
        constants.OCS_METRICS_EXPORTER, len(pod_names_before_restart), namespace
    ), (
        f"The exporter pods {pod_names_before_restart} were deleted but no "
        f"replacement was created"
    )
    # The count above is reached as soon as the new pods exist, so wait for
    # them to run before the exporter is checked
    pod_names_after_restart = [
        exporter["metadata"]["name"]
        for exporter in pod.get_pods_having_label(
            constants.OCS_METRICS_EXPORTER, namespace
        )
    ]
    logger.debug(f"New exporter pods after restart: {pod_names_after_restart}")
    pods_running = pod.wait_for_pods_to_be_running(
        namespace, pod_names=pod_names_after_restart, raise_pod_not_found_error=True
    )
    logger.assertion(
        f"Exporter pods before the restart: {pod_names_before_restart}, after the "
        f"restart: {pod_names_after_restart}, all running={pods_running}"
    )
    assert (
        pods_running
    ), f"The new exporter pods {pod_names_after_restart} did not reach Running"
    monitoring.verify_ocs_metrics_exporter(namespace)

    logger.test_step("Verify the metrics are the same as before the restart")
    # The exporter builds its metrics again when it starts, so wait for a few
    # scrapes
    restart_timeout = 600
    restart_sleep = 30
    logger.debug(f"Waiting for metrics to match: timeout={restart_timeout}s, sleep={restart_sleep}s")
    sampler = TimeoutSampler(
        timeout=restart_timeout, sleep=restart_sleep, func=series_keys_from_new_pods
    )
    try:
        sampler.wait_for_func_value(metrics_before_restart)
        logger.debug("Metrics matched before timeout")
    except TimeoutExpiredError:
        # Use what the sampler last saw. A new query here could fail by itself
        # or return a different result than the one that timed out.
        metrics_after_restart = sampler.last_result
        if sampler.last_exception is not None:
            reason = (
                f"the last query to Prometheus failed with "
                f"{type(sampler.last_exception).__name__}"
            )
            logger.debug(f"Last exception during restart wait: {sampler.last_exception}")
        elif metrics_after_restart is None:
            reason = (
                f"Prometheus still returned series of the old exporter pods "
                f"{pod_names_before_restart} instead of {pod_names_after_restart}"
            )
            logger.debug("Still receiving metrics from old pods")
        else:
            missing, unexpected = monitoring.get_series_differences(
                metrics_before_restart, metrics_after_restart
            )
            reason = (
                f"{len(metrics_after_restart)} series instead of "
                f"{len(metrics_before_restart)}. Missing: {missing}. "
                f"Unexpected: {unexpected}"
            )
            logger.debug(f"Series mismatch - missing={missing}, unexpected={unexpected}")
        logger.assertion(
            f"Metrics after the restart: expected={len(metrics_before_restart)} "
            f"series from {pod_names_after_restart}, actual: {reason}, passed=False"
        )
        pytest.fail(
            f"The status phase series after the exporter restart are not the same "
            f"as before it: {reason}"
        )
    logger.assertion(
        f"Metrics after the restart: expected={len(metrics_before_restart)} series, "
        f"actual={len(metrics_before_restart)} series, same as before, "
        f"missing=[], unexpected=[], passed=True"
    )


@blue_squad
@tier2
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_no_alerts_while_resources_are_healthy(cr_status_phase_prometheus):
    """
    Test that no status phase alert is pending or firing while the resources
    stay healthy, for the whole observation time.

    """
    observation_seconds = 15 * 60
    expected_alerts = sorted(item.alert for item in metrics.CR_STATUS_PHASES)

    logger.test_step("Verify Prometheus has loaded the status phase alert rules")
    rules_in_prometheus = monitoring.get_alert_rules_from_prometheus(
        cr_status_phase_prometheus
    )
    unhealthy_rules = {
        name: rule["health"]
        for name, rule in rules_in_prometheus.items()
        if rule["health"] != "ok"
    }
    logger.debug(f"Alert rules loaded: {len(rules_in_prometheus)}, unhealthy: {len(unhealthy_rules)}")
    logger.assertion(
        f"Alert rules loaded by Prometheus: expected={expected_alerts}, "
        f"actual={sorted(rules_in_prometheus)}, not healthy={unhealthy_rules}"
    )
    assert (
        sorted(rules_in_prometheus) == expected_alerts
    ), f"Prometheus loaded {sorted(rules_in_prometheus)}, expected {expected_alerts}"
    assert not unhealthy_rules, f"Alert rules are not healthy: {unhealthy_rules}"

    logger.test_step(
        f"Watch the CR status phase alerts for {observation_seconds} seconds"
    )
    monitoring.verify_no_cr_status_phase_alerts(
        cr_status_phase_prometheus, observation_seconds
    )
