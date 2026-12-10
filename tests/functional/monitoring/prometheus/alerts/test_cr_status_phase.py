import logging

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
    Args:
        item (CrStatusPhase): Row of the resource table

    Returns:
        str: PromQL expression of the alert. All alerts except the CephCluster
            one are suppressed for the namespace whose CephCluster failed.

    """
    job = constants.OCS_METRICS_EXPORTER_JOB
    failure = constants.CR_STATUS_PHASE_FAILURE_VALUE
    expression = f'{item.metric}{{job="{job}"}} == {failure}'
    if item.kind != constants.CEPH_CLUSTER:
        cephcluster_metric = next(
            row.metric
            for row in metrics.CR_STATUS_PHASES
            if row.kind == constants.CEPH_CLUSTER
        )
        expression += (
            f' unless on (namespace) {cephcluster_metric}{{job="{job}"}} '
            f"== {failure}"
        )
    return expression


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_managed_resources_are_healthy():
    """
    Test that every resource the StorageCluster manages is deployed and
    healthy.

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    cr_status_phases = monitoring.get_cr_status_phases(namespace)
    mcg_only = config.ENV_DATA.get("mcg_only_deployment")
    # Resources the StorageCluster manages which have no status phase metric,
    # as the kind, the status field holding the state and the healthy states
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
    not_deployed = []
    not_healthy = {}
    for item in metrics.CR_STATUS_PHASES:
        phases = cr_status_phases.get(item.kind)
        if not phases:
            not_deployed.append(item.kind)
        not_healthy.update(
            monitoring.find_unhealthy_resources(
                item.kind,
                phases,
                (constants.STATUS_READY,),
                required=item.day1 and not mcg_only,
            )
        )
    for kind, field, healthy_values in resources_without_metric:
        states = monitoring.get_resource_states(kind, field, namespace)
        if not states:
            not_deployed.append(kind)
        not_healthy.update(
            monitoring.find_unhealthy_resources(
                kind, states, healthy_values, required=False
            )
        )

    logger.test_step("Verify the resources are healthy")
    logger.assertion(
        f"Resources not healthy: expected={{}}, actual={not_healthy}. "
        f"Kinds not deployed on this cluster: {sorted(not_deployed)}"
    )
    assert not not_healthy, f"Managed resources are not healthy: {not_healthy}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_storage_cluster_is_healthy():
    """
    Test that the StorageCluster is Ready and reports the healthy conditions.

    Together with the managed resource test this also covers row 3, which
    asks that the StorageCluster and the resources it manages agree while
    everything is healthy.

    """
    namespace = config.ENV_DATA["cluster_namespace"]

    logger.test_step("Read the StorageCluster phase and conditions")
    phase = get_storage_cluster_phase(namespace)
    conditions = get_storage_cluster_conditions(namespace)

    logger.test_step("Verify the StorageCluster phase and conditions")
    expected_conditions = {
        constants.CONDITION_RECONCILE_COMPLETE: "True",
        constants.STATUS_AVAILABLE: "True",
        "Upgradeable": "True",
        constants.STATUS_PROGRESSING: "False",
        "Degraded": "False",
    }
    problems = monitoring.find_storage_cluster_problems(
        phase, conditions, expected_conditions
    )
    logger.assertion(f"expected=no StorageCluster problems, actual={problems}")
    assert not problems, f"The StorageCluster is not healthy: {problems}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_status_phase_metrics(cr_status_phase_prometheus):
    """
    Test that the exporter reports every deployed resource in the status phase
    metrics, with the right labels, the healthy value and the HELP text the
    alerts rely on, and nothing else.

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    cr_status_phases = monitoring.get_cr_status_phases(namespace)

    logger.test_step("Verify the OCS metrics exporter is running")
    monitoring.verify_ocs_metrics_exporter(namespace)

    logger.test_step("Read the status phase series and their HELP text")
    all_series = monitoring.get_cr_status_phase_series(
        cr_status_phase_prometheus, namespace
    )
    all_help = monitoring.get_metric_descriptions(
        cr_status_phase_prometheus, [item.metric for item in metrics.CR_STATUS_PHASES]
    )
    logger.info(
        f"Read {len(all_series)} series and the HELP text of {len(all_help)} metrics"
    )

    logger.test_step("Verify the status phase metrics")
    problems = []
    for item in metrics.CR_STATUS_PHASES:
        phases = cr_status_phases.get(item.kind, {})
        series = [entry for entry in all_series if entry["metric"] == item.metric]
        if not phases:
            if series:
                problems.append(
                    monitoring.build_validation_error_message(
                        "exporter series",
                        f"{item.metric} series for {item.kind} which is not deployed",
                        0,
                        len(series),
                    )
                )
            continue
        if len(series) != len(phases):
            problems.append(
                monitoring.build_validation_error_message(
                    "exporter series",
                    f"{item.metric} series count",
                    f"{len(phases)} ({item.kind} {sorted(phases)})",
                    len(series),
                )
            )
        for entry in series:
            labels = entry["labels"]
            if labels.get("job") != constants.OCS_METRICS_EXPORTER_JOB:
                problems.append(
                    monitoring.build_validation_error_message(
                        "exporter series",
                        f"{item.metric} job label",
                        constants.OCS_METRICS_EXPORTER_JOB,
                        labels.get("job"),
                    )
                )
            if monitoring.get_resource_namespace_from_labels(labels) != namespace:
                problems.append(
                    monitoring.build_validation_error_message(
                        "exporter series",
                        f"{item.metric} namespace of {labels.get('name')}",
                        namespace,
                        monitoring.get_resource_namespace_from_labels(labels),
                    )
                )
            if entry["value"] != item.healthy_value:
                problems.append(
                    monitoring.build_validation_error_message(
                        "exporter series",
                        f"{item.metric} value of {labels.get('name')}",
                        item.healthy_value,
                        entry["value"],
                    )
                )
        expected_parents = (
            monitoring.get_resource_states(
                item.kind, item.parent_spec_field, namespace, section="spec"
            )
            if item.parent_spec_field
            else None
        )
        problems.extend(
            monitoring.find_series_identity_problems(
                item, series, list(phases), expected_parents=expected_parents
            )
        )
        problems.extend(
            monitoring.validate_metric_phase_mapping(item, all_help[item.metric])
        )
    logger.assertion(f"expected=no metric problems, actual={problems}")
    assert not problems, f"Status phase metrics are wrong: {problems}"


@blue_squad
@tier1
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_alert_rules(cr_status_phase_prometheus):
    """
    Test that the PrometheusRule holds exactly the status phase alerts, that
    Prometheus loaded them as specified and that none of them is active.

    """
    namespace = config.ENV_DATA["cluster_namespace"]

    logger.test_step("Read the alert rules from the PrometheusRule and Prometheus")
    rules_in_cr = monitoring.get_cr_status_phase_rules_from_cr(namespace)
    rules_in_prometheus = monitoring.get_cr_status_phase_rules(
        cr_status_phase_prometheus
    )

    logger.test_step("Verify the PrometheusRule and Prometheus hold the same alerts")
    expected_alerts = sorted(item.alert for item in metrics.CR_STATUS_PHASES)
    logger.assertion(
        f"Alerts: expected={expected_alerts}, PrometheusRule={sorted(rules_in_cr)}, "
        f"loaded={sorted(rules_in_prometheus)}"
    )
    assert (
        sorted(rules_in_cr) == expected_alerts
    ), f"The PrometheusRule holds {sorted(rules_in_cr)}, expected {expected_alerts}"
    assert (
        sorted(rules_in_prometheus) == expected_alerts
    ), f"Prometheus loaded {sorted(rules_in_prometheus)}, expected {expected_alerts}"

    logger.test_step("Verify every alert rule is as specified")
    problems = []
    for item in metrics.CR_STATUS_PHASES:
        problems.extend(
            monitoring.find_alert_rule_problems(
                item,
                rules_in_cr[item.alert],
                rules_in_prometheus[item.alert],
                expected_alert_expression(item),
            )
        )
    logger.assertion(f"expected=no alert rule problems, actual={problems}")
    assert not problems, f"The alert rules are wrong: {problems}"

    logger.test_step("Verify no status phase alert is active")
    active = monitoring.get_cr_status_phase_alerts(
        cr_status_phase_prometheus, namespace
    )
    logger.assertion(f"Active status phase alerts: expected=[], actual={active}")
    assert not active, f"Status phase alerts are active on a healthy cluster: {active}"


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
    Test that the alerting rule of a status phase alert is listed in the
    console and that its details page links the runbook of the alert.
    """
    # Imported here so that a broken UI package fails this test only, rather
    # than the collection of every test in the module
    from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator

    expected_runbook = f"{constants.CR_STATUS_PHASE_RUNBOOK_BASE_URL}/{item.alert}.md"

    logger.test_step(f"Open the alerting rule details page of {item.alert}")
    alerting_rules_page = PageNavigator().navigate_alerting_page().nav_alerting_rules()
    alert_details_page = alerting_rules_page.navigate_alerting_rule_details(item.alert)

    logger.test_step(f"Read the runbook link of {item.alert}")
    runbook_link = alert_details_page.get_runbook_link()
    alert_details_page.navigate_backward()

    logger.assertion(
        f"{item.alert} runbook link: expected={expected_runbook}, actual={runbook_link}"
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
    Test that the runbook each status phase alert points at can be read.

    The runbooks live on github.com, so this needs a connected cluster and it
    is kept out of the alert rule test, which only checks the URL itself.
    """
    logger.test_step("Read the alert rules from Prometheus")
    rules_in_prometheus = monitoring.get_cr_status_phase_rules(
        cr_status_phase_prometheus
    )

    logger.test_step("Read the runbook of every status phase alert")
    problems = []
    for item in metrics.CR_STATUS_PHASES:
        rule = rules_in_prometheus.get(item.alert)
        url = rule["annotations"].get("runbook_url") if rule else None
        if not url:
            problems.append(
                monitoring.build_validation_error_message(
                    "Prometheus rules API",
                    f"{item.alert} runbook_url",
                    "a runbook URL",
                    "no rule loaded" if rule is None else "no runbook_url annotation",
                )
            )
            continue
        try:
            monitoring.check_runbook_url(url)
        except (UnexpectedBehaviour, ServiceUnavailable, RequestException) as exc:
            problems.append(
                monitoring.build_validation_error_message(
                    "runbook URL", f"{item.alert} {url}", "HTTP 200", exc
                )
            )
    logger.info(f"Checked {len(metrics.CR_STATUS_PHASES)} runbooks")
    logger.assertion(f"expected=no unreachable runbooks, actual={problems}")
    assert not problems, f"Runbooks cannot be read: {problems}"


@blue_squad
@tier4a
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_metrics_after_exporter_restart(cr_status_phase_prometheus):
    """
    Test that restarting the metrics exporter pods brings back the same
    status phase metrics, with no resource lost, duplicated or changed.
    """
    namespace = config.ENV_DATA["cluster_namespace"]

    def series_keys():
        # A label a series does not have is None, which cannot be ordered
        # against a string, so the series are ordered by their text
        return sorted(
            (
                (
                    entry["metric"],
                    entry["labels"].get("name"),
                    entry["labels"].get("rados_namespace"),
                    entry["labels"].get("subvolume_group"),
                    monitoring.get_resource_namespace_from_labels(entry["labels"]),
                    entry["value"],
                )
                for entry in monitoring.get_cr_status_phase_series(
                    cr_status_phase_prometheus, namespace
                )
            ),
            key=str,
        )

    before = series_keys()
    logger.info(f"{len(before)} status phase series before the restart")
    logger.assertion(
        f"Status phase series before the restart in {namespace}: "
        f"expected=at least 1, actual={len(before)}"
    )
    assert before, (
        f"The exporter exposes no status phase series in {namespace} before the "
        "restart, so the restart cannot be verified. The exporter, its "
        "ServiceMonitor or the Prometheus scrape is broken"
    )

    logger.test_step("Restart the OCS metrics exporter pods")
    exporter_pods = pod.get_pods_having_label(constants.OCS_METRICS_EXPORTER, namespace)
    deleted_names = [exporter["metadata"]["name"] for exporter in exporter_pods]
    pod.delete_pods(
        [pod.get_pod_obj(name, namespace) for name in deleted_names], wait=True
    )
    logger.assertion(
        f"Exporter pods after the restart: expected={len(deleted_names)}, "
        f"deleted={deleted_names}"
    )
    assert pod.wait_for_pods_by_label_count(
        constants.OCS_METRICS_EXPORTER, len(deleted_names), namespace
    ), f"The exporter pods {deleted_names} were deleted but no replacement was created"
    # The count above is reached as soon as the replacement pods exist, so wait
    # for them to run before the exporter is verified
    new_names = [
        exporter["metadata"]["name"]
        for exporter in pod.get_pods_having_label(
            constants.OCS_METRICS_EXPORTER, namespace
        )
    ]
    logger.assertion(
        f"Exporter pods Running: expected={new_names}, replaced={deleted_names}"
    )
    assert pod.wait_for_pods_to_be_running(
        namespace, pod_names=new_names, raise_pod_not_found_error=True
    ), f"The replacement exporter pods {new_names} did not reach Running"
    monitoring.verify_ocs_metrics_exporter(namespace)

    logger.test_step("Verify the series match the ones before the restart")
    # The exporter rebuilds its metrics on start, so give it a scrape or two
    restart_timeout = 600
    restart_sleep = 30
    try:
        TimeoutSampler(
            timeout=restart_timeout, sleep=restart_sleep, func=series_keys
        ).wait_for_func_value(before)
    except TimeoutExpiredError:
        missing, unexpected = monitoring.find_missing_and_unexpected_series(
            before, series_keys()
        )
        pytest.fail(
            f"The status phase series after the exporter restart differ from "
            f"the {len(before)} before it. Missing: {missing}. "
            f"Unexpected: {unexpected}"
        )
    logger.assertion(
        f"Series after the restart: expected={len(before)} same series, "
        f"actual={len(before)} same series"
    )


@blue_squad
@tier2
@polarion_id("OCS-TBD")
@skipif_ocs_version("<5.1")
@runs_on_provider
def test_no_alerts_while_resources_are_healthy(cr_status_phase_prometheus):
    """
    Test that none of the status phase alerts is pending or firing while the
    resources stay healthy, for the whole observation time.

    """
    observation_seconds = 15 * 60
    logger.test_step(
        f"Observe the CR status phase alerts for {observation_seconds} seconds"
    )
    monitoring.verify_no_cr_status_phase_alerts(
        cr_status_phase_prometheus, observation_seconds
    )
    logger.assertion("No CR status phase alert was pending or firing")
