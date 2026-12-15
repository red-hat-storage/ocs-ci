# -*- coding: utf8 -*-
"""
Test cases for RHSTOR-9642 StorageCluster Observability Monitoring.
"""

import logging
import re
import pytest
import math

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import blue_squad, polarion_id
from ocs_ci.framework.testlib import tier2, skipif_managed_service, skipif_external_mode
from ocs_ci.ocs import constants, monitoring, metrics
from ocs_ci.ocs.ocp import OCP


logger = logging.getLogger(__name__)


@polarion_id("OCS-8506")
@blue_squad
@tier2
@skipif_managed_service
@skipif_external_mode
def test_storage_cluster_observability(cr_status_phase_prometheus):
    """Validate StorageCluster health, CR status phase metrics, and Prometheus alert rules.

    Requires PR1 (RHSTOR-9642 infrastructure PR) to be merged for fixture and helper definitions.
    """

    cluster_namespace = config.ENV_DATA.get("cluster_namespace")
    assert cluster_namespace, "cluster_namespace not configured in ENV_DATA"

    noobaa_disabled = config.COMPONENTS.get("disable_noobaa", False)

    sc_problems = monitoring.validate_storage_cluster_health(
        namespace=cluster_namespace
    )
    assert not sc_problems, f"StorageCluster health failed: {sc_problems}"

    ceph_ocp = OCP(kind=constants.CEPH_CLUSTER, namespace=cluster_namespace)
    ceph_items = ceph_ocp.get().get("items", [])
    assert len(ceph_items) > 0, "No CephCluster found"
    for ceph in ceph_items:
        ceph_phase = ceph.get("status", {}).get("phase")
        assert ceph_phase == constants.STATUS_READY, (
            f"CephCluster {ceph.get('metadata', {}).get('name')} "
            f"phase is '{ceph_phase}', expected '{constants.STATUS_READY}'"
        )

    pool_ocp = OCP(kind=constants.CEPHBLOCKPOOL, namespace=cluster_namespace)
    pool_items = pool_ocp.get().get("items", [])
    assert len(pool_items) > 0, "No CephBlockPool found"
    for pool in pool_items:
        pool_phase = pool.get("status", {}).get("phase")
        assert pool_phase == constants.STATUS_READY, (
            f"CephBlockPool {pool.get('metadata', {}).get('name')} "
            f"phase is '{pool_phase}', expected '{constants.STATUS_READY}'"
        )

    if not noobaa_disabled:
        noobaa_ocp = OCP(kind=constants.NOOBAA_KIND, namespace=cluster_namespace)
        noobaa_items = noobaa_ocp.get().get("items", [])
        assert len(noobaa_items) > 0, "NooBaa is enabled but not found"
        for noobaa in noobaa_items:
            noobaa_phase = noobaa.get("status", {}).get("phase")
            assert noobaa_phase == constants.STATUS_READY, (
                f"NooBaa {noobaa.get('metadata', {}).get('name')} "
                f"phase is '{noobaa_phase}', expected '{constants.STATUS_READY}'"
            )

    metrics_result = monitoring.get_cr_status_phase_metrics(
        cr_status_phase_prometheus,
        namespace=cluster_namespace,
    )
    assert metrics_result is not None, "get_cr_status_phase_metrics returned None"
    assert isinstance(
        metrics_result, dict
    ), f"get_cr_status_phase_metrics returned {type(metrics_result).__name__}, expected dict"

    expected_metrics = {cr_config.metric for cr_config in metrics.CR_STATUS_PHASES}
    result_metrics = set(metrics_result.keys())
    missing = expected_metrics - result_metrics
    assert not missing, f"Missing metrics: {sorted(missing)}"

    mandatory_metrics = {
        "ocs_cephblockpool_status_phase",
        "ocs_cephcluster_status_phase",
    }
    if not noobaa_disabled:
        mandatory_metrics.add("ocs_noobaa_status_phase")

    missing_mandatory = []
    for cr_config in metrics.CR_STATUS_PHASES:
        metric_data = metrics_result[cr_config.metric]

        if metric_data is None:
            if cr_config.metric in mandatory_metrics:
                missing_mandatory.append(f"{cr_config.kind} ({cr_config.metric})")
            continue

        if not metric_data:
            if cr_config.metric in mandatory_metrics:
                missing_mandatory.append(f"{cr_config.kind} ({cr_config.metric})")
            continue

        for series in metric_data:
            series_metric = series.get("metric", {})
            series_value = series.get("value")

            assert series_metric, f"Metric {cr_config.metric}: missing 'metric' field"
            assert series_value, f"Metric {cr_config.metric}: missing 'value' field"
            assert len(series_value) == 2, (
                f"Metric {cr_config.metric}: value should be [timestamp, value], "
                f"got {series_value}"
            )

            metric_value = series_value[1]
            try:
                float_value = float(metric_value)
                if not math.isfinite(float_value):
                    pytest.fail(
                        f"Metric {cr_config.metric}: value is not finite "
                        f"(NaN or infinity): {metric_value}"
                    )
            except (ValueError, TypeError) as e:
                pytest.fail(
                    f"Metric {cr_config.metric}: value not numeric: {metric_value} ({e})"
                )

            namespace_label = series_metric.get("namespace")
            job_label = series_metric.get("job")
            assert (
                namespace_label == cluster_namespace
            ), f"Metric {cr_config.metric}: namespace '{namespace_label}' != '{cluster_namespace}'"
            assert (
                job_label == "ocs-metrics-exporter"
            ), f"Metric {cr_config.metric}: job '{job_label}' != 'ocs-metrics-exporter'"

    assert (
        not missing_mandatory
    ), f"Mandatory metrics missing: {', '.join(missing_mandatory)}"

    rules_response = cr_status_phase_prometheus.get("rules")
    assert (
        rules_response.ok
    ), f"Cannot access Prometheus /api/v1/rules (status {rules_response.status_code})"

    rules_data = rules_response.json()
    assert (
        rules_data.get("status") == "success"
    ), f"Prometheus /api/v1/rules returned status '{rules_data.get('status')}'"

    groups = rules_data.get("data", {}).get("groups", [])
    assert groups, "No alert rule groups found"

    alert_rules = []
    for group in groups:
        for rule in group.get("rules", []):
            if rule.get("type") == "alerting":
                alert_rules.append(rule)

    expected_alerts = {cr_config.alert for cr_config in metrics.CR_STATUS_PHASES}
    deployed_alerts = {rule.get("name") for rule in alert_rules}
    missing_alerts = expected_alerts - deployed_alerts
    assert not missing_alerts, f"Missing alerts: {', '.join(sorted(missing_alerts))}"

    for cr_config in metrics.CR_STATUS_PHASES:
        matching_rule = next(
            (r for r in alert_rules if r.get("name") == cr_config.alert), None
        )
        assert matching_rule, f"Alert {cr_config.alert} not found"

        rule_severity = matching_rule.get("labels", {}).get("severity")
        assert (
            rule_severity == cr_config.severity
        ), f"Alert {cr_config.alert}: severity '{rule_severity}' != '{cr_config.severity}'"

        rule_duration = matching_rule.get("duration")
        assert (
            rule_duration == 600
        ), f"Alert {cr_config.alert}: duration '{rule_duration}' != 600 (10m)"

        rule_expr = matching_rule.get("query", "")
        assert (
            cr_config.metric in rule_expr
        ), f"Alert {cr_config.alert}: metric {cr_config.metric} not in expression"
        primary_expr = re.split(r"\s+unless\s+", rule_expr, maxsplit=1)[0]
        assert (
            "== 2" in primary_expr
        ), f"Alert {cr_config.alert}: failure condition '== 2' not in primary expression"

        if cr_config.alert != "OCSCephClusterPhaseFailure":
            suppression_pattern = (
                r"unless\s+on\s*\(\s*namespace\s*\)\s+"
                r"ocs_cephcluster_status_phase(?:\s*\{[^}]*\})?"
                r"\s*==\s*2"
            )
            assert re.search(
                suppression_pattern, rule_expr
            ), f"Alert {cr_config.alert}: suppression pattern not matched in expression"

    logger.info("All StorageCluster observability checks passed")
