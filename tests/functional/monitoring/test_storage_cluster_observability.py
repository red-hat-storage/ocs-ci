# -*- coding: utf8 -*-
"""
Test cases for RHSTOR-9642 StorageCluster Observability Monitoring.
"""

import logging
import re
import pytest
import math

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    blue_squad,
    polarion_id,
    metrics_for_external_mode_required,
    post_ocp_upgrade,
)
from ocs_ci.framework.testlib import tier2, skipif_managed_service
from ocs_ci.ocs import constants, monitoring, metrics
from ocs_ci.ocs.cluster import is_hci_provider_cluster
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.storage_cluster import verify_storage_cluster

logger = logging.getLogger(__name__)


def _is_ceph_resource(cr_config):
    """Check if CR is Ceph-related (vs NooBaa)."""
    return cr_config.kind.startswith("Ceph")


@post_ocp_upgrade
@polarion_id("OCS-8506")
@blue_squad
@tier2
@skipif_managed_service
@metrics_for_external_mode_required
def test_storage_cluster_observability(prometheus_session):
    """Validate StorageCluster health, CR status phase metrics, and Prometheus alert rules."""

    cluster_namespace = config.ENV_DATA.get("cluster_namespace")
    assert cluster_namespace, "cluster_namespace not configured in ENV_DATA"

    noobaa_disabled = config.COMPONENTS.get("disable_noobaa", False)
    mcg_only_deployment = config.ENV_DATA.get("mcg_only_deployment", False)
    external_mode = config.DEPLOYMENT.get("external_mode", False)

    if mcg_only_deployment or external_mode:
        cr_configs = [c for c in metrics.CR_STATUS_PHASES if not _is_ceph_resource(c)]
    else:
        cr_configs = list(metrics.CR_STATUS_PHASES)

    if noobaa_disabled:
        cr_configs = [c for c in cr_configs if c.kind != constants.NOOBAA_KIND]

    verify_storage_cluster()

    if not mcg_only_deployment and not external_mode:
        crs_to_validate = [
            (constants.CEPH_CLUSTER, "CephCluster"),
            (constants.CEPHBLOCKPOOL, "CephBlockPool"),
        ]
    else:
        crs_to_validate = []

    if not noobaa_disabled:
        crs_to_validate.append((constants.NOOBAA_KIND, "NooBaa"))

    for cr_kind, cr_name in crs_to_validate:
        items = OCP(kind=cr_kind, namespace=cluster_namespace).get().get("items", [])

        assert items, (
            "NooBaa is enabled but not found"
            if cr_name == "NooBaa"
            else f"No {cr_name} found"
        )

        for item in items:
            name = item.get("metadata", {}).get("name")
            phase = item.get("status", {}).get("phase")

            assert phase == constants.STATUS_READY, (
                f"{cr_name} {name} phase is '{phase}', "
                f"expected '{constants.STATUS_READY}'"
            )

    metrics_result = monitoring.get_cr_status_phase_metrics(
        prometheus_session,
        namespace=cluster_namespace,
    )
    assert metrics_result is not None, "get_cr_status_phase_metrics returned None"
    assert isinstance(
        metrics_result, dict
    ), f"get_cr_status_phase_metrics returned {type(metrics_result).__name__}, expected dict"

    expected_metrics = {cr_config.metric for cr_config in cr_configs}
    result_metrics = set(metrics_result.keys())
    missing = expected_metrics - result_metrics
    assert not missing, f"Missing metrics: {sorted(missing)}"

    if mcg_only_deployment or external_mode:
        mandatory_metrics = set()
    else:
        mandatory_metrics = {
            "ocs_cephblockpool_status_phase",
            "ocs_cephcluster_status_phase",
        }

    if not noobaa_disabled:
        mandatory_metrics.add("ocs_noobaa_status_phase")

    missing_mandatory = []
    for cr_config in cr_configs:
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

    rules_response = prometheus_session.get("rules")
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

    expected_alerts = {cr_config.alert for cr_config in cr_configs}
    deployed_alerts = {rule.get("name") for rule in alert_rules}
    missing_alerts = expected_alerts - deployed_alerts
    assert not missing_alerts, f"Missing alerts: {', '.join(sorted(missing_alerts))}"

    for cr_config in cr_configs:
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
        primary_expr = re.split(r"\s+unless\s+", rule_expr, maxsplit=1)[0]
        metric_pattern = (
            rf"(?<![a-zA-Z0-9_:]){re.escape(cr_config.metric)}" rf"(?![a-zA-Z0-9_:])"
        )
        assert re.search(
            metric_pattern, primary_expr
        ), f"Alert {cr_config.alert}: metric {cr_config.metric} not in expression"
        assert re.search(
            r"==\s*2(?:\s|$|[^\d.])", primary_expr
        ), f"Alert {cr_config.alert}: failure condition '== 2' not in primary expression"

        if (
            _is_ceph_resource(cr_config)
            and cr_config.alert != "OCSCephClusterPhaseFailure"
        ):
            suppression_pattern = (
                r"unless\s+on\s*\(\s*namespace\s*\)\s+"
                r"ocs_cephcluster_status_phase(?:\s*\{[^}]*\})?"
                r"\s*==\s*2(?:\s|$|[^\d.])"
            )
            assert re.search(
                suppression_pattern, rule_expr
            ), f"Alert {cr_config.alert}: suppression pattern not matched in expression"

    if is_hci_provider_cluster():
        provider_mode_alerts = {
            constants.ALERT_STORAGECLIENTHEARTBEATMISSED,
            constants.ALERT_STORAGECLIENTINCOMPATIBLEOPERATORVERSION,
        }
        missing_provider_alerts = provider_mode_alerts - deployed_alerts
        assert (
            not missing_provider_alerts
        ), f"Missing provider mode alerts: {', '.join(sorted(missing_provider_alerts))}"

    logger.info("All StorageCluster observability checks passed")
