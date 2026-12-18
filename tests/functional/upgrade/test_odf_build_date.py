"""Tests for the ODF Operator build-date check."""

import logging
import re
from datetime import datetime

import pytest
import yaml

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    deployment,
    pre_ocs_upgrade,
    purple_squad,
)
from ocs_ci.helpers.tlsprofile_helper import get_container_env_value
from ocs_ci.ocs import constants, defaults
from ocs_ci.ocs.exceptions import (
    ChannelNotFound,
    ResourceWrongStatusException,
    TimeoutExpiredError,
    UnexpectedDeploymentConfiguration,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.csv import CSV
from ocs_ci.ocs.resources.install_plan import InstallPlan, get_install_plans_for_approve
from ocs_ci.ocs.resources.packagemanifest import PackageManifest
from ocs_ci.ocs.utils import get_non_acm_cluster_indexes
from ocs_ci.utility import version
from ocs_ci.utility.utils import TimeoutSampler, get_ocs_version_from_image


logger = logging.getLogger(__name__)

ODF_INTERNAL_CONFIGMAP = "odf-operator-internal-config"
BUILD_DATE_OVERRIDE = "odf.openshift.io/skip-build-date-check"
CSV_BUILD_DATE_PATTERN = re.compile(
    r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:[.,](\d+))?(Z|[+-]\d{2}:\d{2})",
    re.ASCII,
)


def parse_csv_build_date(
    csv_name: str, value: str | datetime | None
) -> tuple[datetime, int]:
    """Return the timezone-aware second and nanoseconds of an ODF build date."""
    if isinstance(value, datetime):
        value = value.isoformat()
    match = CSV_BUILD_DATE_PATTERN.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError(f"CSV {csv_name} has invalid createdAt {value!r}")
    seconds, fraction, offset = match.groups(default="")
    try:
        second = datetime.strptime(seconds + offset, "%Y-%m-%dT%H:%M:%S%z")
    except ValueError as exc:
        raise ValueError(f"CSV {csv_name} has invalid createdAt {value!r}") from exc
    return second, int(fraction[:9].ljust(9, "0"))


def get_build_date_mismatches(csv: dict, configmap_data: dict) -> list[str]:
    """Return differences between the accepted build state and the installed CSV."""
    metadata = csv["metadata"]
    csv_name = metadata["name"]
    build_date = (metadata.get("annotations") or {}).get("createdAt")
    parse_csv_build_date(csv_name, build_date)

    expected = {
        "LAST_ACCEPTED_CSV": csv_name,
        "LAST_ACCEPTED_CSV_BUILD_DATE": build_date,
        "DEPENDENCIES_UPGRADE_BLOCKED": "false",
        "DEPENDENCIES_UPGRADE_MESSAGE": "",
    }
    mismatches = []
    for key, value in expected.items():
        actual = configmap_data.get(key)
        if actual != value:
            mismatches.append(f"{key}: expected {value!r}, got {actual!r}")
    return mismatches


def get_odf_dependency_targets(odf_csv: dict) -> list[dict]:
    """Read the dependency targets declared by the installed ODF build."""
    namespace = odf_csv["metadata"]["namespace"]
    for csv_deployment in odf_csv["spec"]["install"]["spec"]["deployments"]:
        configmap_name = get_container_env_value(
            csv_deployment["spec"]["template"], "manager", "PKGS_CONFIG_MAP_NAME"
        )
        if configmap_name:
            break
    else:
        raise ValueError(
            f"{odf_csv['metadata']['name']} does not declare PKGS_CONFIG_MAP_NAME"
        )

    configmap = OCP(kind=constants.CONFIGMAP, namespace=namespace)
    data = configmap.get(resource_name=configmap_name).get("data") or {}
    targets = []
    for value in data.values():
        record = yaml.safe_load(value)
        if not isinstance(record, dict) or not all(
            record.get(key) for key in ("pkg", "channel", "csv")
        ):
            continue
        record["namespace"] = record.get("namespace") or namespace
        targets.append(record)

    if not targets:
        raise ValueError(
            f"ConfigMap {namespace}/{configmap_name} has no dependency targets"
        )
    return targets


def get_installed_odf_csv(subscription: dict, namespace: str) -> dict:
    """Read the CSV that the ODF subscription reports as installed."""
    name = subscription.get("status", {}).get("installedCSV")
    if not name:
        raise ResourceWrongStatusException(
            f"{constants.ODF_SUBSCRIPTION} has no installedCSV"
        )
    csv = CSV(resource_name=name, namespace=namespace)
    return csv.get()


def get_requested_odf_csv(subscription: dict, source: dict) -> str:
    """Resolve the ODF target from its catalog or an approved plan for this subscription."""
    spec = subscription["spec"]
    package = PackageManifest(
        resource_name=defaults.ODF_OPERATOR_NAME,
        namespace=spec["sourceNamespace"],
        selector=f"catalog={spec['source']}",
    )
    managed_ibmcloud = (
        config.ENV_DATA.get("platform") == constants.IBMCLOUD_PLATFORM
        and config.ENV_DATA.get("deployment_type") == "managed"
    )
    if spec.get("installPlanApproval") != "Manual" and not managed_ibmcloud:
        return package.get_current_csv(
            spec["channel"], csv_pattern=defaults.ODF_OPERATOR_NAME
        )

    metadata = subscription["metadata"]
    plans = InstallPlan(namespace=metadata["namespace"])
    approved_targets = {}
    prefix = f"{defaults.ODF_OPERATOR_NAME}.v"
    plan_ref = subscription["status"].get("installPlanRef") or {}
    for plan in plans.get()["items"]:
        generation = plan["spec"].get("generation", 0)
        if not plan["spec"]["approved"] or generation < source["plan_generation"]:
            continue
        owners = plan["metadata"].get("ownerReferences") or []
        if not any(owner["uid"] == metadata["uid"] for owner in owners):
            continue
        csv_names = plan["spec"]["clusterServiceVersionNames"]
        steps = plan.get("status", {}).get("plan") or []
        names = set()
        for step in steps:
            resource = step["resource"]
            if (
                resource["kind"] == "ClusterServiceVersion"
                and resource["name"].startswith(prefix)
                and resource["name"] in csv_names
                and resource.get("sourceName") == spec["source"]
                and resource.get("sourceNamespace") == spec["sourceNamespace"]
            ):
                names.add(resource["name"])
        if plan_ref.get("uid") == plan["metadata"]["uid"]:
            current_csv = subscription["status"].get("currentCSV")
            if (
                current_csv in csv_names
                and current_csv.startswith(prefix)
                and (not steps or current_csv in names)
            ):
                names = {current_csv}
        if names:
            approved_targets.setdefault(generation, set()).update(names)

    if approved_targets:
        latest_generation = max(approved_targets)
        names = approved_targets[latest_generation]
        if len(names) != 1:
            raise UnexpectedDeploymentConfiguration(
                f"ODF InstallPlan generation {latest_generation} contains multiple targets: {sorted(names)}"
            )
        approved_csv = names.pop()
        if approved_csv != source["csv"]:
            return approved_csv

    for channel in package.get_channels():
        if channel["name"] == spec["channel"]:
            return channel["currentCSV"]
    raise ChannelNotFound(
        f"Channel {spec['channel']!r} missing from ODF catalog {spec['source']!r}"
    )


def get_odf_subscription_states(odf_csv: dict) -> dict:
    """Read expected and installed subscription state by (namespace, package)."""
    states = {}
    for target in get_odf_dependency_targets(odf_csv):
        package = target["pkg"]
        if (
            package == "cnsa-dependencies"
            and odf_csv["spec"]["provider"]["name"] == "Red Hat"
        ):
            continue
        key = (target["namespace"], package)
        if key in states:
            raise ValueError(f"Duplicate ODF package target {key}")
        states[key] = {"target_channel": target["channel"], "target_csv": target["csv"]}

    for namespace in sorted({ns for ns, _ in states}):
        subscriptions = OCP(kind=constants.SUBSCRIPTION_COREOS, namespace=namespace)
        for sub in subscriptions.get()["items"]:
            key = (namespace, sub["spec"]["name"])
            if key not in states:
                continue
            state = states[key]
            if "uid" in state:
                raise ValueError(f"Multiple subscriptions for ODF package {key}")
            state.update(
                name=sub["metadata"]["name"],
                uid=sub["metadata"]["uid"],
                channel=sub["spec"].get("channel"),
                installed_csv=sub.get("status", {}).get("installedCSV"),
            )
    return states


def get_dependency_upgrade_mismatches(
    source: dict, target: dict, upgrade_case: str, storage_namespace: str
) -> list[str]:
    """Compare installed subscriptions with the package targets of the upgraded ODF build."""
    tracked = {key for key in target if "uid" in source.get(key, {})}
    changed_channels = {
        key
        for key in tracked
        if source[key]["channel"] != target[key]["target_channel"]
    }
    if upgrade_case == "minor" and tracked:
        if not changed_channels:
            pytest.skip(
                "This minor upgrade offers no dependency channel change for case 03"
            )
        tracked = changed_channels
    if upgrade_case == "patch" and changed_channels:
        pytest.skip(
            "The target bundle changes a dependency channel; case 04 requires a same-channel patch"
        )

    errors = []
    if not any(target[key].get("uid") == source[key]["uid"] for key in tracked):
        errors.append(
            "No qualifying source subscription kept its UID through the upgrade"
        )
    for (namespace, package), state in target.items():
        if "uid" not in state:
            if package == defaults.ODF_DEPENDENCIES or "uid" in source.get(
                (namespace, package), {}
            ):
                errors.append(f"Missing target subscription for {namespace}/{package}")
            continue
        for field, expected in (
            ("channel", "target_channel"),
            ("installed_csv", "target_csv"),
        ):
            if state[field] != state[expected]:
                errors.append(
                    f"{namespace}/{package} {field}: expected {state[expected]!r}, got {state[field]!r}"
                )
        if (
            namespace != storage_namespace
            and state["installed_csv"] == state["target_csv"]
        ):
            csv = CSV(namespace=namespace)
            items = csv.get(field_selector=f"metadata.name={state['target_csv']}")[
                "items"
            ]
            phase = items[0].get("status", {}).get("phase") if items else None
            if phase != constants.STATUS_SUCCEED:
                errors.append(
                    f"{namespace}/{state['target_csv']}: expected Succeeded, got {phase!r}"
                )
    return errors


def pytest_generate_tests(metafunc):
    """Select ODF clusters for the requested deployment or upgrade phase."""
    if "odf_cluster_index" not in metafunc.fixturenames:
        return

    cluster_indexes = []
    if metafunc.config.getoption("--deploy", default=False) or any(
        metafunc.definition.get_closest_marker(phase)
        for phase in ("pre_ocs_upgrade", "post_ocs_upgrade")
    ):
        consumers = set(config.get_consumer_indexes_list(raise_exception=False))
        cluster_indexes = [
            index
            for index in get_non_acm_cluster_indexes()
            if index not in consumers
            and config.clusters[index].ENV_DATA["cluster_type"].lower()
            != constants.EXT_CLIENT
        ]
    metafunc.parametrize("odf_cluster_index", cluster_indexes)


@purple_squad
@deployment
@pytest.mark.polarion_id("OCS-XXXXX")
def test_fresh_install_build_date(odf_cluster_index):
    """Verify the ODF Operator records its first accepted CSV on a fresh install."""
    with config.RunWithConfigContext(odf_cluster_index):
        if (
            config.ENV_DATA["skip_ocs_deployment"]
            or config.DEPLOYMENT.get("fdf_standalone_deployment")
            or version.get_semantic_ocs_version_from_config() < version.VERSION_5_1
        ):
            pytest.skip("Requires an ODF 5.1 or later deployment")

        namespace = config.ENV_DATA["cluster_namespace"]
        subscription = OCP(kind=constants.SUBSCRIPTION_COREOS, namespace=namespace)
        configmap = OCP(kind=constants.CONFIGMAP, namespace=namespace)
        run_start = config.RUN["run_id"] // 1000

        def read_new_resource(resource: OCP, name: str) -> dict:
            data = resource.get(resource_name=name, retry=6, wait=5)
            created = datetime.fromisoformat(str(data["metadata"]["creationTimestamp"]))
            if created.timestamp() < run_start:
                pytest.skip(f"{name} predates this deployment")
            return data

        def read_succeeded_odf_csv():
            sub_data = read_new_resource(subscription, constants.ODF_SUBSCRIPTION)
            csv = get_installed_odf_csv(sub_data, namespace)
            phase = csv.get("status", {}).get("phase")
            if phase != constants.STATUS_SUCCEED:
                raise ResourceWrongStatusException(
                    f"{namespace}/{csv['metadata']['name']}: expected Succeeded, got {phase!r}"
                )
            return csv

        sampler = TimeoutSampler(720, 10, read_succeeded_odf_csv)
        odf_csv = next(iter(sampler))
        internal_config = read_new_resource(configmap, ODF_INTERNAL_CONFIGMAP)
        errors = get_build_date_mismatches(odf_csv, internal_config.get("data", {}))
        annotations = internal_config["metadata"].get("annotations") or {}
        if BUILD_DATE_OVERRIDE in annotations:
            errors.append(
                "The build-date override annotation is present on a fresh install"
            )
        assert not errors, "\n".join(errors)


@purple_squad
@pre_ocs_upgrade
@pytest.mark.polarion_id("OCS-XXXXX")
def test_build_date_before_ocs_upgrade(odf_cluster_index, upgrade_stats):
    """Capture the accepted ODF build and managed subscriptions before the suite upgrades ODF."""
    with config.RunWithConfigContext(odf_cluster_index):
        image = config.UPGRADE.get("upgrade_ocs_registry_image")
        target_version = (
            get_ocs_version_from_image(image)
            if image
            else config.UPGRADE.get(
                "upgrade_ocs_version", config.ENV_DATA["ocs_version"]
            )
        )
        if (
            config.DEPLOYMENT.get("fdf_standalone_deployment")
            or version.get_semantic_version(target_version, True) < version.VERSION_5_1
        ):
            pytest.skip("Requires an ODF upgrade to 5.1 or later")

        namespace = config.ENV_DATA["cluster_namespace"]
        sources = upgrade_stats["odf_upgrade"].setdefault("build_date_sources", {})
        sources.pop(odf_cluster_index, None)
        logger.test_step("Read the installed ODF build and its accepted baseline")
        subscription = OCP(kind=constants.SUBSCRIPTION_COREOS, namespace=namespace)
        sub = subscription.get(resource_name=constants.ODF_SUBSCRIPTION)
        odf_csv = get_installed_odf_csv(sub, namespace)
        configmaps = OCP(kind=constants.CONFIGMAP, namespace=namespace)
        matches = configmaps.get(
            field_selector=f"metadata.name={ODF_INTERNAL_CONFIGMAP}"
        )["items"]
        internal_config = matches[0] if matches else {}
        annotations = internal_config.get("metadata", {}).get("annotations") or {}
        if BUILD_DATE_OVERRIDE in annotations:
            raise UnexpectedDeploymentConfiguration(
                f"{BUILD_DATE_OVERRIDE} is set on {ODF_INTERNAL_CONFIGMAP}"
            )

        baseline = internal_config.get("data") or {}
        source_version = odf_csv["spec"]["version"]
        errors = []
        if (
            baseline.get("LAST_ACCEPTED_CSV")
            or version.get_semantic_version(source_version, True) >= version.VERSION_5_1
        ):
            errors.extend(get_build_date_mismatches(odf_csv, baseline))

        logger.test_step("Record managed subscriptions and pending InstallPlans")
        dependencies = get_odf_subscription_states(odf_csv)
        active_namespaces = set()
        for (sub_namespace, package), state in dependencies.items():
            if "uid" not in state:
                continue
            active_namespaces.add(sub_namespace)
            if (
                state["channel"] != state["target_channel"]
                or not state["installed_csv"]
            ):
                errors.append(
                    f"{sub_namespace}/{package}: expected channel {state['target_channel']!r}, "
                    f"got {state['channel']!r}, installedCSV={state['installed_csv']!r}"
                )
        if not active_namespaces:
            raise ResourceWrongStatusException(
                "No installed ODF dependency subscriptions found"
            )
        assert not errors, "\n".join(errors)

        source = {
            "csv": odf_csv["metadata"]["name"],
            "version": source_version,
            "target_version": target_version,
            "plan_generation": sub["status"].get("installPlanGeneration", 0),
            "created_at": (odf_csv["metadata"].get("annotations") or {}).get(
                "createdAt"
            ),
            "channel": sub["spec"]["channel"],
            "catalog": (sub["spec"]["sourceNamespace"], sub["spec"]["source"]),
            "baseline": baseline,
            "dependencies": dependencies,
            "pending_install_plans": {
                ns: [plan.resource_name for plan in get_install_plans_for_approve(ns)]
                for ns in sorted(active_namespaces)
            },
        }
        sources[odf_cluster_index] = source
        logger.info(
            "ODF source on cluster %s before upgrade to %s: %s",
            odf_cluster_index,
            target_version,
            source,
        )


# Regional DR assigns a separate upgrade order to each storage cluster.
@purple_squad
@pytest.mark.post_ocs_upgrade
@pytest.mark.order(
    constants.ORDER_AFTER_OCS_UPGRADE, after="test_upgrade.py::test_upgrade"
)
@pytest.mark.polarion_id("OCS-XXXXX")
def test_build_date_after_ocs_upgrade(odf_cluster_index, upgrade_stats):
    """Verify the accepted ODF build and dependency subscriptions after the existing upgrade."""
    source = (
        upgrade_stats["odf_upgrade"]
        .get("build_date_sources", {})
        .get(odf_cluster_index)
    )
    if source is None:
        pytest.skip(
            f"No successful pre_ocs_upgrade snapshot for cluster {odf_cluster_index} in this run"
        )

    with config.RunWithConfigContext(odf_cluster_index):
        namespace = config.ENV_DATA["cluster_namespace"]
        subscription = OCP(kind=constants.SUBSCRIPTION_COREOS, namespace=namespace)
        sub = subscription.get(resource_name=constants.ODF_SUBSCRIPTION)
        odf_csv = get_installed_odf_csv(sub, namespace)
        csv_name = odf_csv["metadata"]["name"]
        sub_spec = sub["spec"]
        requested_csv = get_requested_odf_csv(sub, source)
        target_stream = version.get_semantic_version(odf_csv["spec"]["version"], True)
        expected_stream = version.get_semantic_version(source["target_version"], True)
        if (
            csv_name == source["csv"]
            or csv_name != requested_csv
            or target_stream != expected_stream
        ):
            raise ResourceWrongStatusException(
                f"Expected a new ODF CSV in {expected_stream}: source={source['csv']}, "
                f"expected CSV={requested_csv}, installedCSV={csv_name}, installed stream={target_stream}"
            )

        target_date = (odf_csv["metadata"].get("annotations") or {}).get("createdAt")
        target_time = parse_csv_build_date(csv_name, target_date)
        has_baseline = bool(source["baseline"].get("LAST_ACCEPTED_CSV"))
        source_stream = version.get_semantic_version(source["version"], True)
        same_stream = target_stream == source_stream
        case = "first accepted baseline"
        if has_baseline:
            if (
                source_stream.major != target_stream.major
                or target_stream < source_stream
            ):
                pytest.skip(
                    f"Cases 03 and 04 cover minor and patch upgrades: {source_stream} -> {target_stream}"
                )
            previous_date = source["baseline"]["LAST_ACCEPTED_CSV_BUILD_DATE"]
            if target_time <= parse_csv_build_date(source["csv"], previous_date):
                pytest.skip(
                    f"Cases 03 and 04 require a newer build: source={previous_date}, target={target_date}"
                )
            case = "patch" if same_stream else "minor"

        logger.test_step(
            "Verify %s: %s -> %s (%s)", case, source["csv"], csv_name, target_date
        )
        configmap = OCP(
            kind=constants.CONFIGMAP,
            resource_name=ODF_INTERNAL_CONFIGMAP,
            namespace=namespace,
        )

        def check_target():
            internal_config = configmap.get()
            mismatches = get_build_date_mismatches(
                odf_csv, internal_config.get("data") or {}
            )
            if BUILD_DATE_OVERRIDE in (
                internal_config["metadata"].get("annotations") or {}
            ):
                mismatches.append(
                    f"{BUILD_DATE_OVERRIDE} is set on {ODF_INTERNAL_CONFIGMAP}"
                )
            targets = get_odf_subscription_states(odf_csv)
            mismatches.extend(
                get_dependency_upgrade_mismatches(
                    source["dependencies"],
                    targets,
                    upgrade_case=case,
                    storage_namespace=namespace,
                )
            )
            return mismatches

        sampler = TimeoutSampler(120, 10, check_target)
        errors = []
        if case == "patch" and sub_spec["channel"] != source["channel"]:
            errors.append(
                f"ODF patch channel changed from {source['channel']!r} to {sub['spec']['channel']!r}"
            )
        try:
            sampler.wait_for_func_value([])
        except TimeoutExpiredError:
            if sampler.last_exception is not None or sampler.last_result is None:
                raise
            errors.extend(sampler.last_result)
        assert not errors, "\n".join(errors)
