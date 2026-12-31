import ast
import base64
import copy
import logging
import os
import pandas as pd
import random
import secrets
import string
import subprocess
import time
import tempfile
import threading
import json
import concurrent.futures
from concurrent.futures.thread import ThreadPoolExecutor
from datetime import datetime
from inspect import getsourcefile, unwrap
from math import floor
from shutil import copyfile, rmtree
from copy import deepcopy
from subprocess import CalledProcessError
from abc import ABC, abstractmethod

import boto3
from botocore.exceptions import ClientError
import pytest
from collections import namedtuple

from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.deployment import factory as dep_factory
from ocs_ci.deployment.helpers.external_cluster_helpers import (
    try_embed_rgw_ca_pem_in_mcg_cli_resources,
)
from ocs_ci.deployment.helpers.hypershift_base import HyperShiftBase
from ocs_ci.deployment.hub_spoke import (
    destroy_aws_hcp_clusters,
    hypershift_cluster_factory,
    get_autodistributed_storage_classes,
    skip_if_not_hcp_provider,
)
from ocs_ci.framework import config as ocsci_config, config
import ocs_ci.framework.pytest_customization.marks
from ocs_ci.framework.pytest_customization.marks import (
    deployment,
    ignore_leftovers,
    tier_marks,
    ignore_leftover_label,
    upgrade_marks,
    ignore_resource_not_found_error_label,
    config_index,
)
from ocs_ci.helpers.odf_cli import ODFCliRunner

from ocs_ci.helpers.proxy import update_container_with_proxy_env
from ocs_ci.helpers.virtctl import get_virtctl_tool
from ocs_ci.ocs import constants, defaults, fio_artefacts, node, ocp, platform_nodes
from ocs_ci.ocs.constants import (
    RECLAIMSPACE_SCHEDULE_ANNOTATION,
    KEYROTATION_SCHEDULE_ANNOTATION,
)
from ocs_ci.ocs.acm.acm import login_to_acm
from ocs_ci.ocs.awscli_pod import create_awscli_pod, awscli_pod_cleanup
from ocs_ci.ocs.benchmark_operator_fio import get_file_size, BenchmarkOperatorFIO
from ocs_ci.ocs.bucket_utils import (
    craft_s3_command,
    put_bucket_policy,
    update_replication_policy,
    put_bucket_versioning_via_awscli,
)
from ocs_ci.ocs.vector_utils import (
    list_indexes,
    delete_index,
    create_s3vectors_client,
)
from ocs_ci.ocs.cnv.virtual_machine import VirtualMachine, VMCloner
from ocs_ci.ocs.dr.dr_workload import (
    BusyBox,
    BusyBox_AppSet,
    CnvWorkload,
    BusyboxDiscoveredApps,
    CnvWorkloadDiscoveredApps,
)
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    CephHealthException,
    CephHealthNotRecoveredException,
    CephHealthRecoveredException,
    ResourceWrongStatusException,
    UnexpectedBehaviour,
    UnsupportedPlatformError,
    PoolDidNotReachReadyState,
    StorageclassNotCreated,
    PoolNotDeletedFromUI,
    StorageClassNotDeletedFromUI,
    ResourceNotDeleted,
    MissingDecoratorError,
    UnsupportedWorkloadError,
)
from ocs_ci.ocs.fill_pool_job import FillPoolJob
from ocs_ci.ocs.mcg_workload import mcg_job_factory as mcg_job_factory_implementation
from ocs_ci.ocs.node import get_node_objs, schedule_nodes
from ocs_ci.ocs.ocp import OCP, get_all_resource_of_kind_containing_string
from ocs_ci.ocs.resources import pvc
from ocs_ci.ocs.resources.bucket_logging_manager import BucketLoggingManager
from ocs_ci.ocs.resources.bucket_policy import gen_bucket_policy
from ocs_ci.ocs.resources.keda import KEDA
from ocs_ci.ocs.resources.mcg_replication_policy import (
    AwsLogBasedReplicationPolicy,
    NoobaaLogBasedReplicationPolicy,
)
from ocs_ci.ocs.resources.mockup_bucket_logger import MockupBucketLogger
from ocs_ci.ocs.scale_lib import FioPodScale
from ocs_ci.ocs import utils
from ocs_ci.ocs.resources.deployment import Deployment
from ocs_ci.ocs.resources.job import get_job_obj
from ocs_ci.ocs.resources.backingstore import (
    BackingStore,
    backingstore_factory as backingstore_factory_implementation,
    clone_bs_dict_from_backingstore,
)
from ocs_ci.ocs.cluster import (
    check_clusters,
    change_ceph_full_ratio,
)
from ocs_ci.ocs.resources.namespacestore import (
    namespace_store_factory as namespacestore_factory_implementation,
)
from ocs_ci.ocs.resources.bucketclass import (
    bucket_class_factory as bucketclass_factory_implementation,
    BucketClass,
)
from ocs_ci.ocs.resources.cloud_manager import CloudManager
from ocs_ci.ocs.resources.cloud_uls import (
    cloud_uls_factory as cloud_uls_factory_implementation,
)
from ocs_ci.ocs.node import check_nodes_specs
from ocs_ci.ocs.resources.mcg import MCG
from ocs_ci.ocs.resources.mcg_params import NbToNbLogReplicationSetup
from ocs_ci.ocs.resources.objectbucket import BUCKET_MAP, OBC
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.resources.pod import (
    get_rgw_pods,
    get_pods_having_label,
    get_deployments_having_label,
    Pod,
    wait_for_pods_to_be_running,
    get_ceph_tools_pod,
    get_all_pods,
    verify_data_integrity_for_multi_pvc_objs,
    get_noobaa_pods,
    get_pod_count,
    wait_for_pods_by_label_count,
    delete_deployment_pods,
    cal_md5sum,
    wait_for_pods_to_be_in_statuses,
    wait_for_noobaa_db_ready,
)
from ocs_ci.ocs.resources.pvc import (
    PVC,
    create_restore_pvc,
    get_all_pvc_objs,
    get_pvc_objs,
)
from ocs_ci.ocs.version import (
    get_ocs_version,
    get_ocp_version_dict,
    report_ocs_version,
    if_version,
)
from ocs_ci.ocs.cluster_load import ClusterLoad, wrap_msg
from ocs_ci.utility import (
    aws,
    deployment_openshift_logging,
    ibmcloud,
    kms as KMS,
    pagerduty,
    reporting,
    templating,
    users,
    version,
)
from ocs_ci.utility.environment_check import (
    get_status_before_execution,
    get_status_after_execution,
)
from ocs_ci.utility.resource_check import (
    create_resource_dct,
    get_environment_status_after_execution,
)
from ocs_ci.utility.flexy import load_cluster_info
from ocs_ci.utility.kms import is_kms_enabled, get_ksctl_cli
from ocs_ci.utility.prometheus import PrometheusAPI
from ocs_ci.utility.aws import AWS
from ocs_ci.utility.reporting import update_live_must_gather_image
from ocs_ci.utility.retry import retry
from ocs_ci.utility.multicluster import (
    get_multicluster_upgrade_parametrizer,
    MultiClusterUpgradeParametrize,
)
from ocs_ci.utility.uninstall_openshift_logging import uninstall_cluster_logging
from ocs_ci.utility.utils import (
    ceph_health_check,
    get_default_if_keyval_empty,
    get_ocs_build_number,
    get_ocs_version_from_image,
    get_openshift_client,
    get_random_str,
    get_testrun_name,
    load_auth_config,
    ocsci_log_path,
    skipif_ocp_version,
    skipif_ocs_version,
    TimeoutSampler,
    skipif_upgraded_from,
    update_container_with_mirrored_image,
    skipif_ui_not_support,
    run_cmd,
    ceph_health_check_multi_storagecluster_external,
    clone_repo,
    get_latest_ocp_multi_image,
)

from ocs_ci.helpers import dr_helpers, helpers
from ocs_ci.helpers import fusionaccess_dr_helpers as fa_dr_helpers
from ocs_ci.helpers.helpers import (
    add_scc_policy,
    ceph_health_check_with_toolbox_recovery,
    create_unique_resource_name,
    create_ocs_object_from_kind_and_name,
    setup_pod_directories,
    get_current_test_name,
    modify_deployment_replica_count,
    create_resource,
    create_network_fence_class,
    wait_for_resource_state,
    storagecluster_independent_check,
    get_schedule_precedance_value_from_csi_addons_configmap,
    set_schedule_precedence,
    get_cephfs_name,
)
from ocs_ci.ocs.ceph_debug import CephObjectStoreTool, MonStoreTool, RookCephPlugin
from ocs_ci.ocs.bucket_utils import get_rgw_restart_counts
from ocs_ci.ocs.pgsql import Postgresql
from ocs_ci.ocs.resources.rgw import RGW
from ocs_ci.ocs.jenkins import Jenkins
from ocs_ci.ocs.amq import AMQ
from ocs_ci.ocs.elasticsearch import ElasticSearch
from ocs_ci.ocs.ui.base_ui import login_ui, close_browser
from ocs_ci.ocs.ui.block_pool import BlockPoolUI
from ocs_ci.ocs.ui.storageclass import StorageClassUI
from ocs_ci.ocs.couchbase import CouchBase
from ocs_ci.helpers.longevity_helpers import (
    _multi_pvc_pod_lifecycle_factory,
    _multi_obc_lifecycle_factory,
)
from ocs_ci.ocs.longevity import start_app_workload
from ocs_ci.utility.decorators import switch_to_default_cluster_index_at_last
from ocs_ci.helpers.keyrotation_helper import PVKeyrotation
from ocs_ci.ocs.resources.storage_cluster import set_in_transit_encryption
from ocs_ci.helpers.e2e_helpers import verify_osd_used_capacity_greater_than_expected
from ocs_ci.helpers.cnv_helpers import (
    run_fio,
    compute_vm_count_from_storage_capacity,
    calculate_vm_cnt_cpu_ram,
)
from ocs_ci.helpers.performance_lib import run_oc_command
from ocs_ci.utility.utils import exec_cmd
from ocs_ci.utility.iscsi_config import iscsi_teardown
from ocs_ci.utility.iam_utils import (
    generate_random_iam_path,
    run_iam_command,
    get_user_access_keys,
)

DEPLOYERS = {}

log = logging.getLogger(__name__)

odf_cli_runner = ODFCliRunner()


class OCSLogFormatter(logging.Formatter):
    def __init__(self):
        fmt = (
            "%(asctime)s - %(threadName)s - %(levelname)s -"
            " %(name)s.%(funcName)s.%(lineno)d - %(message)s"
        )
        super(OCSLogFormatter, self).__init__(fmt)


def pytest_assertrepr_compare(config, op, left, right):
    """
    Log error message for a failed assert, so that it's possible to locate a
    moment of the failure in test logs. Returns None so that it won't actually
    change assert explanation.
    """
    log.error("'assert %s %s %s' failed", left, op, right)


def pytest_logger_config(logger_config):
    logger_config.add_loggers([""], stdout_level="info")
    logger_config.set_log_option_default("")
    logger_config.split_by_outcome()
    logger_config.set_formatter_class(OCSLogFormatter)


def get_test_signatures(source: str | bytes) -> dict[str, tuple[str, ...]]:
    """Compare direct test syntax and module/class markers, ignoring formatting.

    Shared fixtures, helpers, and parameter data are not followed. Changes to
    those declarations require review when the test definition stays unchanged.
    """

    def collect_tests(definitions, prefix, context):
        context += tuple(
            ast.dump(definition)
            for definition in definitions
            if isinstance(definition, (ast.Assign, ast.AnnAssign, ast.AugAssign))
            and any(
                isinstance(part, ast.Name)
                and part.id == "pytestmark"
                and isinstance(part.ctx, ast.Store)
                for part in ast.walk(definition)
            )
        )
        signatures = {prefix.removesuffix("::"): context}
        for definition in definitions:
            name = f"{prefix}{getattr(definition, 'name', '')}"
            if isinstance(definition, ast.ClassDef):
                header = copy.copy(definition)
                header.body = []
                signatures.update(
                    collect_tests(
                        definition.body, f"{name}::", context + (ast.dump(header),)
                    )
                )
            elif isinstance(
                definition, (ast.FunctionDef, ast.AsyncFunctionDef)
            ) and definition.name.startswith("test"):
                signatures[name] = context + (ast.dump(definition),)
        return signatures

    return collect_tests(ast.parse(source).body, "", ())


def get_changed_test_nodeids(items: list[pytest.Item], base_branch: str) -> set[str]:
    """Select collected tests with direct definition or marker changes.

    Compare changed files with the target branch's merge base. Pytest provides
    the original functions and classes, including wrapped and inherited tests.
    Each selected node ID covers all parameter variants of that definition.
    """
    if not base_branch:
        raise ValueError("A target branch is required for Polarion validation")
    if not items:
        return set()
    collected_tests = {}
    for item in items:
        filename, _, name = item.nodeid.partition("::")
        name = name.split("[", 1)[0]
        nodeid = f"{filename}::{name}"
        locations = [(filename, ""), (filename, name)]
        if isinstance(item, pytest.Function):
            definitions = [unwrap(item.function)]
            if item.cls:
                definitions.extend(
                    cls for cls in item.cls.__mro__ if cls.__module__ != "builtins"
                )
            for definition in definitions:
                source_file = getsourcefile(definition)
                if source_file is None:
                    continue
                source_file = os.path.relpath(source_file, constants.TOP_DIR)
                if source_file.startswith(".." + os.sep):
                    continue
                locations.append(
                    (source_file, definition.__qualname__.replace(".", "::"))
                )
        for filename, name in locations:
            collected_tests.setdefault(filename, {}).setdefault(name, set()).add(nodeid)
    merge_base = subprocess.check_output(
        ["git", "merge-base", f"refs/remotes/origin/{base_branch}", "HEAD"],
        cwd=constants.TOP_DIR,
        text=True,
    ).strip()
    changes = subprocess.check_output(
        [
            "git",
            "diff",
            "--name-status",
            "--no-renames",
            "--diff-filter=AM",
            "-z",
            merge_base,
            "--",
            "*.py",
        ],
        cwd=constants.TOP_DIR,
        text=True,
    ).split("\0")
    changed_tests = set()
    for status, filename in zip(changes[::2], changes[1::2]):
        if filename not in collected_tests:
            continue
        if status == "A":
            for nodeids in collected_tests[filename].values():
                changed_tests.update(nodeids)
            continue
        with open(os.path.join(constants.TOP_DIR, filename), "rb") as source_file:
            current = get_test_signatures(source_file.read())
        previous = get_test_signatures(
            subprocess.check_output(
                ["git", "show", f"{merge_base}:{filename}"], cwd=constants.TOP_DIR
            )
        )
        for name, nodeids in collected_tests[filename].items():
            if name in current and previous.get(name) != current[name]:
                changed_tests.update(nodeids)
    return changed_tests


def verify_test_decorators_requirements(items):
    """
    Validate squad markers and require Polarion markers on changed tests.

    Args:
        items: list of collected tests

    """
    changed_tests = get_changed_test_nodeids(
        items, os.environ.get("GITHUB_BASE_REF") or "master"
    )
    items_without_squad_marker = {}
    items_without_polarion_marker = []
    red_no_mcg_or_rgw_items = {}
    for item in items:
        base_dir = os.path.join(constants.TOP_DIR, "tests")
        ignored_markers = constants.SQUAD_CHECK_IGNORED_MARKERS
        if item.fspath.strpath.startswith(base_dir):
            item_markers = [marker.name for marker in item.iter_markers()]
            if any(marker in item_markers for marker in ignored_markers):
                log.debug(
                    "Ignoring test case %s as it has a marker in the ignore list",
                    item.name,
                )
                continue

            # Verify tests are decorated with the correct squad owner
            if not any(["_squad" in marker for marker in item_markers]):
                log.debug("%s is missing a squad owner marker", item.name)
                items_without_squad_marker.update({item.name: item.fspath.strpath})

            # Verify red squad tests are decorated with either @mcg or @rgw
            elif (
                "red_squad" in item_markers
                and "mcg" not in item_markers
                and "rgw" not in item_markers
            ):
                log.debug("%s is a red_squad test without @mcg or @rgw", item.name)
                red_no_mcg_or_rgw_items.update({item.name: item.fspath.strpath})

            filename, _, name = item.nodeid.partition("::")
            if (
                f"{filename}::{name.split('[', 1)[0]}" in changed_tests
                and "polarion_id" not in item_markers
                and "skip_polarion_id_check" not in item_markers
            ):
                items_without_polarion_marker.append(item.nodeid)

    err_msg = ""
    if items_without_squad_marker:
        err_msg += f"""
Missing squad decorator for the following test items: {json.dumps(items_without_squad_marker, indent=4)}

Tests are required to be decorated with their squad owner. Please add the tests respective owner.

For example:

    @magenta_squad
    def test_name():

Test owner marks can be imported from `ocs_ci.framework.pytest_customization.marks`

            """
    if red_no_mcg_or_rgw_items:
        err_msg += f"""
The following tests are missing either the @mcg or @rgw decorators: {json.dumps(red_no_mcg_or_rgw_items, indent=4)}

Red squad tests are required to be decorated with either @mcg or @rgw. Please add either depending on the tests's focus.

                """
    if items_without_polarion_marker:
        err_msg += f"""
Missing polarion_id decorator for the following test items: {json.dumps(items_without_polarion_marker, indent=4)}

Every collected case of a new or modified test must have a polarion_id marker.
For example: @polarion_id("OCS-4483").
The marker can be imported from `ocs_ci.framework.pytest_customization.marks`.

            """
    if err_msg:
        raise MissingDecoratorError(err_msg)


def export_squad_marker_to_csv(items, filename=None):
    """
    Export data regarding tests that are missing squad markers to a CSV

    Args:
        items: list of collected tests
        filename: name of the file to export the data to

    """
    _filename = filename or "squad_decorator_data.csv"
    test_data = {"File": [], "Name": [], "Suggestions": []}
    ignored_markers = constants.SQUAD_CHECK_IGNORED_MARKERS
    for item in items:
        item_markers = [marker.name for marker in item.iter_markers()]
        if any(marker in item_markers for marker in ignored_markers):
            log.debug(
                "Ignoring test case %s as it has a marker in the ignore list", item.name
            )
        else:
            item_squad = None
            for marker in item_markers:
                if "_squad" in marker:
                    item_squad = marker.split("_")[0]
                    item_squad = item_squad.capitalize()
                    log.info("Test item %s has squad marker: %s", item.name, marker)
            if not item_squad:
                suggested_squads = []
                for squad, paths in constants.SQUADS.items():
                    for _path in paths:
                        test_path = os.path.relpath(
                            item.fspath.strpath, constants.TOP_DIR
                        )
                        if _path in test_path:
                            suggested_squads.append(squad)
                test_data["File"].append(item.fspath.strpath)
                test_data["Name"].append(item.name)
                test_data["Suggestions"].append(",".join(suggested_squads))

    df = pd.DataFrame(data=test_data)
    df.to_csv(
        _filename,
        header=["File ", "Test Name", "Squad Suggestions"],
        index=False,
        sep=",",
        mode="a",
    )
    num_tests = len(test_data["Name"])
    num_files = len(set(test_data["File"]))
    log.info("Exported squad marker info to %s", _filename)
    log.info("%s tests require action across %s files", num_tests, num_files)


def pytest_generate_tests(metafunc):
    """
    This hook handles pytest dynamic pytest parametrization of tests related to
    Multicluster scenarios

    Args:
        metafunc (pytest fixture): metafunc pytest object to access info about
            test function and its parameters

    """
    # For now we are only dealing with multicluster scenarios in this hook
    if ocsci_config.multicluster and ocsci_config.UPGRADE.get("upgrade", False):
        if (
            ocsci_config.ENV_DATA.get("platform", "").lower()
            in constants.HCI_PROVIDER_CLIENT_PLATFORMS
        ):
            # Skipping multicluster upgrade parametrization for Hosted Control Plane platforms
            # Sequence and handling of OCP and ODF upgrades are different for Hosted Control Plane multicluster upgrade
            return
        upgrade_parametrizer = get_multicluster_upgrade_parametrizer()
        # for various roles which are applicable to current test wrt multicluster, for ex: ACM, primary, secondary etc
        roles = None
        roles = upgrade_parametrizer.get_roles(metafunc)
        if roles:
            upgrade_parametrizer.config_init()
            params = upgrade_parametrizer.generate_pytest_parameters(metafunc, roles)
            log.debug(f"upgrade params = {params}")
            for marker in metafunc.definition.iter_markers():
                if marker.name in upgrade_parametrizer.MULTICLUSTER_UPGRADE_MARKERS:
                    log.debug(f"Parametrizing the test: {metafunc.function.__name__}")
                    metafunc.parametrize("zone_rank, role_rank, config_index", params)


def pytest_collection_modifyitems(session, config, items):
    """
    A pytest hook to filter out skipped tests satisfying
    skipif_ocs_version, skipif_upgraded_from or skipif_no_kms

    Args:
        session: pytest session
        config: pytest config object
        items: list of collected tests

    """
    teardown = ocsci_config.RUN["cli_params"].get("teardown")
    deploy = ocsci_config.RUN["cli_params"].get("deploy")
    skip_ocs_deployment = ocsci_config.ENV_DATA["skip_ocs_deployment"]

    if config.option.collectonly:
        verify_test_decorators_requirements(items)

    # Add squad markers to each test item based on filepath
    for item in items:
        # check, if test already have squad marker manually assigned
        for marker in item.iter_markers():
            if "_squad" in marker.name:
                squad = marker.name.split("_")[0]
                item.user_properties.append(("squad", squad.capitalize()))

    # Skip version checks during collect-only to avoid cluster connections
    if not (
        teardown
        or deploy
        or (deploy and skip_ocs_deployment)
        or config.option.collectonly
    ):
        for item in items[:]:
            skipif_ocp_version_marker = item.get_closest_marker("skipif_ocp_version")
            skipif_ocs_version_marker = item.get_closest_marker("skipif_ocs_version")
            skipif_upgraded_from_marker = item.get_closest_marker(
                "skipif_upgraded_from"
            )
            skipif_no_kms_marker = item.get_closest_marker("skipif_no_kms")
            skipif_no_nvmeof_marker = item.get_closest_marker("skipif_no_nvmeof")
            skipif_ui_not_support_marker = item.get_closest_marker(
                "skipif_ui_not_support"
            )
            skipif_lvm_not_installed_marker = item.get_closest_marker(
                "skipif_lvm_not_installed"
            )
            if skipif_lvm_not_installed_marker:
                if not ocsci_config.RUN.get("lvm", False):
                    log.info(f"Test {item} will be removed due to lvm not installed")
                    items.remove(item)
                    continue
            if skipif_ocp_version_marker:
                skip_condition = skipif_ocp_version_marker.args
                # skip_condition will be a tuple
                # and condition will be first element in the tuple
                if skipif_ocp_version(skip_condition[0]):
                    log.debug(
                        f"Test: {item} will be skipped due to OCP {skip_condition}"
                    )
                    items.remove(item)
                    continue
            if skipif_ocs_version_marker:
                skip_condition = skipif_ocs_version_marker.args
                # skip_condition will be a tuple
                # and condition will be first element in the tuple
                if skipif_ocs_version(skip_condition[0]):
                    log.debug(f"Test: {item} will be skipped due to {skip_condition}")
                    items.remove(item)
                    continue
            if (
                skipif_upgraded_from_marker
                and ocsci_config.ENV_DATA.get("platform", "").lower()
                not in constants.HCI_PROVIDER_CLIENT_PLATFORMS
            ):
                skip_args = skipif_upgraded_from_marker.args
                if skipif_upgraded_from(skip_args[0]):
                    log.debug(
                        f"Test: {item} will be skipped because the OCS cluster is"
                        f" upgraded from one of these versions: {skip_args[0]}"
                    )
                    items.remove(item)
            if skipif_no_kms_marker:
                try:
                    if not is_kms_enabled(dont_raise=True):
                        log.debug(
                            f"Test: {item} it will be skipped because the OCS cluster"
                            " has not configured cluster-wide encryption with KMS"
                        )
                        items.remove(item)
                except KeyError:
                    log.warning(
                        "Cluster is not yet installed. Skipping skipif_no_kms check."
                    )
            if skipif_no_nvmeof_marker:
                if not ocsci_config.DEPLOYMENT.get("nvmeof_enable"):
                    log.debug(
                        f"Test: {item} will be skipped because NVMe-oF is not"
                        " enabled/configured on the OCS cluster"
                    )
                    items.remove(item)
                    continue
            if skipif_ui_not_support_marker:
                skip_condition = skipif_ui_not_support_marker
                if skipif_ui_not_support(skip_condition.args[0]):
                    log.debug(
                        f"Test: {item} will be skipped due to UI test"
                        f" {skip_condition.args} is not available"
                    )
                    items.remove(item)
                    continue
    # Skip UI test on openshift dedicated, ODF-MS, FaaS platform
    if ocsci_config.ENV_DATA["platform"].lower() in constants.MANAGED_SERVICE_PLATFORMS:
        for item in items.copy():
            if "/ui/" in str(item.fspath):
                log.debug(
                    f"Test {item} is removed from the collected items"
                    f" UI is not supported on {ocsci_config.ENV_DATA['platform'].lower()}"
                )
                items.remove(item)
    # If multicluster upgrade scenario
    if ocsci_config.multicluster and ocsci_config.UPGRADE.get("upgrade", False):
        for item in items:
            if (
                list(
                    set([i.name for i in item.iter_markers()]).intersection(
                        (MultiClusterUpgradeParametrize.MULTICLUSTER_UPGRADE_MARKERS)
                    )
                )
                and ocsci_config.multicluster
            ):
                callspec = getattr(item, "callspec", None)
                if not callspec:
                    continue

                params = callspec.params
                if not params or not all(
                    k in params for k in ("zone_rank", "role_rank")
                ):
                    continue

                log.debug(f"Getting the params in the test {item.name}")
                log.debug(f"{params['zone_rank']}, {params['role_rank']}")
                zone_rank = params["zone_rank"]
                role_rank = params["role_rank"]

                markers_update = []
                item_markers = copy.copy(item.own_markers)
                if not item_markers:
                    # If testcase is in a class then own_markers will be empty
                    # hence we need to check item.instance.pytestmark
                    item_markers = copy.copy(item.instance.pytestmark)
                for m in item_markers:
                    # fetch already marked 'order' value
                    if m.name == "order":
                        val = m.args[0]
                        # Sum of the base order value along with
                        # zone in which the cluster is and the cluster's role rank
                        # determines the order in which tests need to be executed
                        # Lower the sum, higher the rank hence it gets prioritized early
                        # in the test execution sequence
                        if (
                            ocsci_config.MULTICLUSTER.get("multicluster_mode", "")
                            == "regional-dr"
                        ):
                            upgrade_parametrizer = (
                                get_multicluster_upgrade_parametrizer()
                            )
                            newval = upgrade_parametrizer.reeval_upgrade_order(
                                val, zone_rank, role_rank
                            )
                        else:
                            newval = val + zone_rank + role_rank
                        log.info(f"Remarked the test {item.name} with order {newval}")
                        log.info(f"ORIGINAL = {val}, NEW={newval}")
                        markers_update.append((pytest.mark.order, newval))
                        if item.own_markers:
                            item.own_markers.remove(m)
                        break
                markers_update.append(
                    (config_index, item.callspec.params["config_index"])
                )
                # Apply all the markers now
                for mark, param in markers_update:
                    if mark.name == "order":
                        item.add_marker(pytest.mark.order(param))
                    else:
                        item.add_marker(mark(param))
                log.debug(f"TEST={item.name}")
                log.debug(
                    f"MARKERS = {[(i.name, i.args, i.kwargs) for i in item.iter_markers()]}"
                )
    # Update PREUPGRADE_CONFIG for each of the Config class
    # so that in case of Y stream upgrade we will have preupgrade configurations for reference
    # across the tests as Y stream upgrade will reload the config of target version
    for cluster in ocsci_config.clusters:
        for k in cluster.__dataclass_fields__.keys():
            if k != "PREUPGRADE_CONFIG":
                cluster.PREUPGRADE_CONFIG[k] = deepcopy(getattr(cluster, k))


def pytest_collection_finish(session):
    """
    A pytest hook to get all collected tests post their collection modifications done in the varius
    pytest_collection_modifyitems hook functions

    Args:
        session: pytest session

    """
    ocsci_config.RUN["number_of_tests"] = len(session.items)


def pytest_runtest_protocol(item, nextitem):
    """
    Experimental:- earliest per-test hook that runs before any fixtures are initialized

    """
    if ocsci_config.multicluster and ocsci_config.UPGRADE.get("upgrade", False):
        for mark in item.iter_markers():
            if mark.name == "config_index":
                log.info(f"Switching the test context to index: {mark.args[0]}")
                ocsci_config.switch_ctx(mark.args[0])


def pytest_runtest_setup(item):
    """
    Pytest hook where we want to switch context of the cluster
    before any fixture runs

    """
    if ocsci_config.multicluster and ocsci_config.UPGRADE.get("upgrade", False):
        for mark in item.iter_markers():
            if mark.name == "config_index":
                log.info(f"Switching the test context to index: {mark.args[0]}")
                ocsci_config.switch_ctx(mark.args[0])
    if ocsci_config.multicluster:
        for mark in item.iter_markers():
            if mark.name == "parametrize":
                if item.callspec.params.get("cluster_index"):
                    context = item.callspec.params.get("cluster_index")
                    log.info(f"Switching the test context to index: {context}")
                    original_idx = ocsci_config.cur_index
                    ocsci_config.switch_ctx(context)
                    yield
                    log.info(
                        f"Switching the test context back to index: {original_idx}"
                    )
                    ocsci_config.switch_ctx(original_idx)


def pytest_fixture_setup(fixturedef, request):
    """
    In case of multicluster scenarios, we want to make sure that before running
    any fixture related to the testcase we need to switch the cluster context

    """
    # If this is the first fixture getting loaded then its the right time
    # to switch context
    if ocsci_config.multicluster and ocsci_config.UPGRADE.get("upgrade", ""):
        if request.fixturenames.index(fixturedef.argname) == 0:
            for mark in request.node.iter_markers():
                if isinstance(
                    request.node, pytest.Function
                ) and request.node.callspec.params.get("cluster_index"):
                    ocsci_config.switch_ctx(mark.args[0])
    _switch_context_helper(request)


def _switch_context_helper(request):
    """
    Helper function to switch context of the cluster

    Args:
        request: pytest request object
    """

    if ocsci_config.multicluster:
        for mark in request.node.iter_markers():
            if mark.name == "parametrize":
                if isinstance(
                    request.node, pytest.Function
                ) and request.node.callspec.params.get("cluster_index"):
                    context = request.node.callspec.params.get("cluster_index")
                    log.info(f"Switching the fixture context to index: {context}")
                    ocsci_config.switch_ctx(context)


def pytest_fixture_post_finalizer(fixturedef, request):
    """
    In case of multicluster scenarios, we want to make sure that context is restored
    after fixture is finished.
    """
    if ocsci_config.multicluster:
        for mark in request.node.iter_markers():
            # if we have multiple parametrize markers, we need to reset only one time, hence breaking from first match
            if mark.name == "parametrize":
                if isinstance(
                    request.node, pytest.Function
                ) and request.node.callspec.params.get("cluster_index"):
                    ocsci_config.reset_ctx()
                    break


@pytest.fixture()
def supported_configuration():
    """
    Check that cluster nodes have enough CPU and Memory as described in:
    https://access.redhat.com/documentation/en-us/red_hat_openshift_container_storage/4.2/html-single/planning_your_deployment/index#infrastructure-requirements_rhocs
    This fixture is intended as a prerequisite for tests or fixtures that
    run flaky on configurations that don't meet minimal requirements.

    Minimum requirements for each starting node (OSD+MON):
        16 CPUs
        64 GB memory
    Last documentation check: 2020-02-21
    """
    if ocsci_config.ENV_DATA["platform"].lower() in constants.MANAGED_SERVICE_PLATFORMS:
        log.info("Check for supported configuration is not applied on Managed Service")
        return
    min_cpu = constants.MIN_NODE_CPU
    min_memory = constants.MIN_NODE_MEMORY

    log.info("Checking if system meets minimal requirements")
    if not check_nodes_specs(min_memory=min_memory, min_cpu=min_cpu):
        err_msg = (
            "At least one of the worker nodes doesn't meet the "
            f"required minimum specs of {min_cpu} vCPUs and {min_memory} RAM"
        )
        pytest.xfail(err_msg)


@pytest.fixture(scope="session")
def threading_lock():
    """
    threading.Lock object that can be used in threads across multiple tests.

    Returns:
        threading.Rlock: Reentrant Lock object. A reentrant lock (or RLock) is a type of lock that allows the same
        thread to acquire the lock multiple times without causing a deadlock
    """
    return threading.RLock()


@pytest.fixture(scope="session", autouse=True)
def auto_load_auth_config():
    try:
        auth_config = {"AUTH": load_auth_config()}
        ocsci_config.update(auth_config)
    except FileNotFoundError:
        pass  # If auth file doesn't exist we just ignore.


@pytest.fixture
def cluster_index(request):
    """
    Fixture used as a placeholder for a parameter required by run_on_all_clients marker.
    """
    try:
        parameter = request.param
    except AttributeError:
        parameter = None
    return parameter


@pytest.fixture(scope="class")
def secret_factory_class(request):
    return secret_factory_fixture(request)


@pytest.fixture(scope="session")
def secret_factory_session(request):
    return secret_factory_fixture(request)


@pytest.fixture(scope="function")
def secret_factory(request):
    return secret_factory_fixture(request)


def secret_factory_fixture(request):
    """
    Secret factory. Calling this fixture creates a new secret.
    RBD based is default.
    ** This method should not be used anymore **
    ** This method is for internal testing only **
    """
    instances = []

    def factory(interface=constants.CEPHBLOCKPOOL):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
        """
        secret_obj = helpers.create_secret(interface_type=interface)
        assert secret_obj, "Failed to create a secret"
        instances.append(secret_obj)
        return secret_obj

    def finalizer():
        """
        Delete the RBD secrets
        """
        for instance in instances:
            instance.delete()
            instance.ocp.wait_for_delete(instance.name)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session", autouse=True)
def log_ocs_version(cluster):
    """
    Fixture handling version reporting for OCS.

    This fixture handles alignment of the version reporting, so that we:

     * report version for each test run (no matter if just deployment, just
       test or both deployment and tests are executed)
     * prevent conflict of version reporting with deployment/teardown (eg. we
       should not run the version logging before actual deployment, or after
       a teardown)

    Version is reported in:

     * log entries of INFO log level during test setup phase
     * ocs_version file in cluster path directory (for copy pasting into bug
       reports)
    """
    teardown = ocsci_config.RUN["cli_params"].get("teardown")
    deploy = ocsci_config.RUN["cli_params"].get("deploy")
    dev_mode = ocsci_config.RUN["cli_params"].get("dev_mode")
    skip_ocs_deployment = ocsci_config.ENV_DATA["skip_ocs_deployment"]
    if teardown and not deploy:
        log.info("Skipping version reporting for teardown.")
        return
    elif dev_mode:
        log.info("Skipping version reporting for development mode.")
        return
    elif skip_ocs_deployment:
        log.info("Skipping version reporting since OCS deployment is skipped.")
        return
    cluster_version = retry(CommandFailed, tries=3, delay=15)(get_ocp_version_dict)()
    image_dict = retry(CommandFailed, tries=3, delay=15)(get_ocs_version)()
    file_name = os.path.join(
        ocsci_config.ENV_DATA["cluster_path"],
        "ocs_version." + datetime.now().isoformat(),
    )
    with open(file_name, "w") as file_obj:
        report_ocs_version(cluster_version, image_dict, file_obj)
    log.info("human readable ocs version info written into %s", file_name)


@pytest.fixture(scope="session")
def pagerduty_service(request):
    """
    Create a Service in PagerDuty service. The service represents a cluster instance.
    The service is deleted at the end of the test run.

    Returns:
        str: PagerDuty service json

    """
    if (
        ocsci_config.ENV_DATA["platform"].lower()
        not in constants.MANAGED_SERVICE_PLATFORMS
    ):
        log.info(
            "PagerDuty service is not created because "
            f"platform from {constants.MANAGED_SERVICE_PLATFORMS} "
            "is not used"
        )
        return None
    teardown = ocsci_config.RUN["cli_params"]["teardown"]
    skip_ocs_deployment = ocsci_config.ENV_DATA["skip_ocs_deployment"]
    ceph_cluster_installed = ocsci_config.RUN.get("cephcluster")
    if teardown or skip_ocs_deployment or not ceph_cluster_installed:
        log.info("CephCluster is not available. Skipping PagerDuty integration.")
        return None

    if ocsci_config.ENV_DATA.get("disable_pagerduty"):
        log.info(
            "PagerDuty service is not created because it was disabled "
            "with configuration"
        )
        return None

    pagerduty_api = pagerduty.PagerDutyAPI()
    payload = pagerduty_api.get_service_dict()
    service_response = pagerduty_api.create("services", payload=payload)
    msg = f"Request {service_response.request.url} failed: {service_response.text}"
    assert service_response.ok, msg
    service = service_response.json().get("service")
    ocsci_config.RUN["pagerduty_service_id"] = service["id"]

    def teardown():
        """
        Delete the service at the end of test run
        """
        service_id = service["id"]
        log.info(f"Deleting service with id {service_id}")
        delete_response = pagerduty_api.delete(f"services/{service_id}")
        msg = f"Deletion of service {service_id} failed"
        assert delete_response.ok, msg

    request.addfinalizer(teardown)
    return service


@pytest.fixture(scope="session", autouse=True)
def pagerduty_integration(request, pagerduty_service):
    """
    Create a new Pagerduty integration for service from pagerduty_service
    fixture if it doesn' exist. Update ocs-converged-pagerduty secret with
    correct integration key. This is currently applicable only for ODF
    Managed Service.

    """
    if not pagerduty_service:
        # this is used only for managed service platforms with configured PagerDuty
        # and installed CephCluster
        return

    service_id = pagerduty_service["id"]
    pagerduty_api = pagerduty.PagerDutyAPI()

    log.info(
        "Looking if Prometheus integration for pagerduty service with id "
        f"{service_id} exists"
    )
    integration_key = None
    for integration in pagerduty_service.get("integrations"):
        if integration["summary"] == "Prometheus":
            log.info(
                "Prometheus integration already exists. Skipping creation of new one."
            )
            integration_key = integration["integration_key"]
            break

    if not integration_key:
        payload = pagerduty_api.get_integration_dict("Prometheus")
        integration_response = pagerduty_api.create(
            f"services/{service_id}/integrations", payload=payload
        )
        msg = (
            f"Request {integration_response.request.url} failed: "
            f"{integration_response.text}"
        )
        assert integration_response.ok, msg
        integration = integration_response.json().get("integration")
        integration_key = integration["integration_key"]
        if ocsci_config.ENV_DATA["platform"] == constants.FUSIONAAS_PLATFORM:
            pagerduty.set_pagerduty_faas_secret(integration_key)
        else:
            pagerduty.set_pagerduty_integration_secret(integration_key)

    def update_pagerduty_integration_secret():
        """
        Make sure that pagerduty secret is updated with correct integration
        token. Check value of ocsci_config.RUN['thread_pagerduty_secret_update']:
            * required - secret is periodically updated to correct value
            * not required - secret is not updated
            * finished - thread is terminated

        """
        while ocsci_config.RUN["thread_pagerduty_secret_update"] != "finished":
            if ocsci_config.RUN["thread_pagerduty_secret_update"] == "required":
                if ocsci_config.ENV_DATA["platform"] == constants.FUSIONAAS_PLATFORM:
                    pagerduty.set_pagerduty_faas_secret(integration_key)
                else:
                    pagerduty.set_pagerduty_integration_secret(integration_key)
            time.sleep(60)

    ocsci_config.RUN["thread_pagerduty_secret_update"] = "not required"
    thread = threading.Thread(
        target=update_pagerduty_integration_secret,
        name="thread_pagerduty_secret_update",
    )

    def finalizer():
        """
        Stop the thread that executed update_pagerduty_integration_secret()
        """
        ocsci_config.RUN["thread_pagerduty_secret_update"] = "finished"
        if thread:
            thread.join()

    request.addfinalizer(finalizer)
    thread.start()


@pytest.fixture(scope="class")
def ceph_pool_factory_class(
    request,
    replica=3,
    compression=None,
    pool_name=None,
    erasure_coded=False,
    data_chunks=None,
    coding_chunks=None,
):
    return ceph_pool_factory_fixture(
        request,
        replica=replica,
        compression=compression,
        pool_name=pool_name,
        erasure_coded=erasure_coded,
        data_chunks=data_chunks,
        coding_chunks=coding_chunks,
    )


@pytest.fixture(scope="session")
def ceph_pool_factory_session(
    request,
    replica=3,
    compression=None,
    pool_name=None,
    erasure_coded=False,
    data_chunks=None,
    coding_chunks=None,
):
    return ceph_pool_factory_fixture(
        request,
        replica=replica,
        compression=compression,
        pool_name=pool_name,
        erasure_coded=erasure_coded,
        data_chunks=data_chunks,
        coding_chunks=coding_chunks,
    )


@pytest.fixture(scope="function")
def ceph_pool_factory(
    request,
    replica=3,
    compression=None,
    pool_name=None,
    erasure_coded=False,
    data_chunks=None,
    coding_chunks=None,
):
    return ceph_pool_factory_fixture(
        request,
        replica=replica,
        compression=compression,
        pool_name=pool_name,
        erasure_coded=erasure_coded,
        data_chunks=data_chunks,
        coding_chunks=coding_chunks,
    )


def ceph_pool_factory_fixture(
    request,
    replica=3,
    compression=None,
    pool_name=None,
    erasure_coded=False,
    data_chunks=None,
    coding_chunks=None,
):
    """
    Create a Ceph pool factory.
    Calling this fixture creates new Ceph pool instance.
    ** This method should not be used anymore **
    ** This method is for internal testing only **
    """
    instances = []

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        replica=replica,
        compression=compression,
        pool_name=pool_name,
        erasure_coded=erasure_coded,
        data_chunks=data_chunks,
        coding_chunks=coding_chunks,
    ):
        if interface == constants.CEPHBLOCKPOOL:
            ceph_pool_obj = helpers.create_ceph_block_pool(
                replica=replica,
                compression=compression,
                pool_name=pool_name,
                erasure_coded=erasure_coded,
                data_chunks=data_chunks,
                coding_chunks=coding_chunks,
            )
        elif interface == constants.CEPHFILESYSTEM:
            cfs = ocp.OCP(
                kind=constants.CEPHFILESYSTEM,
                namespace=ocsci_config.ENV_DATA["cluster_namespace"],
            ).get(defaults.CEPHFILESYSTEM_NAME)
            ceph_pool_obj = OCS(**cfs)
        assert ceph_pool_obj, f"Failed to create {interface} pool"
        if interface != constants.CEPHFILESYSTEM:
            instances.append(ceph_pool_obj)
        return ceph_pool_obj

    def finalizer():
        """
        Delete the Ceph block pool
        """
        skip_resource_not_found_error = None
        node = request.node
        for mark in node.iter_markers():
            if mark.name == ignore_resource_not_found_error_label.name:
                skip_resource_not_found_error = True

        for instance in instances:
            try:
                if not instance.ocp.is_exist(resource_name=instance.name):
                    log.info(f"Pool {instance.name} already deleted, skipping")
                    continue
                instance.delete(wait=False)

                try:
                    radosns_obj = ocp.OCP(
                        kind=constants.CEPHBLOCKPOOLRADOSNS,
                        namespace=instance.namespace,
                    )
                    radosnamespaces = [
                        OCS(**radosns)
                        for radosns in radosns_obj.get()["items"]
                        if radosns["spec"]["blockPoolName"] == instance.name
                    ]
                    for radosnamespace in radosnamespaces:
                        try:
                            radosnamespace.delete()
                        except CommandFailed as radosns_ex:
                            if "NotFound" in str(radosns_ex):
                                log.info(
                                    f"RadosNamespace {radosnamespace.name} not found in "
                                    f"namespace {radosnamespace.namespace}. Skipping deletion"
                                )
                            elif skip_resource_not_found_error:
                                log.info(
                                    f"Resource {radosnamespace.kind} {radosnamespace.name} not found in "
                                    f"namespace {radosnamespace.namespace},ignore_resource_not_found_error_label "
                                    "applied. Skipping deletion"
                                )
                            else:
                                raise
                except Exception as radosns_list_ex:
                    if (
                        "NotFound" in str(radosns_list_ex)
                        or skip_resource_not_found_error
                    ):
                        log.info(
                            f"Could not list RadosNamespaces for pool {instance.name}. "
                            "Likely already cleaned up or pool doesn't exist."
                        )
                    else:
                        log.warning(f"Error listing RadosNamespaces: {radosns_list_ex}")

            except CommandFailed as ex:
                if "NotFound" in str(ex) and skip_resource_not_found_error:
                    log.info(
                        f"Resource {instance.kind} {instance.name} not found in "
                        f"namespace {instance.namespace}, ignore_resource_not_found_error_label applied. "
                        "Skipping deletion"
                    )
                else:
                    raise

            try:
                instance.ocp.wait_for_delete(instance.name)
            except CommandFailed as wait_ex:
                if "NotFound" in str(wait_ex) or skip_resource_not_found_error:
                    log.info(f"Resource {instance.name} already deleted or not found")
                else:
                    raise

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def storageclass_factory_class(request, secret_factory_class, ceph_pool_factory_class):
    return storageclass_factory_fixture(
        request, secret_factory_class, ceph_pool_factory_class
    )


@pytest.fixture(scope="session")
def storageclass_factory_session(
    request,
    secret_factory_session,
    ceph_pool_factory_session,
):
    return storageclass_factory_fixture(
        request,
        secret_factory_session,
        ceph_pool_factory_session,
    )


@pytest.fixture(scope="function")
def storageclass_factory(request, secret_factory, ceph_pool_factory):
    return storageclass_factory_fixture(
        request,
        secret_factory,
        ceph_pool_factory,
    )


def storageclass_factory_fixture(
    request,
    secret_factory,
    ceph_pool_factory,
):
    """
    Create a storage class factory. Default is RBD based.
    Calling this fixture creates new storage class instance.

    ** This method should not be used anymore **
    ** This method is for internal testing only **

    """
    instances = []

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        secret=None,
        custom_data=None,
        sc_name=None,
        reclaim_policy=constants.RECLAIM_POLICY_DELETE,
        replica=3,
        compression=None,
        new_rbd_pool=False,
        pool_name=None,
        rbd_thick_provision=False,
        encrypted=False,
        encryption_kms_id=None,
        volume_binding_mode="Immediate",
        allow_volume_expansion=True,
        kernelMountOptions=None,
        annotations=None,
        mapOptions=None,
        mounter=None,
        erasure_coded=False,
        data_pool_name=None,
    ):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
            secret (object): An OCS instance for the secret.
            custom_data (dict): If provided then storageclass object is created
                by using these data. Parameters `block_pool` and `secret`
                are not useds but references are set if provided.
            sc_name (str): Name of the storage class
            replica (int): Replica size for a pool
            compression (str): Compression type option for a pool
            new_rbd_pool (bool): True if user wants to create new rbd pool for SC
            pool_name (str): Existing pool name to create the storageclass other
                then the default rbd pool.
            rbd_thick_provision (bool): True to enable RBD thick provisioning.
                Applicable if interface is CephBlockPool
            encrypted (bool): True to enable RBD PV encryption
            encryption_kms_id (str): Key value of vault config to be used from
                    csi-kms-connection-details configmap
            volume_binding_mode (str): Can be "Immediate" or "WaitForFirstConsumer" which the PVC will be in pending
                till pod attachment.
            allow_volume_expansion (bool): True to Allows volume expansion
            kernelMountOptions (str): Mount option for security context
            annotations (dict): dict of annotation to be added to the storageclass.
            mapOptions (str): mapOtions match the configuration of ocs-storagecluster-ceph-rbd-virtualization SC
            mounter (str): mounter to match the configuration of ocs-storagecluster-ceph-rbd-virtualization SC
            erasure_coded (bool): True to create an erasure coded RBD pool backed StorageClass.
                Requires new_rbd_pool=True. The StorageClass will have pool set to the shared
                metadata pool and dataPool set to the new EC data pool.
            data_pool_name (str): Explicit EC data pool name to set as dataPool in the StorageClass.
                Use when sharing an existing EC pool across multiple SCs without creating a new one.

        Returns:
            object: helpers.create_storage_class instance with links to
                block_pool and secret.
        """
        if custom_data:
            sc_obj = helpers.create_resource(**custom_data)
        else:
            secret = secret or secret_factory(interface=interface)
            ec_data_pool_name = None
            if interface == constants.CEPHBLOCKPOOL:
                from ocs_ci.ocs.cluster import get_ec_metadata_pool_name

                if ocsci_config.ENV_DATA.get("new_rbd_pool") or new_rbd_pool:
                    pool_obj = ceph_pool_factory(
                        interface=interface,
                        replica=ocsci_config.ENV_DATA.get("replica") or replica,
                        compression=ocsci_config.ENV_DATA.get("compression")
                        or compression,
                        pool_name=pool_name,
                        erasure_coded=erasure_coded,
                    )
                    if erasure_coded:
                        interface_name = get_ec_metadata_pool_name()
                        ec_data_pool_name = pool_obj.name
                    else:
                        pool_ocp = ocp.OCP(
                            kind=constants.CEPHBLOCKPOOL,
                            namespace=pool_obj.namespace,
                            resource_name=pool_obj.name,
                        )
                        for sample in TimeoutSampler(
                            600,
                            10,
                            pool_ocp.get,
                        ):
                            phase = (
                                sample.get("status", {}).get("phase")
                                if sample
                                else None
                            )
                            if phase == constants.STATUS_READY:
                                break
                        interface_name = pool_obj.name
                else:
                    if pool_name is None:
                        interface_name = helpers.default_ceph_block_pool()
                    else:
                        if erasure_coded:
                            interface_name = get_ec_metadata_pool_name()
                            ec_data_pool_name = pool_name
                        else:
                            interface_name = pool_name
            elif interface == constants.CEPHFILESYSTEM:
                if erasure_coded:
                    from ocs_ci.ocs.cluster import get_ec_profile

                    data_chunks, coding_chunks = get_ec_profile()
                    ec_pool_short = sc_name or f"ec-fs-{len(instances)}"
                    # TODO: Update deletion logic in finalizer when the the fixture can use existing CephFS pool
                    interface_name = helpers.create_cephfs_ec_pool(
                        ec_pool_short, data_chunks, coding_chunks
                    )
                else:
                    interface_name = helpers.get_cephfs_data_pool_name()

            sc_obj = helpers.create_storage_class(
                interface_type=interface,
                interface_name=interface_name,
                secret_name=secret.name,
                sc_name=sc_name,
                reclaim_policy=reclaim_policy,
                rbd_thick_provision=rbd_thick_provision,
                encrypted=encrypted,
                encryption_kms_id=encryption_kms_id,
                volume_binding_mode=volume_binding_mode,
                allow_volume_expansion=allow_volume_expansion,
                kernelMountOptions=kernelMountOptions,
                annotations=annotations,
                mapOptions=mapOptions,
                mounter=mounter,
                data_pool_name=data_pool_name or ec_data_pool_name,
            )
            assert sc_obj, f"Failed to create {interface} storage class"
            sc_obj.secret = secret
            sc_obj.interface_name = interface_name
            sc_obj.erasure_coded = erasure_coded

        instances.append(sc_obj)
        return sc_obj

    def finalizer():
        """
        Delete the storageclass by deregistering from StorageConsumer first
        Removes any CephFS additional data pools if available.
        """
        from ocs_ci.ocs.resources.storage_cluster import (
            delete_storageclass_and_deregister,
        )

        teardown_errors = []
        for instance in instances:
            try:
                delete_storageclass_and_deregister(
                    sc_name=instance.name,
                    sc_ocp=instance.ocp,
                )
                if instance.erasure_coded:
                    cephfs_name = get_cephfs_name()
                    if cephfs_name in instance.interface_name:
                        pool_short_name = instance.interface_name.removeprefix(
                            f"{cephfs_name}-"
                        )
                        # TODO: Update deletion logic when the fixture can use existing CephFS pool
                        helpers.delete_cephfs_ec_pool(pool_short_name)
            except Exception as e:
                log.error(f"Failed to delete storageclass {instance.name}: {e}")
                teardown_errors.append((instance.name, e))
        if teardown_errors:
            parts = [f"{name}: {exc}" for name, exc in teardown_errors]
            raise RuntimeError(
                "StorageClass teardown failed for "
                f"{len(teardown_errors)} instance(s): " + "; ".join(parts)
            ) from teardown_errors[-1][1]

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def project_factory_class(request):
    return project_factory_fixture(request)


@pytest.fixture(scope="session")
def project_factory_session(request):
    return project_factory_fixture(request)


@pytest.fixture()
def project_factory(request):
    return project_factory_fixture(request)


@pytest.fixture()
def project(project_factory):
    """
    This fixture creates a single project instance.
    """
    project_obj = project_factory()
    return project_obj


def project_factory_fixture(request):
    """
    Create a new project factory.
    Calling this fixture creates new project.
    """
    instances = []

    def factory(project_name=None):
        """
        Args:
            project_name (str): The name for the new project

        Returns:
            object: ocs_ci.ocs.resources.ocs instance of 'Project' kind.
        """
        proj_obj = helpers.create_project(project_name=project_name)
        instances.append(proj_obj)
        return proj_obj

    def finalizer():
        _switch_context_helper(request)

        delete_projects(instances)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def teardown_project_factory(request):
    return teardown_project_factory_fixture(request)


def teardown_project_factory_fixture(request):
    """
    Tearing down a project that was created during the test
    To use this factory, you'll need to pass 'teardown_project_factory' to your test
    function and call it in your test when a new project was created and you
    want it to be removed in teardown phase:
    def test_example(self, teardown_project_factory):
        project_obj = create_project(project_name="xyz")
        teardown_project_factory(project_obj)
    """
    instances = []

    def factory(resource_obj):
        """
        Args:
            resource_obj (OCP object or list of OCP objects) : Object to teardown after the test

        """
        if isinstance(resource_obj, list):
            instances.extend(resource_obj)
        else:
            instances.append(resource_obj)

    def finalizer():
        delete_projects(instances)

    request.addfinalizer(finalizer)
    return factory


def delete_projects(instances):
    """
    Delete the project

    instances (list): list of OCP objects (kind is Project)

    """
    for instance in instances:
        try:
            ocp_event = ocp.OCP(kind="Event", namespace=instance.namespace)
            events = ocp_event.get()
            event_count = len(events["items"])
            warn_event_count = 0
            for event in events["items"]:
                if event["type"] == "Warning":
                    warn_event_count += 1
            log.info(
                "There were %d events in %s namespace before it's"
                " removal (out of which %d were of type Warning)."
                " For a full dump of this event list, see DEBUG logs.",
                event_count,
                instance.namespace,
                warn_event_count,
            )
        except Exception:
            # we don't want any problem to disrupt the teardown itself
            log.exception("Failed to get events for project %s", instance.namespace)
        ocp.switch_to_default_rook_cluster_project()
        instance.delete(resource_name=instance.namespace)
        instance.wait_for_delete(instance.namespace, timeout=300)


@pytest.fixture(scope="class")
def pvc_factory_class(request, project_factory_class):
    return pvc_factory_fixture(request, project_factory_class)


@pytest.fixture(scope="session")
def pvc_factory_session(request, project_factory_session):
    return pvc_factory_fixture(request, project_factory_session)


@pytest.fixture(scope="function")
def pvc_factory(request, project_factory):
    return pvc_factory_fixture(
        request,
        project_factory,
    )


def pvc_factory_fixture(request, project_factory):
    """
    Create a persistent Volume Claim factory. Calling this fixture creates new
    PVC. For custom PVC provide 'storageclass' parameter.
    """
    instances = []
    active_project = None
    active_rbd_storageclass = None
    active_cephfs_storageclass = None

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        project=None,
        storageclass=None,
        size=None,
        access_mode=constants.ACCESS_MODE_RWO,
        custom_data=None,
        status=constants.STATUS_BOUND,
        volume_mode=None,
        size_unit="Gi",
        wait_for_resource_status_timeout=90,
        pvc_name=None,
    ):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
            project (object): ocs_ci.ocs.resources.ocs.OCS instance
                of 'Project' kind.
            storageclass (object): ocs_ci.ocs.resources.ocs.OCS instance
                of 'StorageClass' kind.
            size (int): The requested size for the PVC
            access_mode (str): ReadWriteOnce, ReadOnlyMany or ReadWriteMany.
                This decides the access mode to be used for the PVC.
                ReadWriteOnce is default.
            custom_data (dict): If provided then PVC object is created
                by using these data. Parameters `project` and `storageclass`
                are not used but reference is set if provided.
            status (str): If provided then factory waits for object to reach
                desired state.
            volume_mode (str): Volume mode for PVC.
                eg: volume_mode='Block' to create rbd `block` type volume
            size_unit (str): PVC size unit, eg: "Mi"
            wait_for_resource_status_timeout (int): Wait in seconds until the
                desired PVC status is reached.
            pvc_name (str): The name of the PVC to create

        Returns:
            object: helpers.create_pvc instance.
        """
        if custom_data:
            pvc_obj = PVC(**custom_data)
            pvc_obj.create(do_reload=False)
        else:
            nonlocal active_project
            nonlocal active_rbd_storageclass
            nonlocal active_cephfs_storageclass

            project = project or active_project or project_factory()
            active_project = project
            if interface == constants.CEPHBLOCKPOOL:
                storageclass = storageclass or helpers.default_storage_class(
                    interface_type=interface
                )
                active_rbd_storageclass = storageclass
            elif interface == constants.CEPHFILESYSTEM:
                storageclass = storageclass or helpers.default_storage_class(
                    interface_type=interface
                )
                active_cephfs_storageclass = storageclass

            pvc_size = f"{size}{size_unit}" if size else None

            pvc_obj = helpers.create_pvc(
                sc_name=storageclass.name,
                pvc_name=pvc_name,
                namespace=project.namespace,
                size=pvc_size,
                do_reload=False,
                access_mode=access_mode,
                volume_mode=volume_mode,
            )
            assert pvc_obj, "Failed to create PVC"

        if status:
            helpers.wait_for_resource_state(
                pvc_obj, status, timeout=wait_for_resource_status_timeout
            )
        pvc_obj.storageclass = storageclass
        pvc_obj.project = project
        pvc_obj.access_mode = access_mode
        instances.append(pvc_obj)

        return pvc_obj

    def finalizer():
        """
        Delete the PVC
        """
        _switch_context_helper(request)

        pv_objs = []

        # Wait for volumes to detach before PVC deletion for encrypted volumes.
        # For encrypted volumes, deleting PVCs too early can remove the secret
        # before detachment, causing volume deletion errors.
        non_deleted_instances = [
            instance for instance in instances if not instance.is_deleted
        ]
        encrypted_pvcs = [
            pvc for pvc in non_deleted_instances if helpers.is_pvc_encrypted(pvc)
        ]
        if encrypted_pvcs:
            log.info(
                f"Waiting for {len(encrypted_pvcs)} encrypted volume(s) to detach "
                "before PVC deletion"
            )
            helpers.wait_for_volume_detachment(pvc_objs=encrypted_pvcs, timeout=180)

        # Get PV form PVC instances and delete PVCs
        for instance in instances:
            if not instance.is_deleted:
                pv_objs.append(instance.backed_pv_obj)
                instance.delete()
                instance.ocp.wait_for_delete(instance.name)

        # Wait for PVs to delete
        # If they have ReclaimPolicy set to Retain then change to Delete
        for pv_obj in pv_objs:
            if (
                pv_obj.data.get("spec", {}).get("persistentVolumeReclaimPolicy")
                == constants.RECLAIM_POLICY_RETAIN
                and pv_obj is not None
            ):
                helpers.wait_for_resource_state(pv_obj, constants.STATUS_RELEASED)
                patch_param = '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
                pv_obj.ocp.patch(resource_name=pv_obj.name, params=patch_param)

            pv_obj.ocp.wait_for_delete(resource_name=pv_obj.name, timeout=180)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def pod_factory_class(request, pvc_factory_class):
    return pod_factory_fixture(request, pvc_factory_class)


@pytest.fixture(scope="session")
def pod_factory_session(request, pvc_factory_session):
    return pod_factory_fixture(request, pvc_factory_session)


@pytest.fixture(scope="function")
def pod_factory(request, pvc_factory):
    return pod_factory_fixture(request, pvc_factory)


def pod_factory_fixture(request, pvc_factory):
    """
    Create a Pod factory. Calling this fixture creates new Pod.
    For custom Pods provide 'pvc' parameter.
    """
    instances = []

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        pvc=None,
        custom_data=None,
        status=constants.STATUS_RUNNING,
        node_name=None,
        pod_dict_path=None,
        raw_block_pv=False,
        raw_block_device=constants.RAW_BLOCK_DEVICE,
        deployment=False,
        service_account=None,
        security_context=None,
        node_selector=None,
        replica_count=1,
        pod_name=None,
        command=None,
        command_args=None,
        subpath=None,
        pvc_read_only_mode=None,
        priorityClassName=None,
    ):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
            pvc (PVC object): ocs_ci.ocs.resources.pvc.PVC instance kind.
            custom_data (dict): If provided then Pod object is created
                by using these data. Parameter `pvc` is not used but reference
                is set if provided.
            status (str): If provided then factory waits for object to reach
                desired state.
            node_name (str): The name of specific node to schedule the pod
            pod_dict_path (str): YAML path for the pod.
            raw_block_pv (bool): True for creating raw block pv based pod,
                False otherwise.
            raw_block_device (str): The devicePath to use for the raw block pod.
                Relevant only when raw_block_pv is True.
            service_account (OCS): Service account object, in case DeploymentConfig
                is to be created
            security_context (dict): security context in the form of dictionary
            replica_count (int): The replica count for deployment config
            pod_name (str): Name of the pod
            command (list): The command to be executed on the pod
            command_args (list): The arguments to be sent to the command running
                on the pod
            subpath (str): Value of subPath parameter in pod yaml
            deployment (bool): True for Deployment creation, False otherwise
            priorityClassName (str): Sets priority to the pod

        Returns:
            object: helpers.create_pod instance

        """
        sa_name = service_account.name if service_account else None
        if custom_data:
            pod_obj = helpers.create_resource(**custom_data)
        else:
            pvc = pvc or pvc_factory(interface=interface)
            pod_obj = helpers.create_pod(
                pvc_name=pvc.name,
                namespace=pvc.namespace,
                interface_type=interface,
                node_name=node_name,
                pod_dict_path=pod_dict_path,
                raw_block_pv=raw_block_pv,
                raw_block_device=raw_block_device,
                deployment=deployment,
                sa_name=sa_name,
                replica_count=replica_count,
                pod_name=pod_name,
                node_selector=node_selector,
                security_context=security_context,
                command=command,
                command_args=command_args,
                subpath=subpath,
                pvc_read_only_mode=pvc_read_only_mode,
                priorityClassName=priorityClassName,
            )
            assert pod_obj, "Failed to create pod"

        if deployment:
            d_name = pod_obj.get_labels().get("name")
            d_ocp_dict = ocp.OCP(
                kind=constants.DEPLOYMENT,
                namespace=pod_obj.namespace,
            ).get(resource_name=d_name)
            d_obj = OCS(**d_ocp_dict)
            instances.append(d_obj)

        else:
            instances.append(pod_obj)
        if status:
            helpers.wait_for_resource_state(pod_obj, status, timeout=300)
            pod_obj.reload()
        pod_obj.pvc = pvc
        if deployment:
            return d_obj
        return pod_obj

    def finalizer():
        """
        Delete the Pod or the DeploymentConfig
        """
        _switch_context_helper(request)

        for instance in instances:
            instance.delete()
            instance.ocp.wait_for_delete(instance.name)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def teardown_factory_class(request):
    return teardown_factory_fixture(request)


@pytest.fixture(scope="session")
def teardown_factory_session(request):
    return teardown_factory_fixture(request)


@pytest.fixture(scope="function")
def teardown_factory(request):
    return teardown_factory_fixture(request)


def teardown_factory_fixture(request):
    """
    Tearing down a resource that was created during the test
    To use this factory, you'll need to pass 'teardown_factory' to your test
    function and call it in your test when a new resource was created and you
    want it to be removed in teardown phase:
    def test_example(self, teardown_factory):
        pvc_obj = create_pvc()
        teardown_factory(pvc_obj)

    """
    instances = []

    def factory(resource_obj):
        """
        Args:
            resource_obj (OCS object or list of OCS objects) : Object to teardown after the test

        """
        if isinstance(resource_obj, list):
            instances.extend(resource_obj)
        else:
            instances.append(resource_obj)

    def finalizer():
        """
        Delete the resources created in the test
        """
        for instance in instances[::-1]:
            if not instance.is_deleted:
                try:
                    if (instance.kind == constants.PVC) and (instance.reclaim_policy):
                        pass
                    reclaim_policy = (
                        instance.reclaim_policy
                        if instance.kind == constants.PVC
                        else None
                    )
                    instance.delete()
                    instance.ocp.wait_for_delete(instance.name)
                    if reclaim_policy == constants.RECLAIM_POLICY_DELETE:
                        helpers.validate_pv_delete(instance.backed_pv)
                except CommandFailed as ex:
                    log.warning(
                        "Resource is already in deleted state, skipping this step"
                        f"Error: {ex}"
                    )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def service_account_factory_class(request):
    return service_account_factory_fixture(request)


@pytest.fixture(scope="session")
def service_account_factory_session(request):
    return service_account_factory_fixture(request)


@pytest.fixture(scope="function")
def service_account_factory(request):
    return service_account_factory_fixture(request)


def service_account_factory_fixture(request):
    """
    Create a service account
    """
    instances = []
    active_service_account_obj = None

    def factory(project=None, service_account=None):
        """
        Args:
            project (object): ocs_ci.ocs.resources.ocs.OCS instance
                of 'Project' kind.
            service_account (str): service_account_name

        Returns:
            object: serviceaccount instance.
        """
        nonlocal active_service_account_obj

        if active_service_account_obj and not service_account:
            return active_service_account_obj
        elif service_account:
            sa_obj = helpers.get_serviceaccount_obj(
                sa_name=service_account, namespace=project.namespace
            )
            if not helpers.validate_scc_policy(
                sa_name=service_account, namespace=project.namespace
            ):
                helpers.add_scc_policy(
                    sa_name=service_account, namespace=project.namespace
                )
            sa_obj.project = project
            active_service_account_obj = sa_obj
            instances.append(sa_obj)
            return sa_obj
        else:
            sa_obj = helpers.create_serviceaccount(
                namespace=project.namespace,
            )
            sa_obj.project = project
            active_service_account_obj = sa_obj
            helpers.add_scc_policy(sa_name=sa_obj.name, namespace=project.namespace)
            assert sa_obj, "Failed to create serviceaccount"
            instances.append(sa_obj)
            return sa_obj

    def finalizer():
        """
        Delete the service account
        """
        _switch_context_helper(request)
        for instance in instances:
            original_cluster = None
            if instance.ocp.cluster_context:
                original_cluster = ocsci_config.cluster_ctx.MULTICLUSTER.get(
                    "multicluster_index"
                )
                ocsci_config.switch_ctx(instance.ocp.cluster_context)
            helpers.remove_scc_policy(
                sa_name=instance.name, namespace=instance.namespace
            )
            instance.delete()
            instance.ocp.wait_for_delete(resource_name=instance.name)
            if original_cluster:
                ocsci_config.switch_ctx(original_cluster)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def deployment_pod_factory(request, pvc_factory, service_account_factory):
    """
    Create deployment pods
    """
    instances = []

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        pvc=None,
        access_mode=constants.ACCESS_MODE_RWO,
        service_account=None,
        size=None,
        custom_data=None,
        node_name=None,
        node_selector=None,
        replica_count=1,
        raw_block_pv=False,
        sa_obj=None,
        wait=True,
    ):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
            pvc (PVC object): ocs_ci.ocs.resources.pvc.PVC instance kind.
            access_mode (str): ReadWriteOnce, ReadOnlyMany or ReadWriteMany.
                This decides the access mode to be used for the PVC.
                ReadWriteOnce is default.
            service_account (str): service account name for dc_pods
            size (int): The requested size for the PVC
            custom_data (dict): If provided then Pod object is created
                by using these data. Parameter `pvc` is not used but reference
                is set if provided.
            node_name (str): The name of specific node to schedule the pod
            node_selector (dict): dict of key-value pair to be used for nodeSelector field
                eg: {'nodetype': 'app-pod'}
            replica_count (int): Replica count for deployment config
            raw_block_pv (str): True if pod with raw block pvc
            sa_obj (object) : If specific service account is needed

        """
        if custom_data:
            deploy_pod_obj = helpers.create_resource(**custom_data)
        else:
            pvc = pvc or pvc_factory(
                interface=interface, size=size, access_mode=access_mode
            )
            sa_obj = sa_obj or service_account_factory(
                project=pvc.project, service_account=service_account
            )
            deploy_pod_obj = helpers.create_pod(
                interface_type=interface,
                pvc_name=pvc.name,
                do_reload=False,
                namespace=pvc.namespace,
                sa_name=sa_obj.name,
                deployment=True,
                replica_count=replica_count,
                node_name=node_name,
                node_selector=node_selector,
                raw_block_pv=raw_block_pv,
                pod_dict_path=constants.FEDORA_DEPLOY_YAML,
            )
        instances.append(deploy_pod_obj)
        log.info(deploy_pod_obj.name)
        if wait:
            helpers.wait_for_resource_state(
                deploy_pod_obj, constants.STATUS_RUNNING, timeout=180
            )
        deploy_pod_obj.pvc = pvc
        return deploy_pod_obj

    def finalizer():
        """
        Delete dc pods
        """
        _switch_context_helper(request)

        for instance in instances:
            delete_deployment_pods(instance)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session", autouse=True)
def polarion_testsuite_properties(record_testsuite_property, pytestconfig):
    """
    Configures polarion testsuite properties for junit xml
    """
    polarion_project_id = ocsci_config.REPORTING["polarion"]["project_id"]
    record_testsuite_property("polarion-project-id", polarion_project_id)
    jenkins_build_url = ocsci_config.RUN.get("jenkins_build_url")
    if jenkins_build_url:
        record_testsuite_property("polarion-custom-description", jenkins_build_url)
    polarion_testrun_name = get_testrun_name()
    record_testsuite_property("polarion-testrun-id", polarion_testrun_name)
    record_testsuite_property("polarion-testrun-status-id", "inprogress")
    record_testsuite_property("polarion-custom-isautomated", "True")


@pytest.fixture(scope="session", autouse=True)
def additional_testsuite_properties(record_testsuite_property, pytestconfig):
    """
    Configures additional custom testsuite properties for junit xml.
    After all tests complete, updates version-related properties to reflect
    post-upgrade values if an upgrade was performed.
    """
    # add logs url
    logs_url = ocsci_config.RUN.get("logs_url")
    if logs_url:
        record_testsuite_property("logs-url", logs_url)

    # add run_id
    record_testsuite_property("run_id", ocsci_config.RUN["run_id"])

    # add cluster dir full path (on NFS share, if configured, it should contain
    # full path to cluster dir on NFS share, starting with `/mnt/`)
    if ocsci_config.RUN.get("cluster_dir_full_path"):
        record_testsuite_property(
            "cluster_dir_full_path", ocsci_config.RUN.get("cluster_dir_full_path")
        )

    # Report Portal
    launch_name = reporting.get_rp_launch_name()
    record_testsuite_property("rp_launch_name", launch_name)
    launch_description = reporting.get_rp_launch_description()
    record_testsuite_property("rp_launch_description", launch_description)
    attributes = reporting.get_rp_launch_attributes()
    for key, value in attributes.items():
        # Prefix with `rp_` so the rp_preproc upload script knows to use the property
        record_testsuite_property(f"rp_{key}", value)
    launch_url = ocsci_config.REPORTING.get("rp_launch_url")
    if launch_url:
        record_testsuite_property("rp_launch_url", launch_url)
    # add markers as separated property
    markers = ocsci_config.RUN["cli_params"].get("-m", "").replace(" ", "-")
    record_testsuite_property("rp_markers", markers)
    dr_operator_versions = utils.get_dr_operator_versions()
    for dr_operator_name, dr_operator_version in dr_operator_versions.items():
        record_testsuite_property(f"rp_{dr_operator_name}", dr_operator_version)

    yield

    _update_testsuite_properties_after_upgrade(pytestconfig)


def _update_testsuite_properties_after_upgrade(pytestconfig):
    """
    After all tests complete, update JUnit XML testsuite properties to reflect
    post-upgrade versions. Without this, upgrade runs (e.g. 4.21 -> 4.22) report
    the source version in the XML, causing the Regression Analysis app to file
    results under the wrong release tab.

    Updates: rp_ocs_version, rp_ocp_version, rp_ocs_build, rp_launch_name,
    and polarion-testrun-id.
    """
    from _pytest.junitxml import xml_key, bin_xml_escape

    upgrade_ocs_registry_image = ocsci_config.UPGRADE.get("upgrade_ocs_registry_image")
    upgrade_ocs_version = ocsci_config.UPGRADE.get("upgrade_ocs_version")
    if not upgrade_ocs_registry_image and not upgrade_ocs_version:
        return

    xml = pytestconfig._store.get(xml_key, None)
    if xml is None:
        return

    if upgrade_ocs_registry_image:
        try:
            new_ocs_version = get_ocs_version_from_image(upgrade_ocs_registry_image)
        except ValueError:
            log.warning(
                "Failed to parse OCS version from upgrade registry image: "
                f"{upgrade_ocs_registry_image}"
            )
            new_ocs_version = upgrade_ocs_version
    else:
        new_ocs_version = upgrade_ocs_version

    try:
        from ocs_ci.ocs.version import get_ocp_version

        new_ocp_version = get_ocp_version()
    except Exception:
        log.warning(
            "Failed to get post-upgrade OCP version from cluster, "
            "keeping original value"
        )
        new_ocp_version = None

    try:
        new_ocs_build = get_ocs_build_number()
    except Exception:
        log.warning(
            "Failed to get post-upgrade OCS build number, " "keeping original value"
        )
        new_ocs_build = None

    updates = {}
    if new_ocs_version:
        updates["rp_ocs_version"] = new_ocs_version
    if new_ocp_version:
        updates["rp_ocp_version"] = new_ocp_version
    if new_ocs_build:
        updates["rp_ocs_build"] = str(new_ocs_build)

    if new_ocs_version or new_ocp_version:
        if new_ocs_version:
            ocsci_config.ENV_DATA["ocs_version"] = new_ocs_version
        if new_ocp_version:
            ocsci_config.DEPLOYMENT["installer_version"] = new_ocp_version
        updates["rp_launch_name"] = reporting.get_rp_launch_name()
        updates["polarion-testrun-id"] = get_testrun_name()

    if not updates:
        return

    log.info(
        "Updating JUnit XML testsuite properties with post-upgrade versions: "
        f"{updates}"
    )

    for i, (name, value) in enumerate(xml.global_properties):
        str_name = str(name)
        if str_name in updates:
            new_value = bin_xml_escape(updates[str_name])
            log.info(
                f"Updated testsuite property '{str_name}': "
                f"'{value}' -> '{new_value}'"
            )
            xml.global_properties[i] = (name, new_value)
            del updates[str_name]

    for name, value in updates.items():
        xml.global_properties.append((name, bin_xml_escape(value)))
        log.info(f"Added testsuite property '{name}': '{value}'")


@pytest.fixture(scope="session")
def tier_marks_name():
    """
    Gets the tier mark names

    Returns:
        list: list of tier mark names

    """
    tier_marks_name = []
    for each_tier in tier_marks:
        try:
            tier_marks_name.append(each_tier.name)
        except AttributeError:
            tier_marks_name.append(each_tier().args[0].name)
    return tier_marks_name


@pytest.fixture(scope="session")
def upgrade_marks_name():
    """
    Gets the upgrade mark names

    Returns:
        list: list of upgrade mark names

    """
    upgrade_marks_name = []
    for upgrade_mark in upgrade_marks:
        try:
            upgrade_marks_name.append(upgrade_mark().mark.args[1].markname)
        except (AttributeError, IndexError):
            log.error("upgrade mark does not exist")
    return upgrade_marks_name


@pytest.fixture(scope="function", autouse=True)
def health_checker(request, tier_marks_name, upgrade_marks_name):
    skipped = False
    ceph_health_recovered_exception = None
    dev_mode = ocsci_config.RUN["cli_params"].get("dev_mode")
    mcg_only_deployment = ocsci_config.ENV_DATA["mcg_only_deployment"]
    if mcg_only_deployment:
        log.info("Skipping health checks for MCG only mode")
        return
    if dev_mode:
        log.info("Skipping health checks for development mode")
        return

    if ocsci_config.multicluster:
        if (
            ocsci_config.cluster_ctx.MULTICLUSTER["multicluster_index"]
            == ocsci_config.get_active_acm_index()
        ):
            return

    node = request.node

    # Skip health check if the test is marked as 'Resiliency' or 'Chaos'
    skip_markers = ["resiliency", "chaos"]
    for mark in node.iter_markers():
        if mark.name.lower() in skip_markers:
            log.info(
                f"Skipping Ceph health check for test marked with '{mark.name.title()}'"
            )
            return

    # ignore ceph health check for the TestFailurePropagator test cases
    if "FailurePropagator" in str(node.cls):
        return

    from ocs_ci.ocs.resources.storage_cluster import (
        get_noobaa_phase,
        get_storage_cluster_phase,
    )

    def check_noobaa_health_at_setup():
        """
        Check NooBaa health after Ceph health passes. Skips NooBaa-dependent
        tests if NooBaa is not Ready, lets other tests proceed with flag set.
        """
        if ocsci_config.DEPLOYMENT.get("external_mode") or ocsci_config.COMPONENTS.get(
            "disable_noobaa"
        ):
            return

        namespace = ocsci_config.ENV_DATA["cluster_namespace"]
        noobaa_phase = get_noobaa_phase(namespace)

        if noobaa_phase is None:
            return

        if noobaa_phase == constants.STATUS_READY:
            ocsci_config.RUN.pop("noobaa_not_ready_at_setup", None)
            return

        already_detected = bool(ocsci_config.RUN.get("noobaa_not_ready_at_setup"))
        if not already_detected:
            log.warning(
                "NooBaa is in phase '%s', waiting %ds for recovery...",
                noobaa_phase or "(no phase set)",
                constants.NOOBAA_HEALTH_CHECK_DELAY,
            )
            time.sleep(constants.NOOBAA_HEALTH_CHECK_DELAY)
            noobaa_phase = get_noobaa_phase(namespace)
            if noobaa_phase is None or noobaa_phase == constants.STATUS_READY:
                ocsci_config.RUN.pop("noobaa_not_ready_at_setup", None)
                return

        log.warning(
            "NooBaa is in phase '%s', not Ready",
            noobaa_phase or "(no phase set)",
        )
        ocsci_config.RUN["noobaa_not_ready_at_setup"] = {
            "phase": noobaa_phase,
            "test_name": node.name,
        }

        if node.get_closest_marker("mcg"):
            ocsci_config.RUN["skipped_tests_noobaa_health"] += 1
            pytest.skip(f"NooBaa health check failed at setup (phase: {noobaa_phase})")

    def finalizer():
        if not skipped:
            multi_storagecluster_external_health_passed = False
            try:
                teardown = ocsci_config.RUN["cli_params"]["teardown"]
                skip_ocs_deployment = ocsci_config.ENV_DATA["skip_ocs_deployment"]
                ceph_cluster_installed = ocsci_config.RUN.get("cephcluster")
                if not (
                    teardown
                    or skip_ocs_deployment
                    or mcg_only_deployment
                    or not ceph_cluster_installed
                ):
                    # We are allowing 20 re-tries for health check, to avoid teardown failures for cases like:
                    # "flip-flopping ceph health OK and warn because of:
                    # HEALTH_WARN Reduced data availability: 2 pgs peering
                    ceph_health_check_with_toolbox_recovery(
                        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
                        fix_ceph_health=True,
                        update_jira=True,
                        no_exception_if_jira_issue_updated=True,
                    )
                    log.info("Ceph health check passed at teardown!")
                    if ocsci_config.DEPLOYMENT.get("multi_storagecluster"):
                        ceph_health_check_multi_storagecluster_external()
                        log.info(
                            "Ceph health check for multi-storagecluster external cluster passed at teardown!"
                        )
                        multi_storagecluster_external_health_passed = True

                    if not ocsci_config.DEPLOYMENT.get(
                        "external_mode"
                    ) and not ocsci_config.COMPONENTS.get("disable_noobaa"):
                        namespace = ocsci_config.ENV_DATA["cluster_namespace"]
                        nb_phase = get_noobaa_phase(namespace)
                        nb_was_broken = bool(
                            ocsci_config.RUN.get("noobaa_not_ready_at_setup")
                        )
                        nb_is_broken = (
                            nb_phase is not None and nb_phase != constants.STATUS_READY
                        )

                        if not nb_was_broken and nb_is_broken:
                            if not ocsci_config.RUN.get("noobaa_health_failure_source"):
                                ocsci_config.RUN["noobaa_health_failure_source"] = {
                                    "test_name": node.name,
                                    "phase": nb_phase,
                                }
                        elif nb_was_broken and nb_is_broken:
                            log.info(
                                "NooBaa still not Ready at teardown (phase: %s)",
                                nb_phase,
                            )
                        elif nb_was_broken and not nb_is_broken:
                            log.info("NooBaa recovered to Ready during test execution")

            except CephHealthException:
                if not ocsci_config.RUN["skip_reason_test_found"]:
                    squad_name = None
                    for marker in node.iter_markers():
                        if "_squad" in marker.name:
                            squad_name = marker.name
                            break
                    ocsci_config.RUN["skip_reason_test_found"] = {
                        "test_name": node.name,
                        "squad": squad_name,
                    }
                log.info("Ceph health check failed at teardown")
                # Retrying to increase the chance the cluster health will be OK
                # for next test
                ceph_health_check_with_toolbox_recovery(
                    namespace=ocsci_config.ENV_DATA["cluster_namespace"]
                )

                if (
                    not multi_storagecluster_external_health_passed
                    and ocsci_config.DEPLOYMENT.get("multi_storagecluster")
                ):
                    ceph_health_check_multi_storagecluster_external()
                raise
        if ceph_health_recovered_exception:
            """
            Handling a rare scenario where the teardown of the previous test completed successfully,
            but the setup of the next test detects an unhealthy Ceph state:
            - If a test case encounters a Ceph health issue during setup and it later recovers,
              we still need to fail the test during teardown to make the issue noticeable.
            - However, if Ceph health recovered before running the test, we proceed with execution
              to avoid losing test coverage.
            """
            log.error(
                "We are failing the test case because it was not healthy in the setup phase"
                " and the health status was forcibly recovered!"
            )
            raise ceph_health_recovered_exception

    request.addfinalizer(finalizer)
    for mark in node.iter_markers():
        if mark.name in tier_marks_name + upgrade_marks_name and ocsci_config.RUN.get(
            "cephcluster"
        ):
            log.info("Checking for Ceph Health OK ")
            namespace = ocsci_config.ENV_DATA["cluster_namespace"]
            sc_phase = get_storage_cluster_phase(namespace)
            if sc_phase is not None:
                log.info("StorageCluster phase: %s", sc_phase)
            external_multi_storagecluster_status = False
            try:
                status = ceph_health_check_with_toolbox_recovery(
                    namespace=ocsci_config.ENV_DATA["cluster_namespace"],
                    tries=10,
                    delay=15,
                    fix_ceph_health=True,
                    update_jira=True,
                    no_exception_if_jira_issue_updated=True,
                )
                if not ocsci_config.DEPLOYMENT.get("multi_storagecluster"):
                    if status:
                        log.info("Ceph health check passed at setup")
                        if sc_phase is None or sc_phase != constants.STATUS_READY:
                            check_noobaa_health_at_setup()
                        return
                else:
                    external_multi_storagecluster_status = (
                        ceph_health_check_multi_storagecluster_external()
                    )
                    if status and external_multi_storagecluster_status:
                        log.info(
                            "Ceph health check passed for internal and multi-storagecluster external at setup"
                        )
                        if sc_phase is None or sc_phase != constants.STATUS_READY:
                            check_noobaa_health_at_setup()
                        return
            except (CephHealthException, CephHealthNotRecoveredException):
                if sc_phase == constants.STATUS_READY:
                    log.error(
                        "StorageCluster reports Ready but Ceph health check"
                        " failed — SC phase and Ceph health are inconsistent"
                    )
                    if not ocsci_config.RUN.get("sc_ceph_health_mismatch"):
                        ocsci_config.RUN["sc_ceph_health_mismatch"] = {
                            "test_name": node.name,
                        }
                ocsci_config.RUN["skipped_tests_ceph_health"] += 1
                skipped = True
                # skip because ceph is not in good health
                pytest.skip("Ceph health check failed at setup")
            except CephHealthRecoveredException as ex:
                log.warning(
                    "Ceph health was not OK but was recovered! We will execute the test case"
                    " and it will fail in the teardown to get this issue analyzed!"
                )
                ceph_health_recovered_exception = ex


@pytest.fixture(scope="session", autouse=True)
def cluster(
    request, log_cli_level, record_testsuite_property, set_live_must_gather_images
):
    """
    This fixture initiates deployment for both OCP and OCS clusters.
    Specific platform deployment classes will handle the fine details
    of action
    """
    log.info(f"All logs located at {ocsci_log_path()}")

    teardown = ocsci_config.RUN["cli_params"]["teardown"]
    deploy = ocsci_config.RUN["cli_params"]["deploy"]
    if teardown or deploy:
        for index in range(ocsci_config.nclusters):
            with config.RunWithConfigContext(index):
                # Let get initiated deployer for each cluster here to be sure all necesary
                # values are propagated to all clusters configs
                DEPLOYERS[config.ENV_DATA["cluster_name"]] = (
                    dep_factory.DeploymentFactory().get_deployment()
                )
        deployer = DEPLOYERS[config.ENV_DATA["cluster_name"]]

    # Add a finalizer to teardown the cluster after test execution is finished
    if teardown:

        def cluster_teardown_finalizer():
            # If KMS is configured, clean up the backend resources
            # we are doing it before OCP cleanup
            if ocsci_config.DEPLOYMENT.get("kms_deployment"):
                try:
                    kms = KMS.get_kms_deployment()
                    kms.cleanup()
                except Exception as ex:
                    log.error(f"Failed to cleanup KMS. Exception is: {ex}")
            if ocsci_config.MULTICLUSTER.get("acm_cluster"):
                try:
                    from ocs_ci.utility.aws import AWS

                    thanos_bucket_name = (
                        f"dr-thanos-bucket-{config.ENV_DATA['cluster_name']}"
                    )
                    AWS().delete_bucket(thanos_bucket_name)
                except Exception as ex:
                    log.error(
                        f"Either failed to delete bucket or bucket doesn't exist {ex}"
                    )
            if ocsci_config.ENV_DATA.get("iscsi_setup", False):
                try:
                    iscsi_teardown()
                except Exception as ex:
                    log.error(f"Failed to teardown iSCSI: {ex}")
            # Destroy AWS HCP hosted clusters before the management cluster.
            # This terminates EC2 worker instances, cleans up VPCs, IAM roles,
            # peering connections, and HostedCluster CRs.
            try:
                if ocsci_config.ENV_DATA["cluster_type"] == constants.HCI_PROVIDER:
                    if not destroy_aws_hcp_clusters():
                        log.error(
                            "!!!!! Cluster teardown failed. Delete manually !!!!!"
                        )
            except Exception as ex:
                log.error(f"Failed to destroy AWS HCP clusters: {ex}")
            deployer.destroy_cluster(log_cli_level)

        request.addfinalizer(cluster_teardown_finalizer)
        log.info("Will teardown cluster because --teardown was provided")

    # Download client
    if ocsci_config.DEPLOYMENT["skip_download_client"]:
        log.info("Skipping client download")
    else:
        force_download = (
            ocsci_config.RUN["cli_params"].get("deploy")
            and ocsci_config.DEPLOYMENT["force_download_client"]
        )
        get_openshift_client(force_download=force_download)

    multi_arch = ocsci_config.ENV_DATA.get("multi_arch")
    if ocsci_config.ENV_DATA.get("early_testing") or multi_arch:
        release_img = ocsci_config.ENV_DATA.get("release_img")
        if not release_img and ocsci_config.ENV_DATA.get("multi_arch"):
            release_img = get_latest_ocp_multi_image()
        if not release_img:
            raise ValueError(
                "No release_img provided in config under ENV_DATA section!"
            )
        log.info(
            f"Running early testing of RHCOS or multi-arch testing with release image: {release_img}"
        )
        # set environment variables for early testing of RHCOS or multi-arch
        os.environ["RELEASE_IMG"] = release_img
        os.environ["OPENSHIFT_INSTALL_RELEASE_IMAGE_OVERRIDE"] = release_img

    if deploy:
        # Deploy cluster
        deployer.deploy_cluster(log_cli_level)
    else:
        for index in range(ocsci_config.nclusters):
            with config.RunWithConfigContext(index):
                if ocsci_config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM:
                    ibmcloud.set_region()
                    ibmcloud.login()
    if "cephcluster" not in ocsci_config.RUN.keys():
        check_clusters()
    if not ocsci_config.ENV_DATA["skip_ocs_deployment"] and ocsci_config.RUN.get(
        "cephcluster"
    ):
        record_testsuite_property("rp_ocs_build", get_ocs_build_number())


@pytest.fixture(scope="class")
def environment_checker(request):
    if ocsci_config.RUN["disable_environment_checker"]:
        log.debug("Skipping environment checker")
        return

    node = request.node
    # List of marks for which we will ignore the leftover checker
    marks_to_ignore = [m.mark for m in [deployment, ignore_leftovers]]
    log.info(marks_to_ignore)
    # app labels of resources to be excluded for leftover check
    exclude_labels = [
        constants.must_gather_pod_label,
        constants.S3CLI_APP_LABEL,
        constants.MUST_GATHER_HELPER_LABEL,
    ]

    for mark in node.iter_markers():
        if mark in marks_to_ignore:
            return
        if mark.name == ignore_leftover_label.name:
            exclude_labels.extend(list(mark.args))

    # Check platform support - skip environment checker for unsupported platforms
    if ocsci_config.ENV_DATA["platform"] in {
        constants.FUSIONAAS_PLATFORM,
        constants.HCI_BAREMETAL,
        constants.HCI_VSPHERE,
    }:
        log.error(
            "Environment checker is NOT IMPLEMENTED for Fusion service and provider/client hci setup."
            "This needs to be updated"
        )
        return

    # Check for consumer_env_check marker
    consumer_env_check_mark = request.node.get_closest_marker("consumer_env_check")

    # If test is marked with @consumer_env_check, run environment checking on consumer
    if ocsci_config.multicluster and consumer_env_check_mark:
        # Save current cluster context for restoration after cleanup
        # Finalizers run in LIFO order, so register restoration first so it runs last
        saved_cluster_index = ocsci_config.cur_index

        def restore_context_finalizer():
            """
            Restore cluster context after all cleanup (environment POST state
            capture and factory finalizers) completes.
            """
            if saved_cluster_index is not None:
                ocsci_config.switch_ctx(saved_cluster_index)
                log.info(
                    f"Restored cluster context to index {saved_cluster_index} "
                    "after environment checker cleanup"
                )

        request.addfinalizer(restore_context_finalizer)

        # Create finalizer that ensures we're on consumer before capturing POST state
        def environment_finalizer():
            ocsci_config.switch_to_consumer()
            log.info(
                "Switched to consumer cluster for environment checker finalizer "
                "(capturing POST state)"
            )
            get_status_after_execution(exclude_labels=exclude_labels)

        request.addfinalizer(environment_finalizer)

        # Switch to consumer cluster for environment checking
        ocsci_config.switch_to_consumer()
        log.info(
            "Switched to consumer cluster for environment checker "
            "(test class has @consumer_env_check marker)"
        )
        get_status_before_execution(exclude_labels=exclude_labels)
    else:
        # No marker - run environment checking on current cluster (provider)
        request.addfinalizer(
            lambda: get_status_after_execution(exclude_labels=exclude_labels)
        )
        get_status_before_execution(exclude_labels=exclude_labels)


@pytest.fixture(scope="class")
def resource_checker(request):
    if not ocsci_config.RUN["resource_checker"]:
        log.debug("Skipping resource checker")
        return

    create_resource_dct()
    node = request.node
    # List of marks for which we will ignore the leftover checker
    marks_to_ignore = [m.mark for m in [deployment, ignore_leftovers]]
    # app labels of resources to be excluded for leftover check
    exclude_labels = [
        constants.must_gather_pod_label,
        constants.S3CLI_APP_LABEL,
        constants.MUST_GATHER_HELPER_LABEL,
    ]
    for mark in node.iter_markers():
        if mark in marks_to_ignore:
            return
        if mark.name == ignore_leftover_label.name:
            exclude_labels.extend(list(mark.args))
    if ocsci_config.ENV_DATA["platform"] in {
        constants.FUSIONAAS_PLATFORM,
        constants.HCI_BAREMETAL,
        constants.HCI_VSPHERE,
    }:
        log.error(
            "Resource checker is NOT IMPLEMENTED for Fusion service and provider/client hci setup."
            "This needs to be updated"
        )
    else:
        request.addfinalizer(
            lambda: get_environment_status_after_execution(
                exclude_labels=exclude_labels
            )
        )


@pytest.fixture(scope="session")
def log_cli_level(pytestconfig):
    """
    Retrieves the log_cli_level set in pytest.ini

    Returns:
        str: log_cli_level set in pytest.ini or DEBUG if not set

    """
    return pytestconfig.getini("log_cli_level") or "DEBUG"


@pytest.fixture(scope="session", autouse=True)
def cluster_load(
    request,
    project_factory_session,
    pvc_factory_session,
    service_account_factory_session,
    pod_factory_session,
    threading_lock,
):
    """
    Run IO during the test execution
    """
    cl_load_obj = None
    io_in_bg = ocsci_config.RUN.get("io_in_bg")
    log_utilization = ocsci_config.RUN.get("log_utilization")
    io_load = ocsci_config.RUN.get("io_load")
    cluster_load_error_msg = (
        "Cluster load might not work correctly during this run, because "
        "it failed with an exception: %s"
    )

    # IO load should not happen during deployment
    deployment_test = (
        True if ("deployment" in request.node.items[0].location[0]) else False
    )
    from ocs_ci.ocs import cluster_load

    if io_in_bg and not deployment_test:
        io_load = int(io_load) * 0.01
        log.info(wrap_msg("Tests will be running while IO is in the background"))
        log.info(
            "Start running IO in the background. The amount of IO that "
            "will be written is going to be determined by the cluster "
            "capabilities according to its limit"
        )
        try:
            cl_load_obj = ClusterLoad(
                project_factory=project_factory_session,
                sa_factory=service_account_factory_session,
                pvc_factory=pvc_factory_session,
                pod_factory=pod_factory_session,
                target_percentage=io_load,
                threading_lock=threading_lock,
            )
            cl_load_obj.reach_cluster_load_percentage()
        except Exception as ex:
            log.error(cluster_load_error_msg, ex)
            cluster_load.cluster_load_error = ex

    if (log_utilization or io_in_bg) and not deployment_test:
        if not cl_load_obj:
            try:
                cl_load_obj = ClusterLoad(threading_lock=threading_lock)
            except Exception as ex:
                log.error(cluster_load_error_msg, ex)
                cluster_load.cluster_load_error = ex

        ocsci_config.RUN["load_status"] = "running"

        def finalizer():
            """
            Stop the thread that executed watch_load()
            """
            cluster_load.finish_cluster_load()

        request.addfinalizer(finalizer)

        def watch_load():
            """
            Watch the cluster load by monitoring the cluster latency.
            Print the cluster utilization metrics every 15 seconds.

            If IOs are running in the test background, dynamically adjust
            the IO load based on the cluster latency.

            """
            while ocsci_config.RUN["load_status"] != "finished":
                time.sleep(20)
                try:
                    cl_load_obj.print_metrics(mute_logs=True)
                    if io_in_bg:
                        if ocsci_config.RUN["load_status"] == "running":
                            cl_load_obj.adjust_load_if_needed()
                        elif ocsci_config.RUN["load_status"] == "to_be_paused":
                            cl_load_obj.reduce_load(pause=True)
                            ocsci_config.RUN["load_status"] = "paused"
                        elif ocsci_config.RUN["load_status"] == "to_be_reduced":
                            cl_load_obj.reduce_load(pause=False)
                            ocsci_config.RUN["load_status"] = "reduced"
                        elif ocsci_config.RUN["load_status"] == "to_be_resumed":
                            cl_load_obj.resume_load()
                            ocsci_config.RUN["load_status"] = "running"

                # Any type of exception should be caught and we should continue.
                # We don't want any test to fail
                except Exception as ex:
                    log.error(f"Cluster load hit an exception: {ex}")
                    continue

        cluster_load.cluster_load_thread = threading.Thread(
            target=watch_load, daemon=True
        )
        cluster_load.cluster_load_thread.start()


def resume_cluster_load_implementation():
    """
    Resume cluster load implementation

    """
    ocsci_config.RUN["load_status"] = "to_be_resumed"
    try:
        for load_status in TimeoutSampler(300, 3, ocsci_config.RUN.get, "load_status"):
            if load_status == "running":
                break
    except TimeoutExpiredError:
        log.error("Cluster load was not resumed successfully")


def reduce_cluster_load_implementation(request, pause, resume=True):
    """
    Pause/reduce the background cluster load

    Args:
        pause (bool): True for completely pausing the cluster load, False for reducing it by 50%
        resume (bool): True for resuming the cluster load upon teardown, False for not resuming

    """
    if ocsci_config.RUN.get("io_in_bg"):

        def finalizer():
            """
            Resume the cluster load

            """
            if resume:
                resume_cluster_load_implementation()

        request.addfinalizer(finalizer)

        ocsci_config.RUN["load_status"] = "to_be_paused" if pause else "to_be_reduced"
        try:
            for load_status in TimeoutSampler(
                300, 3, ocsci_config.RUN.get, "load_status"
            ):
                if load_status in ["paused", "reduced"]:
                    # Wait for 45 seconds for cluster load to pause/reduce effectively
                    wait_time = 45
                    log.info(
                        f"Waiting for {wait_time} seconds for cluster load to"
                        " pause/reduce..."
                    )
                    time.sleep(wait_time)
                    break
        except TimeoutExpiredError:
            log.error(
                f"Cluster load was not {'paused' if pause else 'reduced'} successfully"
            )


@pytest.fixture()
def pause_cluster_load(request):
    """
    Pause the background cluster load without resuming it

    """
    reduce_cluster_load_implementation(request=request, pause=True, resume=False)


@pytest.fixture()
def resume_cluster_load(request):
    """
    Resume the background cluster load

    """
    if ocsci_config.RUN.get("io_in_bg"):

        def finalizer():
            """
            Resume the cluster load

            """
            resume_cluster_load_implementation()

        request.addfinalizer(finalizer)


@pytest.fixture()
def pause_and_resume_cluster_load(request):
    """
    Pause the background cluster load and resume it in teardown to the original load value

    """
    reduce_cluster_load_implementation(request=request, pause=True)


@pytest.fixture()
def reduce_and_resume_cluster_load(request):
    """
    Reduce the background cluster load to be 50% of what it is and resume the load in teardown
    to the original load value

    """
    reduce_cluster_load_implementation(request=request, pause=False)


@pytest.fixture(
    params=[
        pytest.param({"interface": constants.CEPHBLOCKPOOL}),
        pytest.param({"interface": constants.CEPHFILESYSTEM}),
    ],
    ids=["RBD", "CephFS"],
)
def interface_iterate(request):
    """
    Iterate over interfaces - CephBlockPool and CephFileSystem

    """
    return request.param["interface"]


@pytest.fixture(scope="class")
def multi_pvc_factory_class(project_factory_class, pvc_factory_class):
    return multi_pvc_factory_fixture(project_factory_class, pvc_factory_class)


@pytest.fixture(scope="session")
def multi_pvc_factory_session(project_factory_session, pvc_factory_session):
    return multi_pvc_factory_fixture(project_factory_session, pvc_factory_session)


@pytest.fixture(scope="function")
def multi_pvc_factory(project_factory, pvc_factory):
    return multi_pvc_factory_fixture(project_factory, pvc_factory)


def multi_pvc_factory_fixture(project_factory, pvc_factory):
    """
    Create a Persistent Volume Claims factory. Calling this fixture creates a
    set of new PVCs. Options for PVC creation based on provided assess modes:
    1. For each PVC, choose random value from the list of access modes
    2. Create PVCs based on the specified distribution number of access modes.
       Create sets of PVCs based on the order of access modes.
    3. Create PVCs based on the specified distribution number of access modes.
       The order of PVC creation is independent of access mode.
    """

    def factory(
        interface=constants.CEPHBLOCKPOOL,
        project=None,
        storageclass=None,
        size=None,
        access_modes=None,
        access_modes_selection="distribute_sequential",
        access_mode_dist_ratio=None,
        status=constants.STATUS_BOUND,
        num_of_pvc=1,
        wait_each=False,
        timeout=60,
    ):
        """
        Args:
            interface (str): CephBlockPool or CephFileSystem. This decides
                whether a RBD based or CephFS resource is created.
                RBD is default.
            project (object): ocs_ci.ocs.resources.ocs.OCS instance
                of 'Project' kind.
            storageclass (object): ocs_ci.ocs.resources.ocs.OCS instance
                of 'StorageClass' kind.
            size (int): The requested size for the PVC
            access_modes (list): List of access modes. One of the access modes
                will be chosen for creating each PVC. If not specified,
                ReadWriteOnce will be selected for all PVCs. To specify
                volume mode, append volume mode in the access mode name
                separated by '-'.
                eg: ['ReadWriteOnce', 'ReadOnlyMany', 'ReadWriteMany',
                'ReadWriteMany-Block']
            access_modes_selection (str): Decides how to select accessMode for
                each PVC from the options given in 'access_modes' list.
                Values are 'select_random', 'distribute_random'
                'select_random' : While creating each PVC, one access mode will
                    be selected from the 'access_modes' list.
                'distribute_random' : The access modes in the list
                    'access_modes' will be distributed based on the values in
                    'distribute_ratio' and the order in which PVCs are created
                    will not be based on the access modes. For example, 1st and
                    6th PVC might have same access mode.
                'distribute_sequential' :The access modes in the list
                    'access_modes' will be distributed based on the values in
                    'distribute_ratio' and the order in which PVCs are created
                    will be as sets of PVCs of same assess mode. For example,
                    first set of 10 will be having same access mode followed by
                    next set of 13 with a different access mode.
            access_mode_dist_ratio (list): Contains the number of PVCs to be
                created for each access mode. If not specified, the given list
                of access modes will be equally distributed among the PVCs.
                eg: [10,12] for num_of_pvc=22 and
                access_modes=['ReadWriteOnce', 'ReadWriteMany']
            status (str): If provided then factory waits for object to reach
                desired state.
            num_of_pvc(int): Number of PVCs to be created
            wait_each(bool): True to wait for each PVC to be in status 'status'
                before creating next PVC, False otherwise
            timeout(int): Time in seconds to wait

        Returns:
            list: objects of PVC class.
        """
        pvc_list = []
        if wait_each:
            status_tmp = status
        else:
            status_tmp = ""

        project = project or project_factory()
        storageclass = storageclass or helpers.default_storage_class(
            interface_type=interface
        )

        access_modes = access_modes or [constants.ACCESS_MODE_RWO]

        access_modes_list = []
        if access_modes_selection == "select_random":
            for _ in range(num_of_pvc):
                mode = random.choice(access_modes)
                access_modes_list.append(mode)

        else:
            if not access_mode_dist_ratio:
                num_of_modes = len(access_modes)
                dist_val = floor(num_of_pvc / num_of_modes)
                access_mode_dist_ratio = [dist_val] * num_of_modes
                access_mode_dist_ratio[-1] = dist_val + (num_of_pvc % num_of_modes)
            zipped_share = list(zip(access_modes, access_mode_dist_ratio))
            for mode, share in zipped_share:
                access_modes_list.extend([mode] * share)

        if access_modes_selection == "distribute_random":
            random.shuffle(access_modes_list)

        for access_mode in access_modes_list:
            if "-" in access_mode:
                access_mode, volume_mode = access_mode.split("-")
            else:
                volume_mode = ""
            pvc_obj = pvc_factory(
                interface=interface,
                project=project,
                storageclass=storageclass,
                size=size,
                access_mode=access_mode,
                status=status_tmp,
                volume_mode=volume_mode,
            )
            pvc_list.append(pvc_obj)
            pvc_obj.project = project
        if status and not wait_each:
            for pvc_obj in pvc_list:
                helpers.wait_for_resource_state(pvc_obj, status, timeout=timeout)
        return pvc_list

    return factory


@pytest.fixture(scope="function")
def memory_leak_function(request):
    """
    Function to start Memory leak thread which will be executed parallel with test run
    Memory leak data will be captured in all worker nodes for ceph-osd process
    Data will be appended in /tmp/(worker)-top-output.txt file for each worker
    During teardown created tmp files will be deleted

    Usage:
        test_case(.., memory_leak_function):
            .....
            median_dict = helpers.get_memory_leak_median_value()
            .....
            TC execution part, memory_leak_fun will capture data
            ....
            helpers.memory_leak_analysis(median_dict)
            ....
    """

    def finalizer():
        """
        Finalizer to stop memory leak data capture thread and cleanup the files
        """
        set_flag_status("terminated")
        try:
            for status in TimeoutSampler(90, 3, get_flag_status):
                if status == "terminated":
                    break
        except TimeoutExpiredError:
            log.warning(
                "Background test execution still in progress before"
                "memory leak thread terminated"
            )
        if thread:
            thread.join()
        log_path = ocsci_log_path()
        for worker in node.get_worker_nodes():
            if os.path.exists(f"/tmp/{worker}-top-output.txt"):
                copyfile(
                    f"/tmp/{worker}-top-output.txt",
                    f"{log_path}/{worker}-top-output.txt",
                )
                os.remove(f"/tmp/{worker}-top-output.txt")
        log.info("Memory leak capture has stopped")

    request.addfinalizer(finalizer)

    temp_file = tempfile.NamedTemporaryFile(
        mode="w+", prefix="test_status", delete=False
    )

    def get_flag_status():
        with open(temp_file.name, "r") as t_file:
            return t_file.readline()

    def set_flag_status(value):
        with open(temp_file.name, "w") as t_file:
            t_file.writelines(value)

    set_flag_status("running")

    def run_memory_leak_in_bg():
        """
        Function to run memory leak in background thread
        Memory leak data is written in below format
        date time PID USER PR NI VIRT RES SHR S %CPU %MEM TIME+ COMMAND
        """
        oc = ocp.OCP(namespace=ocsci_config.ENV_DATA["cluster_namespace"])
        while get_flag_status() == "running":
            for worker in node.get_worker_nodes():
                filename = f"/tmp/{worker}-top-output.txt"
                top_cmd = (
                    "debug"
                    f" nodes/{worker} --to-namespace=default --"
                    " chroot /host top -n 2 b"
                )
                with open("/tmp/file.txt", "w+") as temp:
                    temp.write(
                        str(oc.exec_oc_cmd(command=top_cmd, out_yaml_format=False))
                    )
                    temp.seek(0)
                    for line in temp:
                        if line.__contains__("ceph-osd"):
                            with open(filename, "a+") as f:
                                f.write(str(datetime.now()))
                                f.write(" ")
                                f.write(line)

    log.info("Start memory leak data capture in the test background")
    thread = threading.Thread(target=run_memory_leak_in_bg)
    thread.start()


@pytest.fixture()
def aws_obj():
    """
    Initialize AWS instance

    Returns:
        AWS: An instance of AWS class

    """
    aws_obj = aws.AWS()
    return aws_obj


@pytest.fixture()
def ec2_instances(request, aws_obj):
    """
    Get cluster instances

    Returns:
        dict: The ID keys and the name values of the instances

    """
    # Get all cluster nodes objects
    nodes = node.get_node_objs()

    # Get the cluster nodes ec2 instances
    ec2_instances = aws.get_instances_ids_and_names(nodes)
    assert (
        ec2_instances
    ), f"Failed to get ec2 instances for node {[n.name for n in nodes]}"

    def finalizer():
        """
        Make sure all instances are running
        """
        # Getting the instances that are in status 'stopping' (if there are any), to wait for them to
        # get to status 'stopped' so it will be possible to start them
        stopping_instances = {
            key: val
            for key, val in ec2_instances.items()
            if (aws_obj.get_instances_status_by_id(key) == constants.INSTANCE_STOPPING)
        }

        # Waiting fot the instances that are in status 'stopping'
        # (if there are any) to reach 'stopped'
        if stopping_instances:
            for stopping_instance in stopping_instances:
                instance = aws_obj.get_ec2_instance(stopping_instance.key())
                instance.wait_until_stopped()
        stopped_instances = {
            key: val
            for key, val in ec2_instances.items()
            if (aws_obj.get_instances_status_by_id(key) == constants.INSTANCE_STOPPED)
        }

        # Start the instances
        if stopped_instances:
            aws_obj.start_ec2_instances(instances=stopped_instances, wait=True)

    request.addfinalizer(finalizer)

    return ec2_instances


@pytest.fixture(scope="session")
def cld_mgr(request):
    """
    Returns a cloud manager instance that'll be used throughout the session

    Returns:
        CloudManager: A CloudManager resource

    """
    cld_mgr = CloudManager()

    def finalizer():
        for client in vars(cld_mgr):
            try:
                getattr(cld_mgr, client).secret.delete()
            except AttributeError:
                log.info(f"{client} secret not found")

    request.addfinalizer(finalizer)

    return cld_mgr


@pytest.fixture()
def rgw_obj(request):
    return rgw_obj_fixture(request)


@pytest.fixture(scope="session")
def rgw_obj_session(request):
    return rgw_obj_fixture(request)


def rgw_obj_fixture(request):
    """
    Returns an RGW resource that represents RGW in the cluster

    Returns:
        RGW: An RGW resource
    """
    rgw_deployments = get_deployments_having_label(
        label=constants.RGW_APP_LABEL,
        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
    )
    try:
        storageclass = OCP(
            kind=constants.STORAGECLASS,
            namespace=ocsci_config.ENV_DATA["cluster_namespace"],
            resource_name=constants.DEFAULT_EXTERNAL_MODE_STORAGECLASS_RGW,
        ).get()
    except CommandFailed:
        storageclass = None

    if rgw_deployments or storageclass:
        return RGW()
    else:
        return None


@pytest.fixture()
def rgw_deployments(request):
    """
    Return RGW deployments or skip the test.

    """
    rgw_deployments = get_deployments_having_label(
        label=constants.RGW_APP_LABEL,
        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
    )
    if rgw_deployments:
        # Force-skipping in case of IBM Cloud -
        # https://github.com/red-hat-storage/ocs-ci/issues/3863
        if ocsci_config.ENV_DATA["platform"].lower() == constants.IBMCLOUD_PLATFORM:
            pytest.skip(
                "RGW deployments were found, but test will be skipped because of"
                " BZ1926831"
            )
        return rgw_deployments
    else:
        pytest.skip("There is no RGW deployment available for this test.")


@pytest.fixture()
def mcg_obj(request):
    return mcg_obj_fixture(request)


@pytest.fixture(scope="session")
def mcg_obj_session(request):
    return mcg_obj_fixture(request)


def mcg_obj_fixture(request, *args, **kwargs):
    """
    Returns an MCG resource that's connected to the S3 endpoint

    Returns:
        MCG: An MCG resource
    """
    if ocsci_config.ENV_DATA["platform"].lower() in constants.MANAGED_SERVICE_PLATFORMS:
        log.warning("As openshift dedicated is used, no MCG resource is returned")
        return None

    mcg_obj = MCG(*args, **kwargs)

    def finalizer():
        if ocsci_config.ENV_DATA["platform"].lower() == "aws":
            mcg_obj.cred_req_obj.delete()

    if kwargs.get("create_aws_creds"):
        request.addfinalizer(finalizer)

    return mcg_obj


@pytest.fixture(scope="session")
def awscli_pod_session(request):
    return awscli_pod_fixture(request, scope_name="session")


@pytest.fixture(scope="session")
def awscli_pod(request, awscli_pod_session):
    # Used as a legacy fixture for backwards compatibility
    # with tests who rely on the function-scope
    # without the need for a wide refactor
    return awscli_pod_session


@pytest.fixture(scope="session")
def awscli_pod_client_session(
    request, project_factory_session, service_account_factory_session
):
    """
    Creates a new AWSCLI pod for relaying commands on a client cluster.

    Args:
        scope_name (str): The name of the fixture's scope,
        used for giving a descriptive name to the pod and configmap

    Returns:
        pod: A pod running the AWS CLI
        int: Index of client cluster where the awscli pod is running

    """
    original_cluster = ocsci_config.cluster_ctx.MULTICLUSTER["multicluster_index"]
    ocsci_config.switch_to_consumer()
    log.info(
        f"Creating namespace {constants.AWSCLI_NAMESPACE} on client for aws cli pod"
    )
    project = project_factory_session(constants.AWSCLI_NAMESPACE)
    log.info("Creating service account on client for aws cli pod")
    sa = service_account_factory_session(project=project)
    client_cluster = ocsci_config.cluster_ctx.MULTICLUSTER["multicluster_index"]
    ocsci_config.switch_ctx(original_cluster)

    def _create_awscli_pod():
        ocsci_config.switch_ctx(client_cluster)
        log.info(f"Switched to client with index {client_cluster}")
        awscli_pod = create_awscli_pod(
            namespace=constants.AWSCLI_NAMESPACE, service_account=sa.name
        )
        ocsci_config.switch_ctx(original_cluster)
        log.info(f"Switched to provider with index {original_cluster}")
        return awscli_pod

    def _awscli_pod_cleanup():
        ocsci_config.switch_ctx(client_cluster)
        log.info(f"Switched to client with index {client_cluster}")
        awscli_pod_cleanup(namespace=constants.AWSCLI_NAMESPACE)
        ocsci_config.switch_ctx(original_cluster)
        log.info(f"Switched to provider with index {original_cluster}")

    request.addfinalizer(_awscli_pod_cleanup)

    log.info("Cleaning up any previous AWS CLI resources on client")
    _awscli_pod_cleanup()
    return _create_awscli_pod(), client_cluster


def awscli_pod_fixture(request, scope_name):
    """
    Creates a new AWSCLI pod for relaying commands

    Args:
        scope_name (str): The name of the fixture's scope,
        used for giving a descriptive name to the pod and configmap

    Returns:
        pod: A pod running the AWS CLI

    """
    project = f"s3cli-{get_random_str()}"
    ocp_obj = ocp.OCP(kind="namespace", namespace=project)

    def delete_project(namespace):
        if "openshift" not in namespace:
            ocp_obj.delete_project(project)

    request.addfinalizer(lambda: delete_project(namespace=project))
    request.addfinalizer(lambda: awscli_pod_cleanup(namespace=project))

    ocp_obj.new_project(project)

    # Ignore potential letover on teardown
    ocp_obj.add_label(resource_name=project, label=constants.S3CLI_APP_LABEL)

    ocp.switch_to_default_rook_cluster_project()
    return create_awscli_pod(scope_name, project)


@pytest.fixture(scope="session")
def scale_cli_pod(request):
    return scale_cli_fixture(request, scope_name="session")


def scale_cli_fixture(request, scope_name):
    """
    Creates AWSCLI pod for relaying commands which consists of
    thousands of directories consisting millions of objects under large_objects/
    Args:
        scope_name (str): The name of the fixture's scope,
        used for giving a descriptive name to the pod and configmap

    Returns:
        pod: A pod running the AWS CLI and consisting of large number of objects
    """
    # Create the service-ca configmap to be mounted upon pod creation
    service_ca_data = templating.load_yaml(constants.SCALECLI_SERVICE_CA_YAML)
    service_ca_configmap_name = create_unique_resource_name(
        constants.SCALECLI_SERVICE_CA_CM_NAME, scope_name
    )
    service_ca_data["metadata"]["name"] = service_ca_configmap_name
    log.info("Trying to create the SCALE CLI service CA")
    service_ca_configmap = helpers.create_resource(**service_ca_data)

    # create scale-cli pod
    pod_dict_path = constants.SCALECLI_POD_YAML
    scalecli_pod_dict = templating.load_yaml(pod_dict_path)
    scalecli_pod_dict["spec"]["volumes"][0]["configMap"][
        "name"
    ] = service_ca_configmap_name
    scalecli_pod_name = create_unique_resource_name("scale-cli", scope_name)
    scalecli_pod_dict["metadata"]["name"] = scalecli_pod_name

    update_container_with_mirrored_image(scalecli_pod_dict)
    update_container_with_proxy_env(scalecli_pod_dict)

    scalecli_pod_obj = Pod(**scalecli_pod_dict)
    assert scalecli_pod_obj.create(
        do_reload=True
    ), f"Failed to create pod {scalecli_pod_name}"
    OCP(
        namespace=ocsci_config.ENV_DATA["cluster_namespace"], kind="ConfigMap"
    ).wait_for_resource(
        resource_name=service_ca_configmap.name, column="DATA", condition="1"
    )
    helpers.wait_for_resource_state(
        scalecli_pod_obj, constants.STATUS_RUNNING, timeout=600
    )
    scalecli_pod_obj.exec_cmd_on_pod(
        f"cp {constants.SERVICE_CA_CRT_AWSCLI_PATH} {constants.AWSCLI_CA_BUNDLE_PATH}"
    )

    def scalecli_pod_cleanup():
        scalecli_pod_obj.delete()
        service_ca_configmap.delete()

    request.addfinalizer(scalecli_pod_cleanup)

    return scalecli_pod_obj


@pytest.fixture(scope="session")
def javasdk_pod_session(request):
    return javasdk_pod_fixture(request, scope_name="session")


def javasdk_pod_fixture(request, scope_name):
    """
    Creates a new javasdk pod for executing s3 commands through java application
    """
    javas3_pod_dict = templating.load_yaml(constants.JAVA_SDK_S3_POD_YAML)
    javas3_pod_name = create_unique_resource_name(constants.JAVAS3_POD_NAME, scope_name)
    javas3_pod_dict["metadata"]["name"] = javas3_pod_name
    javas3_pod_dict["metadata"]["namespace"] = ocsci_config.ENV_DATA[
        "cluster_namespace"
    ]
    update_container_with_mirrored_image(javas3_pod_dict)
    update_container_with_proxy_env(javas3_pod_dict)
    if config.DEPLOYMENT.get("ipv6"):
        if "containers" in javas3_pod_dict["spec"]:
            container = javas3_pod_dict["spec"]["containers"][0]
        else:
            container = javas3_pod_dict["spec"]["template"]["spec"]["containers"][0]
        if "env" not in container:
            container["env"] = []
        container["env"].append(
            {"name": "MAVEN_OPTS", "value": "-Djava.net.preferIPv6Addresses=true"}
        )
    javas3_pod_obj = Pod(**javas3_pod_dict)

    assert javas3_pod_obj.create(do_reload=True), f"Failed to create {javas3_pod_name}"
    helpers.wait_for_resource_state(javas3_pod_obj, constants.STATUS_RUNNING)

    # push java code to the pod created
    java_src_code_path = constants.JAVA_SRC_CODE_PATH
    target_path = "/app/"
    assert javas3_pod_obj.copy_to_pod_rsync(
        src_path=java_src_code_path, target_path=target_path
    ), "Failed to copy java source code!!"

    def _javas3_pod_cleanup():
        javas3_pod_obj.delete()

    request.addfinalizer(_javas3_pod_cleanup)

    return javas3_pod_obj


@pytest.fixture(scope="session")
def nb_stress_cli_pods(request):
    """
    A session scoped fixture to create stress cli pod

    """
    return nb_stress_cli_pod_fixture(request, scope_name="session")


def nb_stress_cli_pod_fixture(request, scope_name):
    """
    Creates AWS cli pod with object data specific to stress testing

    Args:
        request: request object
        scope_name: scope of the calling fixture used for giving a
        descriptive name to the pod and configmap

    Returns:
        Pod(): Pod object representing stress cli pod

    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        namespace = ocsci_config.ENV_DATA["cluster_namespace"]
        # Create the service-ca configmap to be mounted upon pod creation
        service_ca_data = templating.load_yaml(constants.STRESS_CLI_SERVICE_CA_YAML)
        resource_type = scope_name or "caconfigmap"
        service_ca_configmap_name = create_unique_resource_name(
            constants.STRESSCLI_SERVICE_CA_CM_NAME, resource_type
        )
        service_ca_data["metadata"]["name"] = service_ca_configmap_name
        service_ca_data["metadata"]["namespace"] = namespace
        s3cli_label_k, s3cli_label_v = constants.STRESS_CLI_APP_LABEL.split("=")
        service_ca_data["metadata"]["labels"] = {s3cli_label_k: s3cli_label_v}

        log.info(
            "Creating the Stress CLI StatefulSet manifest (before service-ca ConfigMap)"
        )
        stress_cli_sts_dict = templating.load_yaml(constants.STRESS_CLI_STS_YAML)
        stress_cli_sts_dict["spec"]["template"]["spec"]["volumes"][0]["configMap"][
            "name"
        ] = service_ca_configmap_name
        stress_cli_sts_dict["metadata"]["namespace"] = namespace
        try_embed_rgw_ca_pem_in_mcg_cli_resources(service_ca_data, stress_cli_sts_dict)

        log.info("Trying to create the Stress CLI service CA")
        service_ca_configmap = create_resource(**service_ca_data)
        OCP(namespace=namespace, kind="ConfigMap").wait_for_resource(
            resource_name=service_ca_configmap.name, column="DATA", condition="1"
        )

        update_container_with_mirrored_image(stress_cli_sts_dict)
        update_container_with_proxy_env(stress_cli_sts_dict)
        stress_cli_sts_obj = create_resource(**stress_cli_sts_dict)

        log.info("Verifying the AWS CLI StatefulSet is running")
        assert stress_cli_sts_obj, "Failed to create S3CLI STS"

        wait_for_pods_by_label_count(
            constants.STRESS_CLI_APP_LABEL, expected_count=2, namespace=namespace
        )
        stress_cli_pod_objs = retry(IndexError, tries=3, delay=15)(
            lambda: [
                Pod(**pod_info)
                for pod_info in get_pods_having_label(
                    constants.STRESS_CLI_APP_LABEL, namespace
                )
            ]
        )()
        for pod_obj in stress_cli_pod_objs:
            wait_for_resource_state(pod_obj, constants.STATUS_RUNNING, timeout=180)

            pod_obj.exec_cmd_on_pod(
                f"cp {constants.SERVICE_CA_CRT_AWSCLI_PATH} {constants.AWSCLI_CA_BUNDLE_PATH}"
            )

            if storagecluster_independent_check() and ocsci_config.EXTERNAL_MODE.get(
                "rgw_secure"
            ):
                log.info("Concatenating the RGW CA to the Stress CLI pod's CA bundle")
                if ocsci_config.EXTERNAL_MODE.get("embedded_external_rgw_ca_pem"):
                    pod_obj.exec_cmd_on_pod(
                        f"bash -c 'cat {constants.EXTERNAL_RGW_CA_CONTAINER_PATH} >> "
                        f"{constants.AWSCLI_CA_BUNDLE_PATH}'"
                    )
                elif ocsci_config.EXTERNAL_MODE.get("rgw_cert_ca"):
                    pod_obj.exec_cmd_on_pod(
                        f"bash -c 'wget -O - {ocsci_config.EXTERNAL_MODE['rgw_cert_ca']} >> "
                        f"{constants.AWSCLI_CA_BUNDLE_PATH}'"
                    )
                else:
                    log.warning(
                        "rgw_secure is set but neither embedded RGW CA nor rgw_cert_ca URL is available"
                    )

    def cleanup():
        """
        Clean up the Stress CLI resources

        """

        log.info("Deleting the Stress CLI STS")
        stress_cli_sts_obj.delete()

        log.info("Deleting the Stress CLI configmap")
        service_ca_configmap.delete()

    request.addfinalizer(cleanup)
    return stress_cli_pod_objs


@pytest.fixture()
def stress_test_directory_setup(request, nb_stress_cli_pods):
    """
    Setup test directories on noobaa stress CLI pod

    """
    return test_directory_setup_fixture(request, nb_stress_cli_pods[1])


@pytest.fixture()
def test_directory_setup(request, awscli_pod_session):
    return test_directory_setup_fixture(request, awscli_pod_session)


def test_directory_setup_fixture(request, awscli_pod_session):
    origin_dir, result_dir = setup_pod_directories(
        awscli_pod_session, ["origin", "result"]
    )
    SetupDirs = namedtuple("SetupDirs", "origin_dir, result_dir")

    def dir_cleanup():
        test_name = get_current_test_name()
        awscli_pod_session.exec_cmd_on_pod(command=f"rm -rf {test_name}")

    request.addfinalizer(dir_cleanup)

    return SetupDirs(origin_dir=origin_dir, result_dir=result_dir)


@pytest.fixture()
def nodes():
    """
    Return an instance of the relevant platform nodes class
    (e.g. AWSNodes, VMWareNodes) to be later used in the test
    for nodes related operations, like nodes restart,
    detach/attach volume, etc.

    """
    factory = platform_nodes.PlatformNodesFactory()
    nodes = factory.get_nodes_platform()
    return nodes


@pytest.fixture()
def nodes_multicluster():
    """
    Return a list of instances of the relevant platform nodes class
    (e.g. AWSNodes, VMWareNodes) to be later used in the test
    for nodes related operations, like nodes restart,
    detach/attach volume, etc. Useful in multicluster scenarios.

    """
    factory = platform_nodes.PlatformNodesFactory()
    nodes_multicluster = []
    for cluster in range(ocsci_config.nclusters):
        ocsci_config.switch_ctx(cluster)
        nodes = factory.get_nodes_platform()
        nodes_multicluster.append(nodes)
    return nodes_multicluster


@pytest.fixture()
def uploaded_objects(request, mcg_obj, awscli_pod, verify_rgw_restart_count):
    return uploaded_objects_fixture(
        request, mcg_obj, awscli_pod, verify_rgw_restart_count
    )


@pytest.fixture(scope="session")
def uploaded_objects_session(
    request, mcg_obj_session, awscli_pod_session, verify_rgw_restart_count_session
):
    return uploaded_objects_fixture(
        request, mcg_obj_session, awscli_pod_session, verify_rgw_restart_count_session
    )


def uploaded_objects_fixture(request, mcg_obj, awscli_pod, verify_rgw_restart_count):
    """
    Deletes all objects that were created as part of the test

    Args:
        mcg_obj (MCG): An MCG object containing the MCG S3 connection
            credentials
        awscli_pod (Pod): A pod running the AWSCLI tools

    Returns:
        list: An empty list of objects

    """

    uploaded_objects_paths = []

    def object_cleanup():
        for uploaded_filename in uploaded_objects_paths:
            log.info(f"Deleting object {uploaded_filename}")
            awscli_pod.exec_cmd_on_pod(
                command=craft_s3_command("rm " + uploaded_filename, mcg_obj),
                secrets=[
                    mcg_obj.access_key_id,
                    mcg_obj.access_key,
                    mcg_obj.s3_internal_endpoint,
                ],
            )

    request.addfinalizer(object_cleanup)
    return uploaded_objects_paths


@pytest.fixture()
def verify_rgw_restart_count(request):
    return verify_rgw_restart_count_fixture(request)


@pytest.fixture(scope="session")
def verify_rgw_restart_count_session(request):
    return verify_rgw_restart_count_fixture(request)


def verify_rgw_restart_count_fixture(request):
    """
    Verifies the RGW restart count at start and end of a test
    """
    if ocsci_config.ENV_DATA["platform"].lower() in constants.ON_PREM_PLATFORMS:
        log.info("Getting RGW pod restart count before executing the test")
        initial_counts = get_rgw_restart_counts()

        def finalizer():
            rgw_pods = get_rgw_pods()
            for rgw_pod in rgw_pods:
                rgw_pod.reload()
            log.info("Verifying whether RGW pods changed after executing the test")
            for rgw_pod in rgw_pods:
                assert rgw_pod.restart_count in initial_counts, "RGW pod restarted"

        request.addfinalizer(finalizer)


@pytest.fixture()
def rgw_bucket_factory(request, rgw_obj):
    if rgw_obj:
        return bucket_factory_fixture(request, rgw_obj=rgw_obj)
    else:
        return None


@pytest.fixture(scope="session")
def rgw_bucket_factory_session(request, rgw_obj_session):
    if rgw_obj_session:
        return bucket_factory_fixture(request, rgw_obj=rgw_obj_session)
    else:
        return None


@pytest.fixture()
def bucket_factory(request, bucket_class_factory, mcg_obj):
    """
    Returns an MCG bucket factory.
    If MCG object not found returns None
    """
    if mcg_obj:
        return bucket_factory_fixture(request, bucket_class_factory, mcg_obj)
    else:
        return None


@pytest.fixture(scope="session")
def bucket_factory_session(request, bucket_class_factory_session, mcg_obj_session):
    """
    Returns a session-scoped MCG bucket factory.
    If session-scoped MCG object not found returns None
    """
    if mcg_obj_session:
        return bucket_factory_fixture(
            request, bucket_class_factory_session, mcg_obj_session
        )
    else:
        return None


def bucket_factory_fixture(
    request,
    bucket_class_factory=None,
    mcg_obj=None,
    rgw_obj=None,
    cluster_context=ocsci_config.RunWithProviderConfigContextIfAvailable,
):
    """
    Create a bucket factory. Calling this fixture creates a new bucket(s).
    For a custom amount, provide the 'amount' parameter.

    ***Please note***
    Creation of buckets by utilizing the S3 interface *does not* support bucketclasses.
    Only OC/CLI buckets can support different bucketclasses.
    By default, all S3 buckets utilize the default bucketclass.

    Args:
        bucket_class_factory: creates a new Bucket Class
        mcg_obj (MCG): An MCG object containing the MCG S3 connection
            credentials
        rgw_obj (RGW): An RGW object
        cluster_context (object): context object in which the bucket will be created.
            Default is provider context.

    """
    created_buckets = []

    def _create_buckets(
        amount=1,
        interface="S3",
        verify_health=True,
        bucketclass=None,
        replication_policy=None,
        *args,
        **kwargs,
    ):
        """
        Creates and deletes all buckets that were created as part of the test

        Args:
            amount (int): The amount of buckets to create
            interface (str): The interface to use for creation of buckets.
                S3 | OC | CLI | NAMESPACE
            verify_Health (bool): Whether to verify the created bucket's health
                post-creation
            bucketclass (dict): A dictionary describing a new
                bucketclass to be created.
                When None, the default bucketclass is used.

        Returns:
            list: A list of s3.Bucket objects, containing all the created
                buckets

        """
        with cluster_context():
            if isinstance(bucketclass, dict):
                interface = bucketclass["interface"]

            current_call_created_buckets = []
            if interface.lower() not in BUCKET_MAP:
                raise RuntimeError(
                    f"Invalid interface type received: {interface}. "
                    f'available types: {", ".join(BUCKET_MAP.keys())}'
                )

            bucketclass = (
                bucketclass
                if bucketclass is None or isinstance(bucketclass, BucketClass)
                else bucket_class_factory(bucketclass)
            )

            for _ in range(amount):
                bucket_name = helpers.create_unique_resource_name(
                    resource_description="bucket", resource_type=interface.lower()
                )
                created_bucket = BUCKET_MAP[interface.lower()](
                    bucket_name,
                    mcg=mcg_obj,
                    rgw=rgw_obj,
                    bucketclass=bucketclass,
                    replication_policy=replication_policy,
                    *args,
                    **kwargs,
                )
                current_call_created_buckets.append(created_bucket)
                created_buckets.append(created_bucket)
                if verify_health:
                    created_bucket.verify_health(
                        timeout=kwargs.pop("timeout") if "timeout" in kwargs else 180,
                        **kwargs,
                    )

        return current_call_created_buckets

    def bucket_cleanup():
        with cluster_context():
            for bucket in created_buckets:
                log.info(f"Cleaning up bucket {bucket.name}")
                try:
                    bucket.delete()
                except ClientError as e:
                    if e.response["Error"]["Code"] == "NoSuchBucket":
                        log.warning(f"{bucket.name} could not be found in cleanup")
                    else:
                        raise
                except Exception as e:
                    log.warning(f"Failed to delete {bucket.name} during cleanup: {e}")

    request.addfinalizer(bucket_cleanup)

    return _create_buckets


@pytest.fixture()
def vector_bucket_factory(
    request, bucket_class_factory, namespace_store_factory, mcg_obj
):
    """
    Returns an MCG vector bucket factory.
    Creates vector buckets with bucketType: vector in additionalConfig.
    Automatically creates filesystem-backed namespacestore (nsfs) and vectorPolicy bucketclass.
    If MCG object not found returns None.

    Prerequisites (auto-created):
        - Filesystem-backed namespacestore (nsfs with 50Gi PVC by default)
        - Bucketclass with vectorPolicy (resource: nsfs, vectorDBType: lance)

    Examples:
        >>> # Create vector bucket with defaults (50Gi PVC)
        >>> vector_buckets = vector_bucket_factory(amount=1)
        >>>
        >>> # Create with custom PVC size
        >>> vector_buckets = vector_bucket_factory(amount=1, pvc_size="100Gi")
        >>>
        >>> # Create with existing bucketclass
        >>> vector_buckets = vector_bucket_factory(amount=1, bucketclass=my_bc)
    """
    if mcg_obj:
        return vector_bucket_factory_fixture(
            request, bucket_class_factory, namespace_store_factory, mcg_obj
        )
    else:
        return None


@pytest.fixture(scope="session")
def vector_bucket_factory_session(
    request,
    bucket_class_factory_session,
    namespace_store_factory_session,
    mcg_obj_session,
):
    """
    Returns a session-scoped MCG vector bucket factory.
    Automatically creates filesystem-backed namespacestore (nsfs) and vectorPolicy bucketclass.
    If session-scoped MCG object not found returns None.

    Prerequisites (auto-created):
        - Filesystem-backed namespacestore (nsfs with 50Gi PVC by default)
        - Bucketclass with vectorPolicy (resource: nsfs, vectorDBType: lance)
    """
    if mcg_obj_session:
        return vector_bucket_factory_fixture(
            request,
            bucket_class_factory_session,
            namespace_store_factory_session,
            mcg_obj_session,
        )
    else:
        return None


def vector_bucket_factory_fixture(
    request,
    bucket_class_factory=None,
    namespace_store_factory=None,
    mcg_obj=None,
    cluster_context=ocsci_config.RunWithProviderConfigContextIfAvailable,
):
    """
    Create a vector bucket factory. Calling this fixture creates new vector bucket(s).
    Vector buckets are created using the OC interface with bucketType: vector.
    Automatically creates filesystem-backed namespacestore with vectorPolicy bucketclass.

    Args:
        bucket_class_factory: creates a new Bucket Class
        namespace_store_factory: creates a new Namespace Store
        mcg_obj (MCG): An MCG object containing the MCG S3 connection credentials
        cluster_context (object): context object in which the bucket will be created

    Returns:
        func: Factory method for creating vector buckets
    """
    from ocs_ci.ocs.resources.objectbucket import BUCKET_MAP

    created_buckets = []
    created_namespacestores = []
    created_bucketclasses = []

    def _create_vector_buckets(
        amount=1,
        interface="vector-oc",
        verify_health=True,
        bucketclass=None,
        replication_policy=None,
        pvc_size="50Gi",
        sub_path="nsfs",
        *args,
        **kwargs,
    ):
        """
        Creates and deletes all vector buckets that were created as part of the test.
        Automatically creates filesystem-backed namespacestore and vectorPolicy bucketclass.

        Args:
            amount (int): The amount of vector buckets to create
            interface (str): Interface to use (default: vector-oc)
            verify_health (bool): Whether to verify bucket health post-creation
            bucketclass (dict|BucketClass): Bucketclass to use. If None, creates one with vectorPolicy
            replication_policy (str): Replication policy JSON string
            pvc_size (str|int): Size of PVC for filesystem namespacestore in Gi (default: "50Gi")
                Can be a number (50) or string ("50" or "50Gi")
            sub_path (str): subPath for nsfs namespacestore (default: nsfs)

        Returns:
            list: A list of vector bucket objects
        """
        with cluster_context():
            # Force interface to vector-oc for vector buckets
            if interface.lower() != "vector-oc":
                log.warning(
                    f"Vector buckets must use 'vector-oc' interface. "
                    f"Overriding interface '{interface}' to 'vector-oc'"
                )
                interface = "vector-oc"

            if isinstance(bucketclass, dict):
                interface = "vector-oc"  # Always use vector-oc

            current_call_created_buckets = []

            if interface.lower() not in BUCKET_MAP:
                raise RuntimeError(
                    f"Invalid interface type received: {interface}. "
                    f'Available types: {", ".join(BUCKET_MAP.keys())}'
                )

            # Auto-create nsfs namespacestore and vectorPolicy bucketclass if not provided
            bucketclass_obj = bucketclass
            if bucketclass is None:
                # Create filesystem-backed namespacestore
                # Remove "Gi" suffix from pvc_size if present (template_pvc adds it)
                size_value = (
                    pvc_size.replace("Gi", "")
                    if isinstance(pvc_size, str)
                    else pvc_size
                )
                log.info(
                    f"Creating filesystem-backed namespacestore for vector bucket (PVC size: {pvc_size})"
                )
                nss_list = namespace_store_factory(
                    "oc", {"nsfs": [(1, size_value, sub_path)]}
                )
                namespacestore = nss_list[0]
                created_namespacestores.append(namespacestore)
                log.info(f"Created namespacestore: {namespacestore.name}")

                # Create bucketclass with vectorPolicy
                log.info(
                    f"Creating bucketclass with vectorPolicy for namespacestore: {namespacestore.name}"
                )
                bucketclass_obj = bucket_class_factory(
                    {
                        "interface": "OC",
                        "vector_policy": {
                            "resource": namespacestore.name,
                            "vector_db_type": "lance",
                        },
                    }
                )
                created_bucketclasses.append(bucketclass_obj)
                log.info(f"Created bucketclass: {bucketclass_obj.name}")
            elif isinstance(bucketclass, dict):
                bucketclass_obj = bucket_class_factory(bucketclass)
            elif not isinstance(bucketclass, BucketClass):
                bucketclass_obj = bucketclass

            for _ in range(amount):
                bucket_name = helpers.create_unique_resource_name(
                    resource_description="vector-bucket",
                    resource_type=interface.lower(),
                )
                created_bucket = BUCKET_MAP[interface.lower()](
                    bucket_name,
                    mcg=mcg_obj,
                    bucketclass=bucketclass_obj,
                    replication_policy=replication_policy,
                    *args,
                    **kwargs,
                )
                current_call_created_buckets.append(created_bucket)
                created_buckets.append(created_bucket)
                health_timeout = kwargs.get("timeout", 180)
                health_kwargs = {k: v for k, v in kwargs.items() if k != "timeout"}
                if verify_health:
                    created_bucket.verify_health(
                        timeout=health_timeout,
                        **health_kwargs,
                    )

        return current_call_created_buckets

    def vector_bucket_cleanup():
        with cluster_context():
            for bucket in created_buckets:
                log.info(f"Cleaning up vector bucket {bucket.name}")
                try:
                    # Try to get OBC to check if bucket still exists
                    obc_obj = OBC(bucket.name)
                    s3vectors_client = create_s3vectors_client(mcg_obj, obc_obj)

                    # Try to list and delete remaining indexes
                    try:
                        indices_response = list_indexes(
                            s3vectors_client, vectorBucketName=bucket.name
                        )
                        remaining_indices = indices_response.get("indexes", [])
                        if remaining_indices:
                            for index in remaining_indices:
                                try:
                                    delete_index(
                                        s3vectors_client,
                                        vectorBucketName=bucket.name,
                                        indexName=index["indexName"],
                                    )
                                except Exception as e:
                                    log.warning(
                                        f"Failed to delete index {index['indexName']}: {e}"
                                    )
                    except Exception as e:
                        log.warning(
                            f"Failed to list/delete indexes for {bucket.name}: {e}"
                        )

                    # Try to delete the bucket
                    bucket.delete()
                except Exception as e:
                    # Bucket might already be deleted or OBC not found
                    log.warning(f"Cleanup failed for {bucket.name}: {e}")

    request.addfinalizer(vector_bucket_cleanup)

    return _create_vector_buckets


@pytest.fixture(scope="class")
def cloud_uls_factory(request, cld_mgr):
    """
    Create an Underlying Storage factory.
    Calling this fixture creates a new underlying storage(s).

    Returns:
       func: Factory method - each call to this function creates
           an Underlying Storage factory

    """
    return cloud_uls_factory_implementation(request, cld_mgr)


@pytest.fixture(scope="session")
def cloud_uls_factory_session(request, cld_mgr):
    """
    Create an Underlying Storage factory.
    Calling this fixture creates a new underlying storage(s).

    Returns:
       func: Factory method - each call to this function creates
           an Underlying Storage factory

    """
    return cloud_uls_factory_implementation(request, cld_mgr)


@pytest.fixture(scope="function")
def mcg_job_factory(request, bucket_factory, project_factory, mcg_obj, tmp_path):
    """
    Create a Job factory.
    Calling this fixture creates a new Job(s) that utilize MCG bucket.

    Returns:
        func: Factory method - each call to this function creates
            a job

    """
    return mcg_job_factory_implementation(
        request, bucket_factory, project_factory, mcg_obj, tmp_path
    )


@pytest.fixture(scope="session")
def mcg_job_factory_session(
    request, bucket_factory_session, project_factory_session, mcg_obj_session, tmp_path
):
    """
    Create a Job factory.
    Calling this fixture creates a new Job(s) that utilize MCG bucket.

    Returns:
        func: Factory method - each call to this function creates
            a job

    """
    return mcg_job_factory_implementation(
        request,
        bucket_factory_session,
        project_factory_session,
        mcg_obj_session,
        tmp_path,
    )


@pytest.fixture()
def backingstore_factory(request, cld_mgr, mcg_obj, cloud_uls_factory):
    """
    Create a Backing Store factory.
    Calling this fixture creates a new Backing Store(s).

    Returns:
        func: Factory method - each call to this function creates
            a backingstore
        None: If MCG object not found

    """
    if mcg_obj:
        return backingstore_factory_implementation(
            request, cld_mgr, mcg_obj, cloud_uls_factory
        )
    else:
        return None


@pytest.fixture(scope="session")
def backingstore_factory_session(
    request, cld_mgr, mcg_obj_session, cloud_uls_factory_session
):
    """
    Create a Backing Store factory.
    Calling this fixture creates a new Backing Store(s).

    Returns:
        func: Factory method - each call to this function creates
            a backingstore
        None: If session-scoped MCG object not found

    """
    if mcg_obj_session:
        return backingstore_factory_implementation(
            request, cld_mgr, mcg_obj_session, cloud_uls_factory_session
        )
    else:
        return None


@pytest.fixture()
def bucket_class_factory(
    request, mcg_obj, backingstore_factory, namespace_store_factory
):
    """
    Create a Bucket Class factory.
    Calling this fixture creates a new Bucket Class.

    Returns:
        func: Factory method - each call to this function creates
            a bucketclass
        None: If MCG object not found

    """
    if mcg_obj:
        return bucketclass_factory_implementation(
            request, mcg_obj, backingstore_factory, namespace_store_factory
        )
    else:
        return None


@pytest.fixture(scope="session")
def bucket_class_factory_session(
    request,
    mcg_obj_session,
    backingstore_factory_session,
    namespace_store_factory_session,
):
    """
    Create a Bucket Class factory.
    Calling this fixture creates a new Bucket Class.

    Returns:
        func: Factory method - each call to this function creates
            a bucketclass
        None: If session-scoped MCG object not found

    """
    if mcg_obj_session:
        return bucketclass_factory_implementation(
            request,
            mcg_obj_session,
            backingstore_factory_session,
            namespace_store_factory_session,
        )
    else:
        return None


@pytest.fixture()
def multiregion_mirror_setup(bucket_factory):
    return multiregion_mirror_setup_fixture(bucket_factory)


@pytest.fixture(scope="session")
def multiregion_mirror_setup_session(bucket_factory_session):
    return multiregion_mirror_setup_fixture(bucket_factory_session)


def multiregion_mirror_setup_fixture(bucket_factory):
    # Setup
    # Todo:
    #  add region and amount parametrization - note that `us-east-1`
    #  will cause an error as it is the default region. If usage of `us-east-1`
    #  needs to be tested, keep the 'region' field out.

    bucketclass = {
        "interface": "CLI",
        "backingstore_dict": {"aws": [(1, "us-west-1"), (1, "us-east-2")]},
        "placement_policy": "Mirror",
    }

    # Create a NooBucket that'll use the bucket class in order to test
    # the mirroring policy
    bucket = bucket_factory(1, "OC", bucketclass=bucketclass)[0]

    return bucket, bucket.bucketclass.backingstores


@pytest.fixture(scope="session")
def default_storageclasses(request, teardown_factory_session):
    """
    Returns dictionary with storageclasses. Keys represent reclaim policy of
    storageclass. There are two storageclasses for each key. First is RBD based
    and the second one is CephFS based. Storageclasses with Retain Reclaim
    Policy are created from default storageclasses.
    """
    scs = {constants.RECLAIM_POLICY_DELETE: [], constants.RECLAIM_POLICY_RETAIN: []}

    # TODO(fbalak): Use proper constants after
    # https://github.com/red-hat-storage/ocs-ci/issues/1056
    # is resolved
    storage_classes = []
    if ocsci_config.ENV_DATA.get("custom_default_storageclass_names"):
        from ocs_ci.ocs.resources.storage_cluster import (
            get_storageclass_names_from_storagecluster_spec,
        )

        sc_from_spec = get_storageclass_names_from_storagecluster_spec()
        for component_key in [
            constants.OCS_COMPONENTS_MAP["blockpools"],
            constants.OCS_COMPONENTS_MAP["cephfs"],
        ]:
            sc_name = sc_from_spec.get(component_key)
            if sc_name:
                storage_classes.append(sc_name)
            else:
                raise ValueError(
                    f"Custome Storageclass is not defined from {component_key} in storagecluster spec."
                )
    else:
        storage_classes = [constants.CEPHBLOCKPOOL_SC, constants.CEPHFILESYSTEM_SC]

    for sc_name in storage_classes:
        sc = OCS(kind=constants.STORAGECLASS, metadata={"name": sc_name})
        sc.reload()
        scs[constants.RECLAIM_POLICY_DELETE].append(sc)
        sc.data["reclaimPolicy"] = constants.RECLAIM_POLICY_RETAIN
        sc.data["metadata"]["name"] += "-retain"
        sc._name = sc.data["metadata"]["name"]
        sc.create()
        teardown_factory_session(sc)
        scs[constants.RECLAIM_POLICY_RETAIN].append(sc)
    return scs


@pytest.fixture(scope="class")
def install_logging(request):
    """
    Setup and teardown
    * The setup will deploy openshift-logging in the cluster
    * The teardown will uninstall cluster-logging from the cluster

    """
    rosa_hcp_depl = config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM

    def finalizer():
        uninstall_cluster_logging()

    request.addfinalizer(finalizer)

    deployment_openshift_logging.install_logging(skip_resource_exists=rosa_hcp_depl)


@pytest.fixture
def fio_pvc_dict():
    """
    PVC template for fio workloads.
    Note that all 'None' values needs to be defined before usage.

    """
    return fio_artefacts.get_pvc_dict()


@pytest.fixture(scope="session")
def fio_pvc_dict_session():
    """
    PVC template for fio workloads.
    Note that all 'None' values needs to be defined before usage.

    """
    return fio_artefacts.get_pvc_dict()


@pytest.fixture
def fio_configmap_dict():
    """
    ConfigMap template for fio workloads.
    Note that you need to add actual configuration to workload.fio file.

    """
    return fio_artefacts.get_configmap_dict()


@pytest.fixture(scope="session")
def fio_configmap_dict_session():
    """
    ConfigMap template for fio workloads.
    Note that you need to add actual configuration to workload.fio file.

    """
    return fio_artefacts.get_configmap_dict()


@pytest.fixture
def fio_job_dict():
    """
    Job template for fio workloads.

    """
    return fio_artefacts.get_job_dict()


@pytest.fixture(scope="session")
def fio_job_dict_session():
    """
    Job template for fio workloads.
    """
    return fio_artefacts.get_job_dict()


@pytest.fixture(scope="function")
def start_apps_workload(request):
    """
    Application workload fixture which reads the list of app workloads to run and
    starts running those iterating over the workloads in the list for a specified
    duration

    Usage:
    start_app_workload(workloads_list=['pgsql', 'couchbase', 'cosbench'], run_time=60,
    run_in_bg=True)
    """
    return start_app_workload(request)


@pytest.fixture(scope="function")
def pgsql_factory_fixture(request):
    """
    Pgsql factory fixture
    """
    pgsql = Postgresql()

    def factory(
        replicas,
        clients=None,
        threads=None,
        transactions=None,
        scaling_factor=None,
        samples=None,
        timeout=None,
        sc_name=None,
        wait_for_pgbench_to_complete=True,
    ):
        """
        Factory to start pgsql workload

        Args:
            replicas (int): Number of pgbench pods to be deployed
            clients (int): Number of clients
            threads (int): Number of threads
            transactions (int): Number of transactions
            scaling_factor (int): scaling factor
            samples (int): Number of samples to run
            timeout (int): Time in seconds to wait
            wait_for_pgbench_to_complete (bool): If set to True, the fixture will wait for the pgbench run to complete

        """
        # Setup postgres
        pgsql.setup_postgresql(replicas=replicas, sc_name=sc_name)

        # Create pgbench benchmark
        pgsql.create_pgbench_benchmark(
            replicas=replicas,
            clients=clients,
            threads=threads,
            transactions=transactions,
            scaling_factor=scaling_factor,
            samples=samples,
            timeout=timeout,
        )

        if wait_for_pgbench_to_complete:
            # Wait for pg_bench pod to initialized and complete
            pgsql.wait_for_pgbench_status(status=constants.STATUS_COMPLETED)

            # Get pgbench pods
            pgbench_pods = pgsql.get_pgbench_pods()

            # Validate pgbench run and parse logs
            pgsql.validate_pgbench_run(pgbench_pods)
        return pgsql

    def finalizer():
        """
        Clean up
        """
        pgsql.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def jenkins_factory_fixture(request):
    """
    Jenkins factory fixture
    """
    jenkins = Jenkins()

    def factory(num_projects=1, num_of_builds=1, wait_for_build_to_complete=True):
        """
        Factory to start jenkins workload

        Args:
            num_projects (int): Number of Jenkins projects
            num_of_builds (int): Number of builds per project
            wait_for_build_to_complete (bool): If set to True, the fixture will wait for the Jenkins build to complete

        """
        # Jenkins template
        jenkins.create_ocs_jenkins_template()
        # Init number of projects
        jenkins.number_projects = num_projects
        # Create app jenkins
        jenkins.create_app_jenkins()
        # Create jenkins pvc
        jenkins.create_jenkins_pvc()
        # Create jenkins build config
        jenkins.create_jenkins_build_config()
        # Wait jenkins deploy pod reach to completed state
        jenkins.wait_for_jenkins_deploy_status(status=constants.STATUS_COMPLETED)
        # Init number of builds per project
        jenkins.number_builds_per_project = num_of_builds
        # Start Builds
        jenkins.start_build()
        if wait_for_build_to_complete:
            # Wait build reach 'Complete' state
            jenkins.wait_for_build_to_complete()
            # Print table of builds
            jenkins.print_completed_builds_results()

        return jenkins

    def finalizer():
        """
        Clean up
        """
        jenkins.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def couchbase_factory_fixture(request):
    """
    Couchbase factory fixture using Couchbase operator
    """
    couchbase = CouchBase()

    def factory(
        replicas=3,
        run_in_bg=False,
        skip_analyze=True,
        sc_name=None,
        num_items=None,
        num_threads=None,
        wait_for_pillowfights_to_complete=True,
    ):
        """
        Factory to start couchbase workload

        Args:
            replicas (int): Number of couchbase workers to be deployed
            run_in_bg (bool): Run IOs in background as option
            skip_analyze (bool): Skip logs analysis as option
            wait_for_pillowfight_to_complete (bool): If set to True, the fixture will wait for the pillowfight
            workload to reach compelete state

        """
        # Create Couchbase subscription
        couchbase.couchbase_subscription()
        # Create Couchbase worker secrets
        couchbase.create_cb_secrets()
        # Create couchbase workers
        couchbase.create_cb_cluster(replicas=3, sc_name=sc_name)
        couchbase.create_data_buckets()
        # adding wait for the buckets created to be reconciled with the couchbase cluster
        time.sleep(10)
        # Run couchbase workload
        couchbase.run_workload(
            replicas=replicas,
            run_in_bg=run_in_bg,
            num_items=num_items,
            num_threads=num_threads,
        )
        if wait_for_pillowfights_to_complete:
            couchbase.wait_for_pillowfights_to_complete()
        # Run sanity check on data logs
        couchbase.analyze_run(skip_analyze=skip_analyze)

        return couchbase

    def finalizer():
        """
        Clean up
        """
        couchbase.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def amq_factory_fixture(request):
    """
    AMQ factory fixture
    """
    amq = AMQ()

    def factory(
        sc_name,
        kafka_namespace=constants.AMQ_NAMESPACE,
        size=100,
        replicas=3,
        topic_name="my-topic",
        user_name="my-user",
        partitions=1,
        topic_replicas=1,
        num_of_producer_pods=1,
        num_of_consumer_pods=1,
        value="10000",
        since_time=1800,
        run_in_bg=True,
        validate_messages=True,
    ):
        """
        Factory to start amq workload

        Args:
            sc_name (str): Name of storage clase
            kafka_namespace (str): Namespace where kafka cluster to be created
            size (int): Size of the storage
            replicas (int): Number of kafka and zookeeper pods to be created
            topic_name (str): Name of the topic to be created
            user_name (str): Name of the user to be created
            partitions (int): Number of partitions of topic
            topic_replicas (int): Number of replicas of topic
            num_of_producer_pods (int): Number of producer pods to be created
            num_of_consumer_pods (int): Number of consumer pods to be created
            value (str): Number of messages to be sent and received
            since_time (int): Number of seconds to required to sent the msg
            run_in_bg (bool): If set to True, validate of messages are done in a bg job
            validate_messages (bool): If set to True, the fixture will validate that all the messages are
            sent and recieved to Producer and Consumer Pods respectively.

        """
        if run_in_bg and not validate_messages:
            raise Exception(
                "run_in_bg is not allowed to call when validate_messages is set to"
                " False"
            )
        # Setup kafka cluster
        amq.setup_amq_cluster(
            sc_name=sc_name, namespace=kafka_namespace, size=size, replicas=replicas
        )

        # Run open messages
        amq.create_messaging_on_amq(
            topic_name=topic_name,
            user_name=user_name,
            partitions=partitions,
            replicas=topic_replicas,
            num_of_producer_pods=num_of_producer_pods,
            num_of_consumer_pods=num_of_consumer_pods,
            value=value,
        )

        # Wait for some time to generate msg
        waiting_time = 60
        log.info(f"Waiting for {waiting_time}sec to generate msg")
        time.sleep(waiting_time)

        if validate_messages:
            if run_in_bg:
                # Check messages are sent and received
                threads = amq.run_in_bg(
                    namespace=kafka_namespace, value=value, since_time=since_time
                )
                return amq, threads
            else:
                amq.validate_messages_are_produced()
                amq.validate_messages_are_consumed()

        return amq

    def finalizer():
        """
        Clean up

        """
        # Clean up
        amq.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture
def measurement_dir(tmp_path):
    """
    Returns directory path where should be stored all results related
    to measurement. If 'measurement_dir' is provided by config then use it,
    otherwise new directory is generated.

    Returns:
        str: Path to measurement directory
    """
    if ocsci_config.ENV_DATA.get("measurement_dir"):
        measurement_dir = ocsci_config.ENV_DATA.get("measurement_dir")
        log.info(f"Using measurement dir from configuration: {measurement_dir}")
    else:
        measurement_dir = os.path.join(os.path.dirname(tmp_path), "measurement_results")
    if not os.path.exists(measurement_dir):
        log.info(f"Measurement dir {measurement_dir} doesn't exist. Creating it.")
        os.mkdir(measurement_dir)
    return measurement_dir


@pytest.fixture()
def multi_deployment_pods(
    multi_pvc_factory, deployment_pod_factory, service_account_factory
):
    """
    Prepare multiple deployment pods for the test

    Returns:
        any: Pod instances
    """

    def factory(
        num_of_pvcs=1,
        pvc_size=100,
        project=None,
        access_mode="RWO",
        pool_type="rbd",
        timeout=60,
    ):
        dict_modes = {
            "RWO": "ReadWriteOnce",
            "RWX": "ReadWriteMany",
            "RWX-BLK": "ReadWriteMany-Block",
        }
        dict_types = {"rbd": "CephBlockPool", "cephfs": "CephFileSystem"}

        if access_mode in "RWX-BLK" and pool_type in "rbd":
            modes = dict_modes["RWX-BLK"]
            create_rbd_block_rwx_pod = True
        else:
            modes = dict_modes[access_mode]
            create_rbd_block_rwx_pod = False

        pvc_objs = multi_pvc_factory(
            interface=dict_types[pool_type],
            access_modes=[modes],
            size=pvc_size,
            num_of_pvc=num_of_pvcs,
            project=project,
            timeout=timeout,
        )
        dc_pods = []
        dc_pods_res = []
        sa_obj = service_account_factory(project=project)
        with ThreadPoolExecutor() as p:
            for pvc_obj in pvc_objs:
                if create_rbd_block_rwx_pod:
                    dc_pods_res.append(
                        p.submit(
                            deployment_pod_factory,
                            interface=constants.CEPHBLOCKPOOL,
                            pvc=pvc_obj,
                            raw_block_pv=True,
                            sa_obj=sa_obj,
                        )
                    )
                else:
                    dc_pods_res.append(
                        p.submit(
                            deployment_pod_factory,
                            interface=dict_types[pool_type],
                            pvc=pvc_obj,
                            sa_obj=sa_obj,
                        )
                    )

        for dc in dc_pods_res:
            pod_obj = dc.result()
            if create_rbd_block_rwx_pod:
                log.info(
                    "#### setting attribute pod_type since "
                    f"create_rbd_block_rwx_pod = {create_rbd_block_rwx_pod}"
                )
                setattr(pod_obj, "pod_type", "rbd_block_rwx")
            else:
                setattr(pod_obj, "pod_type", "")
            dc_pods.append(pod_obj)

        with ThreadPoolExecutor() as p:
            for dc in dc_pods:
                p.submit(
                    helpers.wait_for_resource_state,
                    resource=dc,
                    state=constants.STATUS_RUNNING,
                    timeout=120,
                )

        return dc_pods

    return factory


@pytest.fixture(scope="session")
def htpasswd_path(tmpdir_factory):
    """
    Returns:
        string: Path to HTPasswd file with additional usernames

    """
    return str(tmpdir_factory.mktemp("idp_data").join("users.htpasswd"))


@pytest.fixture(scope="session")
def htpasswd_identity_provider(request):
    """
    Creates HTPasswd Identity provider.

    Returns:
        object: OCS object representing OCP OAuth object with HTPasswd IdP

    """
    users.create_htpasswd_idp()
    cluster = OCS(kind=constants.OAUTH, metadata={"name": "cluster"})
    cluster.reload()

    def finalizer():
        """
        Remove HTPasswd IdP

        """
        # TODO(fbalak): remove HTPasswd identityProvider
        # cluster.ocp.patch(
        #     resource_name='cluster',
        #     params=f'[{ "op": "remove", "path": "/spec/identityProviders" }]'
        # )
        # users.delete_htpasswd_secret()

    request.addfinalizer(finalizer)
    return cluster


@pytest.fixture(scope="function")
def user_factory(request, htpasswd_identity_provider, htpasswd_path):
    return users.user_factory(request, htpasswd_path)


@pytest.fixture(scope="session")
def user_factory_session(request, htpasswd_identity_provider, htpasswd_path):
    return users.user_factory(request, htpasswd_path)


@pytest.fixture(scope="function")
def dev_user_factory(request, user_factory, mcg_obj_session):
    """
    Factory fixture to create dev users with minimal RBAC for Object Storage access.

    Creates an OpenShift user via htpasswd, binds to noobaa-odf-ui ClusterRole,
    and creates a NooBaa account with S3 credentials.
    Automatically cleans up RBAC bindings and MCG accounts after test.

    Returns:
        func: Factory function that returns DevUser dataclass instance.

    Example:
        def test_dev_user(self, dev_user_factory):
            dev_user = dev_user_factory()
            # dev_user.username, dev_user.password for OpenShift login
            # dev_user.secret_namespace, dev_user.secret_name for S3 login modal

    """
    created_users = []
    created_mcg_accounts = []
    clusterrole_created = False

    def factory(username=None, password=None):
        nonlocal clusterrole_created

        if not clusterrole_created:
            users.create_noobaa_ui_clusterrole()
            clusterrole_created = True

        # Generate safe username (10-15 alphanumeric chars, starts with letter)
        if username is None:
            username = random.choice(string.ascii_lowercase)
            username += "".join(
                random.choice(string.ascii_lowercase + string.digits)
                for _ in range(random.randint(9, 14))
            )

        # Generate safe password (12-16 chars, safe punctuation only)
        if password is None:
            safe_punctuation = "!@#%^*()-_=+"
            chars = string.ascii_letters + string.digits + safe_punctuation
            password = "".join(
                random.choice(chars) for _ in range(random.randint(12, 16))
            )

        # Create OpenShift user
        ocp_username, ocp_password = user_factory(username=username, password=password)

        # Bind user to noobaa-odf-ui ClusterRole
        users.bind_user_to_noobaa_ui_role(ocp_username)
        created_users.append(ocp_username)

        # Create NooBaa account for S3 access
        mcg_account_name = f"dev-{ocp_username}"
        cli_cmd = (
            f"account create {mcg_account_name} "
            f"--allow_bucket_create=true "
            f"--default_resource {constants.DEFAULT_NOOBAA_BACKINGSTORE} "
        )
        mcg_obj_session.exec_mcg_cmd(cli_cmd)
        created_mcg_accounts.append(mcg_account_name)

        # Get S3 secret info for the created account
        secret_namespace = ocsci_config.ENV_DATA["cluster_namespace"]
        secret_name = f"noobaa-account-{mcg_account_name}"

        dev_user = users.DevUser(
            username=ocp_username,
            password=ocp_password,
            secret_namespace=secret_namespace,
            secret_name=secret_name,
        )

        # Save credentials to file for manual debugging
        with tempfile.NamedTemporaryFile(
            mode="w",
            prefix=f"dev_user_creds_{ocp_username}_",
            suffix=".txt",
            dir=constants.DATA_DIR,
            delete=False,
        ) as f:
            f.write(f"username: {ocp_username}\n")
            f.write(f"password: {ocp_password}\n")
            f.write(f"secret_namespace: {secret_namespace}\n")
            f.write(f"secret_name: {secret_name}\n")
            log.info(f"Dev user credentials saved to: {f.name}")

        return dev_user

    def finalizer():
        # Clean up RBAC bindings
        for username in created_users:
            users.delete_user_noobaa_ui_binding(username)
        # Clean up MCG accounts
        for acc_name in created_mcg_accounts:
            try:
                mcg_obj_session.exec_mcg_cmd(f"account delete {acc_name}")
                log.info(f"Deleted MCG account {acc_name}")
            except CommandFailed as e:
                log.warning(f"Failed to delete MCG account {acc_name}: {e}")

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(autouse=True)
def log_alerts(request, threading_lock):
    """
    Log alerts at the beginning and end of each test case. At the end of test
    case print a difference: what new alerts are in place after the test is
    complete.

    """
    teardown = ocsci_config.RUN["cli_params"].get("teardown")
    dev_mode = ocsci_config.RUN["cli_params"].get("dev_mode")
    if teardown:
        return
    elif dev_mode:
        log.info("Skipping alert check for development mode")
        return

    alerts_before = []
    prometheus = None

    try:
        prometheus = PrometheusAPI(threading_lock=threading_lock)
    except Exception:
        log.exception("There was a problem with connecting to Prometheus")

    def _collect_alerts():
        try:
            alerts_response = prometheus.get(
                "alerts", payload={"silenced": False, "inhibited": False}
            )
            if alerts_response.ok:
                alerts = alerts_response.json().get("data").get("alerts")
                log.debug(f"Found alerts: {alerts}")
                return alerts
            else:
                log.warning(
                    "There was a problem with collecting alerts for analysis:"
                    f" {alerts_response.text}"
                )
                return False
        except Exception:
            log.exception("There was a problem with collecting alerts for analysis")
            return False

    def _print_diff():
        if alerts_before:
            alerts_after = _collect_alerts()
            if alerts_after:
                alerts_new = [
                    alert for alert in alerts_after if alert not in alerts_before
                ]
                if alerts_new:
                    log.warning("During test were raised new alerts")
                    log.warning(alerts_new)

    alerts_before = _collect_alerts()
    request.addfinalizer(_print_diff)


@pytest.fixture(scope="session", autouse=True)
def ceph_toolbox(request):
    """
    This fixture initiates ceph toolbox pod for manually created deployment
    and if it does not already exist.
    """
    teardown = ocsci_config.RUN["cli_params"].get("teardown")
    if "cephcluster" not in ocsci_config.RUN.keys() and not teardown:
        check_clusters()
    deploy = ocsci_config.RUN["cli_params"]["deploy"]
    skip_ocs = ocsci_config.ENV_DATA["skip_ocs_deployment"]
    ceph_cluster = ocsci_config.RUN.get("cephcluster")
    no_ocs = ceph_cluster or skip_ocs
    deploy_teardown = deploy or teardown
    managed_platform = (
        ocsci_config.ENV_DATA["platform"].lower()
        == constants.OPENSHIFT_DEDICATED_PLATFORM
        or ocsci_config.ENV_DATA["platform"].lower() == constants.ROSA_PLATFORM
        or ocsci_config.ENV_DATA["platform"].lower() == constants.FUSIONAAS_PLATFORM
    )
    if not (deploy_teardown or not no_ocs) or (
        managed_platform and not deploy_teardown
    ):
        try:
            # Creating toolbox pod
            utils.setup_ceph_toolbox()
        except CommandFailed:
            log.info("Failed to create toolbox")


@pytest.fixture(scope="function")
def node_drain_teardown(request):
    """
    Tear down function after Node drain

    """

    def finalizer():
        """
        Make sure that all cluster's nodes are in 'Ready' state and if not,
        change them back to 'Ready' state by marking them as schedulable

        """
        scheduling_disabled_nodes = [
            n.name
            for n in get_node_objs()
            if n.ocp.get_resource_status(n.name)
            == constants.NODE_READY_SCHEDULING_DISABLED
        ]
        if scheduling_disabled_nodes:
            schedule_nodes(scheduling_disabled_nodes)
        ceph_health_check(tries=60)

    request.addfinalizer(finalizer)


@pytest.fixture(scope="function")
def node_restart_teardown(request, nodes_multicluster, nodes):
    """
    Make sure all nodes are up and in 'Ready' state and if not,
    try to make them 'Ready' by restarting the nodes.

    """
    cluster_node_objs = []
    for index in range(ocsci_config.nclusters):
        ocsci_config.switch_ctx(index)
        cluster_node_objs.append(get_node_objs())

    def finalizer():
        for index in range(ocsci_config.nclusters):
            ocsci_config.switch_ctx(index)
            # Start the powered off nodes
            try:
                nodes_multicluster[index].restart_nodes_by_stop_and_start_teardown()
            except CommandFailed:
                nodes_multicluster[index].start_nodes(cluster_node_objs[index])
                ocp.wait_for_cluster_connectivity()

            # Restart the nodes if in NotReady state
            try:
                node.wait_for_nodes_status(status=constants.NODE_READY)
            except ResourceWrongStatusException:
                not_ready_nodes = [
                    n
                    for n in node.get_node_objs()
                    if n.ocp.get_resource_status(n.name) == constants.NODE_NOT_READY
                ]
                if not_ready_nodes:
                    log.info(
                        "Nodes in NotReady status found:"
                        f" {[n.name for n in not_ready_nodes]}"
                    )
                    nodes.restart_nodes_by_stop_and_start(not_ready_nodes)
                    node.wait_for_nodes_status(status=constants.NODE_READY)

    request.addfinalizer(finalizer)


@pytest.fixture()
def mcg_connection_factory(request, mcg_obj, cld_mgr):
    """
    Create a new MCG connection for given platform. If there already exists
    a connection for the platform then return this previously created
    connection.

    """
    created_connections = {}

    def _create_connection(platform=constants.AWS_PLATFORM, name=None):
        """
        Args:
            platform (str): Platform used for connection
            name (str): New connection name. If not provided then new name will
                be generated. New name will be used only if there is not
                existing connection for given platform

        Returns:
            str: connection name

        """
        if platform not in created_connections:
            connection_name = name or create_unique_resource_name(
                constants.MCG_CONNECTION, platform
            )
            mcg_obj.create_connection(cld_mgr, platform, connection_name)
            created_connections[platform] = connection_name
        return created_connections[platform]

    def _connections_cleanup():
        for platform in created_connections:
            mcg_obj.delete_ns_connection(created_connections[platform])

    request.addfinalizer(_connections_cleanup)

    return _create_connection


@pytest.fixture()
def ns_resource_factory(
    request, mcg_obj, cld_mgr, cloud_uls_factory, mcg_connection_factory
):
    """
    Create a namespace resource factory. Calling this fixture creates a new namespace resource.

    """
    created_ns_resources = []

    def _create_ns_resources(platform=constants.AWS_PLATFORM):
        # Create random connection_name
        rand_connection = mcg_connection_factory(platform)

        # Create the actual namespace resource
        rand_ns_resource = create_unique_resource_name(
            constants.MCG_NS_RESOURCE, platform
        )
        if platform == constants.RGW_PLATFORM:
            region = None
        else:
            # TODO: fix this when https://github.com/red-hat-storage/ocs-ci/issues/3338
            # is resolved
            region = "us-east-2"
        target_bucket_name = mcg_obj.create_namespace_resource(
            rand_ns_resource,
            rand_connection,
            region,
            cld_mgr,
            cloud_uls_factory,
            platform,
        )

        log.info(f"Check validity of NS resource {rand_ns_resource}")
        if platform == constants.AWS_PLATFORM:
            endpoint = constants.MCG_NS_AWS_ENDPOINT.format(
                constants.DEFAULT_AWS_REGION
            )
        elif platform == constants.AZURE_PLATFORM:
            endpoint = constants.MCG_NS_AZURE_ENDPOINT
        elif platform == constants.RGW_PLATFORM:
            rgw_conn = RGW()
            endpoint, _, _ = rgw_conn.get_credentials()
        else:
            raise UnsupportedPlatformError(f"Unsupported Platform: {platform}")

        mcg_obj.check_ns_resource_validity(
            rand_ns_resource, target_bucket_name, endpoint
        )

        created_ns_resources.append(rand_ns_resource)
        return target_bucket_name, rand_ns_resource

    def ns_resources_cleanup():
        for ns_resource in created_ns_resources:
            mcg_obj.delete_ns_resource(ns_resource)

    request.addfinalizer(ns_resources_cleanup)

    return _create_ns_resources


@pytest.fixture()
def namespace_store_factory(request, cld_mgr, mcg_obj, cloud_uls_factory, pvc_factory):
    """
    Create a Namespace Store factory.
    Calling this fixture creates a new Namespace Store(s).

    Returns:
        func: Factory method - each call to this function creates
            a namespacestore

    """
    return namespacestore_factory_implementation(
        request, cld_mgr, mcg_obj, cloud_uls_factory, pvc_factory
    )


@pytest.fixture(scope="session")
def namespace_store_factory_session(
    request, cld_mgr, mcg_obj_session, cloud_uls_factory_session, pvc_factory_session
):
    """
    Create a Namespace Store factory.
    Calling this fixture creates a new Namespace Store(s).

    Returns:
        func: Factory method - each call to this function creates
            a namespacestore

    """
    return namespacestore_factory_implementation(
        request,
        cld_mgr,
        mcg_obj_session,
        cloud_uls_factory_session,
        pvc_factory_session,
    )


@pytest.fixture(scope="session")
def snapshot_factory_session(request):
    return snapshot_factory_fixture(request)


@pytest.fixture(scope="class")
def snapshot_factory_class(request):
    return snapshot_factory_fixture(request)


@pytest.fixture(scope="function")
def snapshot_factory(request):
    return snapshot_factory_fixture(request)


def snapshot_factory_fixture(request):
    """
    Snapshot factory. Calling this fixture creates a volume snapshot from the
    specified PVC

    """
    instances = []

    def factory(pvc_obj, wait=True, snapshot_name=None):
        """
        Args:
            pvc_obj (PVC): PVC object from which snapshot has to be created
            wait (bool): True to wait for snapshot to be ready, False otherwise
            snapshot_name (str): Name to be provided for snapshot

        Returns:
            OCS: OCS instance of kind VolumeSnapshot

        """
        snap_obj = pvc_obj.create_snapshot(snapshot_name=snapshot_name, wait=wait)
        instances.append(snap_obj)
        return snap_obj

    def finalizer():
        """
        Delete the snapshots

        """
        snapcontent_objs = []

        # Get VolumeSnapshotContent form VolumeSnapshots and delete
        # VolumeSnapshots
        for instance in instances:
            if not instance.is_deleted:
                snapcontent_objs.append(
                    helpers.get_snapshot_content_obj(snap_obj=instance)
                )
                instance.delete()
                instance.ocp.wait_for_delete(instance.name)

        # Wait for VolumeSnapshotContents to be deleted
        for snapcontent_obj in snapcontent_objs:
            snapcontent_obj.ocp.wait_for_delete(
                resource_name=snapcontent_obj.name, timeout=240
            )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def multi_snapshot_factory(snapshot_factory):
    """
    Snapshot factory. Calling this fixture creates volume snapshots of each
    PVC in the provided list

    """

    def factory(pvc_obj, wait=True, snapshot_name_suffix=None):
        """
        Args:
            pvc_obj (list): List PVC object from which snapshot has to be created
            wait (bool): True to wait for snapshot to be ready, False otherwise
            snapshot_name_suffix (str): Suffix to be added to snapshot

        Returns:
            OCS: List of OCS instances of kind VolumeSnapshot

        """
        snapshot = []

        for obj in pvc_obj:
            log.info(f"Creating snapshot of PVC {obj.name}")
            snapshot_name = (
                f"{obj.name}-{snapshot_name_suffix}" if snapshot_name_suffix else None
            )
            snap_obj = snapshot_factory(
                pvc_obj=obj, snapshot_name=snapshot_name, wait=wait
            )
            snapshot.append(snap_obj)
        return snapshot

    return factory


@pytest.fixture(scope="class")
def snapshot_restore_factory_class(request):
    return snapshot_restore_factory_fixture(request)


@pytest.fixture(scope="session")
def snapshot_restore_factory_session(request):
    return snapshot_restore_factory_fixture(request)


@pytest.fixture(scope="function")
def snapshot_restore_factory(request):
    return snapshot_restore_factory_fixture(request)


def snapshot_restore_factory_fixture(request):
    """
    Snapshot restore factory. Calling this fixture creates new PVC out of the
    specified VolumeSnapshot.

    """
    instances = []

    def factory(
        snapshot_obj,
        restore_pvc_name=None,
        storageclass=None,
        size=None,
        volume_mode=None,
        restore_pvc_yaml=None,
        access_mode=constants.ACCESS_MODE_RWO,
        status=constants.STATUS_BOUND,
        timeout=60,
    ):
        """
        Args:
            snapshot_obj (OCS): OCS instance of kind VolumeSnapshot which has
                to be restored to new PVC
            restore_pvc_name (str): Name to be provided for restored pvc
            storageclass (str): Name of storageclass
            size (str): Size of PVC being created. eg: 5Gi. Ideally, this
                should be same as the restore size of snapshot. Adding this
                parameter to consider negative test scenarios.
            volume_mode (str): Volume mode for PVC. This should match the
                volume mode of parent PVC.
            restore_pvc_yaml (str): The location of pvc-restore.yaml
            access_mode (str): This decides the access mode to be used for the
                PVC. ReadWriteOnce is default.
            status (str): If provided then factory waits for the PVC to reach
                desired state.
            timeout (int): Time in seconds to wait for the PVC to reach the desired status.

        Returns:
            PVC: Restored PVC object

        """
        no_interface = False
        snapshot_info = snapshot_obj.get()
        size = size or snapshot_info["status"]["restoreSize"]
        restore_pvc_name = restore_pvc_name or (
            helpers.create_unique_resource_name(snapshot_obj.name, "restore")
        )
        vol_snapshot_class = snapshot_info["spec"]["volumeSnapshotClassName"]
        log.info(f"Volume snapshot class name: {vol_snapshot_class}")

        if (
            vol_snapshot_class == constants.DEFAULT_VOLUMESNAPSHOTCLASS_RBD
            or vol_snapshot_class
            == constants.DEFAULT_EXTERNAL_MODE_VOLUMESNAPSHOTCLASS_RBD
            or vol_snapshot_class == constants.DEFAULT_VOLUMESNAPSHOTCLASS_RBD_MS_PC
        ):
            storageclass = (
                storageclass
                or helpers.default_storage_class(constants.CEPHBLOCKPOOL).name
            )
            restore_pvc_yaml = restore_pvc_yaml or constants.CSI_RBD_PVC_RESTORE_YAML
            interface = constants.CEPHBLOCKPOOL
        elif (
            vol_snapshot_class == constants.DEFAULT_VOLUMESNAPSHOTCLASS_CEPHFS
            or vol_snapshot_class
            == constants.DEFAULT_EXTERNAL_MODE_VOLUMESNAPSHOTCLASS_CEPHFS
            or vol_snapshot_class == constants.DEFAULT_VOLUMESNAPSHOTCLASS_CEPHFS_MS_PC
        ):
            storageclass = (
                storageclass
                or helpers.default_storage_class(constants.CEPHFILESYSTEM).name
            )
            restore_pvc_yaml = restore_pvc_yaml or constants.CSI_CEPHFS_PVC_RESTORE_YAML
            interface = constants.CEPHFILESYSTEM
        elif (
            snapshot_info["spec"]["volumeSnapshotClassName"]
            == constants.DEFAULT_VOLUMESNAPSHOTCLASS_LVM
            or snapshot_info["spec"]["volumeSnapshotClassName"]
            == constants.DEFAULT_VOLUMESNAPSHOTCLASS_LVMS
        ):
            restore_pvc_yaml = restore_pvc_yaml or constants.CSI_LVM_PVC_RESTORE_YAML
            no_interface = True
        elif (
            ocsci_config.ENV_DATA["platform"].lower() in constants.HCI_PC_OR_MS_PLATFORM
        ):
            storageclass = storageclass or vol_snapshot_class
            storageclass_obj = OCP(kind="storageclass", resource_name=storageclass)
            sc_data = storageclass_obj.get(resource_name=storageclass)
            if sc_data["provisioner"] == constants.RBD_PROVISIONER:
                restore_pvc_yaml = (
                    restore_pvc_yaml or constants.CSI_RBD_PVC_RESTORE_YAML
                )
                interface = constants.CEPHBLOCKPOOL
            elif sc_data["provisioner"] == constants.CEPHFS_PROVISIONER:
                restore_pvc_yaml = (
                    restore_pvc_yaml or constants.CSI_CEPHFS_PVC_RESTORE_YAML
                )
                interface = constants.CEPHFILESYSTEM

        restored_pvc = create_restore_pvc(
            sc_name=storageclass,
            snap_name=snapshot_obj.name,
            namespace=snapshot_obj.namespace,
            size=size,
            pvc_name=restore_pvc_name,
            volume_mode=volume_mode,
            restore_pvc_yaml=restore_pvc_yaml,
            access_mode=access_mode,
        )
        instances.append(restored_pvc)
        restored_pvc.snapshot = snapshot_obj
        if not no_interface:
            restored_pvc.interface = interface
        if status:
            helpers.wait_for_resource_state(restored_pvc, status, timeout)
        return restored_pvc

    def finalizer():
        """
        Delete the PVCs

        """
        pv_objs = []

        # Get PV form PVC instances and delete PVCs
        for instance in instances:
            if not instance.is_deleted:
                pv_objs.append(instance.backed_pv_obj)
                instance.delete()
                instance.ocp.wait_for_delete(instance.name)

        # Wait for PVs to delete
        helpers.wait_for_pv_delete(pv_objs)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def multi_snapshot_restore_factory(snapshot_restore_factory):
    """
    Snapshot restore factory. Calling this fixture creates set of new PVC out of the
    each VolumeSnapshot provided in the list.

    """

    def factory(
        snapshot_obj,
        restore_pvc_suffix=None,
        storageclass=None,
        size=None,
        volume_mode=None,
        restore_pvc_yaml=None,
        access_mode=constants.ACCESS_MODE_RWO,
        status=constants.STATUS_BOUND,
        wait_each=False,
    ):
        """
        Args:
            snapshot_obj (list): List OCS instance of kind VolumeSnapshot which has
                to be restored to new PVC
            restore_pvc_suffix (str): Suffix to be added to pvc name
            storageclass (str): Name of storageclass
            size (str): Size of PVC being created. eg: 5Gi. Ideally, this
                should be same as the restore size of snapshot. Adding this
                parameter to consider negative test scenarios.
            volume_mode (str): Volume mode for PVC. This should match the
                volume mode of parent PVC.
            restore_pvc_yaml (str): The location of pvc-restore.yaml
            access_mode (str): This decides the access mode to be used for the
                PVC. ReadWriteOnce is default.
            status (str): If provided then factory waits for the PVC to reach
                desired state.
            wait_each(bool): True to wait for each PVC to be in status 'status'
                before creating next PVC, False otherwise

        Returns:
            PVC: List of restored PVC object

        """
        new_pvcs = []

        status_tmp = status if wait_each else ""

        for snap_obj in snapshot_obj:
            log.info(f"Creating a PVC from snapshot {snap_obj.name}")
            restore_pvc_name = (
                f"{snap_obj.name}-{restore_pvc_suffix}" if restore_pvc_suffix else None
            )
            restored_pvc = snapshot_restore_factory(
                snapshot_obj=snap_obj,
                restore_pvc_name=restore_pvc_name,
                storageclass=storageclass,
                size=size,
                volume_mode=volume_mode,
                restore_pvc_yaml=restore_pvc_yaml,
                access_mode=access_mode,
                status=status_tmp,
            )
            restored_pvc.snapshot = snapshot_obj
            new_pvcs.append(restored_pvc)

        if status and not wait_each:
            for restored_pvc in new_pvcs:
                helpers.wait_for_resource_state(restored_pvc, status)

        return new_pvcs

    return factory


@pytest.fixture(scope="session", autouse=True)
def collect_logs_fixture(request):
    """
    This fixture collects ocs logs after tier execution and this will allow
    to see the cluster's status after the execution on all execution status options.
    """
    dev_mode = ocsci_config.RUN["cli_params"].get("dev_mode")
    skip_rpm_go_version_collection = ocsci_config.RUN["cli_params"].get(
        "skip_rpm_go_version_collection"
    )
    if dev_mode:
        log.info("Skipping RPM collection for development mode.")
        return

    def finalizer():
        """
        Tracking both logs separately reduce changes of collision
        """
        if not ocsci_config.RUN["cli_params"].get("deploy") and not ocsci_config.RUN[
            "cli_params"
        ].get("teardown"):
            failure_in_mg = []
            if ocsci_config.REPORTING["collect_logs_on_success_run"]:
                for mg_target in ["ocs", "ocp"]:
                    try:
                        if (
                            utils.mg_collected_logs
                            and mg_target in utils.mg_collected_types
                            and (
                                utils.mg_fail_count
                                < config.REPORTING["max_mg_fail_attempts"]
                            )
                        ):
                            log.info(
                                f"Skipping {mg_target} MG Collection as we have collected logs at least once during run"
                            )
                        else:
                            timeout = defaults.MUST_GATHER_TIMEOUT
                            if mg_target == "ocs":
                                timeout = 7200
                            log.info("Collecting OCP logs on Success run!")
                            utils.collect_ocs_logs(
                                "testcases",
                                ocs="ocs" == mg_target,
                                ocp="ocp" == mg_target,
                                status_failure=False,
                                silent=True,
                                output_file=True,
                                timeout=timeout,
                            )
                    except Exception as ex:
                        failure_in_mg.append((mg_target, ex))
                        log.error(
                            f"Failure in collecting {mg_target} must gather! Exception: {ex}"
                        )
            try:
                if not skip_rpm_go_version_collection:
                    utils.collect_pod_container_rpm_package("testcases")
            except Exception as ex:
                # If pod is killed/restarted during this operation, skip if pod not found error is shown
                if "Error is Error from server (NotFound)" in str(ex):
                    log.info(
                        f"One of the pod was not found, assuming it was already deleted. refer {ex}"
                    )
                else:
                    failure_in_mg.append(("rpm_package_info", ex))
                    log.error(
                        f"Failure in collecting RPM package info! Exception: {ex}"
                    )
            if failure_in_mg:
                if config.REPORTING.get("dont_fail_on_collect_logs"):
                    exception_errors = [str(ex) for ex in failure_in_mg]
                    log.error(f"At least one log collection failed: {exception_errors}")
                else:
                    raise failure_in_mg[0][1]

    request.addfinalizer(finalizer)


def get_ready_noobaa_endpoint_count(namespace):
    """
    Get the number of ready nooobaa endpoints
    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        pods_info = get_pods_having_label(
            label=constants.NOOBAA_ENDPOINT_POD_LABEL, namespace=namespace
        )
        ready_count = 0
        for ep_info in pods_info:
            container_statuses = ep_info.get("status", {}).get("containerStatuses")
            if container_statuses is not None and len(container_statuses) > 0:
                if container_statuses[0].get("ready"):
                    ready_count += 1
    return ready_count


@pytest.fixture(scope="function")
def nb_ensure_endpoint_count(request):
    """
    Validate and ensure the number of running noobaa endpoints
    """
    cls = request.cls
    min_ep_count = cls.MIN_ENDPOINT_COUNT
    max_ep_count = cls.MAX_ENDPOINT_COUNT

    assert min_ep_count <= max_ep_count
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        namespace = ocsci_config.ENV_DATA["cluster_namespace"]
    should_wait = False

    # prior to 4.6 we configured the ep count directly on the noobaa cr.
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        if version.get_semantic_ocs_version_from_config() < version.VERSION_4_6:
            noobaa = OCP(kind="noobaa", namespace=namespace)
            resource = noobaa.get()["items"][0]
            endpoints = resource.get("spec", {}).get("endpoints", {})

            if endpoints.get("minCount", -1) != min_ep_count:
                log.info(f"Changing minimum Noobaa endpoints to {min_ep_count}")
                params = f'{{"spec":{{"endpoints":{{"minCount":{min_ep_count}}}}}}}'
                noobaa.patch(resource_name="noobaa", params=params, format_type="merge")
                should_wait = True

            if endpoints.get("maxCount", -1) != max_ep_count:
                log.info(f"Changing maximum Noobaa endpoints to {max_ep_count}")
                params = f'{{"spec":{{"endpoints":{{"maxCount":{max_ep_count}}}}}}}'
                noobaa.patch(resource_name="noobaa", params=params, format_type="merge")
                should_wait = True

        else:
            storage_cluster = OCP(kind=constants.STORAGECLUSTER, namespace=namespace)
            resource = storage_cluster.get()["items"][0]
            resource_name = resource["metadata"]["name"]
            endpoints = (
                resource.get("spec", {})
                .get("multiCloudGateway", {})
                .get("endpoints", {})
            )

            if endpoints.get("minCount", -1) != min_ep_count:
                log.info(f"Changing minimum Noobaa endpoints to {min_ep_count}")
                params = f'{{"spec":{{"multiCloudGateway":{{"endpoints":{{"minCount":{min_ep_count}}}}}}}}}'
                storage_cluster.patch(
                    resource_name=resource_name, params=params, format_type="merge"
                )
                should_wait = True

            if endpoints.get("maxCount", -1) != max_ep_count:
                log.info(f"Changing maximum Noobaa endpoints to {max_ep_count}")
                params = f'{{"spec":{{"multiCloudGateway":{{"endpoints":{{"maxCount":{max_ep_count}}}}}}}}}'
                storage_cluster.patch(
                    resource_name=resource_name, params=params, format_type="merge"
                )
                should_wait = True

    if should_wait:
        # Wait for the NooBaa endpoint pods to stabilize
        try:
            for ready_nb_ep_count in TimeoutSampler(
                300, 30, get_ready_noobaa_endpoint_count, namespace
            ):
                if min_ep_count <= ready_nb_ep_count <= max_ep_count:
                    log.info(
                        "NooBaa endpoints stabilized. Ready endpoints:"
                        f" {ready_nb_ep_count}"
                    )
                    break
                log.info(
                    "Waiting for the NooBaa endpoints to stabilize. "
                    f"Current ready count: {ready_nb_ep_count}"
                )
        except TimeoutExpiredError:
            raise TimeoutExpiredError(
                "NooBaa endpoints did not stabilize in time.\nMin count:"
                f" {min_ep_count}, max count: {max_ep_count}, ready count:"
                f" {ready_nb_ep_count}"
            )
        log.info("Waiting for NooBaa DB pods to stabilize after endpoint scaling")
        wait_for_noobaa_db_ready()


@pytest.fixture(scope="class")
def pvc_clone_factory_class(request):
    return pvc_clone_factory_fixture(request)


@pytest.fixture(scope="session")
def pvc_clone_factory_session(request):
    return pvc_clone_factory_fixture(request)


@pytest.fixture(scope="function")
def pvc_clone_factory(request):
    return pvc_clone_factory_fixture(request)


def pvc_clone_factory_fixture(request):
    """
    Calling this fixture creates a clone from the specified PVC

    """
    instances = []

    def factory(
        pvc_obj,
        status=constants.STATUS_BOUND,
        clone_name=None,
        storageclass=None,
        size=None,
        access_mode=None,
        volume_mode=None,
        timeout=120,
    ):
        """
        Args:
            pvc_obj (PVC): PVC object from which clone has to be created
            status (str): If provided then factory waits for cloned PVC to
                reach the desired state
            clone_name (str): Name to be provided for cloned PVC
            storageclass (str): storage class to be used for cloned PVC
            size (int): The requested size for the cloned PVC. This should
                be same as the size of parent PVC for a successful clone
            access_mode (str): This decides the access mode to be used for
                the cloned PVC. eg: ReadWriteOnce, ReadOnlyMany, ReadWriteMany
            volume_mode (str): Volume mode for PVC. This should match the
                volume mode of parent PVC
            timeout (int): Time in seconds to wait for the PVC to reach the desired status.

        Returns:
            PVC: PVC instance

        """
        assert (
            pvc_obj.provisioner in constants.OCS_PROVISIONERS
        ), f"Unknown provisioner in PVC {pvc_obj.name}"
        no_interface = False
        if "rbd.csi.ceph.com" in pvc_obj.provisioner:
            clone_yaml = constants.CSI_RBD_PVC_CLONE_YAML
            interface = constants.CEPHBLOCKPOOL
        elif "cephfs.csi.ceph.com" in pvc_obj.provisioner:
            clone_yaml = constants.CSI_CEPHFS_PVC_CLONE_YAML
            interface = constants.CEPHFILESYSTEM
        elif pvc_obj.provisioner in [
            constants.LVM_PROVISIONER_4_11,
            constants.LVM_PROVISIONER,
        ]:
            clone_yaml = constants.CSI_RBD_PVC_CLONE_YAML
            no_interface = True
        size = size or pvc_obj.get().get("spec").get("resources").get("requests").get(
            "storage"
        )
        storageclass = storageclass or pvc_obj.backed_sc
        access_mode = access_mode or pvc_obj.get_pvc_access_mode
        volume_mode = volume_mode or pvc_obj.get_pvc_vol_mode

        # Create clone
        clone_pvc_obj = pvc.create_pvc_clone(
            sc_name=storageclass,
            parent_pvc=pvc_obj.name,
            clone_yaml=clone_yaml,
            pvc_name=clone_name,
            namespace=pvc_obj.namespace,
            storage_size=size,
            access_mode=access_mode,
            volume_mode=volume_mode,
        )
        instances.append(clone_pvc_obj)
        clone_pvc_obj.parent = pvc_obj
        clone_pvc_obj.volume_mode = volume_mode
        if not no_interface:
            clone_pvc_obj.interface = interface
        if status:
            helpers.wait_for_resource_state(clone_pvc_obj, status, timeout=timeout)
        return clone_pvc_obj

    def finalizer():
        """
        Delete the cloned PVCs

        """
        pv_objs = []

        # Get PV form PVC instances and delete PVCs
        for instance in instances:
            if not instance.is_deleted:
                pv_objs.append(instance.backed_pv_obj)
                instance.delete()
                instance.ocp.wait_for_delete(instance.name)

        # Wait for PVs to delete
        helpers.wait_for_pv_delete(pv_objs)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session", autouse=True)
def reportportal_customization(request):
    if ocsci_config.REPORTING.get("rp_launch_url"):
        request.config._metadata["RP Launch URL:"] = ocsci_config.REPORTING[
            "rp_launch_url"
        ]


@pytest.fixture(scope="function")
def login_factory(request):
    return login_factory_fixture(request)


@pytest.fixture(scope="class")
def login_factory_class(request):
    return login_factory_fixture(request)


@pytest.fixture(scope="session")
def login_factory_session(request):
    return login_factory_fixture(request)


def login_factory_fixture(request):
    """
    Calling this fixture will login into console using other user(user other than kubeadmin)
    """
    drivers = []

    def factory(username, password):
        driver = login_ui(username=username, password=password)
        drivers.append(driver)
        return driver

    def finalizer():
        for driver in drivers:
            close_browser()

    request.addfinalizer(finalizer)

    return factory


@pytest.fixture()
def multi_pvc_clone_factory(pvc_clone_factory, pod_factory):
    """
    Calling this fixture creates clone from each PVC in the provided list of PVCs

    """

    def factory(
        pvc_obj,
        status=constants.STATUS_BOUND,
        clone_name=None,
        storageclass=None,
        size=None,
        access_mode=None,
        volume_mode=None,
        wait_each=False,
        attach_pods=False,
        verify_data_integrity=False,
        file_name=None,
    ):
        """
        Args:
            pvc_obj (list): List PVC object from which clone has to be created
            status (str): If provided then factory waits for cloned PVC to
                reach the desired state
            clone_name (str): Name to be provided for cloned PVC
            storageclass (str): storage class to be used for cloned PVC
            size (int): The requested size for the cloned PVC. This should
                be same as the size of parent PVC for a successful clone
            access_mode (str): This decides the access mode to be used for
                the cloned PVC. eg: ReadWriteOnce, ReadOnlyMany, ReadWriteMany
            volume_mode (str): Volume mode for PVC. This should match the
                volume mode of parent PVC
            wait_each(bool): True to wait for each PVC to be in status 'status'
                before creating next PVC, False otherwise
            attach_pods(bool): True if we want to attach PODs to the cloned PVCs, False otherwise.
            verify_data_integrity(bool): True if we want to verify data integrity by checking the existence and md5sum
                                            of file in the cloned PVC, False otherwise.
            file_name(str): The name of the file for which data integrity is to be checked.

        Returns:
            PVC: List PVC instance

        """
        cloned_pvcs = []

        status_tmp = status if wait_each else ""

        log.info("Started creation of clones of the PVCs.")
        for obj in pvc_obj:
            # Create clone
            clone_pvc_obj = pvc_clone_factory(
                pvc_obj=obj,
                clone_name=clone_name,
                storageclass=storageclass,
                size=size,
                access_mode=access_mode,
                volume_mode=volume_mode,
                status=status_tmp,
            )
            cloned_pvcs.append(clone_pvc_obj)

        if status and not wait_each:
            for cloned_pvc in cloned_pvcs:
                helpers.wait_for_resource_state(cloned_pvc, status)

        log.info("Successfully created clones of the PVCs.")

        if attach_pods:
            # Attach PODs to cloned PVCs
            cloned_pod_objs = list()
            for cloned_pvc_obj in cloned_pvcs:
                if cloned_pvc_obj.get_pvc_vol_mode == constants.VOLUME_MODE_BLOCK:
                    cloned_pod_objs.append(
                        pod_factory(
                            pvc=cloned_pvc_obj,
                            raw_block_pv=True,
                            status=constants.STATUS_RUNNING,
                            pod_dict_path=constants.CSI_RBD_RAW_BLOCK_POD_YAML,
                        )
                    )
                else:
                    cloned_pod_objs.append(
                        pod_factory(pvc=cloned_pvc_obj, status=constants.STATUS_RUNNING)
                    )

            # Verify that the fio exists and md5sum matches
            if verify_data_integrity:
                verify_data_integrity_for_multi_pvc_objs(
                    cloned_pod_objs, pvc_obj, file_name
                )

            return cloned_pvcs, cloned_pod_objs

        return cloned_pvcs

    return factory


@pytest.fixture(scope="function")
def multiple_snapshot_and_clone_of_postgres_pvc_factory(
    request,
    multi_snapshot_factory,
    multi_snapshot_restore_factory,
    multi_pvc_clone_factory,
):
    """
    Calling this fixture creates multiple snapshots & clone of postgres PVC
    """
    instances = []

    def factory(pvc_size_new, pgsql, sc_name=None):
        """
        Args:
            pvc_size_new (int): Resize/Expand the pvc size
            pgsql (obj): Pgsql obj

        Returns:
            Postgres pod: Pod instances

        """

        # Get postgres pvc list obj
        postgres_pvcs_obj = pgsql.get_postgres_pvc()

        snapshots = multi_snapshot_factory(pvc_obj=postgres_pvcs_obj)
        log.info("Created snapshots from all the PVCs and snapshots are in Ready state")

        restored_pvc_objs = multi_snapshot_restore_factory(
            snapshot_obj=snapshots, storageclass=sc_name
        )
        log.info("Created new PVCs from all the snapshots")

        cloned_pvcs = multi_pvc_clone_factory(
            pvc_obj=restored_pvc_objs,
            volume_mode=constants.VOLUME_MODE_FILESYSTEM,
            storageclass=sc_name,
        )
        log.info("Created new PVCs from all restored volumes")

        # Attach a new pgsql pod cloned pvcs
        sset_list = pgsql.attach_pgsql_pod_to_claim_pvc(
            pvc_objs=cloned_pvcs, postgres_name="postgres-clone", run_benchmark=False
        )
        instances.extend(sset_list)

        # Resize cloned PVCs
        for pvc_obj in cloned_pvcs:
            log.info(f"Expanding size of PVC {pvc_obj.name} to {pvc_size_new}G")
            pvc_obj.resize_pvc(pvc_size_new, True)

        new_snapshots = multi_snapshot_factory(pvc_obj=cloned_pvcs)
        log.info(
            "Created snapshots from all the cloned PVCs"
            " and snapshots are in Ready state"
        )

        new_restored_pvc_objs = multi_snapshot_restore_factory(
            snapshot_obj=new_snapshots, storageclass=sc_name
        )
        log.info("Created new PVCs from all the snapshots and in Bound state")
        # Attach a new pgsql pod restored pvcs
        pgsql_obj_list = pgsql.attach_pgsql_pod_to_claim_pvc(
            pvc_objs=new_restored_pvc_objs,
            postgres_name="postgres-clone-restore",
            run_benchmark=False,
        )
        instances.extend(pgsql_obj_list)

        # Resize restored PVCs
        for pvc_obj in new_restored_pvc_objs:
            log.info(f"Expanding size of PVC {pvc_obj.name} to {pvc_size_new}G")
            pvc_obj.resize_pvc(pvc_size_new, True)

        return instances

    def finalizer():
        """
        Delete the list of pod objects created

        """
        for instance in instances:
            if not instance.is_deleted:
                instance.delete()
                instance.ocp.wait_for_delete(instance.name)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def es(request):
    """
    Create In-cluster elastic-search deployment for benchmark-operator tests.

    using the name es - as shortcut for elastic-search for simplicity
    """

    def teardown():
        es.cleanup()

    request.addfinalizer(teardown)

    es = ElasticSearch()

    return es


@pytest.fixture(scope="session")
def setup_ui_session(request):
    return setup_ui_fixture(request)


@pytest.fixture(scope="class")
def setup_ui_class(request):
    return setup_ui_fixture(request)


@pytest.fixture(scope="class")
def setup_ui_class_factory(request):
    # The problem with class scope fixtures is that they are executed always the first, when the class is loaded.
    # This fixture is used to control fixture execution order, and call the fixture from within the test, after
    # switch_to_provider fixture with autouse=True will be executed (for example).
    # This way we can control the order of execution and perform login to management-console only after
    # switching the context.
    def factory():
        setup_ui_fixture(request)

    return factory


@pytest.fixture(scope="function")
def setup_ui(request):
    return setup_ui_fixture(request)


def setup_ui_fixture(request):
    driver = login_ui()

    def finalizer():
        close_browser()

    request.addfinalizer(finalizer)

    return driver


@pytest.fixture(scope="session")
def setup_acm_ui(request):
    # Try to find any test in the session with via_ui parameter
    via_ui_value = None

    # Check all test items in the session
    for item in request.session.items:
        if hasattr(item, "callspec") and "via_ui" in item.callspec.params:
            via_ui_value = item.callspec.params["via_ui"]
            # If any test has via_ui=True, we need to set up
            if via_ui_value is True:
                break

    # If via_ui is explicitly False for all tests (or only False tests exist), skip
    if via_ui_value is False:
        log.info("Skipping Setting Up ACM UI")
        return None

    # Default behavior: run the fixture (when via_ui=True or not specified)
    return setup_acm_ui_fixture(request)


def setup_acm_ui_fixture(request):
    restore_ctx_index = ocsci_config.cur_index
    ocsci_config.switch_acm_ctx()
    driver = login_to_acm()

    def finalizer():
        close_browser()
        log.info("Switching back to the initial cluster context")
        ocsci_config.switch_ctx(restore_ctx_index)

    request.addfinalizer(finalizer)

    return driver


@pytest.fixture(scope="session", autouse=True)
def use_client_proxy(request):
    """
    This fixture configure required env variables for using client http proxy
    if configured.
    """
    if (
        ocsci_config.DEPLOYMENT.get("proxy")
        or ocsci_config.DEPLOYMENT.get("disconnected")
        or ocsci_config.ENV_DATA.get("private_link")
        or ocsci_config.DEPLOYMENT.get("ipv6")
    ) and ocsci_config.ENV_DATA.get("client_http_proxy"):
        log.info(
            f"Configuring client proxy: {ocsci_config.ENV_DATA['client_http_proxy']}"
        )
        os.environ["http_proxy"] = ocsci_config.ENV_DATA["client_http_proxy"]
        os.environ["https_proxy"] = ocsci_config.ENV_DATA["client_http_proxy"]
        os.environ["no_proxy"] = ",".join(constants.NO_PROXY_LOCALHOST)


@pytest.fixture(scope="session", autouse=True)
def load_cluster_info_file(request):
    """
    This fixture tries to load cluster_info.json file if exists (on cluster
    installed via Flexy) and apply the information to the config object (for
    example related to disconnected cluster)
    """
    load_cluster_info()


@pytest.fixture(scope="module")
def pv_encryption_kms_setup_factory_module(request):
    """
    Create vault resources and setup csi-kms-connection-details configMap
    """

    # set the KMS provider based on KMS_PROVIDER env value.
    if ocsci_config.ENV_DATA["KMS_PROVIDER"].lower() == constants.HPCS_KMS_PROVIDER:
        return pv_encryption_hpcs_setup_factory(request)
    elif ocsci_config.ENV_DATA["KMS_PROVIDER"] == constants.AZURE_KV_PROVIDER_NAME:
        return pv_encryption_azure_kv_setup_factory(request)
    else:
        return pv_encryption_vault_setup_factory(request)


@pytest.fixture(scope="function")
def pv_encryption_kms_setup_factory(request):
    """
    Create vault resources and setup csi-kms-connection-details configMap
    """

    # set the KMS provider based on KMS_PROVIDER env value.
    if ocsci_config.ENV_DATA["KMS_PROVIDER"].lower() == constants.HPCS_KMS_PROVIDER:
        return pv_encryption_hpcs_setup_factory(request)
    elif ocsci_config.ENV_DATA["KMS_PROVIDER"] == constants.AZURE_KV_PROVIDER_NAME:
        return pv_encryption_azure_kv_setup_factory(request)
    else:
        return pv_encryption_vault_setup_factory(request)


def pv_encryption_vault_setup_factory(request):
    """
    Create vault resources and setup csi-kms-connection-details configMap

    """
    vault = KMS.Vault()

    def factory(kv_version, use_vault_namespace=False):
        """
        Args:
            kv_version(str): KV version to be used, either v1 or v2
            use_vault_namespace (bool): True, to use vault namespace
        Returns:
            object: Vault(KMS) object
        """
        vault.gather_init_vault_conf()
        vault.update_vault_env_vars()

        # Check if cert secrets already exist, if not create cert resources
        ocp_obj = OCP(
            kind="secret", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        try:
            ocp_obj.get_resource(resource_name="ocs-kms-ca-secret", column="NAME")
        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                vault.create_ocs_vault_cert_resources()

        # Create vault namespace, backend path and policy in vault
        vault_resource_name = create_unique_resource_name("test", "vault")
        if use_vault_namespace:
            vault.vault_create_namespace(namespace=vault_resource_name)
        vault.vault_create_backend_path(
            backend_path=vault_resource_name, kv_version=kv_version
        )
        vault.vault_create_policy(policy_name=vault_resource_name)

        # If csi-kms-connection-details exists, edit the configmap to add new vault config
        ocp_obj = OCP(
            kind="configmap", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )

        try:
            ocp_obj.get_resource(
                resource_name="csi-kms-connection-details", column="NAME"
            )
            new_kmsid = vault_resource_name
            vdict = defaults.VAULT_CSI_CONNECTION_CONF
            for key in vdict.keys():
                old_key = key
            vdict[new_kmsid] = vdict.pop(old_key)
            vdict[new_kmsid][
                "VAULT_ADDR"
            ] = f"https://{vault.vault_server}:{vault.port}"
            vdict[new_kmsid]["VAULT_BACKEND_PATH"] = vault_resource_name
            if use_vault_namespace:
                vdict[new_kmsid]["VAULT_NAMESPACE"] = vault.vault_namespace
            vault.kmsid = vault_resource_name
            if kv_version == "v1":
                vdict[new_kmsid]["VAULT_BACKEND"] = "kv"
            else:
                vdict[new_kmsid]["VAULT_BACKEND"] = "kv-v2"
            KMS.update_csi_kms_vault_connection_details(vdict)

        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                vault.kmsid = "1-vault"
                vault.create_vault_csi_kms_connection_details(kv_version=kv_version)

        return vault

    def finalizer():
        """
        Remove the vault config from csi-kms-connection-details configMap

        """
        if len(KMS.get_encryption_kmsid()) > 1:
            KMS.remove_kmsid(vault.kmsid)
        if vault.vault_namespace:
            vault.remove_vault_backend_path(vault_namespace=vault.vault_namespace)
            vault.remove_vault_policy(vault_namespace=vault.vault_namespace)
        else:
            vault.remove_vault_backend_path()
            vault.remove_vault_policy()
        if vault.vault_namespace:
            vault.remove_vault_namespace()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def pv_encryption_kmip_setup_factory(request):
    """
    Create KMIP resources and setup csi-kms-connection-details configMap

    """
    kmip = KMS.KMIP()

    def factory():
        """
        Returns:
            object: KMIP (KMS) object
        """
        kmip.update_kmip_env_vars()
        get_ksctl_cli()
        kmip.kmsid = create_unique_resource_name("test", "kmip")
        kmip.kmip_secret_name = kmip.create_kmip_secret(type="csi")

        # If csi-kms-connection-details exists, edit the configmap to add new kmip config
        ocp_obj = OCP(
            kind="configmap", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )

        try:
            ocp_obj.get_resource(
                resource_name="csi-kms-connection-details", column="NAME"
            )
            # new_kmsid = vault_resource_name
            vdict = defaults.KMIP_CSI_CONNECTION_CONF
            for key in vdict.keys():
                old_key = key
            vdict[kmip.kmsid] = vdict.pop(old_key)
            vdict[kmip.kmsid]["KMS_SERVICE_NAME"] = kmip.kmsid
            vdict[kmip.kmsid][
                "KMIP_ENDPOINT"
            ] = f"{kmip.kmip_endpoint}:{kmip.kmip_port}"
            vdict[kmip.kmsid]["KMIP_SECRET_NAME"] = kmip.kmip_secret_name
            vdict[kmip.kmsid]["TLS_SERVER_NAME"] = kmip.kmip_tls_server_name
            KMS.update_csi_kms_vault_connection_details(vdict)

        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                kmip.kmsid = "1-kmip"
                kmip.create_kmip_csi_kms_connection_details()

        return kmip

    def finalizer():
        """
        Remove the kmip config from csi-kms-connection-details configMap

        """
        if len(KMS.get_encryption_kmsid()) > 1:
            KMS.remove_kmsid(kmip.kmsid)
        if kmip.kmip_secret_name:
            run_cmd(
                f"oc delete secret {kmip.kmip_secret_name} -n"
                f" {ocsci_config.ENV_DATA['cluster_namespace']}"
            )
        if kmip.kmip_key_identifier:
            kmip.delete_ciphertrust_key(key_id=kmip.kmip_key_identifier)

    request.addfinalizer(finalizer)
    return factory


def pv_encryption_hpcs_setup_factory(request):
    """
    Create hpcs resources and setup csi-kms-connection-details configMap

    """
    hpcs = KMS.HPCS()

    def factory(kv_version):
        """
        Args:
            kv_version(str): KV version to be used
        Returns:
            object: HPCS(KMS) object
        Raises:
            CommandFailed: if fails to get csi-kms-connection-details configmap
        """
        hpcs.gather_init_hpcs_conf()

        # Create hpcs secret with a unique name otherwise raise error if it already exists.
        hpcs.ibm_kp_secret_name = hpcs.create_ibm_kp_kms_secret()

        # Create or update hpcs related confimap.
        hpcs_resource_name = create_unique_resource_name("test", "hpcs")
        ocp_obj = OCP(
            kind="configmap", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        # If csi-kms-connection-details exists, edit the configmap to add new hpcs config
        try:
            ocp_obj.get_resource(
                resource_name="csi-kms-connection-details", column="NAME"
            )
            new_kmsid = hpcs_resource_name
            hdict = defaults.HPCS_CSI_CONNECTION_CONF
            for key in hdict.keys():
                old_key = key
            hdict[new_kmsid] = hdict.pop(old_key)
            hdict[new_kmsid][
                "IBM_KP_SERVICE_INSTANCE_ID"
            ] = hpcs.ibm_kp_service_instance_id
            hdict[new_kmsid]["IBM_KP_SECRET_NAME"] = hpcs.ibm_kp_secret_name
            hdict[new_kmsid]["IBM_KP_BASE_URL"] = hpcs.ibm_kp_base_url
            hdict[new_kmsid]["IBM_KP_TOKEN_URL"] = hpcs.ibm_kp_token_url
            hdict[new_kmsid]["KMS_SERVICE_NAME"] = new_kmsid
            hpcs.kmsid = hpcs_resource_name
            KMS.update_csi_kms_vault_connection_details(hdict)

        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                hpcs.kmsid = "1-hpcs"
                hpcs.create_hpcs_csi_kms_connection_details()

        return hpcs

    def finalizer():
        """
        Remove the hpcs config from csi-kms-connection-details configMap

        """
        if len(KMS.get_encryption_kmsid()) > 1:
            KMS.remove_kmsid(hpcs.kmsid)
        # remove the kms secret created to store hpcs creds
        hpcs.delete_resource(
            hpcs.ibm_kp_secret_name,
            "secret",
            ocsci_config.ENV_DATA["cluster_namespace"],
        )

    request.addfinalizer(finalizer)
    return factory


def pv_encryption_azure_kv_setup_factory(request):
    """
    Create a Azure KV resource and returh the azure KV Object.
    """
    kms = KMS.AzureKV()

    def factory():
        """
        Create a Azure KV resources in the cluster
        """
        # setup KMS connection details.
        kms.create_azure_kv_csi_kms_connection_details()
        return kms

    def finalizer():
        """
        Cleanup Azure KV resources from the cluster.
        """
        kms.remove_kmsid()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def cephblockpool_factory_ui_class(request, setup_ui_class):
    return cephblockpool_factory_ui_fixture(request, setup_ui_class)


@pytest.fixture(scope="session")
def cephblockpool_factory_ui_session(request, setup_ui_session):
    return cephblockpool_factory_ui_fixture(request, setup_ui_session)


@pytest.fixture(scope="function")
def cephblockpool_factory_ui(request, setup_ui):
    return cephblockpool_factory_ui_fixture(request, setup_ui)


def cephblockpool_factory_ui_fixture(request, setup_ui):
    """
    This funcion create new cephblockpool
    """
    instances = []

    def factory(
        replica=3,
        compression=False,
    ):
        """
        Args:
            replica (int): size of pool 2,3 supported for now
            compression (bool): True to enable compression otherwise False
        Return:
            (ocs_ci.ocs.resource.ocs) ocs object of the CephBlockPool.

        """
        blockpool_ui_object = BlockPoolUI()
        pool_name, pool_status = blockpool_ui_object.create_pool(
            replica=replica, compression=compression
        )
        if pool_status:
            log.info(
                f"Pool {pool_name} with replica {replica} and compression"
                f" {compression} was created and is in ready state"
            )
            ocs_blockpool_obj = create_ocs_object_from_kind_and_name(
                kind=constants.CEPHBLOCKPOOL,
                resource_name=pool_name,
            )
            instances.append(ocs_blockpool_obj)
            return ocs_blockpool_obj
        else:
            blockpool_ui_object.take_screenshot()
            if pool_name:
                instances.append(
                    create_ocs_object_from_kind_and_name(
                        kind=constants.CEPHBLOCKPOOL, resource_name=pool_name
                    )
                )
            raise PoolDidNotReachReadyState(
                f"Pool {pool_name} with replica {replica} and compression {compression}"
                " did not reach ready state"
            )

    def finalizer():
        """
        Delete the cephblockpool from ui and if fails from cli
        """

        for instance in instances:
            try:
                instance.get()
            except CommandFailed:
                log.warning("Pool is already deleted")
                continue
            blockpool_ui_obj = BlockPoolUI()
            if not blockpool_ui_obj.delete_pool(instance.name):
                instance.delete()
                raise PoolNotDeletedFromUI(
                    f"Could not delete block pool {instance.name} from UI."
                    " Deleted from CLI"
                )
            cbp_ocp = OCP(
                kind=constants.CEPHBLOCKPOOL,
                namespace=config.ENV_DATA["cluster_namespace"],
            )
            cbp_ocp.wait_for_delete(resource_name=instance.name, timeout=300)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def storageclass_factory_ui_class(
    request, cephblockpool_factory_ui_class, setup_ui_class
):
    return storageclass_factory_ui_fixture(
        request, cephblockpool_factory_ui_class, setup_ui_class
    )


@pytest.fixture(scope="session")
def storageclass_factory_ui_session(
    request, cephblockpool_factory_ui_session, setup_ui_session
):
    return storageclass_factory_ui_fixture(
        request, cephblockpool_factory_ui_session, setup_ui_session
    )


@pytest.fixture(scope="function")
def storageclass_factory_ui(request, cephblockpool_factory_ui, setup_ui):
    return storageclass_factory_ui_fixture(request, cephblockpool_factory_ui, setup_ui)


def storageclass_factory_ui_fixture(request, cephblockpool_factory_ui, setup_ui):
    """
    The function create new storage class without encryption and creates an encrypted storage class vi UI
    if the flag encryption is set to True
    """
    instances = []

    def factory(
        provisioner=constants.OCS_PROVISIONERS[0],
        compression=False,
        replica=3,
        create_new_pool=False,
        encryption=False,
        reclaim_policy=constants.RECLAIM_POLICY_DELETE,
        default_pool=constants.DEFAULT_BLOCKPOOL,
        existing_pool=None,
        backend_path=None,
        vault_namespace=None,
        vol_binding_mode="Immediate",
        service_name=None,
        kms_address=None,
        tls_server_name=None,
    ):
        """
        Args:
            provisioner (str): The name of the provisioner. Default is openshift-storage.rbd.csi.ceph.com
            compression (bool): if create_new_pool is True, compression will be set if True.
            replica (int): if create_new_pool is True, replica will be set.
            create_new_pool (bool): True to create new pool with factory.
            encryption (bool): enable PV encryption if True.
            reclaim_policy (str): Reclaim policy for the storageclass.
            existing_pool(str): Use pool name for storageclass.
        Return:
            (ocs_ci.ocs.resource.ocs) ocs object of the storageclass.

        """
        global sc_name
        storageclass_ui_object = StorageClassUI()
        if encryption:
            sc_name = storageclass_ui_object.create_encrypted_storage_class_ui(
                backend_path=backend_path,
                reclaim_policy=reclaim_policy,
                provisioner=provisioner,
                vol_binding_mode=vol_binding_mode,
                service_name=service_name,
                kms_address=kms_address,
                tls_server_name=tls_server_name,
            )
        else:
            if existing_pool is None and create_new_pool is False:
                pool_name = default_pool
            if create_new_pool is True:
                pool_ocs_obj = cephblockpool_factory_ui(
                    replica=replica, compression=compression
                )
                pool_name = pool_ocs_obj.name
            if existing_pool is not None:
                pool_name = existing_pool
            sc_name = storageclass_ui_object.create_storageclass(pool_name)
        if sc_name is None:
            log.error("Storageclass was not created")
            raise StorageclassNotCreated(
                "Storageclass is not found in storageclass list page"
            )
        else:
            log.info(f"Storageclass created with name {sc_name}")
            sc_obj = create_ocs_object_from_kind_and_name(
                resource_name=sc_name, kind=constants.STORAGECLASS
            )
            instances.append(sc_obj)
            log.info(f"{sc_obj.get()}")
            return sc_obj

    def finalizer():
        for instance in instances:
            try:
                instance.get()
            except CommandFailed:
                log.warning("Storageclass is already deleted")
                continue
            storageclass_ui_obj = StorageClassUI()
            if not storageclass_ui_obj.delete_rbd_storage_class(instance.name):
                instance.delete()
                raise StorageClassNotDeletedFromUI(
                    f"Could not delete storageclass {instances.name} from UI."
                    "Deleted from CLI"
                )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def vault_tenant_sa_setup_factory(request):
    """
    Create vault resources and setup csi-kms-connection-details configMap for
    vault tenant sa method of PV encryption

    """
    vault = KMS.Vault()

    def factory(
        kv_version,
        use_auth_path=True,
        use_vault_namespace=False,
        use_backend=False,
    ):
        """
        Args:
            kv_version (str): KV version to be used, either v1 or v2
            use_auth_path (bool): Use a non-default auth path (used with kubernetes auth method)
            use_vault_namespace (bool): Use namespace in Vault
            use_backend (bool): Specify VaultBackend variable in the configmap when set to True

        Returns:
            object: Vault(KMS) object

        """
        vault.gather_init_vault_conf()
        vault.update_vault_env_vars()

        # Check if cert secrets already exist, if not create cert resources
        ocp_obj = OCP(
            kind="secret", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        try:
            ocp_obj.get_resource(resource_name="ocs-kms-ca-secret", column="NAME")
        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                vault.create_ocs_vault_cert_resources()

        # Create vault namespace, backend path and policy in vault
        vault_resource_name = create_unique_resource_name("test", "vault")

        if use_vault_namespace:
            vault.vault_create_namespace(namespace=vault_resource_name)

        vault.vault_create_backend_path(
            backend_path=vault_resource_name, kv_version=kv_version
        )
        vault.vault_create_policy(policy_name=vault_resource_name)
        vault.kmsid = vault_resource_name

        vault.create_token_reviewer_resources()
        if use_auth_path and use_vault_namespace:
            vault.vault_kube_auth_setup(
                auth_path=vault_resource_name, auth_namespace=vault.vault_namespace
            )
        elif use_auth_path:
            vault.vault_kube_auth_setup(auth_path=vault_resource_name)
        elif use_vault_namespace:
            vault.vault_kube_auth_setup(auth_namespace=vault.vault_namespace)
        else:
            vault.vault_kube_auth_setup()

        # If csi-kms-connection-details exists, edit the configmap to add new vault config
        ocp_obj = OCP(
            kind="configmap", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        try:
            ocp_obj.get_resource(
                resource_name="csi-kms-connection-details", column="NAME"
            )
            vdict = copy.deepcopy(defaults.VAULT_TENANT_SA_CONNECTION_CONF)
            for key in vdict.keys():
                old_key = key
            vdict[vault.kmsid] = vdict.pop(old_key)
            vdict[vault.kmsid][
                "vaultAddress"
            ] = f"https://{vault.vault_server}:{vault.port}"
            vdict[vault.kmsid]["vaultBackendPath"] = vault_resource_name
            if not ocsci_config.ENV_DATA.get("VAULT_CA_ONLY", None):
                vdict[vault.kmsid]["vaultClientCertFromSecret"] = (
                    get_default_if_keyval_empty(
                        ocsci_config.ENV_DATA,
                        "VAULT_CLIENT_CERT",
                        defaults.VAULT_DEFAULT_CLIENT_CERT,
                    )
                )
                vdict[vault.kmsid]["vaultClientCertKeyFromSecret"] = (
                    get_default_if_keyval_empty(
                        ocsci_config.ENV_DATA,
                        "VAULT_CLIENT_KEY",
                        defaults.VAULT_DEFAULT_CLIENT_KEY,
                    )
                )
            else:
                vdict[vault.kmsid].pop("vaultClientCertFromSecret")
                vdict[vault.kmsid].pop("vaultClientCertKeyFromSecret")
            if use_vault_namespace:
                vdict[vault.kmsid]["vaultNamespace"] = vault.vault_namespace
                vdict[vault.kmsid]["vaultAuthNamespace"] = vault.vault_namespace
            else:
                vdict[vault.kmsid].pop("vaultNamespace")
                vdict[vault.kmsid].pop("vaultAuthNamespace")
            if use_auth_path:
                vdict[vault.kmsid][
                    "vaultAuthPath"
                ] = f"/v1/auth/{vault_resource_name}/login"
            else:
                vdict[vault.kmsid].pop("vaultAuthPath")
            if use_backend:
                if kv_version == "v1":
                    vdict[vault.kmsid]["vaultBackend"] = "kv"
                else:
                    vdict[vault.kmsid]["vaultBackend"] = "kv-v2"
            else:
                vdict[vault.kmsid].pop("vaultBackend")
            KMS.update_csi_kms_vault_connection_details(vdict)

        except CommandFailed as cfe:
            if "not found" not in str(cfe):
                raise
            else:
                vault.kmsid = "vault-tenant-sa"
                vault.create_vault_csi_kms_connection_details(
                    kv_version=kv_version, vault_auth_method=constants.VAULT_TENANT_SA
                )
        return vault

    def finalizer():
        """
        Cleanup for vault resources and csi-kms-connection-details configMap

        """
        vault.remove_vault_backend_path()
        vault.remove_vault_policy()
        if "VAULT_NAMESPACE" in os.environ:
            vault.remove_vault_namespace()
        KMS.remove_token_reviewer_resources()
        if len(KMS.get_encryption_kmsid()) > 1:
            KMS.remove_kmsid(vault.kmsid)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session")
def nsfs_interface_session(request, service_account_factory_session):
    return nsfs_interface_fixture(request, service_account_factory_session)


@pytest.fixture(scope="function")
def nsfs_interface(request, service_account_factory):
    return nsfs_interface_fixture(request, service_account_factory)


def nsfs_interface_fixture(request, service_account_factory):
    created_deployments = []

    def nsfs_interface_deployment_factory(pvc_name, pvc_mount_path="/nsfs"):
        """
        A factory for creating an NSFS deployment whose pods can be used as a filesystem interface
        for the NSFS PVC and bucket.

        Args:
            pvc_name (str): The name of the PVC to mount
            pvc_mount_path (str, optional): The filesystem path in which the PVC should be mounted. Defaults to '/nsfs'.

        Returns:
            (OCS): The OCS object of the NSFS deployment

        """
        nsfs_deployment_data = templating.load_yaml(constants.NSFS_INTERFACE_YAML)
        nsfs_deployment_data["metadata"]["name"] = create_unique_resource_name(
            "nsfs-interface", "deployment"
        )
        nsfs_deployment_data["metadata"]["namespace"] = ocsci_config.ENV_DATA[
            "cluster_namespace"
        ]
        uid = nsfs_deployment_data["metadata"]["name"].split("-")[-1]
        nsfs_deployment_data["spec"]["selector"]["matchLabels"]["app"] += f"-{uid}"
        nsfs_deployment_data["spec"]["template"]["metadata"]["labels"][
            "app"
        ] += f"-{uid}"
        vol_mnt = nsfs_deployment_data["spec"]["template"]["spec"]["containers"][0][
            "volumeMounts"
        ][0]
        vol_mnt["name"] = pvc_name
        vol_mnt["mountPath"] = pvc_mount_path
        volumes = nsfs_deployment_data["spec"]["template"]["spec"]["volumes"][0]
        volumes["name"] = pvc_name
        volumes["persistentVolumeClaim"]["claimName"] = pvc_name

        # Set a privileged service account for the NSFS deployment
        proj_obj = ocp.OCP(
            kind=constants.NAMESPACE,
            namespace=ocsci_config.ENV_DATA["cluster_namespace"],
        )
        sa_acc = service_account_factory(project=proj_obj)
        add_scc_policy(sa_acc, namespace=ocsci_config.ENV_DATA["cluster_namespace"])
        nsfs_deployment_data["spec"]["template"]["spec"][
            "serviceAccountName"
        ] = sa_acc.name

        if ocsci_config.DEPLOYMENT.get("disconnected"):
            update_container_with_mirrored_image(nsfs_deployment_data)

        deployment_obj = helpers.create_resource(**nsfs_deployment_data)
        created_deployments.append(deployment_obj)
        return deployment_obj

    def nsfs_interface_deployment_cleanup():
        """
        Delete the deployment that was created for the test

        """
        for deploy in created_deployments:
            deploy.delete()
            deploy.ocp.wait_for_delete(deploy.name)

    request.addfinalizer(nsfs_interface_deployment_cleanup)
    return nsfs_interface_deployment_factory


@pytest.fixture(scope="class")
def mcg_account_factory_class(request, mcg_obj_session):
    return mcg_account_factory_fixture(request, mcg_obj_session)


@pytest.fixture(scope="function")
def mcg_account_factory(request, mcg_obj_session):
    return mcg_account_factory_fixture(request, mcg_obj_session)


def mcg_account_factory_fixture(
    request,
    mcg_obj_session,
    cluster_context=ocsci_config.RunWithProviderConfigContextIfAvailable,
):
    created_accounts = []

    def mcg_account_factory_implementation(
        name,
        default_resource=constants.DEFAULT_NOOBAA_BACKINGSTORE,
        nsfs_account_config=False,
        uid=-1,
        gid=-1,
        new_buckets_path="/",
        nsfs_only=False,
        allow_bucket_create=True,
        ssl=True,
    ):
        """
        Create a new MCG account with the given parameters

        Args:
            name (str): Name of the user; Has to be RFC 1123 compliant
            default_resource (str): Default resource for the user
            new_buckets_path (str): The FS path in which new buckets will be created
            nsfs_account_config (bool): Whether the user has an NSFS account config
            uid (str): UID of the user
            gid (str): GID of the user
            nsfs_only (bool): Whether the user has access to NSFS only
            allow_bucket_create (bool): Whether the user is allowed to create buckets
            ssl (bool): Whether to use SSL for the connection

        Returns:
            A dictionary containing the S3 credentials, with the following keys:
            access_key (str)
            access_key_id (str)
            endpoint (str)
            ssl (bool)

        """
        if uid == -1:
            uid = random.randint(1000, 10000)
        if gid == -1:
            gid = random.randint(1000, 10000)

        with cluster_context():
            # Build the mcg-cli command for creating an account
            cli_cmd = (
                f"account create {name} "
                f"--allow_bucket_create={allow_bucket_create} "
                f"--default_resource {default_resource} "
                f"--gid {gid} "
                f"--new_buckets_path {new_buckets_path} "
                f"--nsfs_account_config={nsfs_account_config} "
                f"--nsfs_only={nsfs_only} "
                f"--uid {uid} "
            )

            # Create the account
            acc_creation_process_output = mcg_obj_session.exec_mcg_cmd(cli_cmd)
            created_accounts.append(name)

            # Verify that the account was created successfuly and that the response contains the needed data
            assert "access_key" in str(acc_creation_process_output).lower(), (
                "Did not find access_key in account creation response. Response:"
                f" {str(acc_creation_process_output)}"
            )

            # Prepare the credentials dict
            acc_secret_dict = OCP(
                kind="secret", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
            ).get(f"noobaa-account-{name}")
            access_key_id = base64.b64decode(
                acc_secret_dict["data"]["AWS_ACCESS_KEY_ID"]
            ).decode()
            access_key = base64.b64decode(
                acc_secret_dict["data"]["AWS_SECRET_ACCESS_KEY"]
            ).decode()

        return {
            "access_key_id": access_key_id,
            "access_key": access_key,
            "endpoint": mcg_obj_session.s3_endpoint,
            "ssl": ssl,
        }

    def mcg_account_factory_cleanup():
        with cluster_context():
            for acc_name in created_accounts:
                log.info(f"Deleting MCG account {acc_name}")
                deletion_process_output = mcg_obj_session.exec_mcg_cmd(
                    f"account delete {acc_name}"
                )
                assert "Deleted" in str(deletion_process_output)

    request.addfinalizer(mcg_account_factory_cleanup)
    return mcg_account_factory_implementation


@pytest.fixture(scope="function")
def nsfs_bucket_factory(
    namespace_store_factory,
    nsfs_interface,
    mcg_obj_session,
    mcg_account_factory,
    bucket_factory,
):
    return nsfs_bucket_factory_fixture(
        namespace_store_factory,
        nsfs_interface,
        mcg_obj_session,
        mcg_account_factory,
        bucket_factory,
    )


def nsfs_bucket_factory_fixture(
    namespace_store_factory,
    nsfs_interface,
    mcg_obj_session,
    mcg_account_factory,
    bucket_factory,
):
    def nsfs_bucket_factory_implementation(nsfs_obj):
        """
        A factory for creating an NSFS bucket and setting up all required components.

        Args:
            nsfs_obj (NSFS): An NSFS parametrization object (please see `mcg_params.py`)

        """
        # Get the number of nooba-endpoint pods before creating the nsfs
        original_endpoint_pods_count = get_pod_count(
            label=constants.NOOBAA_ENDPOINT_POD_LABEL
        )

        # Create a PVC and namespacestore for the bucket
        nsfs_obj.nss = namespace_store_factory(
            nsfs_obj.method,
            {
                "nsfs": [
                    (
                        nsfs_obj.pvc_name,
                        nsfs_obj.pvc_size,
                        nsfs_obj.sub_path,
                        nsfs_obj.fs_backend,
                    )
                ]
            },
        )[0]
        # Create a deployment for mounting the PVC and accessing its filesystem
        nsfs_deploy = nsfs_interface(nsfs_obj.nss.uls_name, nsfs_obj.mount_path)
        deployment_app_label = nsfs_deploy.data["spec"]["selector"]["matchLabels"][
            "app"
        ]
        nsfs_obj.interface_pod = Pod(
            **get_pods_having_label(
                f"app={deployment_app_label}",
                ocsci_config.ENV_DATA["cluster_namespace"],
            )[0]
        )
        wait_for_pods_to_be_running(
            pod_names=[nsfs_obj.interface_pod.name],
            timeout=60,
            sleep=10,
        )

        # Wait for the new noobaa-endpoint pods with the mount to be created
        # and for the obsolete noobaa-endpoint pods to be terminated
        wait_for_pods_by_label_count(
            label=constants.NOOBAA_ENDPOINT_POD_LABEL,
            expected_count=original_endpoint_pods_count,
        )

        # Apply the necessary permissions on the filesystem
        retry(CommandFailed, tries=3, delay=15)(nsfs_obj.interface_pod.exec_cmd_on_pod)(
            "chmod -R 777 /nsfs"
        )

        account_name = f"nsfs-integrity-test-{random.randrange(100)}"
        nsfs_obj.account_name = account_name

        # Create a new MCG account and get its credentials
        nsfs_obj.s3_creds = mcg_account_factory(
            name=nsfs_obj.account_name,
            default_resource=nsfs_obj.nss.name,
            nsfs_account_config=True,
            nsfs_only=nsfs_obj.nsfs_only,
            gid=nsfs_obj.gid,
            uid=nsfs_obj.uid,
            ssl=False,
        )
        nsfs_obj.s3_resource = boto3.resource(
            "s3",
            verify=False,
            endpoint_url=nsfs_obj.s3_creds["endpoint"],
            aws_access_key_id=nsfs_obj.s3_creds["access_key_id"],
            aws_secret_access_key=nsfs_obj.s3_creds["access_key"],
        )
        nsfs_obj.s3_client = nsfs_obj.s3_resource.meta.client
        # Let the account propagate through the system
        time.sleep(15)

        # Create a new NSFS bucket
        # Follow this flow if the bucket should be created on top of an existing directory
        if nsfs_obj.mount_existing_dir:
            new_dir_name = helpers.create_unique_resource_name(
                resource_description="nsfs-bucket", resource_type="dir"
            )
            nsfs_obj.interface_pod.exec_cmd_on_pod(
                "mkdir -m" f" {nsfs_obj.existing_dir_mode} /nsfs/{new_dir_name}"
            )
            new_dir_path = f"/{new_dir_name}"

            nsfs_obj.bucket_name = bucket_factory(
                amount=1,
                interface="mcg-namespace",
                write_ns_resource={
                    "resource": nsfs_obj.nss.name,
                    "path": new_dir_path,
                },
                read_ns_resources=[
                    {"resource": nsfs_obj.nss.name, "path": new_dir_path}
                ],
            )[0].name

            # Allow access to the export dir by adding a bucket policy
            bucket_policy = gen_bucket_policy(
                user_list="*",
                actions_list=["*"],
                resources_list=["*"],
            )
            bucket_policy = json.dumps(bucket_policy)
            put_bucket_policy(mcg_obj_session, nsfs_obj.bucket_name, bucket_policy)

            nsfs_obj.mounted_bucket_path = f"{nsfs_obj.mount_path}/{new_dir_name}"

        # Otherwise, the new bucket will create a directory for itself
        else:
            nsfs_obj.bucket_name = retry(CommandFailed, tries=4, delay=10)(
                bucket_factory
            )(s3resource=nsfs_obj.s3_resource)[0].name
            nsfs_obj.mounted_bucket_path = (
                f"{nsfs_obj.mount_path}/{nsfs_obj.bucket_name}"
            )

    return nsfs_bucket_factory_implementation


@pytest.fixture(scope="function")
def s3_bucket_on_store_factory(
    request,
    backingstore_factory,
    mcg_obj_session,
    bucket_factory,
):
    """
    Create a non-OBC S3 bucket that is placed on a specific store.

    S3 CreateBucket has no placement parameter - NooBaa builds the bucket's tier from
    the creating account's default_resource. So the factory creates a dedicated account
    whose default_resource is the store, and creates the bucket with that account's
    credentials.

    Stores are always created with the "oc" method. The "cli" backingstore deletion flow
    does not tolerate a store that the test already deleted, which breaks teardown.

    Returns:
        func: Factory method - each call creates a store (or reuses a given one),
            an account and a bucket

    """

    def _create(uls_dict=None, store=None, account_name=None, **account_kwargs):
        """
        Exactly one of uls_dict and store must be provided.

        Args:
            uls_dict (dict): Backingstore definition, as accepted by backingstore_factory
                i.e. {"pv": [(1, 20, constants.DEFAULT_STORAGECLASS_RBD)]}
            store (object): An existing store object having a 'name' attribute
            account_name (str): Name of the account to create. Generated when None
            **account_kwargs: Passed as is to the MCG account factory

        Returns:
            dict: store (the store used), account_name (str), creds (dict, the account's S3
                credentials), s3_resource (boto3 S3 resource of the account) and
                bucket (the created bucket object)

        """
        if (uls_dict is None) == (store is None):
            raise ValueError("Provide exactly one of uls_dict or store")
        if uls_dict:
            store = backingstore_factory("oc", uls_dict)[0]

        # The account's deletion is registered here rather than at fixture setup, so it
        # always runs before the stores' deletion, whatever the order in which the test
        # requests its fixtures. Finalizers run in reverse order of registration
        account_name = account_name or helpers.create_unique_resource_name(
            resource_description="account", resource_type="mcg"
        )
        creds = mcg_account_factory_fixture(request, mcg_obj_session)(
            name=account_name, default_resource=store.name, **account_kwargs
        )
        s3_resource = boto3.resource(
            "s3",
            verify=False,
            endpoint_url=creds["endpoint"],
            aws_access_key_id=creds["access_key_id"],
            aws_secret_access_key=creds["access_key"],
        )
        # The new account needs a moment to propagate through the system
        bucket = retry(ClientError, tries=5, delay=10)(bucket_factory)(
            interface="s3", s3resource=s3_resource
        )[0]
        # Registered after the account's deletion, so the bucket is deleted first -
        # NooBaa does not delete an account that still owns buckets
        request.addfinalizer(bucket.delete)
        return {
            "store": store,
            "account_name": account_name,
            "creds": creds,
            "s3_resource": s3_resource,
            "bucket": bucket,
        }

    return _create


@pytest.fixture(scope="class")
def revert_noobaa_endpoint_scc_class(request):
    """
    This fixture reverts the noobaa-endpoint SCC back to the way it was before ODF 4.12.
    See https://url.corp.redhat.com/b92fd1d for details.

    """
    return revert_noobaa_endpoint_scc_fixture(request)


@config.run_with_provider_context_if_available
def revert_noobaa_endpoint_scc_fixture(request):
    """
    This fixture reverts the noobaa-endpoint SCC back to the way it was before ODF 4.12.
    See https://url.corp.redhat.com/b92fd1d for details.

    """

    ocp_scc = ocp.OCP(
        kind=constants.SCC, namespace=ocsci_config.ENV_DATA["cluster_namespace"]
    )
    nb_endpoint_scc_name = constants.NOOBAA_ENDPOINT_SERVICE_ACCOUNT_NAME
    nb_endpoint_sa = constants.NOOBAA_ENDPOINT_SERVICE_ACCOUNT

    # Abort if the noobaa-endpoint SCC has already been modified
    scc_dict = ocp_scc.get(resource_name=nb_endpoint_scc_name)
    if scc_dict["seLinuxContext"]["type"] == "MustRunAs" or scc_dict["users"]:
        return

    @config.run_with_provider_context_if_available
    def revert_endpoint_scc_implementation():
        """
        1. Modify the noobaa-endpoint scc via oc patch
        2. Verify that the changes were not reconciled

        """
        # Modify the noobaa-endpoint SCC
        json_payload = [
            {"op": "replace", "path": "/seLinuxContext/type", "value": "MustRunAs"},
            {"op": "add", "path": "/users/0", "value": f"{nb_endpoint_sa}"},
        ]

        ocp_scc.patch(
            resource_name=nb_endpoint_scc_name,
            params=json_payload,
            format_type="json",
        )

        # Verify the changes
        scc_dict = ocp_scc.get(resource_name=nb_endpoint_scc_name)
        assert (
            scc_dict["seLinuxContext"]["type"] == "MustRunAs"
        ), "Failed to modify the noobaa-db SCC seLinuxContext type"
        assert (
            constants.NOOBAA_ENDPOINT_SERVICE_ACCOUNT in scc_dict["users"]
        ), "The noobaa-endpoint SA wasn't added to the noobaa-endpoint SCC"

    @config.run_with_provider_context_if_available
    def finalizer():
        """
        1. Restore the noobaa-endpoint SCC back to its default values
        2. Verify that the changes were not reconciled

        """

        # Restore the noobaa-endpoint SCC back to it's default state
        json_payload = [
            {"op": "replace", "path": "/seLinuxContext/type", "value": "RunAsAny"},
            {"op": "remove", "path": "/users/0", "value": f"{nb_endpoint_sa}"},
        ]

        ocp_scc.patch(
            resource_name=nb_endpoint_scc_name,
            params=json_payload,
            format_type="json",
        )

        # Verify the changes
        scc_dict = ocp_scc.get(resource_name=nb_endpoint_scc_name)
        assert (
            scc_dict["seLinuxContext"]["type"] == "RunAsAny"
        ), "Failed to restore the default noobaa-endpoint SCC seLinuxContext type"
        assert (
            constants.NOOBAA_ENDPOINT_SERVICE_ACCOUNT not in scc_dict["users"]
        ), "Failed to restore the default noobaa-endpoint SA status"

    request.addfinalizer(finalizer)
    revert_endpoint_scc_implementation()


@pytest.fixture(scope="session", autouse=True)
def patch_consumer_toolbox_with_secret():
    """
    Patch the rook-ceph-tools deployment with ceph.admin key. Applicable for MS platform only to enable rook-ceph-tools
    to run ceph commands until we have the fix for rook-ceph-tools in consumer cluster

    """
    # Get the secret from provider if MS multicluster run
    if not (
        ocsci_config.multicluster
        and ocsci_config.ENV_DATA.get("platform", "").lower()
        in constants.MANAGED_SERVICE_PLATFORMS
        and not ocsci_config.RUN["cli_params"].get("deploy")
        and ocsci_config.ENV_DATA.get("platform").lower()
        != constants.FUSIONAAS_PLATFORM
    ):
        return

    restore_ctx_index = ocsci_config.cur_index

    # Get the admin key if available
    ceph_admin_key = os.environ.get("CEPHADMINKEY") or ocsci_config.AUTH.get(
        "external", {}
    ).get("ceph_admin_key")

    if not ceph_admin_key:
        provider_cluster = ""

        # Identify the provider cluster
        for cluster in ocsci_config.clusters:
            if cluster.ENV_DATA.get("cluster_type") == "provider":
                provider_cluster = cluster
                break
        if not provider_cluster:
            log.warning(
                "Provider cluster not found to patch rook-ceph-tools deployment on"
                " consumers with ceph.admin key. Assuming the toolbox on consumers are"
                " already fixed to run ceph commands."
            )
            return

        # Switch context to provider cluster
        log.info("Switching to the provider cluster context")
        ocsci_config.switch_ctx(provider_cluster.MULTICLUSTER["multicluster_index"])

        # Get the key from provider cluster tools pod
        provider_tools_pod = get_ceph_tools_pod()
        ceph_admin_key = (
            provider_tools_pod.exec_cmd_on_pod("grep key /etc/ceph/keyring")
            .strip()
            .split()[-1]
        )

    # Patch the rook-ceph-tools deployment of all consumer clusters
    for cluster in ocsci_config.clusters:
        if cluster.ENV_DATA.get("cluster_type") == "consumer":
            ocsci_config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            consumer_tools_pod = get_ceph_tools_pod()

            # Check whether ceph command is working on tools pod.
            # Patch is needed only if the error is "RADOS permission error"
            try:
                consumer_tools_pod.exec_ceph_cmd("ceph health")
                continue
            except Exception as exc:
                if "RADOS permission error" not in str(exc):
                    raise

            consumer_tools_deployment = OCP(
                kind=constants.DEPLOYMENT,
                namespace=ocsci_config.ENV_DATA["cluster_namespace"],
                resource_name="rook-ceph-tools",
            )
            patch_value = (
                '[{"op": "replace", "path": "/spec/template/spec/containers/0/env", '
                '"value":[{"name": "ROOK_CEPH_USERNAME", "value": "client.admin"}, '
                f'{{"name": "ROOK_CEPH_SECRET", "value": "{ceph_admin_key}"}}]}}]'
            )
            assert consumer_tools_deployment.patch(
                params=patch_value, format_type="json"
            ), "Failed to patch rook-ceph-tools deployment in consumer cluster"

            # Wait for the existing tools pod to delete
            consumer_tools_pod.ocp.wait_for_delete(
                resource_name=consumer_tools_pod.name
            )

            # Wait for the new tools pod to reach Running state
            new_tools_pod_info = get_pods_having_label(
                label=constants.TOOL_APP_LABEL,
                namespace=ocsci_config.ENV_DATA["cluster_namespace"],
            )[0]
            new_tools_pod = Pod(**new_tools_pod_info)
            helpers.wait_for_resource_state(new_tools_pod, constants.STATUS_RUNNING)

    log.info("Switching back to the initial cluster context")
    ocsci_config.switch_ctx(restore_ctx_index)


@pytest.fixture(scope="session", autouse=True)
def toolbox_on_faas_consumer():
    """
    Create tools pod on FaaS consumer cluster at the start of a test run while using multicluster configuration

    """
    from ocs_ci.helpers.managed_services import create_toolbox_on_faas_consumer

    if not (
        ocsci_config.multicluster
        and ocsci_config.ENV_DATA.get("platform", "").lower()
        == constants.FUSIONAAS_PLATFORM
        and ocsci_config.ENV_DATA["cluster_type"].lower() == constants.MS_CONSUMER_TYPE
        and not ocsci_config.RUN["cli_params"].get("deploy")
    ):
        return

    tools_pod = get_pods_having_label(
        label=constants.TOOL_APP_LABEL,
        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
    )
    if not tools_pod:
        create_toolbox_on_faas_consumer()


@pytest.fixture(scope="function", autouse=True)
def switch_to_provider_for_test(request):
    """
    Switch to provider cluster as required by the test. Applicable for Managed Services and HCI Provider-client only if
    the marker 'runs_on_provider' is added in the test.

    """
    switched_to_provider = False
    current_cluster = ocsci_config.cluster_ctx
    if (
        request.node.get_closest_marker("runs_on_provider")
        and ocsci_config.multicluster
        and (
            current_cluster.ENV_DATA.get("platform", "").lower()
            in constants.HCI_PC_OR_MS_PLATFORM
        )
    ):
        for cluster in ocsci_config.clusters:
            if cluster.ENV_DATA.get("cluster_type") == "provider":
                provider_cluster = cluster
                log.debug("Switching to the provider cluster context")
                # TODO: Use 'switch_to_provider' function introduced in PR 5541
                ocsci_config.switch_ctx(
                    provider_cluster.MULTICLUSTER["multicluster_index"]
                )
                switched_to_provider = True
                break

    def finalizer():
        """
        Switch context to the initial cluster

        """
        if switched_to_provider:
            log.debug("Switching back to the previous cluster context")
            ocsci_config.switch_ctx(current_cluster.MULTICLUSTER["multicluster_index"])

    request.addfinalizer(finalizer)


@pytest.fixture()
def create_pvcs_and_pods(multi_pvc_factory, pod_factory, service_account_factory):
    """
    Create rbd, cephfs PVCs and dc pods. To be used for test cases which need
    rbd and cephfs PVCs with different access modes.

    """

    def factory(
        pvc_size=3,
        pods_for_rwx=1,
        access_modes_rbd=None,
        access_modes_cephfs=None,
        num_of_rbd_pvc=None,
        num_of_cephfs_pvc=None,
        replica_count=1,
        deployment=False,
        sc_rbd=None,
        sc_cephfs=None,
        pod_dict_path=None,
    ):
        """
        Args:
            pvc_size (int): The requested size for the PVC in GB
            pods_for_rwx (int): Number of pods to be created if PVC
                access mode is RWX
            access_modes_rbd (list): List of access modes. One of the
                access modes will be chosen for creating each PVC. To specify
                volume mode, append volume mode in the access mode name
                separated by '-'. Default is set as
                ['ReadWriteOnce', 'ReadWriteOnce-Block', 'ReadWriteMany-Block']
            access_modes_cephfs (list): List of access modes.
                One of the access modes will be chosen for creating each PVC.
                Default is set as ['ReadWriteOnce', 'ReadWriteMany']
            num_of_rbd_pvc (int): Number of rbd PVCs to be created. Value
                should be greater than or equal to the number of elements in
                the list 'access_modes_rbd'. Pass 0 for not creating RBD PVC.
            num_of_cephfs_pvc (int): Number of cephfs PVCs to be created
                Value should be greater than or equal to the number of
                elements in the list 'access_modes_cephfs'. Pass 0 for not
                creating CephFS PVC
            replica_count (int): The replica count for deployment config
            deployment (bool): True for Deployment creation,
                False otherwise
            sc_rbd (OCS): RBD storage class. ocs_ci.ocs.resources.ocs.OCS instance
                of 'StorageClass' kind
            sc_cephfs (OCS): Cephfs storage class. ocs_ci.ocs.resources.ocs.OCS instance
                of 'StorageClass' kind
            pod_dict_path (str): YAML path for the pod.

        Returns:
            tuple: List of pvcs and pods
        """

        access_modes_rbd = access_modes_rbd or [
            constants.ACCESS_MODE_RWO,
            f"{constants.ACCESS_MODE_RWO}-Block",
            f"{constants.ACCESS_MODE_RWX}-Block",
        ]

        access_modes_cephfs = access_modes_cephfs or [
            constants.ACCESS_MODE_RWO,
            constants.ACCESS_MODE_RWX,
        ]

        num_of_rbd_pvc = (
            num_of_rbd_pvc if num_of_rbd_pvc is not None else len(access_modes_rbd)
        )
        num_of_cephfs_pvc = (
            num_of_cephfs_pvc
            if num_of_cephfs_pvc is not None
            else len(access_modes_cephfs)
        )

        pvcs_rbd = multi_pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            storageclass=sc_rbd,
            size=pvc_size,
            access_modes=access_modes_rbd,
            status=constants.STATUS_BOUND,
            num_of_pvc=num_of_rbd_pvc,
            timeout=180,
        )
        for pvc_obj in pvcs_rbd:
            pvc_obj.interface = constants.CEPHBLOCKPOOL

        project = pvcs_rbd[0].project if pvcs_rbd else None

        pvcs_cephfs = multi_pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=project,
            storageclass=sc_cephfs,
            size=pvc_size,
            access_modes=access_modes_cephfs,
            status=constants.STATUS_BOUND,
            num_of_pvc=num_of_cephfs_pvc,
            timeout=180,
        )
        for pvc_obj in pvcs_cephfs:
            pvc_obj.interface = constants.CEPHFILESYSTEM

        pvcs = pvcs_cephfs + pvcs_rbd

        # Set volume mode on PVC objects
        for pvc_obj in pvcs:
            pvc_info = pvc_obj.get()
            setattr(pvc_obj, "volume_mode", pvc_info["spec"]["volumeMode"])

        sa_obj = service_account_factory(project=project) if deployment else None

        pods_dc = []
        pods = []

        # Create pods
        for pvc_obj in pvcs:
            if constants.CEPHFS_INTERFACE in pvc_obj.storageclass.name:
                interface = constants.CEPHFILESYSTEM
            else:
                interface = constants.CEPHBLOCKPOOL

            if deployment:
                pod_dict_path = pod_dict_path or constants.FEDORA_DEPLOY_YAML
            elif pvc_obj.volume_mode == "Block":
                pod_dict_path = pod_dict_path or constants.CSI_RBD_RAW_BLOCK_POD_YAML
            else:
                pod_dict_path = pod_dict_path if pod_dict_path else ""

            num_pods = (
                pods_for_rwx if pvc_obj.access_mode == constants.ACCESS_MODE_RWX else 1
            )
            for _ in range(num_pods):
                # pod_obj will be a Pod instance if deployment=False,
                # otherwise an OCP instance of kind DC
                pod_obj = pod_factory(
                    interface=interface,
                    pvc=pvc_obj,
                    pod_dict_path=pod_dict_path,
                    raw_block_pv=pvc_obj.volume_mode == "Block",
                    deployment=deployment,
                    service_account=sa_obj,
                    replica_count=replica_count,
                )
                pod_obj.pvc = pvc_obj
                pods_dc.append(pod_obj) if deployment else pods.append(pod_obj)

        # Get pod objects if deployment_config is True
        # pods_dc will be an empty list if deployment_config is False
        for pod_dc in pods_dc:
            pod_objs = get_all_pods(
                namespace=pvcs[0].project.namespace,
                selector=[pod_dc.name],
                selector_label="name",
            )
            for pod_obj in pod_objs:
                pod_obj.pvc = pod_dc.pvc
            pods.extend(pod_objs)

        log.info(
            f"Created {len(pvcs_cephfs)} cephfs PVCs and {len(pvcs_rbd)} rbd "
            f"PVCs. Created {len(pods)} pods. "
        )
        return pvcs, pods

    return factory


@pytest.fixture()
def multi_pvc_pod_lifecycle_factory(
    project_factory, multi_pvc_factory, pod_factory, teardown_factory
):
    return _multi_pvc_pod_lifecycle_factory(
        project_factory, multi_pvc_factory, pod_factory, teardown_factory
    )


@pytest.fixture()
def multi_obc_lifecycle_factory(
    bucket_factory, mcg_obj, awscli_pod_session, mcg_obj_session, test_directory_setup
):
    return _multi_obc_lifecycle_factory(
        bucket_factory,
        mcg_obj,
        awscli_pod_session,
        mcg_obj_session,
        test_directory_setup,
    )


@pytest.fixture(scope="session", autouse=True)
def set_live_must_gather_images(pytestconfig):
    """
    Set live must gather images
    """
    live_deployment = ocsci_config.DEPLOYMENT["live_deployment"]
    managed_ibmcloud_platform = (
        ocsci_config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
        and ocsci_config.ENV_DATA["deployment_type"] == "managed"
    )
    # For ROSA platforms, we use upstream must gather image
    if ocsci_config.ENV_DATA["platform"].lower() in constants.MANAGED_SERVICE_PLATFORMS:
        log.debug(
            "Live must gather image is not supported in Managed Service platforms"
        )
        return
    rosa_hcp_platform = (
        ocsci_config.ENV_DATA["platform"].lower() == constants.ROSA_HCP_PLATFORM
    )
    # As we cannot use internal build of must gather for IBM Cloud platform
    # we will use live must gather image as a W/A.
    if live_deployment or managed_ibmcloud_platform or rosa_hcp_platform:
        update_live_must_gather_image()
    # For non GAed version of ODF as a W/A we need to use upstream must gather image
    # for IBM Cloud platform
    if (
        managed_ibmcloud_platform
        and not live_deployment
        and (version.get_semantic_ocs_version_from_config() >= version.VERSION_4_13)
    ):
        ocsci_config.REPORTING["default_ocs_must_gather_image"] = (
            defaults.MUST_GATHER_UPSTREAM_IMAGE
        )
        ocsci_config.REPORTING["default_ocs_must_gather_latest_tag"] = (
            defaults.MUST_GATHER_UPSTREAM_TAG
        )


@pytest.fixture(scope="function")
def create_scale_pods_and_pvcs_using_kube_job(request):
    """
    Create scale pods and PVCs using a kube job fixture. This fixture makes use of the
    FioPodScale class to create the expected number of PODs+PVCs
    """

    orig_index = None
    fio_scale = None

    def factory(
        scale_count=None,
        pvc_per_pod_count=5,
        start_io=True,
        io_runtime=None,
        pvc_size=None,
        max_pvc_size=30,
    ):
        """
        Create a factory for creating resources using k8s fixture.

        Args:
            scale_count (int): No of PVCs to be Scaled. Should be one of the values in the dict
                "constants.SCALE_PVC_ROUND_UP_VALUE".
            pvc_per_pod_count (int): Number of PVCs to be attached to single POD
            Example, If 20 then 20 PVCs will be attached to single POD
            start_io (bool): Binary value to start IO default it's True
            io_runtime (seconds): Runtime in Seconds to continue IO
            pvc_size (int): Size of PVC to be created
            max_pvc_size (int): The max size of the pvc

        Returns:
            FioPodScale: The FioPodScale object

        """
        nonlocal orig_index
        nonlocal fio_scale

        if (
            ocsci_config.multicluster
            and ocsci_config.ENV_DATA.get("platform", "").lower()
            in constants.HCI_PC_OR_MS_PLATFORM
        ):
            orig_index = ocsci_config.cur_index

        # Scale FIO pods in the cluster
        scale_count = scale_count or min(constants.SCALE_PVC_ROUND_UP_VALUE)
        fio_scale = FioPodScale(
            kind=constants.DEPLOYMENTCONFIG, node_selector=constants.SCALE_NODE_SELECTOR
        )
        kube_pod_obj_list, kube_pvc_obj_list = fio_scale.create_scale_pods(
            scale_count=scale_count,
            pvc_per_pod_count=pvc_per_pod_count,
            start_io=start_io,
            io_runtime=io_runtime,
            pvc_size=pvc_size,
            max_pvc_size=max_pvc_size,
        )
        kube_pod_obj_list_names = [p.name for p in kube_pod_obj_list]
        kube_pvc_obj_list_names = [p.name for p in kube_pvc_obj_list]

        log.info(
            f"kube pod list = {kube_pod_obj_list_names}, kube pvc list ="
            f" {kube_pvc_obj_list_names}"
        )

        return fio_scale

    def finalizer():
        if orig_index is not None:
            ocsci_config.switch_ctx(orig_index)
        log.info("Cleaning the fio_scale instance")
        if fio_scale and not fio_scale.is_cleanup:
            fio_scale.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="function")
def create_scale_pods_and_pvcs_using_kube_job_on_ms_consumers(
    request, create_scale_pods_and_pvcs_using_kube_job
):
    """
    Create scale pods and PVCs using a kube job on MS consumers fixture. This fixture makes use of the
    FioPodScale class to create the expected number of PODs+PVCs.
    This fixture is for Managed service when using MS consumers.
    """
    orig_index = None
    consumer_index_per_fio_scale_dict = {}

    def factory(
        scale_count=None,
        pvc_per_pod_count=5,
        start_io=True,
        io_runtime=None,
        pvc_size=None,
        max_pvc_size=30,
        consumer_indexes=None,
    ):
        """
        Create a factory for creating scale pods and PVCs using k8s on MS consumers fixture.

        Args:
            scale_count (int): No of PVCs to be Scaled. Should be one of the values in the dict
                "constants.SCALE_PVC_ROUND_UP_VALUE".
            pvc_per_pod_count (int): Number of PVCs to be attached to single POD
            Example, If 20 then 20 PVCs will be attached to single POD
            start_io (bool): Binary value to start IO default it's True
            io_runtime (seconds): Runtime in Seconds to continue IO
            pvc_size (int): Size of PVC to be created
            max_pvc_size (int): The max size of the pvc
            consumer_indexes (list): the list of the consumer indexes to create scale pods and PVCs.
                If not specified, it creates scale pods and PVCs on all the consumers.

        Returns:
            dict: Dictionary of the consumer index per fio_scale object associated with the consumer.

        """
        nonlocal orig_index
        orig_index = ocsci_config.cur_index

        scale_count = scale_count or min(constants.SCALE_PVC_ROUND_UP_VALUE)
        consumer_indexes = consumer_indexes or ocsci_config.get_consumer_indexes_list()
        for consumer_i in consumer_indexes:
            ocsci_config.switch_ctx(consumer_i)

            fio_scale = FioPodScale(
                kind=constants.DEPLOYMENTCONFIG,
                node_selector=constants.SCALE_NODE_SELECTOR,
            )
            kube_pod_obj_list, kube_pvc_obj_list = fio_scale.create_scale_pods(
                scale_count=scale_count,
                pvc_per_pod_count=pvc_per_pod_count,
                start_io=start_io,
                io_runtime=io_runtime,
                pvc_size=pvc_size,
                max_pvc_size=max_pvc_size,
                obj_name_prefix=f"obj_c{consumer_i}_",
            )
            kube_pod_obj_list_names = [p.name for p in kube_pod_obj_list]
            kube_pvc_obj_list_names = [p.name for p in kube_pvc_obj_list]

            log.info(
                f"kube pod list = {kube_pod_obj_list_names}, kube pvc list ="
                f" {kube_pvc_obj_list_names}"
            )

            consumer_index_per_fio_scale_dict[consumer_i] = fio_scale

        ocsci_config.switch_ctx(orig_index)
        return consumer_index_per_fio_scale_dict

    @switch_to_default_cluster_index_at_last
    def finalizer():
        log.info("Cleaning the fio_scale instances")
        for consumer_i, fio_scale in consumer_index_per_fio_scale_dict.items():
            ocsci_config.switch_ctx(consumer_i)
            if not fio_scale.is_cleanup:
                fio_scale.cleanup()

    request.addfinalizer(finalizer)
    return factory


def create_workload_factory():
    instances = []
    ctx = []

    def _create_resources(
        num_of_subscription=1,
        num_of_appset=0,
        appset_model=None,
        pvc_interface=constants.CEPHBLOCKPOOL,
        switch_ctx=None,
        skip_mirroring_validation=False,
        custom_sc=False,
        workload_key_suffix="",
    ):
        """
        Args:
            num_of_subscription (int): Number of Subscription type workload to be created
            num_of_appset (int): Number of ApplicationSet type workload to be created
            appset_model (str): GitOps ApplicationSet deployment model. Valid values include "pull" or "push".
                ODF 4.16 onwards, "pull" model is the default if not user-provided.
            pvc_interface (str): 'CephBlockPool' or 'CephFileSystem'.
                This decides whether a RBD based or CephFS based resource is created. RBD is default.
            switch_ctx (int): The cluster index by the cluster name
            skip_mirroring_validation (bool): If True, skip mirroring status validation after deployment.
                Useful when deploying multiple workloads and validation will be done later.
            custom_sc (bool): True to create and use custom Pool and Storage Class
            workload_key_suffix (str): Suffix appended to the ENV_DATA workload
                dictionary key, e.g. "_fusion_access" to look up
                "dr_workload_subscription_fusion_access" instead of
                "dr_workload_subscription"

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        Returns:
            list: objects of workload class.

        """
        ctx.append(switch_ctx)
        total_pvc_count = 0

        if pvc_interface == constants.CEPHBLOCKPOOL:
            interface = constants.RBD_INTERFACE
        else:
            interface = constants.CEPHFS_INTERFACE

        if num_of_appset > 0 and appset_model is None:
            ocs_version = version.get_semantic_ocs_version_from_config()
            appset_model = "pull" if ocs_version >= version.VERSION_4_16 else "push"

        for index in range(num_of_subscription):
            workload_key = "dr_workload_subscription"
            is_mdr_specific = ocsci_config.ENV_DATA.get(
                workload_key + workload_key_suffix, False
            )
            if (
                ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE
            ) or (not is_mdr_specific):
                workload_key = "dr_workload_subscription_placement"
                workload_key += f"_{interface}"
            workload_details = ocsci_config.ENV_DATA[
                workload_key + workload_key_suffix
            ][index]
            workload = BusyBox(
                workload_details=workload_details,
                workload_dir=workload_details["workload_dir"],
                workload_pod_count=workload_details["pod_count"],
                workload_pvc_count=workload_details["pvc_count"],
                pvc_interface=pvc_interface,
                workload_path=workload_details.get(
                    "workload_path", workload_details["workload_dir"]
                ),
            )
            instances.append(workload)
            total_pvc_count += workload_details["pvc_count"]
            workload.deploy_workload()
            dr_helpers.validate_application_odf_cli(
                drpc_name=f"{workload.sub_placement_name}-drpc",
                namespace=workload.workload_namespace,
            )

        for index in range(num_of_appset):
            workload_key = "dr_workload_appset"
            is_mdr_specific = ocsci_config.ENV_DATA.get(
                workload_key + workload_key_suffix, False
            )
            if pvc_interface == constants.CEPHFILESYSTEM and custom_sc:
                workload_key = "dr_workload_appset_with_custom_pool"
            else:
                workload_key = "dr_workload_appset"
            if (
                ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE
            ) or (not is_mdr_specific):
                workload_key += f"_{interface}"
            workload_details = ocsci_config.ENV_DATA[
                workload_key + workload_key_suffix
            ][index]
            workload = BusyBox_AppSet(
                workload_dir=workload_details["workload_dir"],
                workload_pod_count=workload_details["pod_count"],
                workload_pvc_count=workload_details["pvc_count"],
                workload_placement_name=workload_details[
                    "dr_workload_app_placement_name"
                ],
                workload_pvc_selector=workload_details["dr_workload_app_pvc_selector"],
                appset_model=appset_model,
                pvc_interface=pvc_interface,
                workload_path=workload_details.get(
                    "workload_path", workload_details["workload_dir"]
                ),
            )
            instances.append(workload)
            total_pvc_count += workload_details["pvc_count"]
            workload.deploy_workload()
            dr_helpers.validate_application_odf_cli(
                drpc_name=f"{workload.appset_placement_name}-drpc",
                namespace=constants.GITOPS_CLUSTER_NAMESPACE,
            )
        if (
            ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE
            and pvc_interface == constants.CEPHBLOCKPOOL
            and not skip_mirroring_validation
        ):
            dr_helpers.wait_for_mirroring_status_ok(replaying_images=total_pvc_count)
        return instances

    def _teardown():
        if ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE:
            for instance in instances:
                try:
                    instance.gather_application_odf_cli()
                except Exception as gather_ex:
                    log.warning(
                        "ODF CLI gather failed for a workload instance; "
                        "continuing with teardown so delete_workload still runs. "
                        f"Error: {gather_ex}"
                    )
        failed_to_delete = []
        for instance in instances:
            try:
                instance.delete_workload(switch_ctx=ctx[0])
            except ResourceNotDeleted:
                failed_to_delete.append(instance.workload_namespace)

        if failed_to_delete:
            raise ResourceNotDeleted(
                f"Deletion failed for the workload in following namespaces: {failed_to_delete}"
            )

    def factory(
        num_of_subscription=1,
        num_of_appset=0,
        appset_model=None,
        pvc_interface=constants.CEPHBLOCKPOOL,
        switch_ctx=None,
        skip_mirroring_validation=False,
        custom_sc=False,
        workload_key_suffix="",
    ):
        return _create_resources(
            num_of_subscription,
            num_of_appset,
            appset_model,
            pvc_interface,
            switch_ctx,
            skip_mirroring_validation,
            custom_sc,
            workload_key_suffix,
        )

    return factory, _teardown


def dr_workload_end_to_end(request):
    """
    TODO: Remove this function if pytest_sessionstart hook works
    Run dr workloads throug out the session, used mostly in the case of
    DR upgrades. Starts at the beginning of session and ends once all tests
    are done
    """

    if not (
        ocsci_config.multicluster
        and ocsci_config.UPGRADE.get("upgrade", False)
        and ocsci_config.MULTICLUSTER.get("multicluster_mode", None) == "regional-dr"
    ):
        return
    log.info("Setting up dr workloads running along the session")
    factory, teardown = create_workload_factory()
    log.info("Deploying the DR workloads")
    try:
        factory()
    except Exception:  # TODO: If possible find specific exceptions
        log.warning("DR workload factory invocation failed at session start")

    def _finalizer():
        try:
            log.info("Teardown session dr workload")
            teardown()
        except Exception as e:
            log.exception("Failed to teardown DR workloads")
            raise e

    request.addfinalizer(_finalizer)

    return factory


@pytest.fixture()
def dr_workload(request):
    """
    Setup Busybox workload for DR setup

    """

    factory, teardown = create_workload_factory()

    request.addfinalizer(teardown)
    return factory


@pytest.fixture(scope="session")
def fusion_access_dr_setup():
    """
    Bring a freshly deployed Fusion Access pair to the state a Metro-DR test
    needs, and hand the test what it needs to know about the two sites.

    """
    return fusion_access_dr_setup_fixture()


def fusion_access_dr_setup_fixture():
    """
    Implementation of the ``fusion_access_dr_setup`` fixture.

    Returns:
        function: Factory preparing the Fusion Access Metro-DR setup

    """

    def factory(fs_names=None):
        """
        Prepare both managed clusters of a Fusion Access Metro-DR setup.

        The Fusion Access LUN group wizard is run per cluster, which leaves
        the peer of every filesystem without the filesystem itself, the
        StorageClasses and the VolumeGroupReplicationClass that Ramen has to
        pair the two sites with. This fills that gap:

        1. Find out which managed cluster is the primary of each filesystem.
           They do not all have to be on the same site, so the two directions
           are prepared separately.
        2. Verify the filesystems and their LocalDisks are healthy there.
        3. Hand the replication of the filesystems over to the SAN, the only
           mode a Metro-DR setup supports.
        4. Wait for the Scale operator to stamp the Ramen DR labels.
        5. Collect the filesystem recovery data on the primary site and apply
           it on the recovery site, with the IBM scripts.
        6. Make sure the recovery site ends up with a storage id of its own,
           without which a DRPolicy cannot build its peerClasses.

        The whole sequence is idempotent. A filesystem whose recovery data is
        already on its peer, with a storage id of its own, has its health
        checked and is then left alone: the scripts are not even downloaded
        when there is nothing left for them to do.

        The namespace is not a parameter: both IBM recovery scripts hard-code
        ibm-spectrum-scale and take no namespace option, so collection would
        read a different namespace than the one the primary was changed in.
        The replication is not one either, external is the only one supported.

        Args:
            fs_names (list): Names of the filesystems to set up. Defaults to
                every filesystem found on either managed cluster.

        Returns:
            dict: ``fs_names``, ``cluster_map``, the ``primary_index`` and
                ``recovery_index`` of each filesystem, its
                ``primary_storage_ids`` and ``recovery_storage_ids``, and the
                ``tarballs`` the collect step wrote, keyed by primary cluster

        """
        namespace = constants.IBM_STORAGE_SCALE_NAMESPACE

        log.info("Finding the primary site of every Fusion Access filesystem")
        cluster_map = fa_dr_helpers.get_filesystem_cluster_map(fs_names, namespace)

        workdir = os.path.join(ocsci_log_path(), "fa-mdr-recovery-data")
        scripts_downloaded = False
        primary_index_of = {}
        recovery_index_of = {}
        primary_storage_ids = {}
        recovery_storage_ids = {}
        tarballs = {}

        for primary_index, primary_fs_names in cluster_map.items():
            recovery_index = fa_dr_helpers.get_peer_cluster_index(primary_index)
            primary_kubeconfig = ocsci_config.get_cluster_kubeconfig_by_index(
                primary_index
            )
            recovery_kubeconfig = ocsci_config.get_cluster_kubeconfig_by_index(
                recovery_index
            )

            with ocsci_config.RunWithConfigContext(primary_index):
                for fs_name in primary_fs_names:
                    fa_dr_helpers.verify_filesystem_healthy(fs_name, namespace)
                    fa_dr_helpers.verify_localdisks_healthy(fs_name, namespace)
                    fa_dr_helpers.set_filesystem_replication_external(
                        fs_name, namespace
                    )
                for fs_name in primary_fs_names:
                    # the filesystem goes through a remount on the way to external
                    fa_dr_helpers.verify_filesystem_healthy(fs_name, namespace)
                    fa_dr_helpers.wait_for_filesystem_dr_labels(fs_name, namespace)
                    primary_storage_ids[fs_name] = (
                        fa_dr_helpers.get_filesystem_storage_id(fs_name, namespace)
                    )

            with ocsci_config.RunWithConfigContext(recovery_index):
                pending = [
                    fs_name
                    for fs_name in primary_fs_names
                    if not fa_dr_helpers.is_recovery_data_applied(
                        fs_name, primary_storage_ids[fs_name], namespace
                    )
                ]

            if pending:
                # the download is work of the runner rather than of a cluster,
                # but every log line is tagged with the context it is emitted
                # in, so it runs in the one of the primary to keep the whole
                # collect side of the sequence on a single cluster
                with ocsci_config.RunWithConfigContext(primary_index):
                    if not scripts_downloaded:
                        fa_dr_helpers.verify_recovery_script_dependencies()
                        os.makedirs(workdir, exist_ok=True)
                        fa_dr_helpers.download_fs_recovery_scripts(workdir)
                        scripts_downloaded = True
                    tarballs[primary_index] = fa_dr_helpers.collect_fs_recovery_data(
                        pending, workdir, primary_kubeconfig
                    )
                with ocsci_config.RunWithConfigContext(recovery_index):
                    fa_dr_helpers.apply_fs_recovery_data(
                        tarballs[primary_index],
                        pending,
                        workdir,
                        recovery_kubeconfig,
                    )
            else:
                with ocsci_config.RunWithConfigContext(recovery_index):
                    log.info(
                        f"Filesystem(s) {primary_fs_names} already have their "
                        f"recovery data on "
                        f"{ocsci_config.get_cluster_name_by_index(recovery_index)}, "
                        f"skipping the collect and apply scripts"
                    )

            with ocsci_config.RunWithConfigContext(recovery_index):
                recovery_fs_names = fa_dr_helpers.get_filesystem_names(namespace)
                for fs_name in primary_fs_names:
                    # the copy on the recovery site is a kubectl apply of the CR
                    # of the primary, so it exists but never mounts. Asking it to
                    # be healthy here would hang until the timeout.
                    assert fs_name in recovery_fs_names, (
                        f"Filesystem {fs_name} is not on the recovery cluster "
                        f"{ocsci_config.get_cluster_name_by_index(recovery_index)}, "
                        f"which has {recovery_fs_names}"
                    )
                    recovery_storage_ids[fs_name] = (
                        fa_dr_helpers.ensure_peer_storage_id(
                            fs_name, primary_storage_ids[fs_name], namespace=namespace
                        )
                    )
                    primary_index_of[fs_name] = primary_index
                    recovery_index_of[fs_name] = recovery_index

        log.info(
            f"Fusion Access Metro-DR setup is ready for filesystem(s) "
            f"{sorted(primary_index_of)}, storage ids {primary_storage_ids} on "
            f"the primary sites and {recovery_storage_ids} on the recovery sites"
        )
        return {
            "fs_names": sorted(primary_index_of),
            "cluster_map": cluster_map,
            "primary_index": primary_index_of,
            "recovery_index": recovery_index_of,
            "primary_storage_ids": primary_storage_ids,
            "recovery_storage_ids": recovery_storage_ids,
            "tarballs": tarballs,
        }

    return factory


@pytest.fixture(scope="class")
def dr_workloads_on_managed_clusters(request):
    """
    Deploying subscription apps on both primary and secondary managed clusters
    """

    primary_cluster_instances = []
    secondary_cluster_instances = []

    def factory(
        num_of_subscription=1,
        pvc_interface=constants.CEPHBLOCKPOOL,
        primary_cluster=None,
        secondary_cluster=None,
    ):
        """
        Args:
            num_of_subscription (int): Number of Subscription type workload to be created on each cluster
            pvc_interface (str): 'CephBlockPool' or 'CephFileSystem'.
                This decides whether a RBD based or CephFS based resource is created. RBD is default
            primary_cluster (bool): True if apps to be deployed on primary cluster, false otherwise
            secondary_cluster (bool): True if apps to be deployed on secondary cluster, false otherwise

        Returns:
            primary_cluster_instances (list): objects of subscription workload class on primary
            secondary_cluster_instances (list): objects of subscription workload class on secondary

        """
        total_pvc_count = 0
        workload_key = "dr_workload_subscription"
        if pvc_interface == constants.CEPHFILESYSTEM:
            workload_key = "dr_workload_subscription_cephfs"

        if primary_cluster:
            for index in range(num_of_subscription):
                workload_details = ocsci_config.ENV_DATA[workload_key][index]

                workload = BusyBox(
                    workload_details=workload_details,
                    workload_dir=workload_details["workload_dir"],
                    workload_pod_count=workload_details["pod_count"],
                    workload_pvc_count=workload_details["pvc_count"],
                )
                primary_cluster_instances.append(workload)
                total_pvc_count += workload_details["pvc_count"]
                workload.deploy_workloads_on_managed_clusters(
                    primary_cluster=primary_cluster, secondary_cluster=None
                )

        if secondary_cluster:
            for index in range(num_of_subscription):
                workload_details = ocsci_config.ENV_DATA[workload_key][index]

                workload = BusyBox(
                    workload_details=workload_details,
                    workload_dir=workload_details["workload_dir"],
                    workload_pod_count=workload_details["pod_count"],
                    workload_pvc_count=workload_details["pvc_count"],
                )
                secondary_cluster_instances.append(workload)
                total_pvc_count += workload_details["pvc_count"]
                workload.deploy_workloads_on_managed_clusters(
                    primary_cluster=None, secondary_cluster=secondary_cluster
                )

        return primary_cluster_instances, secondary_cluster_instances

    def teardown():
        failed_to_delete = []
        managed_cluster_instances = [
            primary_cluster_instances,
            secondary_cluster_instances,
        ]
        for cluster_instances in managed_cluster_instances:
            for apps in cluster_instances:
                try:
                    apps.delete_workload()
                except ResourceNotDeleted:
                    failed_to_delete.append(apps.workload_namespace)
        if failed_to_delete:
            raise ResourceNotDeleted(
                f"Deletion failed for the workload in following namespaces: {failed_to_delete}"
            )

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def cnv_dr_workload(request):
    """
    Deploys CNV based workload for DR setup

    """
    instances = []

    def factory(
        num_of_vm_subscription=1,
        num_of_vm_appset_push=0,
        num_of_vm_appset_pull=0,
        vm_type=constants.VM_VOLUME_PVC,
        workload_key_suffix="",
    ):
        """
        Args:
            num_of_vm_subscription (int): Number of Subscription type workload to be created
            num_of_vm_appset_push (int): Number of ApplicationSet Push type workload to be created
            num_of_vm_appset_pull (int): Number of ApplicationSet Pull type workload to be created
            vm_type (str): Vm type that needs to be created
            workload_key_suffix (str): Suffix appended to the ENV_DATA workload
                dictionary key, e.g. "_fusion_access" to look up
                "dr_cnv_workload_appset_pull_fusion_access" instead of
                "dr_cnv_workload_appset_pull"

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        Returns:
            list: objects of workload class

        """
        total_pvc_count = 0
        workload_types = {
            constants.VM_VOLUME_PVC: [
                (constants.SUBSCRIPTION, "dr_cnv_workload_sub", num_of_vm_subscription),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_workload_appset_push",
                    num_of_vm_appset_push,
                ),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_workload_appset_pull",
                    num_of_vm_appset_pull,
                ),
            ],
            constants.VM_VOLUME_DV: [
                (
                    constants.SUBSCRIPTION,
                    "dr_cnv_dv_workload_sub",
                    num_of_vm_subscription,
                ),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_dv_workload_appset_push",
                    num_of_vm_appset_push,
                ),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_dv_workload_appset_pull",
                    num_of_vm_appset_pull,
                ),
            ],
            constants.VM_VOLUME_DVT: [
                (
                    constants.SUBSCRIPTION,
                    "dr_cnv_dvt_workload_sub",
                    num_of_vm_subscription,
                ),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_dvt_workload_appset_push",
                    num_of_vm_appset_push,
                ),
                (
                    constants.APPLICATION_SET,
                    "dr_cnv_dvt_workload_appset_pull",
                    num_of_vm_appset_pull,
                ),
            ],
        }

        for workload_type, data_key, num_of_vm in workload_types[vm_type]:
            for index in range(num_of_vm):
                workload_details = ocsci_config.ENV_DATA[
                    data_key + workload_key_suffix
                ][index]
                workload = CnvWorkload(
                    workload_type=workload_type,
                    workload_dir=workload_details["workload_dir"],
                    vm_name=workload_details["vm_name"],
                    vm_secret=workload_details["vm_secret"],
                    vm_username=workload_details["vm_username"],
                    workload_name=workload_details["name"],
                    workload_pod_count=workload_details["pod_count"],
                    workload_pvc_count=workload_details["pvc_count"],
                    workload_placement_name=workload_details[
                        "dr_workload_app_placement_name"
                    ],
                    workload_pvc_selector=workload_details[
                        "dr_workload_app_pvc_selector"
                    ],
                    appset_model=(
                        workload_details["appset_model"]
                        if workload_type == constants.APPLICATION_SET
                        else None
                    ),
                )
                instances.append(workload)
                total_pvc_count += workload_details["pvc_count"]
                workload.deploy_workload()

        if ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE:
            dr_helpers.wait_for_mirroring_status_ok(replaying_images=total_pvc_count)

        return instances

    def teardown():
        if ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE:
            for instance in instances:
                try:
                    instance.gather_application_odf_cli()
                except Exception as gather_ex:
                    log.warning(
                        "ODF CLI gather failed for a workload instance; "
                        "continuing with teardown so delete_workload still runs. "
                        f"Error: {gather_ex}"
                    )
        for instance in instances:
            try:
                instance.delete_workload()
            except ResourceNotDeleted:
                raise ResourceNotDeleted("Workload deletion was unsuccessful")

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def discovered_apps_dr_workload(request):
    """
    Deploys Discovered App based workload for DR setup

    """
    instances = []

    def factory(
        kubeobject=1,
        recipe=0,
        pvc_interface=constants.CEPHBLOCKPOOL,
        multi_ns=False,
        workloads=None,
        custom_sc=False,
        workload_key_suffix="",
    ):
        """
        Args:
            kubeobject (int): Number if Discovered Apps workload with kube object protection to be created
            recipe (int): Number if Discovered Apps workload with recipe protection to be created
            pvc_interface (str): 'CephBlockPool' or 'CephFileSystem'.
                This decides whether a RBD based or CephFS based resource is created. RBD is default.
            multi_ns (bool): True for Multi Namespace
            custom_sc (bool): False by default, will create and use custom Pool and Storage Class
                when set to True for discovered apps workload
            workload_key_suffix (str): Suffix appended to the ENV_DATA workload
                dictionary key, e.g. "_fusion_access" to look up
                "dr_workload_discovered_apps_rbd_fusion_access" instead of
                "dr_workload_discovered_apps_rbd"

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        Returns:
            list: objects of workload class

        """
        total_pvc_count = 0
        workload_key = "dr_workload_discovered_apps_rbd"
        multi_ns_list = []
        # TODO: When cephfs is ready
        if multi_ns and kubeobject <= 1:
            raise UnsupportedWorkloadError("kubeobject count should be more than 2")
        if pvc_interface == constants.CEPHFILESYSTEM:
            if custom_sc:
                workload_key = "dr_workload_discovered_apps_cephfs_custom_pool_and_sc"
            else:
                workload_key = "dr_workload_discovered_apps_cephfs"
        if workloads == "filebrowser":
            if pvc_interface == constants.CEPHFILESYSTEM:
                workload_key = "dr_workload_discovered_apps_filebrowser_cephfs"
            else:
                workload_key = "dr_workload_discovered_apps_filebrowser_rbd"
        elif workloads == "mongodb":
            if pvc_interface == constants.CEPHFILESYSTEM:
                workload_key = "dr_workload_discovered_apps_mongodb_cephfs"
            else:
                workload_key = "dr_workload_discovered_apps_mongodb_rbd"

        workload_details_list = ocsci_config.ENV_DATA[
            workload_key + workload_key_suffix
        ]
        if pvc_interface == constants.CEPHBLOCKPOOL:
            pvc_type = constants.RBD_INTERFACE
        elif pvc_interface == constants.CEPHFILESYSTEM:
            pvc_type = constants.CEPHFS_INTERFACE
        if bool(kubeobject):
            for index in range(kubeobject):
                workload_details = workload_details_list[index]
                workload_namespace = (
                    create_unique_resource_name("workload", "dist")[:20]
                    + "-"
                    + pvc_type
                )
                workload = BusyboxDiscoveredApps(
                    workload_dir=workload_details["workload_dir"],
                    workload_pod_count=workload_details["pod_count"],
                    workload_pvc_count=workload_details["pvc_count"],
                    workload_namespace=(
                        workload_namespace + "-multi-ns"
                        if multi_ns
                        else workload_namespace
                    ),
                    discovered_apps_pvc_selector_key=workload_details[
                        "dr_workload_app_pvc_selector_key"
                    ],
                    discovered_apps_pvc_selector_value=workload_details[
                        "dr_workload_app_pvc_selector_value"
                    ],
                    discovered_apps_pod_selector_key=workload_details[
                        "dr_workload_app_pod_selector_key"
                    ],
                    discovered_apps_pod_selector_value=workload_details[
                        "dr_workload_app_pod_selector_value"
                    ],
                    workload_placement_name=workload_details[
                        "dr_workload_app_placement_name"
                    ],
                    discovered_apps_multi_ns=multi_ns,
                )

                if multi_ns:
                    multi_ns_list.append(workload.workload_namespace)

                instances.append(workload)
                total_pvc_count += workload_details["pvc_count"]
                workload.deploy_workload(recipe=False)
                if not multi_ns:
                    dr_helpers.validate_application_odf_cli(
                        drpc_name=workload.discovered_apps_placement_name,
                        namespace=constants.DR_OPS_NAMESPACE,
                    )

        if multi_ns:
            if pvc_interface == constants.CEPHBLOCKPOOL:
                pvc_type = constants.RBD_INTERFACE
            elif pvc_interface == constants.CEPHFILESYSTEM:
                pvc_type = constants.CEPHFS_INTERFACE
            randam_hash = get_random_str(size=5)
            drpc_name = f"bb-mlt-ns-{randam_hash}-{pvc_type}-" + "-".join(
                map(str, range(1, kubeobject + 1))
            )
            placement_name = drpc_name + "-plmnt-1"
            for index in range(kubeobject):
                instances[index].discovered_apps_placement_name = drpc_name
            instances[0].create_placement(placement_name=placement_name)
            instances[0].create_drpc(
                drpc_name=drpc_name,
                placement_name=placement_name,
                protected_namespaces=multi_ns_list,
                pvc_selector_key=workload_details_list[0][
                    "multi_ns_dr_workload_app_pvc_selector_key"
                ],
                pvc_selector_value=workload_details_list[0][
                    "multi_ns_dr_workload_app_pvc_selector_value"
                ],
            )
            for index in range(kubeobject):
                instances[index].verify_workload_deployment(vrg_name=drpc_name)
            dr_helpers.validate_application_odf_cli(
                drpc_name=drpc_name,
                namespace=constants.DR_OPS_NAMESPACE,
            )

        if bool(recipe):
            for index in range(recipe):
                workload_details = workload_details_list[index]
                workload_namespace = (
                    create_unique_resource_name("workload-rp", "dist")[:20]
                    + "-"
                    + pvc_type
                )
                workload = BusyboxDiscoveredApps(
                    workload_dir=workload_details["workload_dir"],
                    workload_pod_count=workload_details["pod_count"],
                    workload_pvc_count=workload_details["pvc_count"],
                    workload_namespace=workload_namespace + "-recipe-ns",
                    workload_placement_name=workload_details[
                        "dr_workload_app_placement_name"
                    ]
                    + "-recipe",
                    discovered_apps_pvc_selector_key=workload_details[
                        "dr_workload_app_pvc_selector_key"
                    ],
                    discovered_apps_pvc_selector_value=workload_details[
                        "dr_workload_app_pvc_selector_value"
                    ],
                    discovered_apps_pod_selector_key=workload_details[
                        "dr_workload_app_pod_selector_key"
                    ],
                    discovered_apps_pod_selector_value=workload_details[
                        "dr_workload_app_pod_selector_value"
                    ],
                    discovered_apps_recipe_name_key=workload_details[
                        "dr_workload_app_recipe_name_key"
                    ],
                    discovered_apps_recipe_name_value=workload_details[
                        "dr_workload_app_recipe_name_value"
                    ],
                    discovered_apps_recipe_namespace_key=workload_details[
                        "dr_workload_app_recipe_namespace_key"
                    ],
                    discovered_apps_recipe_namespace_value=workload_details[
                        "dr_workload_app_recipe_namespace_value"
                    ],
                    discovered_apps_name_selector_value=workload_details[
                        "dr_workload_app_recipe_name_selector_value"
                    ],
                )

                instances.append(workload)
                total_pvc_count += workload_details["pvc_count"]
                workload.deploy_workload(recipe=True)
                dr_helpers.validate_application_odf_cli(
                    drpc_name=workload.discovered_apps_placement_name,
                    namespace=constants.DR_OPS_NAMESPACE,
                )

        return instances

    def teardown():
        if ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE:
            # multi_ns workloads share a single DRPC across instances, so
            # dedupe by drpc_name to gather exactly once per DRPC.
            gathered_drpcs = set()
            for instance in instances:
                drpc_name = instance.discovered_apps_placement_name
                if drpc_name in gathered_drpcs:
                    continue
                gathered_drpcs.add(drpc_name)
                try:
                    instance.gather_application_odf_cli()
                except Exception as gather_ex:
                    log.warning(
                        "ODF CLI gather failed for a workload instance; "
                        "continuing with teardown so delete_workload still runs. "
                        f"Error: {gather_ex}"
                    )
        for index, instance in enumerate(instances):
            try:
                log.info(instance.__dict__)
                drpc_name = None
                if instance.discovered_apps_multi_ns:
                    is_last = index == len(instances) - 1
                    drpc_name = instance.discovered_apps_placement_name
                else:
                    is_last = False
                instance.delete_workload(
                    skip_vrg_check=not is_last, drpc_name=drpc_name
                )
            except ResourceNotDeleted:
                raise ResourceNotDeleted("Workload deletion was unsuccessful")

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def discovered_apps_dr_workload_cnv(request):
    """
    Deploys CNV Discovered App based workload for DR setup

    """

    instances = []

    def factory(
        pvc_vm=1,
        custom_sc=False,
        dr_protect=True,
        shared_drpc_protection=False,
        vm_type=constants.VM_VOLUME_PVC,
        dr_policy_name=None,
        workload_key_suffix="",
    ):
        """
        Args:
            kubeobject (int): Number of Discovered Apps workload with kube object protection to be created
            custom_sc (bool): False by default, will create and use custom Pool and Storage Class
                            when set to True for CNV workload
            dr_protect (bool): True by default where workload will be DR protected via CLI,
                            else test case should handle it (via UI)
            shared_drpc_protection (bool): False by default, True will use Shared Protection type to DR Protect
                                        a workload using the existing DRPC in the same namespace
            vm_type (str): VM deployment type
            dr_policy_name (str): Name of the DRPolicy to use. If None, uses the default.
            workload_key_suffix (str): Suffix appended to the ENV_DATA workload
                dictionary key, e.g. "_fusion_access" to look up
                "dr_cnv_discovered_apps_fusion_access" instead of
                "dr_cnv_discovered_apps"
        Raises:
            ResourceNotDeletedException: In case workload resources are not deleted

        Returns:
            list: objects of workload class

        """
        total_pvc_count = 0
        workload_key = "dr_cnv_discovered_apps"

        if vm_type == constants.VM_VOLUME_DVT and shared_drpc_protection:
            workload_key = "dr_cnv_discovered_apps_dvt_shared"
        elif vm_type == constants.VM_VOLUME_DVT:
            workload_key = "dr_cnv_discovered_apps_dvt_standalone"

        if shared_drpc_protection and vm_type == constants.VM_VOLUME_PVC:
            workload_key = "dr_cnv_discovered_apps_shared"
        if custom_sc:
            workload_key = "dr_cnv_discovered_apps_using_custom_pool_and_sc"
        workload_key += workload_key_suffix

        for index in range(pvc_vm):
            workload_details = ocsci_config.ENV_DATA[workload_key][index]
            workload_namespace = create_unique_resource_name("wrkld-vm", "dist")[:20]
            if shared_drpc_protection and instances:
                workload_details["workload_namespace"] = instances[0].workload_namespace
                workload_namespace = instances[0].workload_namespace
            wl_kwargs = dict(
                workload_dir=workload_details["workload_dir"],
                workload_pod_count=workload_details["pod_count"],
                workload_pvc_count=workload_details["pvc_count"],
                workload_namespace=workload_namespace,
                discovered_apps_pvc_selector_key=workload_details[
                    "dr_workload_app_pvc_selector_key"
                ],
                discovered_apps_pvc_selector_value=workload_details[
                    "dr_workload_app_pvc_selector_value"
                ],
                discovered_apps_pod_selector_key=workload_details[
                    "dr_workload_app_pod_selector_key"
                ],
                discovered_apps_pod_selector_value=workload_details[
                    "dr_workload_app_pod_selector_value"
                ],
                workload_placement_name=workload_details[
                    "dr_workload_app_placement_name"
                ],
                vm_secret=workload_details["vm_secret"],
                vm_username=workload_details["vm_username"],
                workload_name=workload_details["name"],
                vm_name=workload_details["vm_name"],
            )
            if dr_policy_name:
                wl_kwargs["dr_policy_name"] = dr_policy_name
            workload = CnvWorkloadDiscoveredApps(**wl_kwargs)

            instances.append(workload)
            total_pvc_count += workload_details["pvc_count"]
            workload.deploy_workload(
                dr_protect=dr_protect, shared_drpc_protection=shared_drpc_protection
            )
            if dr_protect:
                dr_helpers.validate_application_odf_cli(
                    drpc_name=workload.discovered_apps_placement_name,
                    namespace=constants.DR_OPS_NAMESPACE,
                )

        return instances

    def teardown():
        if ocsci_config.MULTICLUSTER["multicluster_mode"] == constants.RDR_MODE:
            # shared_drpc_protection workloads share a single DRPC, so dedupe
            # by drpc_name to gather exactly once per DRPC.
            gathered_drpcs = set()
            for instance in instances:
                drpc_name = instance.discovered_apps_placement_name
                if drpc_name in gathered_drpcs:
                    continue
                gathered_drpcs.add(drpc_name)
                try:
                    instance.gather_application_odf_cli()
                except Exception as gather_ex:
                    log.warning(
                        "ODF CLI gather failed for a workload instance; "
                        "continuing with teardown so delete_workload still runs. "
                        f"Error: {gather_ex}"
                    )
        if "shared" in request.node.nodeid:
            instances[0].delete_workload(skip_resource_deletion_verification=True)
            instances[1].delete_workload(shared_drpc_protection=True)
        else:
            for instance in instances:
                try:
                    instance.delete_workload()
                except ResourceNotDeleted:
                    raise ResourceNotDeleted("Workload deletion was unsuccessful")

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def all_dr_workloads(
    dr_workload, discovered_apps_dr_workload, discovered_apps_dr_workload_cnv
):
    """
    Combined fixture that provides access to all three DR workload fixtures:
    - dr_workload: Setup Busybox workload for DR setup
    - discovered_apps_dr_workload: Deploys Discovered App based workload for DR setup
    - discovered_apps_dr_workload_cnv: Deploys CNV Discovered App based workload for DR setup

    This fixture helps reduce code duplication in test files by providing all three
    workload factories in a single fixture.

    Returns:
        dict: A dictionary containing all three workload factory functions with keys:
            - 'dr_workload': Factory for basic DR workload
            - 'discovered_apps': Factory for discovered apps DR workload
            - 'discovered_apps_cnv': Factory for CNV discovered apps DR workload

    Example usage in test:
        def test_example(all_dr_workloads):
            # Create basic DR workload
            workload = all_dr_workloads['dr_workload']()

            # Create discovered apps workload
            discovered_workload = all_dr_workloads['discovered_apps'](kubeobject=2)

            # Create CNV discovered apps workload
            cnv_workload = all_dr_workloads['discovered_apps_cnv'](pvc_vm=1)
    """
    return {
        "dr_workload": dr_workload,
        "discovered_apps": discovered_apps_dr_workload,
        "discovered_apps_cnv": discovered_apps_dr_workload_cnv,
    }


@pytest.fixture(scope="class")
def cnv_workload_class(request):
    """
    Class scoped fixture to deploy CNV workload

    """
    return cnv_workload_factory(request)


@pytest.fixture()
def cnv_workload(request):
    """
    Function scoped fixture to deploy CNV workload

    """
    return cnv_workload_factory(request)


def cnv_workload_factory(request):
    """
    Deploys CNV based workloads

    """
    cnv_workloads = []

    def factory(
        volume_interface=constants.VM_VOLUME_PVC,
        access_mode=constants.ACCESS_MODE_RWX,
        storageclass=constants.DEFAULT_CNV_CEPH_RBD_SC,
        pvc_size="30Gi",
        source_url=constants.CNV_CENTOS_SOURCE,
        existing_pvc_obj=None,
        namespace=None,
    ):
        """
        Args:
            volume_interface (str): The type of volume interface to use. Default is `constants.VM_VOLUME_PVC`.
            access_mode (str): The access mode for the volume. Default is `constants.ACCESS_MODE_RWX`
            storageclass (str): The name of the storage class to use. Default is `constants.DEFAULT_CNV_CEPH_RBD_SC`.
            pvc_size (str): The size of the PVC. Default is "30Gi".
            source_url (str): The URL of the vm registry image. Default is `constants.CNV_CENTOS_SOURCE`.
            existing_pvc_obj (obj, optional): PVC object to use existing pvc as a backend volume to VM
            namespace (str, optional): The namespace to create the vm on. Default, creates a unique namespace.

        Returns:
            object: cnv workload class instance

        """
        vm_name = create_unique_resource_name("test", "vm")
        cnv_wl = VirtualMachine(vm_name=vm_name, namespace=namespace)
        cnv_wl.create_vm_workload(
            volume_interface=volume_interface,
            access_mode=access_mode,
            sc_name=storageclass,
            pvc_size=pvc_size,
            source_url=source_url,
            existing_pvc_obj=existing_pvc_obj,
        )
        cnv_workloads.append(cnv_wl)
        return cnv_wl

    def teardown():
        """
        Cleans up the CNV workloads

        """
        # Iterating from end so that restored VMs are deleted before source
        for cnv_wl in cnv_workloads[::-1]:
            cnv_wl.delete()

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def operator_pods():
    """
    Returns list of operator pods of the cluster based on current configuration.
    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        no_noobaa = ocsci_config.COMPONENTS["disable_noobaa"]
        no_ceph = (
            ocsci_config.DEPLOYMENT["external_mode"]
            or ocsci_config.ENV_DATA["mcg_only_deployment"]
        )
        pod_names = [
            pod.name
            for pod in get_all_pods(namespace=config.ENV_DATA["cluster_namespace"])
        ]
    operator_pods = []
    # due to changes introduced in odf 4.19 pod lists could differ
    # during upgrade are not scaled down pods that would be otherwise down
    running_version = version.get_running_odf_version()
    running_version = version.get_semantic_version(running_version, True)
    if (
        running_version >= version.VERSION_4_19
        and version.get_semantic_ocs_version_from_config() < version.VERSION_4_19
    ):
        upgraded_cluster = True
    else:
        upgraded_cluster = False
    if not no_noobaa or upgraded_cluster:
        for expected_pod_name in constants.NOOBAA_POD_NAMES:
            operator_pods.extend(
                [
                    pod_name
                    for pod_name in pod_names
                    if pod_name.startswith(expected_pod_name)
                ]
            )
    if not no_ceph or upgraded_cluster:
        for expected_pod_name in constants.CEPH_PODS_NAMES:
            operator_pods.extend(
                [
                    pod_name
                    for pod_name in pod_names
                    if pod_name.startswith(expected_pod_name)
                ]
            )
    return operator_pods


@pytest.fixture(scope="class")
def multi_cnv_workload_class(request, storageclass_factory_class, cnv_workload_class):
    """
    Class scoped fixture to deploy multiple CNV workload

    """
    return multi_cnv_workload_factory(
        request, storageclass_factory_class, cnv_workload_class
    )


@pytest.fixture()
def multi_cnv_workload(request, storageclass_factory, cnv_workload):
    """
    Class scoped fixture to deploy multiple CNV workload

    """
    return multi_cnv_workload_factory(
        request,
        storageclass_factory,
        cnv_workload,
    )


def multi_cnv_workload_factory(request, storageclass_factory, cnv_workload):
    """
    Fixture to create virtual machines (VMs) with specific configurations.
    The `pv_encryption_kms_setup_factory_module` fixture is only initialized if `encrypted=True`.
    This fixture sets up multiple VMs with varying storage configurations as specified
    in the `cnv_vm_workload.yaml`. Each VM configuration includes the volume interface type,
    access mode, and the storage class to be used.

    The configurations applied to the VMs are:
    - Volume interface: `VM_VOLUME_PVC` or `VM_VOLUME_DVT`
    - Access mode: `ACCESS_MODE_RWX` or `ACCESS_MODE_RWO`
    - Storage class: Custom storage classes, including default compression and aggressive profiles.

    """

    def factory(namespace=None, encrypted=False, use_cluster_capacity=False):
        """
        Args:
            namespace (str, optional): The namespace to create the vm on.
            use_cluster_capacity (bool):
                If True, VM count will be calculated dynamically based on available
                worker node CPU, RAM, and storage capacity in the cluster.
                If False, VM count will be fixed and equal to the number of
                configurations defined in `cnv_vm_workload.yaml`.

        Returns:
            tuple: tuple containing:
                vm_list_default_compr(list): objects of cnv workload class with default comp
                vm_list_agg_compr(list): objects of cnv workload class with aggressive compression
                sc_obj_def_compr(list): objects of storage class with default comp
                sc_obj_aggressive(list): objects of storage class with aggressive compression

        """
        vm_list_agg_compr = []
        vm_list_default_compr = []

        namespace = (
            namespace if namespace else create_unique_resource_name("vm", "namespace")
        )
        if encrypted:
            # Setup csi-kms-connection-details configmap
            log.info("Setting up csi-kms-connection-details configmap")
            pv_encryption_kms_setup_factory = request.getfixturevalue(
                "pv_encryption_kms_setup_factory_module"
            )
            kms = pv_encryption_kms_setup_factory(kv_version="v2")
            log.info("csi-kms-connection-details setup successful")
        try:
            kms_id = kms.kmsid
        except (NameError, AttributeError):
            kms_id = None

        # Create an encryption enabled storageclass for RBD
        sc_obj_def_compr = storageclass_factory(
            interface=constants.CEPHBLOCKPOOL,
            encrypted=encrypted,
            encryption_kms_id=kms_id,
            new_rbd_pool=True,
            mapOptions="krbd:rxbounce",
            mounter="rbd",
        )

        sc_obj_aggressive = storageclass_factory(
            interface=constants.CEPHBLOCKPOOL,
            encrypted=encrypted,
            encryption_kms_id=kms_id,
            compression="aggressive",
            new_rbd_pool=True,
            mapOptions="krbd:rxbounce",
            mounter="rbd",
        )
        storage_classes = [sc_obj_def_compr, sc_obj_aggressive]

        if encrypted:
            # Create ceph-csi-kms-token in the tenant namespace
            kms.vault_path_token = kms.generate_vault_token()
            kms.create_vault_csi_kms_token(namespace=namespace)

            for sc_obj in storage_classes:
                pvk_obj = PVKeyrotation(sc_obj)
                pvk_obj.annotate_storageclass_key_rotation(schedule="*/3 * * * *")

        # Load VM configs from cnv_vm_workload yaml
        vm_configs = templating.load_yaml(constants.CNV_VM_WORKLOADS)

        if use_cluster_capacity:
            vm_cnt_by_storage = compute_vm_count_from_storage_capacity()
            vm_cnt_by_cpu_ram, _ = calculate_vm_cnt_cpu_ram(cpu_per_vm=1, mem_per_vm=4)
            provisionable_vms = min(vm_cnt_by_storage, vm_cnt_by_cpu_ram)
            log.info(
                f"\nCluster can safely host {provisionable_vms}"
                f"VMs(1 CPU + 4GiB RAM + 30GiB rootdisks each) on worker nodes:"
            )
            if provisionable_vms > len(vm_configs["cnv_vm_configs"]):
                with ThreadPoolExecutor() as executor:
                    futures = {}
                    for i in range(provisionable_vms):
                        # Cycle through configs
                        vm_config = vm_configs["cnv_vm_configs"][
                            i % len(vm_configs["cnv_vm_configs"])
                        ]

                        # Determine the storage class based on the compression type
                        storageclass = (
                            sc_obj_def_compr.name
                            if vm_config["sc_compression"] == "default"
                            else sc_obj_aggressive.name
                        )
                        future = executor.submit(
                            cnv_workload,
                            volume_interface=vm_config["volume_interface"],
                            access_mode=vm_config["access_mode"],
                            storageclass=storageclass,
                            pvc_size="30Gi",
                            namespace=namespace,
                        )

                        futures[future] = vm_config["sc_compression"]
                for future in concurrent.futures.as_completed(futures):
                    sc_compression = futures[future]
                    try:
                        vm_obj = future.result()
                        run_fio(vm_obj)
                        # Append to the appropriate list based on sc_compression
                        if sc_compression == "aggressive":
                            vm_list_agg_compr.append(vm_obj)
                        else:
                            vm_list_default_compr.append(vm_obj)
                    except Exception as e:
                        log.error(f"Error occurred while creating VM: {e}")
        else:
            # Use ThreadPoolExecutor to create VMs parallel
            with ThreadPoolExecutor() as executor:
                futures = {}
                for vm_config in vm_configs["cnv_vm_configs"]:
                    # Determine the storage class based on the compression type
                    storageclass = (
                        sc_obj_def_compr.name
                        if vm_config["sc_compression"] == "default"
                        else sc_obj_aggressive.name
                    )
                    future = executor.submit(
                        cnv_workload,
                        volume_interface=vm_config["volume_interface"],
                        access_mode=vm_config["access_mode"],
                        storageclass=storageclass,
                        pvc_size="30Gi",
                        namespace=namespace,
                    )

                    futures[future] = vm_config["sc_compression"]
                for future in concurrent.futures.as_completed(futures):
                    sc_compression = futures[future]
                    try:
                        vm_obj = future.result()
                        run_fio(vm_obj)
                        if sc_compression == "aggressive":
                            vm_list_agg_compr.append(vm_obj)
                        else:
                            vm_list_default_compr.append(vm_obj)
                    except Exception as e:
                        log.error(f"Error occurred while creating VM: {e}")

        return (
            vm_list_default_compr,
            vm_list_agg_compr,
            sc_obj_def_compr,
            sc_obj_aggressive,
        )

    return factory


@pytest.fixture()
def clone_vm_workload(request):
    """
    Clones VM workloads

    """
    cloned_vms = []

    def factory(
        vm_obj,
        volume_interface=None,
        namespace=None,
    ):
        """
        Args:
            vm_obj (VirtualMachine): Object of source vm to clone
            volume_interface (str): The type of volume interface to use. Default is `constants.VM_VOLUME_PVC`.
            namespace (str, optional): The namespace to create the vm on. Default, creates a unique namespace.

        Returns:
            object: VMCloner class instance

        """
        clone_vm_name = create_unique_resource_name("clone", "vm")
        clone_vm_obj = VMCloner(vm_name=clone_vm_name, namespace=namespace)
        volume_iface = volume_interface if volume_interface else vm_obj.volume_interface
        clone_vm_obj.clone_vm(
            source_vm_obj=vm_obj,
            volume_interface=volume_iface,
        )
        cloned_vms.append(clone_vm_obj)
        return clone_vm_obj

    def teardown():
        """
        Cleans up cloned vm workloads

        """
        for vm_wl in cloned_vms:
            vm_wl.delete()

    request.addfinalizer(teardown)
    return factory


@pytest.fixture(scope="class")
def lvm_storageclass_factory_class(request, storageclass_factory_class):
    return lvm_storageclass_factory_fixture(request, storageclass_factory_class)


@pytest.fixture(scope="session")
def lvm_storageclass_factory_session(request, storageclass_factory_session):
    return lvm_storageclass_factory_fixture(request, storageclass_factory_session)


@pytest.fixture(scope="function")
def lvm_storageclass_factory(request, storageclass_factory):
    return lvm_storageclass_factory_fixture(request, storageclass_factory)


def lvm_storageclass_factory_fixture(request, storageclass_factory):
    """
    Create lvm storageclass, if volume binding mode is wffc it stays with the default storageclass,
    if volume binding mode is Immediate it create a new storageclass

    """
    instances = []

    def factory(
        volume_binding=constants.IMMEDIATE_VOLUMEBINDINGMODE,
    ):
        """
        Args:
            volume_binding (str): The volume binding mode for the stoargeclass

        """
        sc_obj = None
        if volume_binding == constants.WFFC_VOLUMEBINDINGMODE:
            sc_ocp_obj = OCP(kind="StorageClass", resource_name=constants.LVM_SC)
            sc_obj = OCS(**sc_ocp_obj.data)
            log.info(f"Will return default storageclass {sc_obj.name}")
        elif volume_binding == constants.IMMEDIATE_VOLUMEBINDINGMODE:
            if version.get_semantic_ocs_version_from_config() <= version.VERSION_4_11:
                sc_obj = templating.load_yaml(constants.CSI_LVM_STORAGECLASS_YAML_4_11)
            elif version.get_semantic_ocs_version_from_config() >= version.VERSION_4_12:
                sc_obj = templating.load_yaml(constants.CSI_LVM_STORAGECLASS_YAML)
            sc_obj["metadata"]["name"] = create_unique_resource_name(
                resource_description="immediate-test",
                resource_type="storageclass",
            )
            sc_obj["volumeBindingMode"] = constants.IMMEDIATE_VOLUMEBINDINGMODE
            sc_obj = storageclass_factory(custom_data=sc_obj)
            log.info(f"Will return newly created storageclass {sc_obj.name}")
            instances.append(sc_obj)
        if sc_obj is not None:
            return sc_obj
        raise StorageclassNotCreated(
            f"Could not create storageclass with {volume_binding}"
        )

    def finalizer():
        """
        Delete storageclass
        """

        for instance in instances:
            if not instance.is_deleted:
                instance.delete(wait=True)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session")
def fedora_pod_session(request):
    return fedora_pod_fixture(request, scope_name="session")


def fedora_pod_fixture(request, scope_name):
    """
    Creates a new fedora pod containing ~500k files
    on it in the folder /home/linux_tar_dir/

    Args:
        scope_name (str): The name of the fixture's scope,
        used for giving a descriptive name to the pod and configmap

    Returns:
        pod: A fedora pod running

    """
    # Create the service-ca configmap to be mounted upon pod creation
    service_ca_data = templating.load_yaml(constants.FEDORA_SERVICE_CA_YAML)
    service_ca_configmap_name = create_unique_resource_name(
        "fedora-service-ca", scope_name
    )
    service_ca_data["metadata"]["name"] = service_ca_configmap_name
    log.info("Trying to create the fedora service CA")
    service_ca_configmap = helpers.create_resource(**service_ca_data)

    # Create fedora pod
    pod_dict_path = constants.FEDORA_WITH_LINUXTAR_FILES_YAML
    fedora_pod_dict = templating.load_yaml(pod_dict_path)
    fedora_pod_dict["spec"]["volumes"][0]["configMap"][
        "name"
    ] = service_ca_configmap_name
    fedora_pod_name = create_unique_resource_name("fedora-pod", scope_name)
    fedora_pod_dict["metadata"]["name"] = fedora_pod_name

    update_container_with_mirrored_image(fedora_pod_dict)
    update_container_with_proxy_env(fedora_pod_dict)

    fedora_pod_obj = Pod(**fedora_pod_dict)
    assert fedora_pod_obj.create(
        do_reload=True
    ), f"Failed to create Pod {fedora_pod_name}"
    OCP(
        namespace=ocsci_config.ENV_DATA["cluster_namespace"], kind="ConfigMap"
    ).wait_for_resource(
        resource_name=service_ca_configmap.name, column="DATA", condition="1"
    )
    helpers.wait_for_resource_state(
        fedora_pod_obj, constants.STATUS_RUNNING, timeout=240
    )
    fedora_pod_obj.exec_cmd_on_pod(
        f"cp {constants.SERVICE_CA_CRT_AWSCLI_PATH} {constants.AWSCLI_CA_BUNDLE_PATH}"
    )

    def fedora_pod_cleanup():
        fedora_pod_obj.delete()
        service_ca_configmap.delete()

    request.addfinalizer(fedora_pod_cleanup)

    return fedora_pod_obj


@pytest.fixture()
def scc_factory(request):
    """
    creates SecurityContextConstraints using this factory
    """
    scc_objs = []

    def create_scc(scc_name=None, scc_dict=None, scc_dict_path=None):
        scc_obj = helpers.create_scc(
            scc_name=scc_name, scc_dict=scc_dict, scc_dict_path=scc_dict_path
        )
        scc_objs.append(scc_obj)
        return scc_obj

    def teardown():
        for obj in scc_objs:
            obj.delete()

    request.addfinalizer(teardown)
    return create_scc


@pytest.fixture(scope="session")
def krew_rook_ceph_install_factory(request):
    """
    Install rook-ceph plugin
    """
    RookCephPlugin()


@pytest.fixture()
def ceph_objectstore_factory(request, krew_rook_ceph_install_factory):
    """
    Setup CephObjectStoreTool instance
    """
    return ceph_objectstore_tool_fixture(request)


def ceph_objectstore_tool_fixture(request):
    """
    Implementation of ceph_objectstore_factory()
    """
    cot_obj = CephObjectStoreTool()

    def teardown():
        deployment_in_maintenance = cot_obj.deployment_in_maintenance
        for deployment_name in list(deployment_in_maintenance):
            try:
                log.info(f"Cleaning up maintenance mode for {deployment_name}")
                odf_cli_runner.run_maintenance_stop(deployment_name=deployment_name)
            except Exception as e:
                log.warning(f"Failed to stop maintenance for {deployment_name}: {e}")

    request.addfinalizer(teardown)

    return cot_obj


@pytest.fixture()
def ceph_monstore_factory(request, krew_rook_ceph_install_factory):
    """
    Setup MonStoreTool instance
    """
    return ceph_monstore_tool_fixture(request)


def ceph_monstore_tool_fixture(request):
    """
    Implementation of ceph_monstore_factory()
    """
    mot_obj = MonStoreTool()

    def teardown():
        deployment_in_maintenance = mot_obj.deployment_in_maintenance
        for deployment_name in list(deployment_in_maintenance):
            try:
                log.info(f"Cleaning up maintenance mode for {deployment_name}")
                odf_cli_runner.run_maintenance_stop(deployment_name=deployment_name)
            except Exception as e:
                log.warning(f"Failed to stop maintenance for {deployment_name}: {e}")

    request.addfinalizer(teardown)

    return mot_obj


@pytest.fixture(scope="class")
def change_the_noobaa_log_level_class(request):
    """
    Class-scoped fixture for changing the noobaa log level
    """
    return change_the_noobaa_log_level_fixture(request)


@pytest.fixture(scope="function")
def change_the_noobaa_log_level(request):
    """
    Function-scoped fixture for changing the noobaa log level
    """
    return change_the_noobaa_log_level_fixture(request)


def change_the_noobaa_log_level_fixture(request):
    """
    This fixture helps you set the noobaa log level to any of these ["all", "nsfs", "default_level"]
    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        noobaa_cm = OCP(
            kind="configmap",
            resource_name="noobaa-config",
            namespace=ocsci_config.ENV_DATA["cluster_namespace"],
        )

    def factory(level="all"):
        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            assert level in ["all", "nsfs", "default_level"], "Invalid noobaa log level"
            noobaa_cm.patch(
                params=f'{{"data": {{"NOOBAA_LOG_LEVEL": "{level}"}}}}',
                format_type="merge",
            )
            wait_for_pods_to_be_running(
                pod_names=[pod.name for pod in get_noobaa_pods()]
            )

    def finalizer():
        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            level = "default_level"
            noobaa_cm.patch(
                params=f'{{"data": {{"NOOBAA_LOG_LEVEL": "{level}"}}}}',
                format_type="merge",
            )
            wait_for_pods_to_be_running(
                pod_names=[pod.name for pod in get_noobaa_pods()]
            )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="session")
def add_env_vars_to_noobaa_core_session(request, mcg_obj_session):
    """
    Session scoped fixture for adding env vars to the noobaa core sts

    """
    return add_env_vars_to_noobaa_core_fixture(request, mcg_obj_session)


@pytest.fixture(scope="class")
def add_env_vars_to_noobaa_core_class(request, mcg_obj_session):
    """
    Class-scoped fixture for adding env vars to the noobaa-core sts

    """
    return add_env_vars_to_noobaa_core_fixture(request, mcg_obj_session)


@pytest.fixture(scope="function")
def add_env_vars_to_noobaa_core(request, mcg_obj_session):
    """
    Function-scoped fixture for adding env vars to the noobaa-core sts

    """
    return add_env_vars_to_noobaa_core_fixture(request, mcg_obj_session)


def add_env_vars_to_noobaa_core_fixture(request, mcg_obj_session):
    """
    Add env vars to the noobaa-core sts

    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        sts_obj = OCP(
            kind="StatefulSet", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        yaml_path_to_env_variables = "/spec/template/spec/containers/0/env"
        op_template_dict = {"op": "", "path": "", "value": {"name": "", "value": ""}}

        added_env_vars = []

    def add_env_vars_to_noobaa_core_implementation(new_env_vars_touples):
        """
        Implementation of add_env_vars_to_noobaa_core_fixture()

        Args:
            new_env_vars_touples (list): A list of touples, each containing the env var name and
                value to be added to the noobaa-core sts
                i.e. [("env_var_name_1", "env_var_value_1"), ("env_var_name_2", "env_var_value_2")]

        """
        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            nb_core_sts = sts_obj.get(resource_name=constants.NOOBAA_CORE_STATEFULSET)
            sts_env_vars = nb_core_sts["spec"]["template"]["spec"]["containers"][0][
                "env"
            ]
            sts_env_vars = [env_var_in_sts["name"] for env_var_in_sts in sts_env_vars]

            patch_ops = []

            for env_var, value in new_env_vars_touples:
                if env_var in sts_env_vars:
                    log.warning(
                        f"Env var {env_var} already exists in the noobaa-core sts"
                    )
                    continue

                # Copy and modify the template to create the required dict for the first addition
                add_env_var_op = copy.deepcopy(op_template_dict)
                add_env_var_op["op"] = "add"
                add_env_var_op["path"] = f"{yaml_path_to_env_variables}/-"
                add_env_var_op["value"] = {"name": env_var, "value": str(value)}

                patch_ops.append(copy.deepcopy(add_env_var_op))
                added_env_vars.append(env_var)

            log.info(
                f"Adding following new env vars to the noobaa-core sts: {added_env_vars}"
            )
            sts_obj.patch(
                resource_name=constants.NOOBAA_CORE_STATEFULSET,
                params=json.dumps(patch_ops),
                format_type="json",
            )
            mcg_obj_session.wait_for_ready_status()

    def finalizer():
        """
        Remove any env vars that were added to the noobaa-core sts

        """
        log.info("Removing the added env vars from the noobaa-core statefulset:")

        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            # Adjust the template for removal ops
            remove_env_var_op = copy.deepcopy(op_template_dict)
            remove_env_var_op["op"] = "remove"
            remove_env_var_op["path"] = ""
            del remove_env_var_op["value"]

            for target_env_var in added_env_vars:
                # Fetch the target's index from the noobaa-core statefulset
                nb_core_sts = sts_obj.get(
                    resource_name=constants.NOOBAA_CORE_STATEFULSET
                )
                env_vars_in_sts = nb_core_sts["spec"]["template"]["spec"]["containers"][
                    0
                ]["env"]
                env_vars_names_in_sts = [
                    env_var_in_sts["name"] for env_var_in_sts in env_vars_in_sts
                ]
                target_index = env_vars_names_in_sts.index(target_env_var)
                remove_env_var_op["path"] = (
                    f"{yaml_path_to_env_variables}/{target_index}"
                )

                # Patch the noobaa-core sts to remove the env var
                sts_obj.patch(
                    resource_name=constants.NOOBAA_CORE_STATEFULSET,
                    params=json.dumps([remove_env_var_op]),
                    format_type="json",
                )
            mcg_obj_session.wait_for_ready_status()

    request.addfinalizer(finalizer)
    return add_env_vars_to_noobaa_core_implementation


@pytest.fixture(scope="session")
def add_env_vars_to_noobaa_config_session(request, mcg_obj_session):
    """
    Session scoped fixture for adding env vars to the noobaa-config configmap

    """
    return add_env_vars_to_noobaa_config_fixture(request, mcg_obj_session)


@pytest.fixture(scope="class")
def add_env_vars_to_noobaa_config_class(request, mcg_obj_session):
    """
    Class-scoped fixture for adding env vars to the noobaa-config configmap

    """
    return add_env_vars_to_noobaa_config_fixture(request, mcg_obj_session)


@pytest.fixture(scope="function")
def add_env_vars_to_noobaa_config(request, mcg_obj_session):
    """
    Function-scoped fixture for adding env vars to the noobaa-config configmap

    """
    return add_env_vars_to_noobaa_config_fixture(request, mcg_obj_session)


def add_env_vars_to_noobaa_config_fixture(request, mcg_obj_session):
    """
    Add env vars to the noobaa-config configmap, which the NooBaa pods
    (including the bg-workers) load their env vars from.

    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        configmap_obj = OCP(
            kind="configmap", namespace=ocsci_config.ENV_DATA["cluster_namespace"]
        )
        added_env_vars = []

    def add_env_vars_to_noobaa_config_implementation(new_env_vars_touples):
        """
        Implementation of add_env_vars_to_noobaa_config_fixture()

        Args:
            new_env_vars_touples (list): A list of touples, each containing the env var name and
                value to be added to the noobaa-config configmap
                i.e. [("env_var_name_1", "env_var_value_1"), ("env_var_name_2", "env_var_value_2")]

        """
        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            configmap_data = configmap_obj.get(
                resource_name=constants.NOOBAA_CONFIGMAP
            )["data"]

            new_env_vars = []
            for env_var, value in new_env_vars_touples:
                if env_var in configmap_data:
                    log.warning(
                        f"Env var {env_var} already exists in the {constants.NOOBAA_CONFIGMAP} configmap"
                    )
                    continue
                new_env_vars.append(f"{env_var}={value}")
                added_env_vars.append(env_var)

            if not new_env_vars:
                return

            log.info(
                f"Adding following new env vars to the {constants.NOOBAA_CONFIGMAP} configmap: "
                f"{[env_var.split('=')[0] for env_var in new_env_vars]}"
            )
            configmap_obj.exec_oc_cmd(
                f"set data configmap/{constants.NOOBAA_CONFIGMAP} {' '.join(new_env_vars)}",
                out_yaml_format=False,
            )
            mcg_obj_session.wait_for_ready_status()

    def finalizer():
        """
        Remove any env vars that were added to the noobaa-config configmap

        """
        log.info(
            f"Removing the added env vars from the {constants.NOOBAA_CONFIGMAP} configmap: "
            f"{added_env_vars}"
        )
        if not added_env_vars:
            return

        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            configmap_obj.exec_oc_cmd(
                f"set data configmap/{constants.NOOBAA_CONFIGMAP} "
                f"{' '.join(f'{env_var}-' for env_var in added_env_vars)}",
                out_yaml_format=False,
            )
            mcg_obj_session.wait_for_ready_status()

    request.addfinalizer(finalizer)
    return add_env_vars_to_noobaa_config_implementation


@pytest.fixture(scope="class")
def add_env_vars_to_noobaa_endpoint_class(request, mcg_obj_session):
    """
    Class-scoped fixture for adding env vars to the noobaa-endpoint sts

    """
    return add_env_vars_to_noobaa_endpoint_fixture(request, mcg_obj_session)


def add_env_vars_to_noobaa_endpoint_fixture(request, mcg_obj_session):
    """
    Add env vars to the noobaa endpoint
    """
    with ocsci_config.RunWithProviderConfigContextIfAvailable():
        dep_obj = OCP(
            kind=constants.DEPLOYMENT,
            namespace=ocsci_config.ENV_DATA["cluster_namespace"],
        )
        yaml_path_to_env_variables = "/spec/template/spec/containers/0/env"
        op_template_dict = {"op": "", "path": "", "value": {"name": "", "value": ""}}

        added_env_vars = []

    def add_env_vars_to_noobaa_endpoint_implementation(new_env_vars_touples):
        """
        Implementation of add_env_vars_to_noobaa_endpoint_fixture(). It is executed
        on provider if available.

        Args:
            new_env_vars_touples (list): A list of touples, each containing the env var name and
                value to be added to the noobaa-core sts
                i.e. [("env_var_name_1", "env_var_value_1"), ("env_var_name_2", "env_var_value_2")]

        """
        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            nb_endpoint_dep = dep_obj.get(
                resource_name=constants.NOOBAA_ENDPOINT_DEPLOYMENT
            )
            dep_env_vars = nb_endpoint_dep["spec"]["template"]["spec"]["containers"][0][
                "env"
            ]
            dep_env_vars = [env_var_in_dep["name"] for env_var_in_dep in dep_env_vars]

            patch_ops = []

            for env_var, value in new_env_vars_touples:
                if env_var in dep_env_vars:
                    log.warning(
                        f"Env var {env_var} already exists in the noobaa-core sts"
                    )
                    continue

                # Copy and modify the template to create the required dict for the first addition
                add_env_var_op = copy.deepcopy(op_template_dict)
                add_env_var_op["op"] = "add"
                add_env_var_op["path"] = f"{yaml_path_to_env_variables}/-"
                add_env_var_op["value"] = {"name": env_var, "value": str(value)}

                patch_ops.append(copy.deepcopy(add_env_var_op))
                added_env_vars.append(env_var)

            log.info(
                f"Adding following new env vars to the noobaa-core sts: {added_env_vars}"
            )
            dep_obj.patch(
                resource_name=constants.NOOBAA_ENDPOINT_DEPLOYMENT,
                params=json.dumps(patch_ops),
                format_type="json",
            )
            mcg_obj_session.wait_for_ready_status()

    def finalizer():
        """
        Remove any env vars that were added to the noobaa-core sts

        """
        log.info("Removing the added env vars from the noobaa-core statefulset:")

        with ocsci_config.RunWithProviderConfigContextIfAvailable():
            # Adjust the template for removal ops
            remove_env_var_op = copy.deepcopy(op_template_dict)
            remove_env_var_op["op"] = "remove"
            remove_env_var_op["path"] = ""
            del remove_env_var_op["value"]

            for target_env_var in added_env_vars:
                # Fetch the target's index from the noobaa-endpoint deployment
                nb_endpoint_dep = dep_obj.get(
                    resource_name=constants.NOOBAA_ENDPOINT_DEPLOYMENT
                )
                env_vars_in_dep = nb_endpoint_dep["spec"]["template"]["spec"][
                    "containers"
                ][0]["env"]
                env_vars_names_in_dep = [
                    env_var_in_dep["name"] for env_var_in_dep in env_vars_in_dep
                ]
                target_index = env_vars_names_in_dep.index(target_env_var)
                remove_env_var_op["path"] = (
                    f"{yaml_path_to_env_variables}/{target_index}"
                )

                # Patch the noobaa-endpoint deployment to remove the env var
                dep_obj.patch(
                    resource_name=constants.NOOBAA_ENDPOINT_DEPLOYMENT,
                    params=json.dumps([remove_env_var_op]),
                    format_type="json",
                )
            mcg_obj_session.wait_for_ready_status()

    request.addfinalizer(finalizer)
    return add_env_vars_to_noobaa_endpoint_implementation


@pytest.fixture()
def logwriter_cephfs_many_pvc_factory(request, pvc_factory):
    return logwriter_cephfs_many_pvc(request, pvc_factory)


@pytest.fixture(scope="class")
def logwriter_cephfs_many_pvc_class(request, pvc_factory_class):
    return logwriter_cephfs_many_pvc(request, pvc_factory_class)


def logwriter_cephfs_many_pvc(request, pvc_factory):
    """
    Fixture to create RWX cephfs volume

    """

    def factory(project_name):
        return pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=project_name,
            size="10",
            access_mode=constants.ACCESS_MODE_RWX,
        )

    return factory


@pytest.fixture(scope="session")
def setup_stretch_cluster_project(request, project_factory_session):
    """
    Session scoped fixture for creating stretch cluster project

    """
    return project_factory_session(constants.STRETCH_CLUSTER_NAMESPACE)


@pytest.fixture(scope="class")
def logwriter_workload_class(request, teardown_factory_class):
    return setup_logwriter_workload(request, teardown_factory_class)


@pytest.fixture()
def logwriter_workload_factory(request, teardown_factory):
    return setup_logwriter_workload(request, teardown_factory)


def setup_logwriter_workload(request, teardown_factory):
    """
    Fixture to create logwriter deployment

    """

    def factory(pvc, logwriter_path, zone_aware=True):
        """
        Args:
            pvc (PVC): PVC object
            logwriter_path (str): String representing logwriter yaml path
            zone_aware (bool): True if workloads are zone aware else False

        Returns:
            OCS object: Lgwriter deployment object

        """
        dc_data = templating.load_yaml(logwriter_path)
        dc_data["metadata"]["namespace"] = pvc.namespace
        dc_data["spec"]["replicas"] = 4
        dc_data["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = "quay.io/ocsci/logwriter:latest"
        dc_data["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"][
            "claimName"
        ] = pvc.name

        if not zone_aware:
            dc_data["spec"]["template"]["spec"].pop("topologySpreadConstraints")

        logwriter_dc = helpers.create_resource(**dc_data)
        teardown_factory(logwriter_dc)

        logwriter_dc_obj = Deployment(
            **get_deployments_having_label(
                label="app=logwriter-cephfs", namespace=pvc.namespace
            )[0]
        )
        logwriter_dc_pods = [
            pod["metadata"]["name"]
            for pod in get_pods_having_label(
                label="app=logwriter-cephfs", namespace=pvc.namespace
            )
        ]
        retry(CommandFailed, tries=6, delay=10)(wait_for_pods_to_be_running)(
            namespace=pvc.namespace, pod_names=logwriter_dc_pods
        )

        return logwriter_dc_obj

    return factory


@pytest.fixture(scope="class")
def logreader_workload_class(request, teardown_factory_class):
    return setup_logreader_workload(request, teardown_factory_class)


@pytest.fixture()
def logreader_workload_factory(request, teardown_factory):
    return setup_logreader_workload(request, teardown_factory)


def setup_logreader_workload(request, teardown_factory):
    def factory(pvc, logreader_path, duration=30, zone_aware=True):
        """
        Args:
            pvc (PVC): PVC object
            logreader_path (str): String representing logreader yaml path
            duration (int): Time in minutes, representing read duration
            zone_aware (bool): True if the workloads are zone aware False otherwise

        Returns:
            OCS object: Logreader job object

        """

        job_data = templating.load_yaml(logreader_path)
        job_data["metadata"]["namespace"] = pvc.namespace
        job_data["spec"]["completions"] = 4
        job_data["spec"]["parallelism"] = 4
        job_data["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"][
            "claimName"
        ] = pvc.name
        job_data["spec"]["template"]["spec"]["containers"][0][
            "image"
        ] = "quay.io/ocsci/logwriter:latest"
        job_data["spec"]["template"]["spec"]["containers"][0]["command"][
            2
        ] = f"/opt/logreader.py -t {duration} *.log -d"

        if not zone_aware:
            job_data["spec"]["template"]["spec"].pop("topologySpreadConstraints")

        logreader_job = helpers.create_resource(**job_data)
        teardown_factory(logreader_job)

        logreader_job_obj = retry(CommandFailed, tries=6, delay=10)(get_job_obj)(
            name="logreader-cephfs", namespace=pvc.namespace
        )
        logreader_job_pods = [
            pod["metadata"]["name"]
            for pod in get_pods_having_label(
                label="app=logreader-cephfs", namespace=pvc.namespace
            )
        ]
        retry(CommandFailed, tries=6, delay=10)(wait_for_pods_to_be_running)(
            namespace=pvc.namespace, pod_names=logreader_job_pods
        )

        return logreader_job_obj

    return factory


@pytest.fixture(scope="class")
def setup_logwriter_cephfs_workload_class(
    request,
    setup_stretch_cluster_project,
    pvc_factory_class,
    logwriter_cephfs_many_pvc_class,
    logwriter_workload_class,
    logreader_workload_class,
):
    return setup_logwriter_cephfs_workload(
        request,
        setup_stretch_cluster_project,
        pvc_factory_class,
        logwriter_cephfs_many_pvc_class,
        logwriter_workload_class,
        logreader_workload_class,
    )


@pytest.fixture()
def setup_logwriter_cephfs_workload_factory(
    request,
    setup_stretch_cluster_project,
    pvc_factory,
    logwriter_cephfs_many_pvc_factory,
    logwriter_workload_factory,
    logreader_workload_factory,
):
    return setup_logwriter_cephfs_workload(
        request,
        setup_stretch_cluster_project,
        pvc_factory,
        logwriter_cephfs_many_pvc_factory,
        logwriter_workload_factory,
        logreader_workload_factory,
    )


def setup_logwriter_cephfs_workload(
    request,
    setup_stretch_cluster_project,
    pvc_factory,
    logwriter_cephfs_many_pvc_factory,
    logwriter_workload_factory,
    logreader_workload_factory,
):
    """
    This fixture will create the RWX cephfs volume and call the logwriter, logreader fixture to do
    complete setup

    """

    def factory(read_duration=30, **kwargs):
        """
        Args:
            read_duration (int): Time duration in minutes

        Returns:
             OCS objects: Representing both logwriter and logreader objects

        """
        logwriter_path = constants.LOGWRITER_CEPHFS_WRITER
        logreader_path = constants.LOGWRITER_CEPHFS_READER
        pvc = logwriter_cephfs_many_pvc_factory(
            project_name=setup_stretch_cluster_project
        )
        logwriter_workload = logwriter_workload_factory(
            pvc=pvc, logwriter_path=logwriter_path, **kwargs
        )
        logreader_workload = logreader_workload_factory(
            pvc=pvc, logreader_path=logreader_path, duration=read_duration, **kwargs
        )
        return logwriter_workload, logreader_workload

    return factory


@pytest.fixture(scope="class")
def setup_logwriter_rbd_workload_class(
    request, setup_stretch_cluster_project, teardown_factory_class
):
    return setup_logwriter_rbd_workload(
        request, setup_stretch_cluster_project, teardown_factory_class
    )


@pytest.fixture()
def setup_logwriter_rbd_workload_factory(
    request, setup_stretch_cluster_project, teardown_factory
):
    return setup_logwriter_rbd_workload(
        request, setup_stretch_cluster_project, teardown_factory
    )


def setup_logwriter_rbd_workload(
    request, setup_stretch_cluster_project, teardown_factory
):
    """
    This fixture will create the RWO RBD volume, create logwriter sts using that volume

    Returns:
        OCS object: Logwriter sts object

    """

    def factory(zone_aware=True, sc_name=None, access_mode=None):
        """
        Factory function to setup the logwriter rbd workloads

        Args:
            zone_aware (bool): True if the workloads are zone aware False otherwise
            sc_name (str): Name of the storage class to back the sts volumes with.
                Defaults to the RBD storage class defined in the template. Used by
                non ODF stretch clusters, for example Fusion Access, where the
                volumes are backed by an IBM Storage Scale storage class
            access_mode (str): Access mode for the sts volumes. Defaults to the
                access mode defined in the template (RWO)

        """
        logwriter_sts_path = constants.LOGWRITER_STS_PATH
        sts_data = templating.load_yaml(logwriter_sts_path)
        sts_data["metadata"]["namespace"] = setup_stretch_cluster_project.namespace
        if not zone_aware:
            sts_data["spec"]["template"]["spec"].pop("topologySpreadConstraints")
        if sc_name:
            sts_data["spec"]["volumeClaimTemplates"][0]["spec"][
                "storageClassName"
            ] = sc_name
        if access_mode:
            sts_data["spec"]["volumeClaimTemplates"][0]["spec"]["accessModes"] = [
                access_mode
            ]

        logwriter_sts = helpers.create_resource(**sts_data)
        teardown_factory(logwriter_sts)
        logwriter_sts_pods = [
            pod["metadata"]["name"]
            for pod in get_pods_having_label(
                label="app=logwriter-rbd",
                namespace=setup_stretch_cluster_project.namespace,
            )
        ]
        retry(CommandFailed, tries=6, delay=10)(wait_for_pods_to_be_running)(
            namespace=setup_stretch_cluster_project.namespace,
            pod_names=logwriter_sts_pods,
        )

        return logwriter_sts

    return factory


@pytest.fixture(scope="session")
def reduce_expiration_interval_session(add_env_vars_to_noobaa_config_session):
    """
    Session scoped fixture to reduce the object expiration interval check

    """
    return reduce_expiration_interval_factory(add_env_vars_to_noobaa_config_session)


@pytest.fixture()
def reduce_expiration_interval(add_env_vars_to_noobaa_config_class):
    """
    Function scoped fixture to reduce the object expiration interval check

    """
    return reduce_expiration_interval_factory(add_env_vars_to_noobaa_config_class)


def reduce_expiration_interval_factory(add_env_vars_to_noobaa_config):
    """
    Reduce the interval in which the lifecycle
    background worker is running

    From ODF 5.1 the lifecycle worker runs in the noobaa-bg-workers pod, not
    noobaa-core. Setting the knob on the shared noobaa-config ConfigMap reaches
    every NooBaa pod, so it applies wherever the worker runs.

    """

    def factory(interval):
        """
        Args:
            interval (int): new interval in minutes

        """
        new_intervals_in_miliseconds = 60 * interval * 1000
        add_env_vars_to_noobaa_config(
            [(constants.LIFECYCLE_INTERVAL_PARAM, new_intervals_in_miliseconds)]
        )

    return factory


@pytest.fixture(scope="session")
def change_lifecycle_schedule_min_session(add_env_vars_to_noobaa_config_session):
    """
    Session scoped fixture to change the lifecycle schedule minute

    """
    return change_lifecycle_schedule_min_factory(add_env_vars_to_noobaa_config_session)


@pytest.fixture()
def change_lifecycle_schedule_min(add_env_vars_to_noobaa_config_class):
    """
    Function scoped fixture to change the lifecycle schedule minute

    """
    return change_lifecycle_schedule_min_factory(add_env_vars_to_noobaa_config_class)


def change_lifecycle_schedule_min_factory(add_env_vars_to_noobaa_config):
    """
    Change the lifecycle schedule minute. i.e, that is delay between
    the each run when lifecycle expiration is identfied.

    From ODF 5.1 the lifecycle worker runs in the noobaa-bg-workers pod, not
    noobaa-core. Setting the knob on the shared noobaa-config ConfigMap reaches
    every NooBaa pod, so it applies wherever the worker runs.

    """

    def factory(interval):
        """
        Args:
            interval (int): New interval in minute/s

        """
        new_interval_in_milliseconds = 60 * interval * 1000
        add_env_vars_to_noobaa_config(
            [(constants.LIFECYCLE_SCHED_MINUTES, new_interval_in_milliseconds)]
        )

    return factory


@pytest.fixture()
def change_lifecycle_batch_size(
    add_env_vars_to_noobaa_config_class, add_env_vars_to_noobaa_endpoint_class
):
    """
    Change the batch size for the object lifecycle
    by modifying the environment variable LIFECYCLE_BATCH_SIZE

    The lifecycle worker runs in the noobaa-bg-workers pod from ODF 5.1; the
    shared noobaa-config ConfigMap reaches it. The endpoint is patched directly
    as its env is not sourced from that ConfigMap.

    """

    def factory(new_lifecycle_batch_size):
        """
        Args:
            new_lifecycle_batch_size (int): New value for the lifecycle batch size

        """
        add_env_vars_to_noobaa_config_class(
            [(constants.LIFECYCLE_BATCH_SIZE_PARAM, new_lifecycle_batch_size)]
        )

        add_env_vars_to_noobaa_endpoint_class(
            [(constants.LIFECYCLE_BATCH_SIZE_PARAM, new_lifecycle_batch_size)]
        )

    return factory


@pytest.fixture()
def reduce_replication_delay(add_env_vars_to_noobaa_config_class):
    """
    Fixture to reduce the replication cycle delay

    From ODF 5.1 the replication scanners run in the noobaa-bg-workers pod, not
    noobaa-core. Setting the knobs on the shared noobaa-config ConfigMap reaches
    every NooBaa pod, so they apply wherever the scanners run.

    """

    def factory(interval=1):
        """
        Factory function to reduce the replication
        cycle delay

        """
        new_delay_in_milliseconfs = interval * 60 * 1000
        new_env_var_touples = [
            (constants.BUCKET_REPLICATOR_DELAY_PARAM, new_delay_in_milliseconfs),
            (constants.BUCKET_LOG_REPLICATOR_DELAY_PARAM, new_delay_in_milliseconfs),
        ]
        add_env_vars_to_noobaa_config_class(new_env_var_touples)

    return factory


@pytest.fixture()
def reset_conn_score():
    """
    This is a fixture that will reset the connections scores for
    each mon's

    """
    from ocs_ci.ocs.resources.stretchcluster import StretchCluster

    return StretchCluster().reset_conn_score()


@pytest.fixture(scope="session")
def allow_default_backingstore_override(request):
    """
    Modify the noobaa CR to allow overriding the default backingstore

    """

    nb_ocp_obj = OCP(
        kind="noobaa",
        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
        resource_name="noobaa",
    )

    def patch_allow_manual_default_backingstore():
        """
        Patch "manualDefaultBackingStore: true" to the noobaa CR

        """
        add_op = [
            {"op": "add", "path": "/spec/manualDefaultBackingStore", "value": True}
        ]
        nb_ocp_obj.patch(
            resource_name=constants.NOOBAA_RESOURCE_NAME,
            params=json.dumps(add_op),
            format_type="json",
        )

    def finalizer():
        """
        Remove "manualDefaultBackingStore: true" from the noobaa CR

        """
        remove_op = [
            {
                "op": "remove",
                "path": "/spec/manualDefaultBackingStore",
            }
        ]
        nb_ocp_obj.patch(
            resource_name=constants.NOOBAA_RESOURCE_NAME,
            params=json.dumps(remove_op),
            format_type="json",
        )

    request.addfinalizer(finalizer)
    patch_allow_manual_default_backingstore()


@pytest.fixture(scope="session")
def override_default_backingstore_session(
    request,
    mcg_obj_session,
    backingstore_factory_session,
    allow_default_backingstore_override,
):
    return override_default_backingstore_fixture(
        request, mcg_obj_session, backingstore_factory_session
    )


@pytest.fixture(scope="session")
def override_default_backingstore_session_no_teardown(
    mcg_obj_session,
    backingstore_factory_session,
    allow_default_backingstore_override,
):
    return override_default_backingstore_fixture(
        None, mcg_obj_session, backingstore_factory_session
    )


@pytest.fixture(scope="function")
def override_default_backingstore(
    request, mcg_obj_session, backingstore_factory, allow_default_backingstore_override
):
    return override_default_backingstore_fixture(
        request, mcg_obj_session, backingstore_factory
    )


def override_default_backingstore_fixture(
    request, mcg_obj_session, backingstore_factory
):
    """
    Returns a function that overrides the default backingstore with an alternative
    of the same type.

    """

    bucketclass_ocp_obj = OCP(
        kind=constants.BUCKETCLASS,
        namespace=ocsci_config.ENV_DATA["cluster_namespace"],
        resource_name=constants.DEFAULT_NOOBAA_BUCKETCLASS,
    )

    def _override_nb_default_backingstore_implementation(alt_bs_name=None):
        """
        1. If the name of an alternative backingstore is not provided,
            Create a new backingstore of the same type as the current default
        2. Update the new default resource of the admin account
        3. Patch the default bucketclass to use the new default backingstore

        Args:
            alternative_backingstore_name (str, optional): The name of an alternative backingstore

        """

        # 1. if the name of an alternative backingstore is not provided,
        # Create a new backingstore of the same type as the current default
        if alt_bs_name is None:
            bs_dict = clone_bs_dict_from_backingstore(
                protype_backingstore_name=constants.DEFAULT_NOOBAA_BACKINGSTORE,
            )
            alt_bs_name = backingstore_factory("oc", bs_dict)[0].name

        # 2. Update the new default resource of the admin account
        mcg_obj_session.exec_mcg_cmd(
            "".join(
                (
                    f"account update {mcg_obj_session.noobaa_user} ",
                    f"--new_default_resource={alt_bs_name}",
                )
            )
        )

        # 3. Patch the default bucketclass to use the new default backingstore
        update_op = [
            {
                "op": "replace",
                "path": "/spec/placementPolicy/tiers/0/backingStores/0",
                "value": alt_bs_name,
            }
        ]
        bucketclass_ocp_obj.patch(
            resource_name=constants.DEFAULT_NOOBAA_BUCKETCLASS,
            params=json.dumps(update_op),
            format_type="json",
        )

        return alt_bs_name

    def finalizer():
        """
        Change the default backingstore back to the original

        """
        _override_nb_default_backingstore_implementation(
            constants.DEFAULT_NOOBAA_BACKINGSTORE
        )

    if request is not None:
        request.addfinalizer(finalizer)
    return _override_nb_default_backingstore_implementation


@pytest.fixture(scope="session")
def scale_noobaa_resources_session(request):
    """
    Session scoped fixture to scale noobaa resources

    """
    return scale_noobaa_resources(request)


@pytest.fixture()
def scale_noobaa_resources_fixture(request):
    """
    Fixture to scale noobaa resources

    """
    return scale_noobaa_resources(request)


def scale_noobaa_resources(request):
    """
    Scale the noobaa pod resources and scale endpoint count

    """

    def factory(min_ep_count=3, max_ep_count=3, cpu=6, memory="10Gi"):
        storagecluster_obj = OCP(
            kind=constants.STORAGECLUSTER,
            resource_name=constants.DEFAULT_STORAGE_CLUSTER,
            namespace=config.ENV_DATA["cluster_namespace"],
        )

        scale_endpoint_pods_param = (
            f'{{"spec": {{"multiCloudGateway": '
            f'{{"endpoints": {{"minCount": {min_ep_count},"maxCount": {max_ep_count}}}}}}}}}'
        )
        scale_noobaa_resources_param = (
            f'{{"spec": {{"resources": {{"noobaa-core": {{"limits": {{"cpu": {cpu},"memory": "{memory}"}},'
            f'"requests": {{"cpu": {cpu},"memory": "{memory}"}}}},'
            f'"noobaa-db": {{"limits": {{"cpu": {cpu},"memory": "{memory}"}},'
            f'"requests": {{"cpu": {cpu},"memory": "{memory}"}}}},'
            f'"noobaa-endpoint": {{"limits": {{"cpu": {cpu},"memory": "{memory}"}},'
            f'"requests": {{"cpu": {cpu},"memory": "{memory}"}}}}}}}}}}'
        )
        storagecluster_obj.patch(params=scale_endpoint_pods_param, format_type="merge")
        log.info("Scaled noobaa endpoint counts")
        storagecluster_obj.patch(
            params=scale_noobaa_resources_param, format_type="merge"
        )
        log.info("Scaled noobaa pod resources")
        time.sleep(60)

    return factory


@pytest.fixture(scope="function")
def create_scale_pods_and_pvcs_using_kube_job_on_hci_clients(request):
    """
    Create scale pods and PVCs using a kube job on HCI clients fixture. This fixture makes use of the
    FioPodScale class to create the expected number of PODs+PVCs.
    This fixture is for HCI Bare Metal when using HCI clients.

    """
    orig_index = None
    client_index_per_fio_scale_dict = {}

    def factory(
        scale_count=None,
        pvc_per_pod_count=5,
        start_io=True,
        io_runtime=None,
        pvc_size=None,
        max_pvc_size=30,
        client_indexes=None,
    ):
        """
        Create a factory for creating scale pods and PVCs using k8s on HCI clients fixture.

        Args:
            scale_count (int): No of PVCs to be Scaled. Should be one of the values in the dict
                "constants.SCALE_PVC_ROUND_UP_VALUE".
            pvc_per_pod_count (int): Number of PVCs to be attached to single POD
            Example, If 20 then 20 PVCs will be attached to single POD
            start_io (bool): Binary value to start IO default it's True
            io_runtime (seconds): Runtime in Seconds to continue IO
            pvc_size (int): Size of PVC to be created
            max_pvc_size (int): The max size of the pvc
            client_indexes (list): The list of the client indexes to create scale pods and PVCs.
                If not specified, it creates scale pods and PVCs on all the clients.

        Returns:
            dict: Dictionary of the client index per fio_scale object associated with the client.

        """
        nonlocal orig_index
        orig_index = ocsci_config.cur_index

        scale_count = scale_count or min(constants.SCALE_PVC_ROUND_UP_VALUE)
        client_indexes = client_indexes or ocsci_config.get_consumer_indexes_list()
        for client_i in client_indexes:
            ocsci_config.switch_ctx(client_i)

            fio_scale = FioPodScale(
                kind=constants.DEPLOYMENTCONFIG,
                node_selector=constants.SCALE_NODE_SELECTOR,
            )
            # Save the client index and fio_scale object in a dictionary to clean the
            # fio_scale pods and PVCs in the teardown
            client_index_per_fio_scale_dict[client_i] = fio_scale

            log.info("Start creating scale pods and PVCs using the 'fio_scale' object")
            kube_pod_obj_list, kube_pvc_obj_list = fio_scale.create_scale_pods(
                scale_count=scale_count,
                pvc_per_pod_count=pvc_per_pod_count,
                start_io=start_io,
                io_runtime=io_runtime,
                pvc_size=pvc_size,
                max_pvc_size=max_pvc_size,
                obj_name_prefix=f"obj_c{client_i}_",
            )
            kube_pod_obj_list_names = [p.name for p in kube_pod_obj_list]
            kube_pvc_obj_list_names = [p.name for p in kube_pvc_obj_list]

            log.info(
                f"kube pod list = {kube_pod_obj_list_names}, kube pvc list ="
                f" {kube_pvc_obj_list_names}"
            )

            client_index_per_fio_scale_dict[client_i] = fio_scale

        ocsci_config.switch_ctx(orig_index)
        return client_index_per_fio_scale_dict

    @switch_to_default_cluster_index_at_last
    def finalizer():
        log.info("Cleaning the fio_scale instances")
        for client_i, fio_scale in client_index_per_fio_scale_dict.items():
            ocsci_config.switch_ctx(client_i)
            if not fio_scale.is_cleanup:
                fio_scale.cleanup()

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def reduce_replication_delay_setup(add_env_vars_to_noobaa_config_class):
    """
    A fixture to reduce the replication delay to one minute.

    From ODF 5.1 the replication scanners run in the noobaa-bg-workers pod, not
    noobaa-core. Setting the knobs on the shared noobaa-config ConfigMap reaches
    every NooBaa pod, so they apply wherever the scanners run.

    Args:
        add_env_vars_to_noobaa_config_class (function): A function to add env vars to the
            noobaa-config configmap

    """
    log.warning("Reducing replication delay")

    def factory(new_delay_in_miliseconds=60 * 1000):
        new_env_var_tuples = [
            (constants.BUCKET_REPLICATOR_DELAY_PARAM, new_delay_in_miliseconds),
            (constants.BUCKET_LOG_REPLICATOR_DELAY_PARAM, new_delay_in_miliseconds),
        ]
        add_env_vars_to_noobaa_config_class(new_env_var_tuples)

    return factory


@pytest.fixture()
def aws_log_based_replication_setup(
    awscli_pod_session, mcg_obj_session, bucket_factory, reduce_replication_delay_setup
):
    """
    A fixture to set up standard log-based replication with deletion sync.

    """

    reduce_replication_delay_setup()

    def factory(
        bucketclass_dict=None,
        prefix_source="",
        prefix_target="",
        bidirectional=False,
        deletion_sync=True,
        enable_versioning=False,
    ):
        """
        A fixture to set up standard log-based replication with deletion sync.

        Args:
            bucketclass_dict (Dict): Dictionary representing bucketclass parameters
            bidirectional (Bool): True if you want to setup bi-directional replication
                                  otherwise False
            deletion_sync (Bool): True if you want to setup deletion sync otherwise False

        Returns:
            MockupBucketLogger: A MockupBucketLogger object
            Bucket: The source bucket
            Bucket: The target bucket

        """

        log.info("Starting log-based replication setup")
        if bucketclass_dict is None:
            bucketclass_dict = {
                "interface": "OC",
                "namespace_policy_dict": {
                    "type": "Single",
                    "namespacestore_dict": {
                        constants.AWS_PLATFORM: [(1, constants.DEFAULT_AWS_REGION)]
                    },
                },
            }
        target_bucket = bucket_factory(bucketclass=bucketclass_dict)[0]
        if enable_versioning:
            put_bucket_versioning_via_awscli(
                mcg_obj_session, awscli_pod_session, target_bucket.name
            )

        mockup_logger_source = MockupBucketLogger(
            awscli_pod=awscli_pod_session,
            mcg_obj=mcg_obj_session,
            bucket_factory=bucket_factory,
            platform=constants.AWS_PLATFORM,
            region=constants.DEFAULT_AWS_REGION,
        )
        replication_policy_source = AwsLogBasedReplicationPolicy(
            destination_bucket=target_bucket.name,
            sync_deletions=deletion_sync,
            logs_bucket=mockup_logger_source.logs_bucket_uls_name,
            prefix=prefix_source,
            sync_versions=enable_versioning,
        )

        source_bucket = bucket_factory(
            1,
            bucketclass=bucketclass_dict,
            replication_policy=replication_policy_source,
        )[0]
        if enable_versioning:
            put_bucket_versioning_via_awscli(
                mcg_obj_session, awscli_pod_session, source_bucket.name
            )

        mockup_logger_target = None
        if bidirectional:
            mockup_logger_target = MockupBucketLogger(
                awscli_pod=awscli_pod_session,
                mcg_obj=mcg_obj_session,
                bucket_factory=bucket_factory,
                platform=constants.AWS_PLATFORM,
                region=constants.DEFAULT_AWS_REGION,
            )

            replication_policy_target = AwsLogBasedReplicationPolicy(
                destination_bucket=source_bucket.name,
                sync_deletions=deletion_sync,
                logs_bucket=mockup_logger_target.logs_bucket_uls_name,
                prefix=prefix_target,
                sync_versions=enable_versioning,
            )
            update_replication_policy(
                target_bucket.name, replication_policy_target.to_dict()
            )

        log.info("log-based replication setup complete")

        return mockup_logger_source, mockup_logger_target, source_bucket, target_bucket

    return factory


@pytest.fixture(autouse=True, scope="function")
def update_current_active_test_marks_global(request):
    """
    This fixture updates ocs_ci.framework.pytest_customization.marks::get_current_test_marks
    with the marks of the current test

    Returns:
        list: The marks of the current test

    """
    marks = [mark.name for mark in request.node.iter_markers()]

    # Utility tests might have other marks only to trigger them so they should be ignored
    if "ocs_ci_utility" in marks:
        marks = ["ocs_ci_utility"]

    ocs_ci.framework.pytest_customization.marks.current_test_marks = marks


@pytest.fixture(scope="function")
def benchmark_workload_storageutilization(request):
    """
    This fixture is for cluster storage utilization using the benchmark operator.

    """
    benchmark_obj = None

    def factory(
        target_percentage,
        jobs="read",
        read_runtime=30,
        bs="4096KiB",
        storageclass=constants.DEFAULT_STORAGECLASS_RBD,
        timeout_completed=2400,
        benchmark_name=None,
        use_kustomize_build=True,
        is_completed=True,
        numjobs=1,
        iodepth=16,
        max_servers=20,
    ):
        """
        Setup of benchmark fio

        Args:
            target_percentage (int): The number of percentage to fill up the cluster
            jobs (str): fio job types to run, for example the readwrite option
            read_runtime (int): Amount of time in seconds to run read workloads
            bs (str): the Block size that need to used for the prefill
            storageclass (str): StorageClass to use for PVC per server pod
            timeout_completed (int): timeout client pod move to completed state
            benchmark_name (str): Optional. Name for the Benchmark resource.
            use_kustomize_build (bool): True, if use kustomize build. False, otherwise.
            is_completed (bool): if True, verify the benchmark operator moved to completed state.
            numjobs (int): Number of threads per job
            iodepth (int): I/O queue depth
            max_servers (int): Maximum number of fio server pods to deploy.

        Returns:
            BenchmarkOperatorFIO: The Benchmark operator FIO object

        """
        nonlocal benchmark_obj

        size = retry(CommandFailed, tries=6, delay=20, backoff=1)(get_file_size)(
            target_percentage
        )
        log.info(f"Total size = {size}")
        benchmark_obj = BenchmarkOperatorFIO()
        benchmark_obj.setup_benchmark_fio(
            total_size=size,
            jobs=jobs,
            read_runtime=read_runtime,
            bs=bs,
            storageclass=storageclass,
            timeout_completed=timeout_completed,
            benchmark_name=benchmark_name,
            use_kustomize_build=use_kustomize_build,
            numjobs=numjobs,
            iodepth=iodepth,
            max_servers=max_servers,
        )
        benchmark_obj.run_fio_benchmark_operator(is_completed=is_completed)

        return benchmark_obj

    def finalizer():
        if benchmark_obj is not None:
            try:
                benchmark_obj.cleanup()
            except CalledProcessError as ex:
                log.warning(
                    f"Failed to delete the benchmark due to the exception: {str(ex)}"
                )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def scale_noobaa_db_pod_pv_size(request):
    return scale_noobaa_db_pv(request)


def scale_noobaa_db_pv(request):
    """
    This fixtue helps to scale the noobaa db pv size.
    follows KCS: https://access.redhat.com/solutions/6976547
    Note: Once the noobaa db pv is scaled it can't be reverted back to the
    original size

    """

    operators = [
        constants.OCS_SUBSCRIPTION,
        constants.ROOK_CEPH_OPERATOR,
        constants.NOOBAA_OPERATOR_DEPLOYMENT,
    ]
    labels = [
        constants.OCS_OPERATOR_LABEL,
        constants.OPERATOR_LABEL,
        constants.NOOBAA_OPERATOR_POD_LABEL,
        constants.NOOBAA_DB_LABEL_419_AND_ABOVE,
    ]
    nb_pvcs = get_all_pvc_objs(selector=constants.NOOBAA_DB_LABEL_419_AND_ABOVE)

    def factory(pv_size="50"):
        """
        Args:
            pv_size(int): Size in GB

        """
        pods = []

        for operator in operators:
            modify_deployment_replica_count(deployment_name=operator, replica_count=0)
        log.info(f"Scaled down operators: {operators}")

        for nb_pvc in nb_pvcs:
            nb_pvc.resize_pvc(new_size=pv_size)
            log.info(f"{nb_pvc.name} is resized to {pv_size}")

        for operator in operators:
            modify_deployment_replica_count(deployment_name=operator, replica_count=1)
        log.info(f"Scaled up operators: {operators}")

        for label in labels:
            pods.extend(
                get_pods_having_label(
                    label=label,
                    retry=5,
                    namespace=config.ENV_DATA["cluster_namespace"],
                )
            )

        wait_for_pods_to_be_running(
            pod_names=[pod_obj["metadata"]["name"] for pod_obj in pods]
        )

    def finalizer():
        pods = []

        for operator in operators:
            modify_deployment_replica_count(deployment_name=operator, replica_count=1)
        log.info(f"Scaled up operators: {operators}")

        for label in labels:
            pods.extend(
                get_pods_having_label(
                    label=label,
                    retry=5,
                    namespace=config.ENV_DATA["cluster_namespace"],
                )
            )

        wait_for_pods_to_be_running(
            pod_names=[pod_obj["metadata"]["name"] for pod_obj in pods]
        )

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
@skip_if_not_hcp_provider
def create_hypershift_clusters_push_config():
    """
    Create hosted HyperShift clusters using the hypershift_cluster_factory function.
    """

    def factory(
        cluster_names, ocp_version, odf_version, setup_storage_client, nodepool_replicas
    ):
        """
        Wrapper to call hypershift_cluster_factory with a predefined duty.

        Args:
            cluster_names (list): List of cluster names
            ocp_version (str): OCP version
            odf_version (str): ODF version
            setup_storage_client (bool): Setup storage client
            nodepool_replicas (int): Nodepool replicas; supported values are 2,3
        """
        hypershift_cluster_factory(
            cluster_names=cluster_names,
            ocp_version=ocp_version,
            odf_version=odf_version,
            setup_storage_client=setup_storage_client,
            nodepool_replicas=nodepool_replicas,
            duty="create_hosted_cluster_push_config",
        )

    return factory


@pytest.fixture()
@skip_if_not_hcp_provider
def create_config_of_existing_hosted_clusters():
    """
    Get the list of available hosted clusters. Push config to Multicluster Config for configs that do not exist only.
    """

    def factory():
        """
        Wrapper to call hypershift_cluster_factory with a predefined duty.

        """
        hypershift_cluster_factory(
            duty=constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_PUSH_MISSING_CONFIG,
        )

    return factory


@pytest.fixture()
@skip_if_not_hcp_provider
def refresh_hosted_config():
    """
    Get the list of available hosted clusters. Push new config to Multicluster Config,
    replacing already existing if found.
    """

    def factory():
        """
        Wrapper to call hypershift_cluster_factory with a predefined duty.

        """
        hypershift_cluster_factory(
            duty=constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_PUSH_MISSING_CONFIG,
        )

    return factory


@pytest.fixture()
@skip_if_not_hcp_provider
def destroy_hosted_cluster():
    """
    Destroy hosted HyperShift clusters using the hosted_cluster_remove_factory function.

    Returns:
        function: A factory function that takes a cluster name and destroys the cluster.
    """

    def factory(cluster_name):
        hosted_cluster_remove_factory(cluster_name, duty="destroy_cluster")

    return factory


@pytest.fixture()
@skip_if_not_hcp_provider
def hosted_cluster_remove_config():
    """
    Remove hosted HyperShift clusters from Multicluster Config using the hosted_cluster_remove_factory function.
    This fixture is good for removing unhealthy clusters.

    Returns:
        function: A factory function that takes a cluster name and removes the cluster from the config.
    """

    def factory(cluster_name):
        hosted_cluster_remove_factory(cluster_name, duty="remove_from_config_only")

    return factory


def hosted_cluster_remove_factory(cluster_name, duty=""):
    ocsci_config.switch_to_provider()
    destroy_res = None

    if duty == "destroy_cluster":
        log.info("Destroying hosted cluster. OCS related leftovers are expected")
        hypershift_base_obj = HyperShiftBase()
        if not hypershift_base_obj.hcp_binary_exists():
            hypershift_base_obj.update_hcp_binary()
        destroy_res = HyperShiftBase().destroy_kubevirt_cluster(cluster_name)

    if destroy_res or duty == "remove_from_config_only":
        log.info("Removing cluster from Multicluster Config")
        ocsci_config.remove_cluster_by_name(cluster_name)

    return destroy_res


@pytest.fixture(scope="session")
def clone_upstream_ceph(request, tmp_path_factory):
    """
    fixture to make temporary directory for the 'upstream ceph' and clone repo to it
    """
    repo_dir = tmp_path_factory.mktemp("upstream_ceph_dir")

    def finalizer():
        rmtree(repo_dir, ignore_errors=True)

    request.addfinalizer(finalizer)
    clone_repo(
        constants.CEPH_UPSTREAM_REPO, str(repo_dir), branch="main", tmp_repo=True
    )
    return repo_dir


@pytest.fixture(scope="session")
def clone_ocs_operator(request, tmp_path_factory):
    """
    fixture to make temporary directory for the 'ocs operator' and clone repo to it
    """
    repo_dir = tmp_path_factory.mktemp("ocs_operator_dir")

    def finalizer():
        rmtree(repo_dir, ignore_errors=True)

    request.addfinalizer(finalizer)
    clone_repo(constants.OCS_OPERATOR_REPO, str(repo_dir), branch="main", tmp_repo=True)
    return repo_dir


@pytest.fixture(scope="session")
def clone_odf_monitoring_compare_tool(request, tmp_path_factory):
    """
    fixture to make temporary directory for the 'ODF monitor compare tool' and clone repo to it
    """
    repo_dir = tmp_path_factory.mktemp("monitor_tool_dir")

    def finalizer():
        rmtree(repo_dir, ignore_errors=True)

    request.addfinalizer(finalizer)
    clone_repo(
        constants.ODF_MONITORING_TOOL_REPO, str(repo_dir), branch="main", tmp_repo=True
    )
    return repo_dir


@pytest.fixture(scope="session", autouse=True)
def run_description():
    """
    fixture to create description file for the run
    """
    testrun_name = get_testrun_name()
    # OCP-only deploy: no OCS CSV yet — get_ocs_build_number also self-gates
    build_id = (
        ""
        if ocsci_config.ENV_DATA.get("skip_ocs_deployment")
        else get_ocs_build_number()
    )
    build_str = f"BUILD ID: {build_id}" if build_id else ""
    run_name = f"{testrun_name} ({build_str})"
    teardown = ocsci_config.RUN["cli_params"].get("teardown")
    deploy = ocsci_config.RUN["cli_params"].get("deploy")
    if not (deploy or teardown):
        description_path = (
            f'{ocsci_config.ENV_DATA.get("cluster_path")}/description.txt'
        )
        if not os.path.isfile(description_path):
            with open(description_path, "w") as file:
                file.write(f"{run_name}\n")


@pytest.fixture(scope="session")
def setup_cnv(request):
    """
    Session scoped fixture to setup and cleanup CNV
    based on need of the tests

    """
    cnv_obj = CNVInstaller()
    installed = False
    try:
        if not cnv_obj.post_install_verification():
            installed = True
            cnv_obj.deploy_cnv()

    finally:

        def finalizer():
            """
            Clean up CNV deployment

            """

            # Uninstall CNV only if installed by this fixture
            if installed:
                cnv_obj.uninstall_cnv()

        request.addfinalizer(finalizer)


@pytest.fixture(scope="class")
def enable_guaranteed_bucket_logging(request, pvc_factory_class):
    """
    Session-scoped fixture to enable guaranteed bucket logging
    in the NooBaa CR
    """
    return enable_guaranteed_bucket_logging_fixture(request, pvc_factory_class)


def enable_guaranteed_bucket_logging_fixture(request, pvc_factory):
    """
    Fixture to manage enabling and disabling guaranteed bucket logging
    in the NooBaa CR

    Args:
        request: pytest's request object, used to handle finalizer cleanup.
        pvc_factory: Factory fixture for creating a custom logging PVC if needed.

    Returns:
        function: Factory function to enable guaranteed bucket logging.
    """

    logs_manager = BucketLoggingManager()
    alt_logs_pvc = None
    default_pvc_labeled = False

    def factory(use_custom_logs_pvc=False):
        """
        Configures bucket logging with an optional alternative PVC.

        Args:
            use_custom_logs_pvc (bool): If True, create and use a custom PVC for bucket logging.
                                          If False, use the default PVC unless an alternative is already set.
        """
        namespace = ocsci_config.ENV_DATA["cluster_namespace"]
        pv_ocp_obj = OCP(namespace=namespace, kind=constants.PV)

        # Check if a non-default PVC is already set for logging
        logging_config = logs_manager.get_logging_config_from_cr()
        gbl_is_set = (
            bool(logging_config) and logging_config["loggingType"] == "guaranteed"
        )
        is_custom_pvc_in_use = gbl_is_set and "bucketLoggingPVC" in logging_config

        # Create an alternative PVC for logging if needed
        nonlocal alt_logs_pvc
        if use_custom_logs_pvc and not alt_logs_pvc:
            odf_project = OCP(namespace=namespace)
            alt_logs_pvc = pvc_factory(
                interface=constants.CEPHFILESYSTEM,
                project=odf_project,
                size=20,
                access_mode=constants.ACCESS_MODE_RWX,
            )

            # Add a custom label to the PVC and the corrseponding PV
            # to allow ignoring potential false leftover errors
            alt_logs_pvc.add_label(constants.CUSTOM_MCG_LABEL)
            pv_ocp_obj.add_label(
                resource_name=alt_logs_pvc.backed_pv,
                label=constants.CUSTOM_MCG_LABEL,
            )

        # Existing config need to be changed if we're moving from
        # a custom PVC to the default one or vice versa
        existing_config_needs_change = use_custom_logs_pvc != is_custom_pvc_in_use

        # Enable or modify the config on the NooBaa CR if needed
        if not gbl_is_set or existing_config_needs_change:
            logs_manager.enable_bucket_logging_on_cr(
                alt_logs_pvc.name if use_custom_logs_pvc else None
            )
            logs_manager.wait_for_logs_pvc_mount_status(mount_status_expected=True)

        # Label the default noobaa PV with a custom label
        # to allow ignoring false leftover errors
        nonlocal default_pvc_labeled
        if not default_pvc_labeled and not use_custom_logs_pvc:
            get_pvc_results = get_pvc_objs(
                pvc_names=[constants.DEFAULT_MCG_BUCKET_LOGS_PVC]
            )
            if get_pvc_results:
                default_pvc = get_pvc_results[0]
                default_pvc.add_label(constants.CUSTOM_MCG_LABEL)
                pv_ocp_obj.add_label(
                    resource_name=default_pvc.backed_pv,
                    label=constants.CUSTOM_MCG_LABEL,
                )
                default_pvc_labeled = True

    def cleanup():
        logs_manager.disable_bucket_logging_on_cr()
        logs_manager.wait_for_logs_pvc_mount_status(mount_status_expected=False)

    request.addfinalizer(cleanup)
    return factory


@pytest.fixture(scope="session")
def virtctl_binary():
    get_virtctl_tool()


@pytest.fixture()
def zone_rank():
    return None


@pytest.fixture()
def role_rank():
    return None


@pytest.fixture()
def nb_assign_user_role_fixture(request, mcg_obj_session):
    email = None

    def factory(user_email, role_name, principal="*"):
        """
        Assign assume role policy to the user

        Args:
            user_email (str): Name/id/email of the user
            role_name (str): Name of the role

        """
        nonlocal email
        email = user_email
        noobaa_assume_role_policy = (
            f'{{"role_name": "{role_name}","assume_role_policy": '
            f'{{"version": "2024-07-16","statement": [{{"action": ["sts:AssumeRole"],'
            f'"effect": "allow","principal": ["{principal}"]}}]}}}}'
        )

        mcg_obj_session.assign_sts_role(user_email, noobaa_assume_role_policy)

    def teardown():
        """
        Remove role from the user

        """
        try:
            mcg_obj_session.remove_sts_role(email)
        except CommandFailed as e:
            if "No such account email" not in e.args[0]:
                raise

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def noobaa_db_backup_patch(request):
    """
    Patch custom Noobaa db backup info
    """

    ocs_storage_obj = OCP(
        kind="storagecluster",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=constants.DEFAULT_STORAGE_CLUSTER,
    )

    # Get the initial dbBackup value from DEFAULT_STORAGE_CLUSTER
    initial_db_backup_info = ocs_storage_obj.get("ocs-storagecluster")["spec"][
        "multiCloudGateway"
    ]["dbBackup"]
    log.info(f"Initial dbBackup value: {initial_db_backup_info}")

    def factory(schedule_cron_interval, num_backups, snapshot_class):
        """
        Patch the storage cluster with DB recovery configuration.

        Args:
            schedule_cron_interval (int): Automatic backup schedule interval
            num_backups (int): Number of backups to be taken
            snapshot_class (str): Snapshot class to be used for backup
        Returns:
            None
        """

        db_backup_param = (
            f'{{"spec": {{"multiCloudGateway": '
            f'{{"dbBackup": {{"schedule": "*/{schedule_cron_interval} * * * *", '
            f'"volumeSnapshot": {{"maxSnapshots": {num_backups}, "volumeSnapshotClass": "{snapshot_class}"}}}}}}}}}}'
        )
        ocs_storage_obj.patch(params=db_backup_param, format_type="merge")
        log.info(
            f"DB backup info patched successfully with maxSnapshots={num_backups}, "
            f"schedule=*/{schedule_cron_interval} * * * *"
        )
        time.sleep(15)

    def finalizer():
        # Restore the original dbBackup value
        if initial_db_backup_info is None:
            backup_params = (
                '[{"op": "remove", "path": "/spec/multiCloudGateway/dbBackup"}]'
            )
            ocs_storage_obj.patch(
                resource_name=constants.DEFAULT_STORAGE_CLUSTER,
                params=backup_params,
                format_type="json",
            )
            log.info("Successfully removed backup section from Storage cluster")
        else:
            db_backup_restore_param = json.dumps(
                {"spec": {"multiCloudGateway": {"dbBackup": initial_db_backup_info}}}
            )
            ocs_storage_obj.patch(
                resource_name=constants.DEFAULT_STORAGE_CLUSTER,
                params=db_backup_restore_param,
                format_type="merge",
            )
            log.info(
                f"Successfully restored original dbBackup value: {initial_db_backup_info}"
            )
        log.info("Removing created backups now")
        backup_obj = OCP(kind="Backup", namespace=config.ENV_DATA["cluster_namespace"])
        backup_names = get_all_resource_of_kind_containing_string(
            "noobaa-db-pg-cluster-scheduled-backup", "Backup"
        )
        for bkp_name in backup_names:
            backup_obj.delete(resource_name=bkp_name, force=True)
            backup_obj.wait_for_delete(resource_name=bkp_name)
        log.info("Backups created by CNPG operator Removed successfully")

        log.info("Removing created volumesnapshots now")
        volumesnapshot_obj = OCP(
            kind="volumesnapshot", namespace=config.ENV_DATA["cluster_namespace"]
        )
        volumesnapshot_names = get_all_resource_of_kind_containing_string(
            "noobaa-db-pg-cluster-scheduled-backup", "volumesnapshot"
        )
        for volumesnapshot_name in volumesnapshot_names:
            volumesnapshot_obj.delete(resource_name=volumesnapshot_name, force=True)
            volumesnapshot_obj.wait_for_delete(resource_name=volumesnapshot_name)
        log.info("volumesnapshots created by CNPG operator Removed successfully")

    request.addfinalizer(finalizer)

    return factory


@pytest.fixture()
def noobaa_db_recovery_patch(request):
    """
    Patch custom Noobaa db recovery info
    """

    # OCS storagecluster object
    ocs_storage_obj = OCP(
        namespace=config.ENV_DATA["cluster_namespace"],
        kind=constants.STORAGECLUSTER,
        resource_name=constants.DEFAULT_STORAGE_CLUSTER,
    )

    def factory(backup_name):
        """
        Patch the storage cluster with DB recovery configuration.

        Args:
            ocs_storage_obj (OCP): OCS storage cluster object
            backup_name (str): Name of the backup to use for recovery

        Returns:
            None
        """
        db_recovery_param = (
            f'{{"spec": {{"multiCloudGateway": '
            f'{{"dbRecovery": {{"volumeSnapshotName": "{backup_name}"}}}}}}}}'
        )
        ocs_storage_obj.patch(params=db_recovery_param, format_type="merge")
        log.info("DB recovery info patched successfully")
        time.sleep(15)

    def finalizer():
        recovery_params = (
            '[{"op": "remove", "path": "/spec/multiCloudGateway/dbRecovery"}]'
        )
        try:
            ocs_storage_obj.patch(
                resource_name=constants.DEFAULT_STORAGE_CLUSTER,
                params=recovery_params,
                format_type="json",
            )
        except Exception as e:
            log.error(e)
            pass
        log.info("Successfully removed recovery section from Storage cluster")

    request.addfinalizer(finalizer)

    return factory


@pytest.fixture()
def set_encryption_at_teardown(request):
    """
    Fixture to restore encryption state and clean up resources after the test.

    This fixture ensures that the encryption state is reset to its initial value
    after the test completes, regardless of its outcome.
    """
    # Get the initial encryption state
    initial_state = config.ENV_DATA.get("in_transit_encryption", False)

    # Define the teardown logic
    def teardown():
        set_in_transit_encryption(enabled=initial_state)

    # Add the teardown function to the request's finalizer
    request.addfinalizer(teardown)


def pytest_sessionstart(session):
    """
    Creating this hook to handle session scoped dr workload
    especially for DR upgrade scenarios
    """
    session._dr_workload_teardown = None

    if not (
        ocsci_config.multicluster
        and ocsci_config.UPGRADE.get("deploy_rdr_workload_at_session_start", False)
        and ocsci_config.MULTICLUSTER.get("multicluster_mode", None) == "regional-dr"
    ):
        return

    prev_ctx = ocsci_config.cur_index
    # Update the ODF CLI DR kubeconfig paths before deploying the DR workloads.
    # This mirrors the update_odf_cli_dr_kubeconfigs fixture, which cannot be
    # requested from a session hook, so the underlying helpers are called here.
    try:
        from ocs_ci.helpers.odf_cli import odf_cli_setup_helper

        log.info("Setting up ODF CLI binary and updating DR kubeconfigs")
        odf_cli_setup_helper()
        dr_helpers.update_odf_cli_dr_config_kubeconfigs()
    except Exception as e:
        log.warning(
            f"Failed to update ODF CLI DR kubeconfigs at session start, not failing the run: {e}"
        )
    log.info("Setting up dr workloads running along the session")
    factory, teardown = create_workload_factory()
    session._dr_workload_teardown = teardown
    try:
        log.info("Deploying the DR workloads")
        factory()
    except Exception as e:
        log.warning(
            f"DR workload factory invocation failed at session start, not failing the run: {e}"
        )
    finally:
        ocsci_config.switch_ctx(prev_ctx)


def pytest_sessionfinish(session, exitstatus):
    """
    Do some session finish teardown functionality
    """
    from ocs_ci.ocs import cluster_load

    try:
        cluster_load.finish_cluster_load()
    except Exception:
        log.exception("During finishing the Cluster load an exception was hit!")

    # Handle dr workload teardown if its set
    if session._dr_workload_teardown:
        try:
            log.info("Tearing down session DR workloads")
            session._dr_workload_teardown()
        except Exception:
            log.exception("DR workload teardown failed")


@pytest.fixture()
def run_fio_till_cluster_full(
    request, teardown_project_factory, pvc_factory, pod_factory
):
    """
    Run fio from multiple pods to fill cluster 85% of raw capacity.
    """
    shared_state = {"benchmark_obj": None, "benchmark_operator_teardown": False}

    def factory():
        """
        1.Create PVC1 [FS + RBD]
        2.Verify new PVC1 [FS + RBD] on Bound state
        3.Run FIO on PVC1_FS + PVC1_RBD
        4.Calculate Checksum PVC1_FS + PVC1_RBD
        5.Fill the cluster to “Full ratio” (usually 85%) with benchmark-operator
        """
        project_name = "system-test-fullcluster"
        project_obj = helpers.create_project(project_name=project_name)
        teardown_project_factory(project_obj)

        log.info("Create PVC1 CEPH-RBD, Run FIO and get checksum")
        pvc_obj_rbd1 = pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            project=project_obj,
            size=2,
            status=constants.STATUS_BOUND,
        )
        pod_rbd1_obj = pod_factory(
            interface=constants.CEPHFILESYSTEM,
            pvc=pvc_obj_rbd1,
            status=constants.STATUS_RUNNING,
        )
        pod_rbd1_obj.run_io(
            storage_type="fs",
            size="1G",
            io_direction="write",
            runtime=60,
        )
        pod_rbd1_obj.get_fio_results()
        log.info(f"IO finished on pod {pod_rbd1_obj.name}")
        pod_rbd1_obj.md5 = cal_md5sum(
            pod_obj=pod_rbd1_obj,
            file_name="fio-rand-write",
            block=False,
        )

        log.info("Create PVC1 CEPH-FS, Run FIO and get checksum")
        pvc_obj_fs1 = pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=project_obj,
            size=2,
            status=constants.STATUS_BOUND,
        )
        pod_fs1_obj = pod_factory(
            interface=constants.CEPHFILESYSTEM,
            pvc=pvc_obj_fs1,
            status=constants.STATUS_RUNNING,
        )
        pod_fs1_obj.run_io(
            storage_type="fs",
            size="1G",
            io_direction="write",
            runtime=60,
        )
        pod_fs1_obj.get_fio_results()
        log.info(f"IO finished on pod {pod_fs1_obj.name}")
        pod_fs1_obj.md5 = cal_md5sum(
            pod_obj=pod_fs1_obj,
            file_name="fio-rand-write",
            block=False,
        )

        log.info(
            "Fill the cluster to “Full ratio” (usually 85%) with benchmark-operator"
        )
        size = get_file_size(100)
        benchmark_obj = BenchmarkOperatorFIO()
        benchmark_obj.setup_benchmark_fio(total_size=size)
        benchmark_obj.run_fio_benchmark_operator(is_completed=False)
        shared_state["benchmark_obj"] = benchmark_obj
        shared_state["benchmark_operator_teardown"] = True

        log.info("Verify used capacity bigger than 85%")
        sample = TimeoutSampler(
            timeout=2500,
            sleep=40,
            func=verify_osd_used_capacity_greater_than_expected,
            expected_used_capacity=85.0,
        )
        if not sample.wait_for_func_status(result=True):
            log.error("The after 1800 seconds the used capacity smaller than 85%")
            raise TimeoutExpiredError

    def teardown():
        if shared_state["benchmark_operator_teardown"]:
            log.info("Cleaning up benchmark operator resources...")
            change_ceph_full_ratio(95)
            shared_state["benchmark_obj"].cleanup()
            ceph_health_check(tries=30, delay=60)
        change_ceph_full_ratio(85)

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def nfs_project(project_factory):
    # Create NFS namespace and label with cluster-monitoring=true
    project_factory(project_name=constants.NFS_NAMESPACE_NAME)
    label = "openshift.io/cluster-monitoring=true"
    project_obj = OCP(kind=constants.NAMESPACE)
    project_obj.add_label(resource_name=constants.NFS_NAMESPACE_NAME, label=label)


@pytest.fixture()
def setup_rbac(request, nfs_project):
    """
    Setup RBAC for the NFS client provisioner

    """
    nfs_sa_obj = nfs_cluster_role = nfs_cluster_role_binding = nfs_role = (
        nfs_role_binding
    ) = None

    try:
        # Create NFS ServiceAccount
        log.info("Creating NFS service account")
        nfs_sa_data = templating.load_yaml(constants.NFS_SA_YAML_DIR)
        create_resource(**nfs_sa_data)
        nfs_sa_obj = OCS(**nfs_sa_data)

        # Create ClusterRole
        log.info("Creating NFS cluster role")
        nfs_clusterrole_data = templating.load_yaml(constants.NFS_CLUSTER_ROLE_YAML_DIR)
        create_resource(**nfs_clusterrole_data)
        nfs_cluster_role = OCS(**nfs_clusterrole_data)

        # Create ClusterRoleBinding
        log.info("Creating NFS cluster role binding")
        nfs_cluster_role_binding_data = templating.load_yaml(
            constants.NFS_CLUSTER_ROLE_BINDING_YAML_DIR
        )
        create_resource(**nfs_cluster_role_binding_data)
        nfs_cluster_role_binding = OCS(**nfs_cluster_role_binding_data)

        # Create Role
        log.info("Creating NFS role")
        nfs_role_data = templating.load_yaml(constants.NFS_ROLE_YAML_DIR)
        create_resource(**nfs_role_data)
        nfs_role = OCS(**nfs_role_data)

        # Create RoleBinding
        log.info("Creating NFS role binding")
        nfs_role_binding_data = templating.load_yaml(
            constants.NFS_ROLE_BINDING_YAML_DIR
        )
        create_resource(**nfs_role_binding_data)
        nfs_role_binding = OCS(**nfs_role_binding_data)

    finally:

        def teardown():
            if nfs_role_binding:
                log.info(f"Deleting NFS role binding {nfs_role_binding.name}")
                nfs_role_binding.delete()
            if nfs_role:
                log.info(f"Deleting NFS role {nfs_role.name}")
                nfs_role.delete()
            if nfs_cluster_role_binding:
                log.info(
                    f"Deleting NFS cluster role binding {nfs_cluster_role_binding.name}"
                )
                nfs_cluster_role_binding.delete()
            if nfs_cluster_role:
                log.info(f"Deleting NFS cluster role {nfs_cluster_role.name}")
                nfs_cluster_role.delete()
            if nfs_sa_obj:
                log.info(f"Deleting NFS service account {nfs_sa_obj.name}")
                nfs_sa_obj.delete()

        request.addfinalizer(teardown)


@pytest.fixture()
def setup_nfs(request, setup_rbac):
    """
    Setup NFS client provisioner

    """
    nfs_sc_obj = nfs_client_dep_obj = None

    try:
        # Update the service account with the right permissions
        log.info(
            f"Updating NFS service account {constants.NFS_SC_NAME} with the right permissions"
        )
        add_scc_policy(constants.NFS_SCC_NAME, constants.NFS_NAMESPACE_NAME)

        # Create nfs storageclass
        log.info("Creating NFS storageclass")
        nfs_sc_data = templating.load_yaml(constants.NFS_SC_YAML_DIR)
        create_resource(**nfs_sc_data)
        nfs_sc_obj = OCS(**nfs_sc_data)
        assert nfs_sc_obj.ocp.get(
            dont_raise=True
        ), f"Storageclass {constants.NFS_SC_NAME} doesnt exist"

        # Update the deployment with ocs-ci noobaa nfs server
        # noobaa nfs mount path and create the deployment
        nfs_server = config.ENV_DATA.get("nb_nfs_server")
        nfs_mount = config.ENV_DATA.get("nb_nfs_mount")
        if not nfs_server or not nfs_mount:
            raise ValueError(
                f"NFS config not set: nb_nfs_server={nfs_server}, nb_nfs_mount={nfs_mount}"
            )

        log.info(f"Checking DNS resolution of NFS server '{nfs_server}' from cluster")
        try:
            node_name = (
                exec_cmd("oc get nodes -o jsonpath='{.items[0].metadata.name}'")
                .stdout.decode()
                .strip()
                .strip("'")
            )
            result = exec_cmd(
                f"oc debug node/{node_name} --to-namespace=default "
                f"-- chroot /host getent hosts {nfs_server}",
                ignore_error=True,
            )
            if not result.stdout or not result.stdout.decode().strip():
                pytest.skip(
                    f"NFS server '{nfs_server}' is not DNS-resolvable from "
                    f"cluster node {node_name}; skipping NFS test"
                )
        except Exception:
            log.warning(
                f"Could not verify DNS resolution of '{nfs_server}' from cluster, "
                f"proceeding with test"
            )

        log.info(
            "Updating NFS client provisioner data with Noobaa NFS server and NFS mount path info"
        )
        nfs_client_prov_dep_data = templating.load_yaml(
            constants.NFS_DEPLOYMENT_YAML_DIR
        )
        container = nfs_client_prov_dep_data["spec"]["template"]["spec"]["containers"][
            0
        ]
        env_by_name = {e.get("name"): e for e in container.get("env", [])}
        missing_env = [k for k in ("NFS_SERVER", "NFS_PATH") if k not in env_by_name]
        if missing_env:
            raise ValueError(
                f"NFS deployment template missing env vars: {', '.join(missing_env)}"
            )
        env_by_name["NFS_SERVER"]["value"] = nfs_server
        env_by_name["NFS_PATH"]["value"] = nfs_mount

        nfs_volume = next(
            (
                v
                for v in nfs_client_prov_dep_data["spec"]["template"]["spec"]["volumes"]
                if v.get("name") == "nfs-client-root"
            ),
            None,
        )
        if nfs_volume is None:
            raise ValueError("NFS deployment template missing volume 'nfs-client-root'")
        if "nfs" not in nfs_volume:
            raise ValueError(
                "NFS deployment template volume 'nfs-client-root' is missing 'nfs' section"
            )
        nfs_volume["nfs"]["server"] = nfs_server
        nfs_volume["nfs"]["path"] = nfs_mount
        log.info("Creating NFS client provisioner deployment")
        create_resource(**nfs_client_prov_dep_data)
        nfs_client_dep_obj = OCS(**nfs_client_prov_dep_data)

        log.info("Waiting for NFS client provisioner pods to be running")
        pods_running = wait_for_pods_to_be_in_statuses(
            expected_statuses=constants.STATUS_RUNNING,
            namespace=constants.NFS_NAMESPACE_NAME,
            timeout=600,
        )
        if not pods_running:
            ocp_pod = OCP(kind=constants.POD, namespace=constants.NFS_NAMESPACE_NAME)
            try:
                pod_data = ocp_pod.get()
                for pod in pod_data.get("items", []):
                    pod_name = pod["metadata"]["name"]
                    phase = pod.get("status", {}).get("phase")
                    log.error(f"NFS provisioner pod {pod_name} phase: {phase}")
                    for cond in pod.get("status", {}).get("conditions", []):
                        log.error(
                            f"  Condition {cond.get('type')}: "
                            f"{cond.get('status')} - {cond.get('message', '')}"
                        )
            except Exception:
                log.exception("Failed to get NFS pod details for diagnostics")
            try:
                ocp_event = OCP(kind="Event", namespace=constants.NFS_NAMESPACE_NAME)
                event_data = ocp_event.get()
                for event in event_data.get("items", []):
                    log.error(f"  Event: {event.get('reason')}: {event.get('message')}")
            except Exception:
                log.exception("Failed to get NFS namespace events for diagnostics")
        assert pods_running, "NFS provisioner pods didn't start up successfully"

    finally:

        def teardown():
            if nfs_client_dep_obj:
                log.info(
                    f"Deleting NFS client provisioner deployment {nfs_client_dep_obj.name}"
                )
                nfs_client_dep_obj.delete()
            if nfs_sc_obj:
                log.info(f"Deleting NFS storageclass {nfs_sc_obj.name}")
                nfs_sc_obj.delete()

        request.addfinalizer(teardown)


@pytest.fixture(scope="session")
def admin_client():
    """
    Get DynamicClient
    """
    kubeconfig_path = os.path.join(
        ocsci_config.ENV_DATA["cluster_path"],
        ocsci_config.RUN.get("kubeconfig_location"),
    )
    from ocp_resources.resource import get_client

    return get_client(config_file=kubeconfig_path)


@pytest.fixture(scope="session")
def setup_network_fence_class(request):
    """
    Setup NetworkFenceClass CRD for ODF if not present

    """
    try:
        network_fence_class = OCP(
            kind=constants.NETWORK_FENCE_CLASS,
            namespace=ocsci_config.ENV_DATA["cluster_namespace"],
            resource_name=constants.ODF_NETWORK_FENCE_CLASS,
        )
        created_by_fixture = False
        if not network_fence_class.get(dont_raise=True):
            created_by_fixture = True
            create_network_fence_class()
        else:
            log.info(
                f"NetworkFenceClass {network_fence_class.resource_name} already exists!"
            )
    finally:

        def finalizer():
            """
            Delete the NFC CRD if created by fixture

            """
            if created_by_fixture:
                network_fence_class.delete(
                    resource_name=constants.ODF_NETWORK_FENCE_CLASS
                )

        request.addfinalizer(finalizer)


@pytest.fixture
def vm_clone_fixture(request):
    """
    Fixture to clone a VM and ensure cleanup after test.
    Returns a factory method to perform the clone operation.
    """
    cloned_vms = []

    def factory(vm, admin_client):
        """
        Clone the given VM using VirtualMachineClone.

        Args:
            vm: The source VM object to be cloned.
            admin_client: The admin client instance to perform the operation.

        Returns:
            vm_obj: The cloned VM object.

        """
        # The reason to importing here is to avoid issue with importing not fully initialized modules
        from ocs_ci.ocs.cnv import virtual_machine
        from ocp_resources.virtual_machine_clone import VirtualMachineClone

        name = create_unique_resource_name("api", "clone")
        target_name = f"clone-{vm.name}"
        with VirtualMachineClone(
            name=name,
            namespace=vm.namespace,
            source_name=vm.name,
            target_name=target_name,
            client=admin_client,
        ) as vmc:
            vmc.wait_for_status(status=VirtualMachineClone.Status.SUCCEEDED)

        cloned_vm = virtual_machine.VirtualMachine(
            vm_name=target_name, namespace=vm.namespace
        )
        cloned_vm.start(wait=True)
        cloned_vms.append(cloned_vm)
        return cloned_vm

    def teardown():
        """
        Cleans up cloned VM workloads.
        """
        for cloned_vm in cloned_vms:
            volumes = (
                cloned_vm.get()
                .get("spec", {})
                .get("template", {})
                .get("spec", {})
                .get("volumes", [])
            )
            if not volumes:
                raise ValueError(f"No volumes found in cloned VM {cloned_vm.name}")
            volume = volumes[0]
            if "dataVolume" in volume:
                cloned_vm.pvc_name = volume["dataVolume"]["name"]
            elif "persistentVolumeClaim" in volume:
                cloned_vm.pvc_name = volume["persistentVolumeClaim"]["claimName"]
            else:
                raise ValueError(
                    f"Neither dataVolume nor persistentVolumeClaim found in cloned VM {cloned_vm.name}"
                )
            log.info(f"Deleting VM {cloned_vm.name}")
            try:
                cloned_vm.delete()
                log.info(f"Cloned VM {cloned_vm.name} deleted")
            except CommandFailed as e:
                if "NotFound" in str(e):
                    log.warning(f"Cloned VM {cloned_vm.name} was already deleted.")
                else:
                    raise

            run_oc_command(
                cmd=f"delete pvc {cloned_vm.pvc_name}", namespace=cloned_vm.namespace
            )
            log.info(f"Cloned VM PVC {cloned_vm.pvc_name} deleted")

    request.addfinalizer(teardown)
    return factory


@pytest.fixture()
def vm_snapshot_restore_fixture(request):
    """
    Fixture factory for snapshot & restore of a VM.
    Returns a factory method to perform snapshot and restore operations.
    """
    snapshots = []

    def factory(vm, admin_client):
        """
        Take snapshot and restore the VM.

        Args:
            vm: The VM object to snapshot and restore.
            admin_client: The admin client instance.

        Returns:
            vm_obj: The restored VM object.

        """
        from ocp_resources.virtual_machine_snapshot import VirtualMachineSnapshot
        from ocp_resources.virtual_machine_restore import VirtualMachineRestore

        snapshot_name = f"snapshot-{vm.name}"
        vm_snapshot = VirtualMachineSnapshot(
            name=snapshot_name,
            namespace=vm.namespace,
            vm_name=vm.name,
            client=admin_client,
            teardown=False,
        )
        vm_snapshot.create()
        vm_snapshot.wait_snapshot_done()
        snapshots.append(vm_snapshot)
        vm.stop()
        restore_snapshot_name = create_unique_resource_name(snapshot_name, "restore")
        with VirtualMachineRestore(
            name=restore_snapshot_name,
            namespace=vm.namespace,
            vm_name=vm.name,
            snapshot_name=snapshot_name,
            client=admin_client,
            teardown=False,
        ) as vm_restore:
            vm_restore.wait_restore_done()
        vm.start()
        vm.wait_for_ssh_connectivity(timeout=1200)
        return vm

    def teardown():
        """
        Cleans up VM snapshots.
        """
        for snap in snapshots:
            snap.delete(wait=True)

    request.addfinalizer(teardown)
    return factory


@if_version(">4.18")
@pytest.fixture()
def distribute_storage_classes_to_all_consumers_factory():
    """
    Factory to distribute storage classes to all Storage Consumers in the cluster.
    Returns:
        function: A callable function to execute the distribution logic.
    """

    def factory():
        return distribute_storage_classes_to_all_consumers()

    return factory


@if_version(">4.18")
def distribute_storage_classes_to_all_consumers():
    """
    This fixture patches all Storage Consumers, except the internal one, with the list of Storage Classes if
    provisioner is csi.rbd or csi.cephfs.
    Function validates Storage Class is available on Client cluster and return combined result for all consumers.
    This function can be called at the end too, to sync up list of Storage Classes after Storage Classes were removed.

    Returns:
        bool: True if all Storage Classes are distributed successfully to all consumers, False otherwise.

    """

    # to avoid overloading this module with imports, we import only when this fixture is called
    from ocs_ci.ocs.resources.storageconsumer import (
        get_ready_storage_consumers,
        check_storage_classes_on_clients,
    )

    with config.RunWithProviderConfigContextIfAvailable():
        if not ocsci_config.multicluster:
            log.info(
                "Skipping distribution of storage classes to consumers as multicluster is not enabled in ocsci_config."
            )
            return

        consumers = get_ready_storage_consumers()
        consumers = [
            consumer
            for consumer in consumers
            if consumer.name != constants.INTERNAL_STORAGE_CONSUMER_NAME
        ]
        ready_consumer_names = [consumer.name for consumer in consumers]

        if not ready_consumer_names:
            log.warning("No ready storage consumers found")
            return

        storage_class_names = get_autodistributed_storage_classes()
        for consumer in consumers:
            log.info(f"Distributing storage classes to consumer {consumer.name}")
            consumer.set_storage_classes(storage_class_names)

    return check_storage_classes_on_clients(ready_consumer_names)


@pytest.fixture(scope="session")
def disable_debug_logs():
    log.info("Disabling debug logs for the current session")
    logging.disable(logging.DEBUG)


@pytest.fixture(scope="session")
def enable_reclaimspace_on_storageclass():
    """
    Enable reclaim space on storage class
    """

    def factory(sc_obj):
        """
        Enable reclaim space annotation on storage class.

        Args:
            sc_obj: StorageClass object to annotate
        """
        sc_obj.annotate("reclaimspace.csiaddons.openshift.io/schedule=@weekly")

    return factory


class BaseStorageClassPrecedenceTest(ABC):
    """
    Base class for storage class precedence tests.
    Provides common functionality for ReclaimSpace and KeyRotation tests.
    """

    # Constants for storage class precedence tests
    DEFAULT_PVC_SIZE_GIB = 5
    DEFAULT_TIMEOUT = 300
    DEFAULT_NUM_PVCS = 2
    STORAGECLASS_PRECEDENCE = "storageclass"

    def _ensure_pvcs_bound(self, pvcs, timeout=None):
        """
        Ensure all provided PVCs reach the Bound state.

        Args:
            pvcs: List of PVC objects to check
            timeout: Timeout in seconds for waiting

        Raises:
            AssertionError: If any PVC fails to reach Bound state
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT

        log.info(
            f"Waiting for {len(pvcs)} PVCs to reach Bound state (timeout: {timeout}s)"
        )

        for i, pvc_obj in enumerate(pvcs, 1):
            log.debug(f"Checking PVC {i}/{len(pvcs)}: {pvc_obj.name}")
            assert pvc_obj.ocp.wait_for_resource(
                condition=constants.STATUS_BOUND,
                resource_name=pvc_obj.name,
                timeout=timeout,
            ), f"PVC {pvc_obj.name} did not reach Bound state within {timeout}s"

        log.info(f"All {len(pvcs)} PVCs successfully reached Bound state")

    def _create_pvc_batch(
        self,
        multi_pvc_factory,
        interface,
        access_modes,
        size_gib,
        num_of_pvc,
        storageclass,
        project=None,
        raw_block=False,
    ):
        """
        Create a batch of PVCs with common parameters.

        Args:
            multi_pvc_factory: Factory function for creating PVCs
            interface: Storage interface (e.g., CEPHBLOCKPOOL)
            access_modes: List of access modes
            size_gib: Size in GiB
            num_of_pvc: Number of PVCs to create
            storageclass: StorageClass object
            project: Project object (optional)
            raw_block: Whether to use raw block volumes

        Returns:
            List of created PVC objects
        """
        pvc_type = "Block" if raw_block else "Filesystem"
        log.info(f"Creating {num_of_pvc} RBD {pvc_type} PVCs (size: {size_gib}GiB)")

        factory_kwargs = {
            "interface": interface,
            "access_modes": access_modes,
            "size": size_gib,
            "num_of_pvc": num_of_pvc,
            "storageclass": storageclass,
        }

        if project is not None:
            factory_kwargs["project"] = project

        return multi_pvc_factory(**factory_kwargs)

    def _create_pods_for_pvcs(
        self,
        pod_factory,
        pvcs,
        interface,
        raw_block=False,
    ):
        """
        Create pods for a list of PVCs.

        Args:
            pod_factory: Factory function for creating pods
            pvcs: List of PVC objects
            interface: Storage interface
            raw_block: Whether PVCs use raw block volumes

        Returns:
            List of created pod objects
        """
        pvc_type = "Block" if raw_block else "Filesystem"
        log.info(f"Creating {len(pvcs)} pods for RBD {pvc_type} PVCs")

        pods = []
        for i, pvc_obj in enumerate(pvcs, 1):
            log.debug(f"Creating pod {i}/{len(pvcs)} for PVC: {pvc_obj.name}")

            pod_kwargs = {
                "interface": interface,
                "pvc": pvc_obj,
                "status": constants.STATUS_RUNNING,
            }

            if raw_block:
                pod_kwargs["raw_block_pv"] = True

            pods.append(pod_factory(**pod_kwargs))

        log.info(f"Successfully created {len(pods)} pods")
        return pods

    def _prepare_pvcs_and_workloads(
        self,
        multi_pvc_factory,
        pod_factory,
        sc_rbd,
        size_gib=None,
        proj_obj=None,
    ):
        """
        Create RBD PVCs (Filesystem and Block) and attach pods to them.

        Args:
            multi_pvc_factory: Factory to create multiple PVCs
            pod_factory: Factory to create pods
            sc_rbd: RBD StorageClass object
            size_gib: Size of PVCs in GiB
            proj_obj: Project object (required for encrypted storage)
        """
        if size_gib is None:
            size_gib = self.DEFAULT_PVC_SIZE_GIB

        log.info("Starting PVC and workload preparation")

        # Initialize attributes if they don't exist (for pytest compatibility)
        if not hasattr(self, "pod_objs"):
            self.pod_objs = []
        if not hasattr(self, "rbd_blk_pvcs"):
            self.rbd_blk_pvcs = []

        self.pod_objs = []

        # Create RBD Filesystem PVCs (RWO)
        rbd_fs_pvcs = self._create_pvc_batch(
            multi_pvc_factory=multi_pvc_factory,
            interface=constants.CEPHBLOCKPOOL,
            access_modes=[constants.ACCESS_MODE_RWO],
            size_gib=size_gib,
            num_of_pvc=self.DEFAULT_NUM_PVCS,
            storageclass=sc_rbd,
            project=proj_obj,
        )
        self._ensure_pvcs_bound(rbd_fs_pvcs)

        # Create pods for filesystem PVCs
        fs_pods = self._create_pods_for_pvcs(
            pod_factory=pod_factory,
            pvcs=rbd_fs_pvcs,
            interface=constants.CEPHBLOCKPOOL,
        )
        self.pod_objs.extend(fs_pods)

        # Create RBD Block PVCs (RWO)
        self.rbd_blk_pvcs = self._create_pvc_batch(
            multi_pvc_factory=multi_pvc_factory,
            interface=constants.CEPHBLOCKPOOL,
            access_modes=[f"{constants.ACCESS_MODE_RWO}-Block"],
            size_gib=size_gib,
            num_of_pvc=self.DEFAULT_NUM_PVCS,
            storageclass=sc_rbd,
            project=proj_obj,
            raw_block=True,
        )
        self._ensure_pvcs_bound(self.rbd_blk_pvcs)

        # Create pods for block PVCs
        block_pods = self._create_pods_for_pvcs(
            pod_factory=pod_factory,
            pvcs=self.rbd_blk_pvcs,
            interface=constants.CEPHBLOCKPOOL,
            raw_block=True,
        )
        self.pod_objs.extend(block_pods)

        log.info(
            "Workload preparation completed: RBD-FS=%d, RBD-Block=%d (total pods=%d)",
            len(rbd_fs_pvcs),
            len(self.rbd_blk_pvcs),
            len(self.pod_objs),
        )

    def _ensure_pods_running(self, timeout=None):
        """
        Verify all pods are in Running state.

        Args:
            timeout: Timeout in seconds for waiting

        Raises:
            AssertionError: If any pod is not in Running state
        """
        if timeout is None:
            timeout = self.DEFAULT_TIMEOUT

        # Initialize pod_objs if it doesn't exist
        if not hasattr(self, "pod_objs"):
            self.pod_objs = []

        log.info(f"Verifying {len(self.pod_objs)} pods are in Running state")

        for i, pod in enumerate(self.pod_objs, 1):
            log.debug(f"Checking pod {i}/{len(self.pod_objs)}: {pod.name}")
            assert pod.ocp.wait_for_resource(
                condition=constants.STATUS_RUNNING,
                resource_name=pod.name,
                timeout=timeout,
            ), f"Pod {pod.name} is not in Running state within {timeout}s"

        log.info("All pods are running successfully")

    def _annotate_storageclass(self, sc_rbd, annotation_key, schedule):
        """
        Annotate StorageClass with schedule.

        Args:
            sc_rbd: StorageClass object
            annotation_key: Annotation key
            schedule: Schedule value
        """
        annotation = f"{annotation_key}={schedule}"
        log.info(f"Annotating StorageClass with: {annotation}")
        sc_rbd.annotate(annotation)

    def _annotate_pvcs(self, pvcs, annotation_key, schedule):
        """
        Annotate PVCs with schedule.

        Args:
            pvcs: List of PVC objects
            annotation_key: Annotation key
            schedule: Schedule value
        """
        annotation = f"{annotation_key}={schedule}"
        log.info(f"Annotating {len(pvcs)} PVCs with: {annotation}")

        for i, pvc_obj in enumerate(pvcs, 1):
            log.debug(f"Annotating PVC {i}/{len(pvcs)}: {pvc_obj.name}")
            pvc_obj.annotate(annotation)
            pvc_obj.reload()

    def _get_schedule_from_resource(self, resource, annotation_key):
        """
        Get schedule annotation from a resource.

        Args:
            resource: Resource object (StorageClass or PVC)
            annotation_key: Annotation key to look for

        Returns:
            Schedule value from annotation

        Raises:
            KeyError: If annotation is not found
        """
        resource.reload()
        try:
            return resource.data["metadata"]["annotations"][annotation_key]
        except KeyError:
            log.error(
                f"Annotation '{annotation_key}' not found in resource {resource.name}"
            )
            raise

    def _wait_for_cronjob_creation(self, pvc_obj, timeout=120):
        """
        Wait for CronJob CRD to be created after PVC schedule annotation.

        Waits for either:
        - The controller to set the cronjob-name annotation on the PVC and the
          CRD to exist, or
        - The CRD to exist by naming convention (<pvc_name>-reclaimspace or
          <pvc_name>-keyrotation). Some controllers do not set the name annotation.

        Args:
            pvc_obj: PVC object
            timeout: Timeout in seconds (default: 120)

        Raises:
            TimeoutExpiredError: If CronJob CRD is not found within timeout
        """
        annotation_key = self.get_annotation_key()
        cronjob_annotation_key = (
            "reclaimspace.csiaddons.openshift.io/cronjob"
            if annotation_key == RECLAIMSPACE_SCHEDULE_ANNOTATION
            else "keyrotation.csiaddons.openshift.io/cronjob"
        )
        crd_kind = (
            constants.RECLAIMSPACECRONJOB
            if annotation_key == RECLAIMSPACE_SCHEDULE_ANNOTATION
            else constants.ENCRYPTIONKEYROTATIONCRONJOB
        )
        default_suffix = (
            "-reclaimspace"
            if annotation_key == RECLAIMSPACE_SCHEDULE_ANNOTATION
            else "-keyrotation"
        )

        log.info(f"Waiting for CronJob CRD creation for PVC: {pvc_obj.name}")

        try:
            for _ in TimeoutSampler(timeout=timeout, sleep=5, func=lambda: None):
                pvc_obj.reload()
                # Prefer name from controller annotation; else use naming convention
                cronjob_name = (
                    pvc_obj.data.get("metadata", {})
                    .get("annotations", {})
                    .get(cronjob_annotation_key)
                ) or f"{pvc_obj.name}{default_suffix}"

                try:
                    cronjob_obj = OCP(
                        kind=crd_kind,
                        namespace=pvc_obj.namespace,
                        resource_name=cronjob_name,
                    )
                    cronjob_obj.get()
                    log.info(
                        f"CronJob CRD '{cronjob_name}' found for PVC '{pvc_obj.name}'"
                    )
                    return
                except Exception:
                    log.debug(
                        f"CronJob CRD '{cronjob_name}' not yet available, continuing to wait..."
                    )

        except TimeoutExpiredError:
            log.error(
                f"Timeout waiting for CronJob CRD creation for PVC: {pvc_obj.name}"
            )
            raise

    def _verify_cronjob_schedule(
        self,
        pvc_obj,
        expected_schedule,
        precedence_type,
    ):
        """
        Verify that a PVC's CronJob has the expected schedule by reading the
        schedule from the respective CRD (ReclaimSpaceCronJob or
        EncryptionKeyRotationCronJob). Uses the cronjob name from the PVC
        annotation when set (as set by the controller), otherwise falls back
        to <pvc_name>-reclaimspace or <pvc_name>-keyrotation.

        Equivalent to: oc get reclaimspacecronjobs <name> -n <ns> -o yaml
        and checking spec.schedule (and similarly for keyrotation).

        Args:
            pvc_obj: PVC object
            expected_schedule: Expected schedule value
            precedence_type: Type of precedence being tested (for error messages)

        Raises:
            AssertionError: If schedule doesn't match expected value
        """
        log.debug(f"Verifying CronJob schedule for PVC: {pvc_obj.name}")

        # Wait for CronJob CRD to be created after PVC annotation
        self._wait_for_cronjob_creation(pvc_obj)

        annotation_key = self.get_annotation_key()
        cronjob_annotation_key = (
            "reclaimspace.csiaddons.openshift.io/cronjob"
            if annotation_key == RECLAIMSPACE_SCHEDULE_ANNOTATION
            else "keyrotation.csiaddons.openshift.io/cronjob"
        )

        if annotation_key == KEYROTATION_SCHEDULE_ANNOTATION:
            crd_kind = constants.ENCRYPTIONKEYROTATIONCRONJOB
            default_suffix = "-keyrotation"
        else:
            crd_kind = constants.RECLAIMSPACECRONJOB
            default_suffix = "-reclaimspace"

        # Use cronjob name from PVC annotation (set by controller), else naming convention
        pvc_obj.reload()
        crd_name = (
            pvc_obj.data.get("metadata", {})
            .get("annotations", {})
            .get(cronjob_annotation_key)
            or f"{pvc_obj.name}{default_suffix}"
        )

        crd_obj = OCP(
            kind=crd_kind,
            namespace=pvc_obj.namespace,
            resource_name=crd_name,
        )

        # Wait for CRD spec.schedule to match expected (controller may reconcile after
        # precedence change in csi-addons-config, e.g. storageclass -> @weekly from SC).
        schedule_timeout = 60
        schedule_sleep = 5
        log.debug(
            f"Waiting up to {schedule_timeout}s for CRD '{crd_name}' schedule to match "
            f"expected {precedence_type} schedule '{expected_schedule}'"
        )
        try:
            for _ in TimeoutSampler(
                timeout=schedule_timeout, sleep=schedule_sleep, func=lambda: None
            ):
                crd_data = crd_obj.get()
                if not crd_data:
                    raise AssertionError(
                        f"ReclaimSpaceCronJob/KeyRotationCronJob '{crd_name}' not found in "
                        f"namespace '{pvc_obj.namespace}' for PVC '{pvc_obj.name}'"
                    )
                actual_schedule = crd_data.get("spec", {}).get("schedule")
                if actual_schedule is None:
                    raise AssertionError(
                        f"ReclaimSpaceCronJob/KeyRotationCronJob '{crd_name}' has no "
                        f"spec.schedule for PVC '{pvc_obj.name}'"
                    )
                if actual_schedule == expected_schedule:
                    break
                log.debug(
                    f"CRD '{crd_name}' schedule is '{actual_schedule}', expected "
                    f"'{expected_schedule}'; retrying in {schedule_sleep}s..."
                )
        except TimeoutExpiredError:
            raise AssertionError(
                f"PVC {pvc_obj.name} CronJob schedule did not match expected {precedence_type} "
                f"schedule within {schedule_timeout}s. Actual: '{actual_schedule}', "
                f"expected: '{expected_schedule}' (csi-addons-config schedule-precedence "
                f"determines whether StorageClass or PVC schedule is used)"
            )

        assert expected_schedule == actual_schedule, (
            f"PVC {pvc_obj.name} CronJob schedule '{actual_schedule}' "
            f"does not match expected {precedence_type} schedule '{expected_schedule}'"
        )

        log.debug(f"✓ PVC {pvc_obj.name} has correct schedule: {actual_schedule}")

    def _verify_precedence_behavior(
        self,
        sc_rbd,
        annotation_key,
        precedence_type,
    ):
        """
        Verify that PVCs follow the correct precedence behavior.

        Args:
            sc_rbd: StorageClass object
            annotation_key: Annotation key for schedules
            precedence_type: Either 'storageclass' or 'pvc'
        """
        # Initialize rbd_blk_pvcs if it doesn't exist
        if not hasattr(self, "rbd_blk_pvcs"):
            self.rbd_blk_pvcs = []

        log.info(
            f"Verifying {precedence_type} precedence behavior for {len(self.rbd_blk_pvcs)} PVCs"
        )

        # Get StorageClass schedule
        sc_schedule = self._get_schedule_from_resource(sc_rbd, annotation_key)
        log.info(f"StorageClass schedule: {sc_schedule}")

        for i, pvc_obj in enumerate(self.rbd_blk_pvcs, 1):
            log.debug(f"Checking PVC {i}/{len(self.rbd_blk_pvcs)}: {pvc_obj.name}")

            if precedence_type == self.STORAGECLASS_PRECEDENCE:
                # Should use StorageClass schedule
                expected_schedule = sc_schedule
                log.debug(f"PVC {pvc_obj.name} should inherit StorageClass schedule")
            else:
                # Should use PVC schedule
                pvc_schedule = self._get_schedule_from_resource(pvc_obj, annotation_key)
                expected_schedule = pvc_schedule
                log.debug(
                    f"PVC {pvc_obj.name} should use its own schedule: {pvc_schedule}"
                )

            self._verify_cronjob_schedule(pvc_obj, expected_schedule, precedence_type)

        log.info(f"✓ All PVCs correctly follow {precedence_type} precedence")

    def _ensure_precedence_setting(self, precedence):
        """
        Ensure the precedence is set correctly.

        Args:
            precedence: Desired precedence setting
        """
        current_precedence = get_schedule_precedance_value_from_csi_addons_configmap()
        if current_precedence != precedence:
            log.info(
                f"Setting precedence from '{current_precedence}' to '{precedence}'"
            )
            set_schedule_precedence(precedence)
        else:
            log.info(f"Precedence already set to '{precedence}'")

    @abstractmethod
    def get_annotation_key(self):
        """Get the annotation key for this test type."""
        pass


@pytest.fixture
def reclaimspace_precedence_helper():
    """
    Fixture that provides a ReclaimSpace-specific precedence test helper.

    Returns:
        BaseStorageClassPrecedenceTest: Instance configured for ReclaimSpace tests
    """

    class ReclaimSpacePrecedenceHelper(BaseStorageClassPrecedenceTest):
        def get_annotation_key(self):
            return RECLAIMSPACE_SCHEDULE_ANNOTATION

    return ReclaimSpacePrecedenceHelper()


@pytest.fixture
def keyrotation_precedence_helper():
    """
    Fixture that provides a KeyRotation-specific precedence test helper.

    Returns:
        BaseStorageClassPrecedenceTest: Instance configured for KeyRotation tests
    """

    class KeyRotationPrecedenceHelper(BaseStorageClassPrecedenceTest):
        def get_annotation_key(self):
            return KEYROTATION_SCHEDULE_ANNOTATION

    return KeyRotationPrecedenceHelper()


@pytest.fixture
def fill_job_factory(request):
    """
    Factory to generate and create a Job resource in OpenShift to fill up the cluster.
    Also creates a new namespace for the Job, Pod and PVC.
    Returns a factory method to create the FillPoolJob object.

    """
    fill_pool_job_objs = []

    def factory(
        name=None,
        block_size="1M",
        cpu_request=None,
        mem_request=None,
        cpu_limit=None,
        mem_limit=None,
        fill_mode="zero",
        base_yaml_path=constants.FILL_POOL_JOB_YAML,
        pvc_name=None,
        sc_name=constants.DEFAULT_STORAGECLASS_RBD,
        storage="50Gi",
    ):
        """
        Create a Job that fills up the cluster storage by writing data to a PVC.

        Args:
            name (str): Name of the Pod to create.
            block_size (str): Block size for the fill command.
            cpu_request (str): CPU request for the Pod. Defaults by fill_mode
                (500m incompressible, 100m otherwise).
            mem_request (str): Memory request for the Pod. Defaults by
                fill_mode (512Mi incompressible, 128Mi otherwise).
            cpu_limit (str): CPU limit for the Pod. Defaults by fill_mode
                (2 incompressible, 500m otherwise).
            mem_limit (str): Memory limit for the Pod. Defaults by fill_mode
                (2Gi incompressible, 256Mi otherwise).
            fill_mode (str): Data generator: 'zero', 'random', or 'incompressible'.
                Use 'incompressible' to increase Ceph used-raw capacity on RBD.
            base_yaml_path (str): Path to the base Job YAML manifest.
            pvc_name (str): Name of the PVC to create and attach to the Pod.
            sc_name (str): StorageClass name for the PVC.
            storage (str): Storage size for the PVC.

        Returns:
            FillPoolJob: The created FillPoolJob object.

        """
        fill_pool_job_obj = FillPoolJob()
        fill_pool_job_objs.append(fill_pool_job_obj)

        fill_pool_job_obj.create(
            name=name,
            block_size=block_size,
            cpu_request=cpu_request,
            mem_request=mem_request,
            cpu_limit=cpu_limit,
            mem_limit=mem_limit,
            fill_mode=fill_mode,
            base_yaml_path=base_yaml_path,
            pvc_name=pvc_name,
            sc_name=sc_name,
            storage=storage,
        )

        return fill_pool_job_obj

    def finalizer():
        """
        Delete created Jobs, Pods, PVCs, and Namespaces of the FillPoolJob objects.

        """
        for fill_pool_job_obj in fill_pool_job_objs:
            log.info(f"Cleanup the FillPoolJob object {fill_pool_job_obj.name}")
            fill_pool_job_obj.cleanup()

        timeout = 15
        log.info(f"Wait {timeout} seconds for any capacity changes to reflect")
        time.sleep(timeout)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture(scope="class")
def install_helm_class(request):
    return install_helm_fixture(request)


def install_helm_fixture(request):
    """
    Install Helm client
    """
    # Check if already installed
    try:
        exec_cmd("helm version")
        log.info("Helm client is already installed")
        return
    except FileNotFoundError:
        log.info("Helm client is not installed - installing it")

    def install():
        # Download the install script
        tmp_dir = tempfile.mkdtemp(prefix="helm_dir_")
        url = "https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3"
        exec_cmd(f"curl -fsSL -o {tmp_dir}/get_helm.sh {url}")

        # Make the script executable
        exec_cmd(f"chmod 700 {tmp_dir}/get_helm.sh")

        # Install Helm in a non-restricted directory for no-sudo installation
        bin_dir = os.path.expanduser("~/.local/bin")
        os.makedirs(bin_dir, exist_ok=True)
        os.environ["HELM_INSTALL_DIR"] = bin_dir
        exec_cmd(f"{tmp_dir}/get_helm.sh --no-sudo")

        # Verify the installation
        exec_cmd("helm version")
        log.info("Helm client installed successfully")

    def uninstall():
        helm_bin_path = exec_cmd("which helm").stdout.strip().decode("utf-8")
        exec_cmd(f"rm -rf {helm_bin_path}")

        # Verify the uninstallation
        try:
            exec_cmd("helm version")
            raise Exception("Helm client is still installed")
        except FileNotFoundError:
            log.info("Helm client uninstalled successfully")

    request.addfinalizer(uninstall)
    install()
    return


@pytest.fixture(scope="class")
def keda_class(request, install_helm_class):
    return keda_fixture(request)


def keda_fixture(request):
    """
    Install Keda, add a cleanup finalizer and return the KEDA object
    """
    keda = KEDA(
        workload_namespace=ocsci_config.ENV_DATA["cluster_namespace"],
    )
    request.addfinalizer(keda.cleanup)

    if not keda.is_installed():
        keda.install()
    else:
        log.info("KEDA is already installed, skipping installation")

    keda.setup_access_to_thanos_metrics()
    if not keda.can_read_thanos_metrics():
        raise UnexpectedBehaviour("KEDA setup to read Thanos metrics failed")

    return keda


@pytest.fixture(scope="function")
def iam_users_factory(request, mcg_obj, awscli_pod_session):
    return iam_users_factory_fixture(request, mcg_obj, awscli_pod_session)


def iam_users_factory_fixture(request, mcg_obj, awscli_pod_session):
    """
    Create an iam users factory. Calling this fixture creates iam users
    """
    created_iam_users_name_list = []

    def factory(num=1):
        """
        Args:
            num (int): Number of new iam users to be created

        Returns:
            list: list of created users names
        """
        for _ in range(num):
            random_name_part = "".join(
                secrets.choice(string.ascii_lowercase + string.digits) for _ in range(8)
            )
            new_user_name = f"iam_user_{random_name_part}"
            new_user_path = generate_random_iam_path()
            create_user_cmd = (
                f"create-user --user-name {new_user_name} --path {new_user_path}"
            )
            run_iam_command(mcg_obj, awscli_pod_session, create_user_cmd)
            created_iam_users_name_list.append(new_user_name)

        return created_iam_users_name_list

    def finalizer():
        """
        Deletes the created iam users
        """
        for user_name in created_iam_users_name_list:
            access_keys = get_user_access_keys(mcg_obj, awscli_pod_session, user_name)
            # Access keys should be deleted before the user deletion
            for key in access_keys:
                access_key_id = key["AccessKeyId"]
                delete_key_cmd = f"delete-access-key --user-name {user_name} --access-key-id {access_key_id}"
                run_iam_command(mcg_obj, awscli_pod_session, delete_key_cmd)

            # User policies should be deleted before the user deletion
            list_policies_cmd = f"list-user-policies --user-name {user_name}"
            list_policies_result = run_iam_command(
                mcg_obj, awscli_pod_session, list_policies_cmd
            )
            for policy_name in list_policies_result.get("PolicyNames", []):
                delete_policy_cmd = f"delete-user-policy --user-name {user_name} --policy-name {policy_name}"
                run_iam_command(mcg_obj, awscli_pod_session, delete_policy_cmd)

            delete_user_cmd = f"delete-user --user-name {user_name}"
            run_iam_command(mcg_obj, awscli_pod_session, delete_user_cmd)

    request.addfinalizer(finalizer)
    return factory


@pytest.fixture()
def aws_backingstore_with_toggleable_creds(
    request, cld_mgr, mcg_obj, cloud_uls_factory
):
    """
    Create an AWS S3 backingstore with dedicated IAM credentials
    that can be toggled on and off at runtime.

    Creates the full chain: S3 bucket (via cloud_uls_factory),
    dedicated IAM user with a bucket-scoped policy, access key,
    and backingstore (using --access-key/--secret-key, which
    auto-creates a K8s secret with ownerReferences).

    Returns:
        dict: backingstore (BackingStore), disable (callable) to
            revoke the IAM key, enable (callable) to restore it.

    """
    aws_obj = AWS()
    region = cld_mgr.aws_client.region
    created = {}

    def _cleanup():
        # If the test failed while creds were disabled, re-enable them so
        # NooBaa can reach the target bucket during backingstore deletion
        if "access_key_id" in created:
            try:
                aws_obj.update_access_key_status(
                    created["username"], created["access_key_id"], active=True
                )
            except Exception:
                log.warning("Failed to re-enable IAM access key before cleanup")
        if "backingstore" in created:
            try:
                created["backingstore"].delete()
            except Exception:
                log.warning(
                    f"Failed to delete backingstore {created['backingstore'].name}"
                )
        if "username" in created:
            try:
                aws_obj.delete_iam_user(created["username"])
            except Exception:
                log.warning(f"Failed to delete IAM user {created['username']}")

    request.addfinalizer(_cleanup)

    # 1. Create the S3 bucket via cloud_uls_factory (handles cleanup)
    uls_names = cloud_uls_factory({"aws": [(1, region)]})
    bucket_name = list(uls_names["aws"])[0]

    # 2. Create IAM user with a bucket-scoped inline policy
    username = create_unique_resource_name("ocs-ci-s3", "iam")
    aws_obj.create_iam_user(username)
    created["username"] = username

    # NooBaa requires s3:ListAllMyBuckets for CheckExternalConnection
    policy_name = f"{username}-s3"
    policy_document = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": "s3:*",
                    "Resource": [
                        f"arn:aws:s3:::{bucket_name}",
                        f"arn:aws:s3:::{bucket_name}/*",
                    ],
                },
                {
                    "Effect": "Allow",
                    "Action": "s3:ListAllMyBuckets",
                    "Resource": "arn:aws:s3:::*",
                },
            ],
        }
    )
    aws_obj.put_user_policy(username, policy_name, policy_document)

    # 3. Create access key
    response = aws_obj.create_access_key(username)
    key_data = response["AccessKey"]
    access_key_id = key_data["AccessKeyId"]
    created["access_key_id"] = access_key_id

    # AWS IAM is eventually consistent; new credentials may not be usable immediately
    log.info("Sleeping 60s for IAM credential propagation")
    time.sleep(60)

    # 4. Create backingstore (auto-creates a K8s secret via ownerReferences)
    bs_name = create_unique_resource_name("toggle-creds", "bs")
    mcg_obj.exec_mcg_cmd(
        f"backingstore create aws-s3 {bs_name} "
        f"--access-key {access_key_id} "
        f"--secret-key {key_data['SecretAccessKey']} "
        f"--target-bucket {bucket_name} "
        f"--region {region}",
        use_yes=True,
    )
    bs_obj = BackingStore(
        name=bs_name,
        method="cli",
        type="cloud",
        uls_name=bucket_name,
        mcg_obj=mcg_obj,
    )
    created["backingstore"] = bs_obj
    log.info(f"Created backingstore {bs_name}")

    return {
        "backingstore": bs_obj,
        "disable": lambda: aws_obj.update_access_key_status(
            username, access_key_id, active=False
        ),
        "enable": lambda: aws_obj.update_access_key_status(
            username, access_key_id, active=True
        ),
    }


@pytest.fixture()
def skip_on_hci_provider_client():
    """
    Skip the test at runtime when running on Fusion HCI provider+client
    setup. Uses a fixture instead of pytest.mark.skipif to avoid the
    eager-evaluation issue where config.clusters is not yet populated at
    module import time.
    """
    if (
        config.ENV_DATA["platform"].lower() in constants.HCI_PROVIDER_CLIENT_PLATFORMS
        and config.hci_provider_exist()
        and config.hci_client_exist()
    ):
        pytest.skip("Test will not run on Fusion HCI provider and Client clusters")


@pytest.fixture()
def nb_log_based_replication_setup(
    request,
    mcg_obj_session,
    awscli_pod_session,
    bucket_factory,
    add_env_vars_to_noobaa_core_class,
    enable_guaranteed_bucket_logging,
):
    """
    A factory fixture for setting up NooBaa-to-NooBaa log-based replication.

    On setup it enables guaranteed bucket logging and reduces the replicator,
    log-replicator and log-uploader delays, so the setup propagates quickly.

    The source data bucket, the logs bucket and the wrapping source bucket are all
    OBCs, and therefore owned by the operator account. This is required: both
    put_bucket_logging and the log-based replication policy check that the logs
    bucket, the data bucket and the source bucket share a single owner.

    The fixture is function-scoped because it builds on the function-scoped
    bucket_factory, which deletes everything the setup creates. The fixture's own
    finalizer runs before bucket_factory's and removes bucket logging from the data
    buckets, so they aren't deleted while they still point at the logs bucket.

    Returns:
        Callable: A factory that creates an independent setup per call, and can be
            called more than once per test.

    """
    enable_guaranteed_bucket_logging()
    one_minute_in_ms = 60 * 1000
    add_env_vars_to_noobaa_core_class(
        [
            (constants.BUCKET_LOG_UPLOADER_DELAY_PARAM, one_minute_in_ms),
            (constants.BUCKET_REPLICATOR_DELAY_PARAM, one_minute_in_ms),
            (constants.BUCKET_LOG_REPLICATOR_DELAY_PARAM, one_minute_in_ms),
        ]
    )

    blm = BucketLoggingManager(mcg_obj_session, awscli_pod_session)
    logged_source_buckets = []

    def factory(
        source_bucketclass_dict=None,
        logs_bucketclass_dict=None,
        target_bucketclass_dict=None,
        sync_deletions=True,
        logs_prefix="src-logs/",
    ):
        """
        Create a NooBaa-to-NooBaa log-based replication setup: a source data bucket,
        a bucket that wraps it via a self-ref-mcg namespacestore, a logs bucket and a
        target bucket, with bucket logging on the data bucket and a NooBaa log-based
        replication policy on the wrapping bucket.

        Args:
            source_bucketclass_dict (dict|None): A bucketclass dict (as accepted by
                bucket_factory) for the source data bucket. The only hard requirement
                is that it is an OBC, so it is operator-owned and its owner matches the
                logs and wrapping buckets; the backing type (backingstore or
                namespacestore) is not constrained by the ownership checks, though only
                backingstore-backed data buckets have been exercised so far. When None,
                a plain CLI OBC on the default backingstore is used.
            logs_bucketclass_dict (dict|None): A bucketclass dict for the logs bucket,
                which must be a backingstore-backed OBC. When None, a plain CLI OBC on
                the default backingstore is used.
            target_bucketclass_dict (dict|None): A bucketclass dict for the target
                bucket. When None, an OC bucket on the default bucketclass is used.
            sync_deletions (bool): Whether to enable deletion-sync on the replication rule.
            logs_prefix (str): Prefix of the log objects, used both in the bucket
                logging config and in the replication policy.

        Returns:
            NbToNbLogReplicationSetup: The created setup.

        """
        data_bucket = (
            bucket_factory(interface="CLI")[0]
            if source_bucketclass_dict is None
            else bucket_factory(bucketclass=source_bucketclass_dict)[0]
        )
        logs_bucket = (
            bucket_factory(interface="CLI")[0]
            if logs_bucketclass_dict is None
            else bucket_factory(bucketclass=logs_bucketclass_dict)[0]
        )
        target_bucket = (
            bucket_factory(interface="OC")[0]
            if target_bucketclass_dict is None
            else bucket_factory(bucketclass=target_bucketclass_dict)[0]
        )

        # Enable bucket logging on the data bucket - the one that receives the
        # writes - pointing it at the logs bucket.
        blm.put_bucket_logging(data_bucket.name, logs_bucket.name, prefix=logs_prefix)
        logged_source_buckets.append(data_bucket.name)

        # The replication policy is set on the wrapping bucket, which is created over
        # a self-ref-mcg namespacestore that targets the data bucket.
        replication_policy = NoobaaLogBasedReplicationPolicy(
            destination_bucket=target_bucket.name,
            sync_deletions=sync_deletions,
            logs_bucket=logs_bucket.name,
            logs_location_prefix=logs_prefix,
        )
        source_ns_bucket = bucket_factory(
            bucketclass={
                "interface": "OC",
                "namespace_policy_dict": {
                    "type": "Single",
                    "namespacestore_dict": {
                        constants.SELF_REF_MCG_PLATFORM: [(1, data_bucket.name)]
                    },
                },
            },
            replication_policy=replication_policy,
        )[0]

        return NbToNbLogReplicationSetup(
            data_bucket.name, source_ns_bucket, logs_bucket, target_bucket
        )

    def finalizer():
        for source_bucket_name in logged_source_buckets:
            blm.remove_bucket_logging(source_bucket_name)

    request.addfinalizer(finalizer)

    return factory
