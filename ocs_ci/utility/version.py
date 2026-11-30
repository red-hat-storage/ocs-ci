# -*- coding: utf8 -*-
"""
Module for version related util functions.
"""
import logging
import re
import requests
from semantic_version import Version
import yaml
import json

from ocs_ci.framework import Config, config
from ocs_ci.ocs import defaults
from ocs_ci.ocs.exceptions import (
    UnexpectedBehaviour,
    WrongVersionExpression,
    UnsupportedPlatformVersionError,
)
from ocs_ci.ocs import constants
from ocs_ci.utility.retry import retry

log = logging.getLogger(__name__)


def get_semantic_version(
    version, only_major_minor=False, ignore_pre_release=False, only_major=False
):
    """
    Returning semantic version from provided version as string.

    Args:
        version (str): String version (e.g. 4.6)
        only_major_minor (bool): If True, only major and minor will be parsed.
        ignore_pre_release (bool): If True, the pre release version will be ignored
        only_major(bool): If True, only major will be parsed.

    Returns:
       semantic_version.base.Version: Object of semantic version.

    """
    version = Version.coerce(version)
    if only_major:
        version.minor = None
        version.patch = None
        version.prerelease = None
    elif only_major_minor:
        version.patch = None
        version.prerelease = None
        version.build = None
        version.partial = None
    elif ignore_pre_release:
        version.prerelease = None
    return version


# Version constants
VERSION_4_2 = get_semantic_version("4.2", True)
VERSION_4_3 = get_semantic_version("4.3", True)
VERSION_4_4 = get_semantic_version("4.4", True)
VERSION_4_5 = get_semantic_version("4.5", True)
VERSION_4_6 = get_semantic_version("4.6", True)
VERSION_4_7 = get_semantic_version("4.7", True)
VERSION_4_8 = get_semantic_version("4.8", True)
VERSION_4_9 = get_semantic_version("4.9", True)
VERSION_4_10 = get_semantic_version("4.10", True)
VERSION_4_11 = get_semantic_version("4.11", True)
VERSION_4_12 = get_semantic_version("4.12", True)
VERSION_4_13 = get_semantic_version("4.13", True)
VERSION_4_14 = get_semantic_version("4.14", True)
VERSION_4_15 = get_semantic_version("4.15", True)
VERSION_4_16 = get_semantic_version("4.16", True)
VERSION_4_17 = get_semantic_version("4.17", True)
VERSION_4_18 = get_semantic_version("4.18", True)
VERSION_4_19 = get_semantic_version("4.19", True)
VERSION_4_20 = get_semantic_version("4.20", True)
VERSION_4_21 = get_semantic_version("4.21", True)
VERSION_4_22 = get_semantic_version("4.22", True)
VERSION_4_23 = get_semantic_version("4.23", True)
VERSION_5_0 = get_semantic_version("5.0", True)
VERSION_5_1 = get_semantic_version("5.1", True)

# Fusion version constants
VERSION_2_11 = get_semantic_version("2.11", True)
VERSION_2_12 = get_semantic_version("2.12", True)


def get_semantic_ocs_version_from_config(cluster_config=None):
    """
    Returning OCS semantic version from config.

    Returns:
       semantic_version.base.Version: Object of semantic version for OCS.
       cluster_config (MultiClusterConfig): config related to specific cluster in case of multicluster

    """
    if not cluster_config:
        cluster_config = config
    return get_semantic_version(cluster_config.ENV_DATA["ocs_version"], True)


def get_odf_image_namespace(ocs_version=None):
    """
    Returning the container image namespace used by ODF builds.

    ODF images are published under a namespace derived from the ODF major
    version - ODF 4.y.z builds use odf4 (e.g.
    registry.redhat.io/odf4/odf-cli-rhel9 and
    quay.io/rhceph-dev/odf4-odf-cli-rhel9), ODF 5.y.z builds use odf5.

    Args:
        ocs_version (semantic_version.base.Version): ODF version to get the
            namespace for. If not provided, the version from config is used.

    Returns:
        str: ODF container image namespace (e.g. "odf4" or "odf5")

    """
    if not ocs_version:
        ocs_version = get_semantic_ocs_version_from_config()
    return f"odf{ocs_version.major}"


def get_semantic_ocp_version_from_config():
    """
    Returning OCP semantic version from config.

    Returns:
       semantic_version.base.Version: Object of semantic version for OCP.

    """
    return get_semantic_version(config.DEPLOYMENT["installer_version"], True)


def get_ocp_version(seperator=None):
    """
    *The deprecated form of 'get current ocp version'*
    Use ocs_ci/utility/version.py:get_semantic_ocp_version_from_config()

    Get current ocp version

    Args:
        seperator (str): String that would seperate major and
            minor version nubers

    Returns:
        string : If seperator is 'None', version string will be returned as is
            eg: '4.2', '4.3'.
            If seperator is provided then '.' in the version string would be
            replaced by seperator and resulting string will be returned.
            eg: If seperator is '_' then string returned would be '4_2'

    """
    # importing here to avoid circular import
    from ocs_ci.utility.utils import run_cmd

    char = seperator if seperator else "."
    raw_version = config.DEPLOYMENT["installer_version"]
    if config.ENV_DATA.get("skip_ocp_deployment"):
        try:
            raw_version = json.loads(run_cmd("oc version -o json"))["openshiftVersion"]
        except KeyError:
            if (
                config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
                and config.ENV_DATA["deployment_type"] == "managed"
            ) or config.ENV_DATA["platform"] == constants.ROSA_HCP_PLATFORM:
                # In IBM ROKS, there is some issue that openshiftVersion is not available
                # after fresh deployment. As W/A we are taking the version from config only if not found.
                # UPD:
                # seems like ROSA HCP takes more time to propagate version to clusterversion on fresh deployments
                log.warning(
                    "openshiftVersion key not found! Taking OCP version from config."
                )
            else:
                raise
    version = Version.coerce(raw_version)
    return char.join([str(version.major), str(version.minor)])


@retry(
    (requests.exceptions.RequestException, json.JSONDecodeError),
    tries=6,
    delay=10,
    backoff=2,
)
def get_ocp_ga_version(channel):
    """
    Retrieve the latest GA version for the given OCP channel.

    This function queries the Red Hat OpenShift upgrade graph API to find
    the latest GA version. It includes retry logic to handle transient
    network issues and API timeouts.

    Args:
        channel (str): the OCP version channel to retrieve GA version for

    Returns:
        str: latest GA version for the provided channel.
            An empty string is returned if no version exists or if all retries fail.

    Raises:
        requests.exceptions.RequestException: if the HTTP request fails after all retries
        json.JSONDecodeError: if the response is not valid JSON after all retries
    """
    log.debug("Retrieving GA version for channel: %s", channel)
    url = "https://api.openshift.com/api/upgrades_info/v1/graph"
    headers = {"Accept": "application/json"}
    payload = {"channel": f"stable-{channel}"}

    try:
        r = requests.get(url, headers=headers, params=payload, timeout=120)
        r.raise_for_status()
        nodes = r.json()["nodes"]
    except requests.exceptions.HTTPError as http_err:
        log.error(
            f"HTTP error {r.status_code} when retrieving GA version for channel {channel}: {http_err}"
        )
        raise
    except requests.exceptions.Timeout as timeout_err:
        log.error(
            f"Timeout when retrieving GA version for channel {channel}: {timeout_err}"
        )
        raise
    except requests.exceptions.RequestException as req_err:
        log.error(
            f"Request error when retrieving GA version for channel {channel}: {req_err}"
        )
        raise
    except json.JSONDecodeError as json_err:
        log.error(
            f"Invalid JSON response when retrieving GA version for channel {channel}. "
            f"Response status: {r.status_code}, Response text: {r.text[:200]}, Error: {json_err}"
        )
        raise

    if nodes:
        versions = [node["version"] for node in nodes]
        versions.sort()
        ga_version = versions[-1]
        log.debug("Found GA version: %s", ga_version)
        return ga_version
    log.debug("No GA version found")
    return ""


def get_semantic_ocp_running_version(separator=None):
    """
    Returning running OCP semantic version from cluster.

    Args:
        separator (str): String that would separate major and
            minor version numbers

    Returns:
       semantic_version.base.Version: Object of semantic version for OCP.

    """
    # Importing here to avoid circular import
    from ocs_ci.utility.utils import get_running_ocp_version

    return get_semantic_version(get_running_ocp_version(separator), True)


def get_ocs_version_from_csv(only_major_minor=False, ignore_pre_release=False):
    """
    Returns semantic OCS Version from the CSV (ODF if version >= 4.9, OCS otherwise)

    Args:
        only_major_minor (bool): If True, only major and minor will be parsed.
        ignore_pre_release (bool): If True, the pre release version will be ignored

    Returns:
        semantic_version.base.Version: Object of semantic version for OCS.

    """
    # Import ocp here to avoid circular dependency issue
    from ocs_ci.ocs import ocp

    initial_index = config.cluster_ctx.MULTICLUSTER["multicluster_index"]
    if config.ENV_DATA.get("cluster_type").lower() == constants.HCI_CLIENT:
        context_to_switch = config.get_provider_index()
        config.switch_ctx(context_to_switch)
    csvs = ocp.OCP(
        namespace=config.ENV_DATA["cluster_namespace"], kind="", resource_name="csv"
    )
    if get_semantic_ocs_version_from_config() >= VERSION_4_9:
        operator_name = defaults.ODF_OPERATOR_NAME
    else:
        operator_name = defaults.OCS_OPERATOR_NAME
    for item in csvs.get()["items"]:
        if item["metadata"]["name"].startswith(operator_name):
            config.switch_ctx(initial_index)
            return get_semantic_version(
                item["spec"]["version"], only_major_minor, ignore_pre_release
            )


def get_installed_odf_version(cluster_config: Config | None = None) -> Version | None:
    """Return the installed ODF major and minor version, or None if no ODF CSV exists."""
    from ocs_ci.ocs.ocp import OCP
    from ocs_ci.ocs.resources.csv import CSV

    cluster_config = cluster_config or config.cluster_ctx
    namespace = cluster_config.ENV_DATA["cluster_namespace"]
    kubeconfig = cluster_config.RUN.get("kubeconfig") or ""
    csv_resource = CSV(namespace=namespace, cluster_kubeconfig=kubeconfig)
    operator_csvs = {
        item["metadata"]["name"]: item
        for item in csv_resource.get(cluster_config=cluster_config)["items"]
        if item["metadata"]["name"].startswith(f"{defaults.ODF_OPERATOR_NAME}.")
    }
    if not operator_csvs:
        return None

    succeeded_csvs = {
        name: item
        for name, item in operator_csvs.items()
        if item.get("status", {}).get("phase") == constants.STATUS_SUCCEED
    }
    if not succeeded_csvs:
        phases = ", ".join(
            f"{name}={item.get('status', {}).get('phase') or 'Unknown'}"
            for name, item in operator_csvs.items()
        )
        raise UnexpectedBehaviour(f"No ODF CSV in {namespace} has succeeded: {phases}")

    if len(succeeded_csvs) == 1:
        csv = next(iter(succeeded_csvs.values()))
        return get_semantic_version(csv["spec"]["version"], only_major_minor=True)

    subscriptions = OCP(
        kind=constants.SUBSCRIPTION_WITH_ACM,
        namespace=namespace,
        cluster_kubeconfig=kubeconfig,
    )
    installed_csvs = {
        item.get("status", {}).get("installedCSV")
        for item in subscriptions.get(cluster_config=cluster_config)["items"]
        if item["spec"]["name"] == defaults.ODF_OPERATOR_NAME
    }
    matching_csvs = succeeded_csvs.keys() & installed_csvs
    if len(matching_csvs) != 1:
        raise UnexpectedBehaviour(
            f"Cannot identify the installed ODF CSV in {namespace}. "
            f"Succeeded CSVs: {', '.join(succeeded_csvs)}"
        )
    csv = succeeded_csvs[matching_csvs.pop()]
    return get_semantic_version(csv["spec"]["version"], only_major_minor=True)


def compare_versions(expression):
    """
    Evaluate version comparison expression

    Args:
        expression (str): expression string like '4.11>=4.2',
            supported operators are: >,<,=>,=<,==,!=

    Returns:
        Boolean: evaluated comparison expression

    """
    pattern = r" *([\d.]+) *([=!<>]{1,2}) *([\d.]+) *"
    m = re.fullmatch(pattern, expression)
    if not m:
        raise WrongVersionExpression(
            f"Expression '{expression}' doesn't match pattern '{pattern}'."
        )
    v1, op, v2 = m.groups()
    return eval(f"get_semantic_version(v1, True){op}get_semantic_version(v2, True)")


def get_previous_version(version, count=1):
    """
    Fetches the nth previous version

    Args:
        version (str): Version ( eg: 4.16, 4.16.0-0.nightly-2024-06-25-194629)
        count (int): previous version count. if count is 1, it will get 1st previous version.
            if count is 2, it will get 2nd previous version.

    Returns:
        str: Previous version ( returns only major and minor version, eg: 4.15 )

    """
    version = get_semantic_version(version, only_major_minor=True)
    new_minor = version.minor - count
    previous_version = f"{version.major}.{new_minor}"
    return previous_version


def get_dr_hub_operator_version(namespace=constants.OPENSHIFT_NAMESPACE):
    """
    Get DR Hub Operator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix(
        constants.ACM_ODR_HUB_OPERATOR_RESOURCE, namespace=namespace
    )
    for csv in csv_list:
        if constants.ACM_ODR_HUB_OPERATOR_RESOURCE in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_dr_cluster_operator_version(namespace=constants.OPENSHIFT_NAMESPACE):
    """
    Get DR Cluster Operator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix("odr-cluster-operator", namespace=namespace)
    for csv in csv_list:
        if "odr-cluster-operator" in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_odf_multicluster_orchestrator_version(namespace=constants.ACM_HUB_NAMESPACE):
    """
    Get ODF Multicluster Orchestrator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix(
        constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
        namespace=namespace,
    )
    for csv in csv_list:
        if (
            constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE
            in csv["metadata"]["name"]
        ):
            # extract version string
            return csv["spec"]["version"]


def get_ocp_gitops_operator_version(namespace=constants.OPENSHIFT_NAMESPACE):
    """
    Get OCP Gitops Operator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix(
        constants.GITOPS_OPERATOR_NAME, namespace=namespace
    )
    for csv in csv_list:
        if constants.GITOPS_OPERATOR_NAME in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_submariner_operator_version(namespace=constants.SUBMARINER_OPERATOR_NAMESPACE):
    """
    Get Submariner Operator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix("submariner", namespace=namespace)
    for csv in csv_list:
        if "submariner" in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_volsync_operator_version(namespace=constants.SUBMARINER_OPERATOR_NAMESPACE):
    """
    Get VolSync Operator Version

    Returns:
        str: returns version string

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix("volsync", namespace=namespace)
    for csv in csv_list:
        if "volsync" in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_ocp_versions_rosa(yaml_format=False, hosted_cp=False):
    """
    Get the list of available versions for ROSA.

    Args:
        yaml_format (bool): Use yaml output from rosa command and parse it as yaml.
        hosted_cp (bool): List versions for ROSA Hosted Control Plane (HCP) clusters.

    Returns:
        str: a list of available versions for ROSA in string format
    """
    from ocs_ci.utility.utils import exec_cmd

    yaml_arg = "-o yaml" if yaml_format else ""
    hosted_cp_arg = "--hosted-cp" if hosted_cp else ""

    cmd = f"rosa list versions {yaml_arg} {hosted_cp_arg}".strip()
    output = exec_cmd(cmd, timeout=1800).stdout.decode()
    if yaml_format:
        return yaml.safe_load(output)
    else:
        return output


def ocp_version_available_on_rosa(version):
    """
    Check if requested version is available on ROSA for upgrade

    Args:
        version (str): OCP version in format `x.y.z`

    Returns:
        bool: True if version is supported, False otherwise
    """
    output = get_ocp_versions_rosa()
    return True if version in output else False


def get_next_ocp_version_rosa(version):
    """
    Get the next available minor version for ROSA.

    Args:
        version (str): OCP version in format `x.y.z`

    Returns:
        str: Next available version for ROSA

    """
    # This should return a list of versions in `x.y.z` format in string representation
    output = get_ocp_versions_rosa()

    current_version = Version(version)
    next_version = None

    for line in output.splitlines():
        try:
            available_version = Version(line.split()[0])
            if available_version > current_version:
                next_version = available_version
                break
        except ValueError:
            # Skipping invalid version
            pass

    if next_version is None:
        raise UnsupportedPlatformVersionError(
            f"Could not find any next version after {version} available for ROSA"
        )

    return str(next_version)


def get_latest_rosa_ocp_version(version, hosted_cp=False):
    """
    Returns latest z-stream version available for ROSA.

    Args:
        version (str): OCP version in format `x.y`
        hosted_cp (bool): Check versions for ROSA Hosted Control Plane (HCP) clusters.

    Returns:
        str: Latest available z-stream version

    """
    output = get_ocp_versions_rosa(hosted_cp=hosted_cp)
    rosa_version = None
    for line in output.splitlines():
        match = re.search(f"^{version}\\.(\\d+) ", line)
        if match:
            rosa_version = match.group(0).rstrip()
            break
    if rosa_version is None:
        cluster_type = "ROSA HCP" if hosted_cp else "ROSA"
        error_msg = (
            f"Could not find any version of {version} available for {cluster_type}. "
            f"Try providing an older version of OCP with --ocp-version. "
            f"Latest OCP versions available for {cluster_type} are: \n"
        )
        for i in range(3):
            error_msg += f"{output.splitlines()[i + 1]}"
        raise UnsupportedPlatformVersionError(error_msg)
    return rosa_version


def drop_z_version(version_str):
    """
    Drops the z (patch) version from a semantic version string.

    Args:
        version_str (str): Version string in the format `x.y.z` or `x.y`

    Returns:
        str: Version string in the format `x.y`
    """
    version = Version.coerce(version_str)
    return f"{version.major}.{version.minor}"


def get_running_odf_version():
    """
    Get current running ODF version

    Returns:
        string: ODF version

    """
    # Importing here to avoid circular imports
    from ocs_ci.ocs.resources import csv

    namespace = config.ENV_DATA["cluster_namespace"]
    odf_csv = csv.get_csvs_start_with_prefix(
        csv_prefix=defaults.ODF_OPERATOR_NAME, namespace=namespace
    )
    odf_full_version = odf_csv[0]["metadata"]["labels"]["full_version"]
    log.info(f"ODF full version is {odf_full_version}")
    return odf_full_version


def get_running_odf_client_version():
    """
    Get current running ODF Client version

    Returns:
        string: ODF Client version
    """
    odf_client_csv = []
    from ocs_ci.ocs.resources import csv
    from ocs_ci.ocs.ocp import OCP

    namespace = config.ENV_DATA["cluster_namespace"]
    try:
        odf_client_csv = csv.get_csvs_start_with_prefix(
            defaults.ODF_CLIENT_OPERATOR, namespace=namespace
        )
    except Exception as e:
        # try second time to search ns. On Client clusters we usually have storage ns "openshift-storage"
        if "not found" in str(e):
            ns_data = OCP(kind=constants.NAMESPACE).get().get("items", [])
            ns_list = [
                ns["metadata"]["name"]
                for ns in ns_data
                if ns["metadata"]["name"].startswith(namespace)
            ]
            odf_client_csv = csv.get_csvs_start_with_prefix(
                defaults.ODF_CLIENT_OPERATOR, namespace=ns_list.pop()
            )

    odf_client_full_version = odf_client_csv[0]["metadata"]["labels"]["full_version"]
    log.info(f"ODF Client full version is {odf_client_full_version}")
    return odf_client_full_version


def get_semantic_running_odf_version():
    """
    Get current running ODF semantic version

    Returns:
        semantic_version.base.Version: Object of semantic ODF running version.

    """
    odf_full_version = get_running_odf_version()
    odf_version = get_semantic_version(version=odf_full_version)
    return odf_version


def extract_version_from_csv_name(csv_name):
    """
    Extract version string from CSV name.

    Args:
        csv_name (str): CSV name in the format 'ocs-operator.v<version>-<suffix>'
                       or 'odf-operator.v<version>-<suffix>'
                       Example: 'ocs-operator.v4.21.2-rhodf' or 'odf-operator.v4.22.0-rhodf'

    Returns:
        str: Version string (e.g., '4.21.2')

    Raises:
        IndexError: If CSV name format doesn't match expected pattern
        ValueError: If version cannot be extracted from CSV name

    """
    # CSV format: ocs-operator.v<version>-<suffix> or odf-operator.v<version>-<suffix>
    # Extract the version part between 'v' and the last '-'
    version_part = csv_name.split(".v")[1].rsplit("-", 1)[0]
    return version_part
