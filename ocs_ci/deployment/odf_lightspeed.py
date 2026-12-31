"""Deploy IBM Granite and OpenShift Lightspeed on an existing ODF cluster."""

import argparse
import base64
import json
import logging
import re
import secrets
import subprocess
from pathlib import Path

from kubernetes.utils.quantity import parse_quantity

from ocs_ci.framework import config
from ocs_ci.helpers.helpers import apply_manifest, create_pvc, create_resource
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import ConfigurationError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.csv import CSV
from ocs_ci.ocs.resources.install_plan import InstallPlan
from ocs_ci.utility import templating
from ocs_ci.utility.utils import exec_cmd

TEMPLATE_DIR = Path(constants.TEMPLATE_DIR) / "odf-lightspeed"
GRANITE_NAMESPACE = "granite-qe"
LIGHTSPEED_NAMESPACE = "openshift-lightspeed"
GRANITE_API_SECRET = "granite-qe-api"


def ensure_namespace(namespace):
    """Create the namespace only if OpenShift confirms it is absent."""
    namespaces = OCP(kind=constants.NAMESPACE)
    if not namespaces.exec_oc_cmd(
        f"get namespace {namespace} --ignore-not-found -o name"
    ):
        exec_cmd(["oc", "create", "namespace", namespace])


def prepare_lightspeed_namespace():
    """Ensure Lightspeed has one OperatorGroup targeting its own namespace."""
    namespace = LIGHTSPEED_NAMESPACE
    ensure_namespace(namespace)
    groups = OCP(kind=constants.OPERATOR_GROUP, namespace=namespace)
    existing = groups.get()["items"]
    if existing:
        targets = existing[0].get("spec", {}).get("targetNamespaces")
        if len(existing) != 1 or targets != [namespace]:
            raise ConfigurationError(f"Incompatible OperatorGroup in {namespace}")
        return

    create_resource(
        apiVersion="operators.coreos.com/v1",
        kind=constants.OPERATOR_GROUP,
        metadata={"name": namespace, "namespace": namespace},
        spec={"targetNamespaces": [namespace]},
    )


def install_lightspeed_operator():
    """Install Lightspeed or wait for its installed version without upgrading it."""
    prepare_lightspeed_namespace()
    namespace = LIGHTSPEED_NAMESPACE
    package = "lightspeed-operator"
    subs = OCP(kind="subscriptions.operators.coreos.com", namespace=namespace)
    matches = [s for s in subs.get()["items"] if s["spec"]["name"] == package]
    if len(matches) > 1:
        raise ConfigurationError(f"Multiple {package} subscriptions in {namespace}")
    if matches:
        name = matches[0]["metadata"]["name"]
        status = matches[0].get("status", {})
    else:
        name = package
        status = {}
        create_resource(
            apiVersion="operators.coreos.com/v1alpha1",
            kind=constants.SUBSCRIPTION,
            metadata={"name": name, "namespace": namespace},
            spec={
                "name": package,
                "channel": constants.STABLE,
                "source": constants.OPERATOR_CATALOG_SOURCE_NAME,
                "sourceNamespace": constants.MARKETPLACE_NAMESPACE,
                "installPlanApproval": "Manual",
            },
        )

    if not status.get("installedCSV"):
        exec_cmd(
            f"oc wait -n {namespace} {subs.kind}/{name} "
            "--for=jsonpath={.status.installPlanRef.name} --timeout=300s"
        )
        status = subs.get(resource_name=name)["status"]
    csv_name = status.get("installedCSV")
    if not csv_name:
        csv_name = status["currentCSV"]
        plan = InstallPlan(
            resource_name=status["installPlanRef"]["name"], namespace=namespace
        )
        spec = plan.get()["spec"]
        if not spec["approved"]:
            if spec["clusterServiceVersionNames"] != [csv_name]:
                raise ConfigurationError(f"Unexpected install plan for {csv_name}")
            plan.approve()

    csv = CSV(resource_name=csv_name, namespace=namespace)
    csv.wait_for_phase(constants.SUCCEEDED, timeout=600)


def prepare_granite_infrastructure(storage_class=constants.DEFAULT_STORAGECLASS_RBD):
    """Create Granite resources and reuse only compatible model volumes."""
    service = templating.load_yaml(str(TEMPLATE_DIR / "granite-service.yaml"))
    namespace = service["metadata"]["namespace"]
    ensure_namespace(namespace)

    size = "5Gi"
    pvc = OCP(kind=constants.PVC, namespace=namespace, resource_name="granite-model")
    claim = pvc.exec_oc_cmd(f"get pvc {pvc.resource_name} --ignore-not-found -o yaml")
    if claim:
        spec = claim["spec"]
        actual_class = spec.get("storageClassName")
        capacity = claim.get("status", {}).get("capacity", {}).get("storage")
        actual_size = capacity or spec["resources"]["requests"]["storage"]
        too_small = parse_quantity(actual_size) < parse_quantity(size)
        if actual_class != storage_class or too_small:
            raise ConfigurationError(
                f"PVC {namespace}/{pvc.resource_name} requires {storage_class} "
                f"and at least {size}, found {actual_class} and {actual_size}"
            )
    else:
        resource = f"{constants.STORAGECLASS}/{storage_class}"
        result = exec_cmd(["oc", "get", resource, "--ignore-not-found", "-o", "name"])
        if not result.stdout.strip():
            raise ConfigurationError(f"Storage class {storage_class!r} does not exist")
        create_pvc(
            sc_name=storage_class,
            pvc_name=pvc.resource_name,
            namespace=namespace,
            size=size,
        )

    policy = templating.load_yaml(str(TEMPLATE_DIR / "network-policy.yaml"))
    apply_manifest(policy)
    apply_manifest(service)


def prepare_granite_credentials():
    """Reuse a matching token and create only missing Granite API Secrets."""
    token = None
    missing = []
    for namespace in (GRANITE_NAMESPACE, LIGHTSPEED_NAMESPACE):
        # exec_cmd logs stdout at DEBUG, including Secret data.
        raw = subprocess.check_output(
            [
                "oc",
                "--kubeconfig",
                config.RUN["kubeconfig"],
                "get",
                "secret",
                GRANITE_API_SECRET,
                "-n",
                namespace,
                "--ignore-not-found",
                "-o",
                "json",
            ],
            timeout=60,
        )
        if not raw:
            missing.append(namespace)
            continue

        encoded = json.loads(raw).get("data", {}).get("apitoken", "")
        current = base64.b64decode(encoded).decode()
        if not current.strip():
            raise ConfigurationError(
                f"Missing apitoken in {namespace}/{GRANITE_API_SECRET}"
            )
        if token is not None and current != token:
            raise ConfigurationError("Granite and Lightspeed API tokens differ")
        token = current

    token = token or secrets.token_hex(32)
    for namespace in missing:
        exec_cmd(
            f"oc create secret generic {GRANITE_API_SECRET} -n {namespace} "
            "--from-file=apitoken=/dev/stdin",
            input=token.encode(),
            secrets=[token],
        )


def prepare_lightspeed_ca(name):
    """Create the Lightspeed ConfigMap and wait for the OpenShift service CA."""
    cm_obj = OCP(kind=constants.CONFIGMAP, namespace=LIGHTSPEED_NAMESPACE)
    existing = cm_obj.exec_oc_cmd(f"get configmap {name} --ignore-not-found -o yaml")
    annotation = "service.beta.openshift.io/inject-cabundle"
    if not existing:
        create_resource(
            apiVersion="v1",
            kind=constants.CONFIGMAP,
            metadata={
                "name": name,
                "namespace": LIGHTSPEED_NAMESPACE,
                "annotations": {annotation: "true"},
            },
        )
    elif existing["metadata"].get("annotations", {}).get(annotation) != "true":
        raise ConfigurationError(f"ConfigMap {name} is not a service CA bundle")

    exec_cmd(
        f"oc wait configmap/{name} -n {LIGHTSPEED_NAMESPACE} "
        r"--for='jsonpath={.data.service-ca\.crt}' --timeout=60s"
    )


def deploy_granite_server():
    """Apply the Granite deployment and wait for its rollout to finish."""
    deployment = templating.generate_yaml_from_jinja2_template_with_data(
        TEMPLATE_DIR / "granite-deployment.yaml.j2",
        granite_download_image=constants.GRANITE_DOWNLOAD_IMAGE,
        granite_model_url=constants.GRANITE_MODEL_URL,
        granite_model_sha256=constants.GRANITE_MODEL_SHA256,
        granite_server_image=constants.GRANITE_SERVER_IMAGE,
        granite_model_name=constants.GRANITE_MODEL_NAME,
        granite_context_window=constants.GRANITE_CONTEXT_WINDOW,
    )
    apply_manifest(deployment)
    metadata = deployment["metadata"]
    exec_cmd(
        f"oc rollout status deployment/{metadata['name']} "
        f"-n {metadata['namespace']}",
        timeout=900,
    )


def lightspeed_image_repository(image):
    """Return the registry and repository of a tagged or digest-pinned image."""
    host_label = r"[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?"
    component = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
    match = re.fullmatch(
        rf"(?P<repo>{host_label}(?:\.{host_label})*(?::[0-9]+)?(?:/{component})+)"
        r"(?::[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}|@sha256:[a-f0-9]{64})",
        image if isinstance(image, str) else "",
    )
    if not match:
        raise ConfigurationError("Provide a tagged or digest-pinned Lightspeed image")
    return match["repo"]


def deploy_lightspeed(
    lightspeed_image, storage_class=constants.DEFAULT_STORAGECLASS_RBD
):
    """Deploy Granite and Lightspeed on the configured ODF cluster."""
    repository = lightspeed_image_repository(lightspeed_image)

    manifest = templating.generate_yaml_from_jinja2_template_with_data(
        TEMPLATE_DIR / "olsconfig.yaml.j2",
        lightspeed_image=lightspeed_image,
        granite_model_name=constants.GRANITE_MODEL_NAME,
        granite_context_window=constants.GRANITE_CONTEXT_WINDOW,
    )
    install_lightspeed_operator()
    ols = manifest["spec"]["ols"]
    resource = OCP(kind="OLSConfig", resource_name=manifest["metadata"]["name"])
    current = resource.exec_oc_cmd(
        f"get olsconfig {resource.resource_name} --ignore-not-found -o yaml"
    )
    if current:
        spec = current["spec"]
        sources = spec["ols"].get("rag") or []
        if (
            spec["ols"]["defaultProvider"] != ols["defaultProvider"]
            or spec["llm"]["providers"] != manifest["spec"]["llm"]["providers"]
            or len(sources) > 1
            or (
                sources
                and lightspeed_image_repository(sources[0].get("image")) != repository
            )
        ):
            raise ConfigurationError("Conflicting Lightspeed provider or RAG sources")

    prepare_granite_infrastructure(storage_class)
    prepare_granite_credentials()
    deploy_granite_server()
    prepare_lightspeed_ca(ols["additionalCAConfigMapRef"]["name"])
    apply_manifest(manifest)
    exec_cmd(
        f"oc wait olsconfig/{resource.resource_name} --for=condition=ApiReady "
        "--for=condition=ConsolePluginReady --timeout=600s",
        timeout=630,
    )


def main(argv=None):
    """Run the optional deployment against an existing cluster."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster-path", required=True, type=Path)
    parser.add_argument("--lightspeed-image", required=True)
    parser.add_argument("--storage-class", default=constants.DEFAULT_STORAGECLASS_RBD)
    args = parser.parse_args(argv)

    cluster_path = args.cluster_path.expanduser().resolve()
    kubeconfig = cluster_path / config.RUN["kubeconfig_location"]
    if not kubeconfig.is_file():
        parser.error(f"Missing kubeconfig: {kubeconfig}")

    logging.basicConfig(level=logging.INFO, format=constants.LOG_FORMAT)
    config.ENV_DATA["cluster_path"] = str(cluster_path)
    config.RUN["kubeconfig"] = str(kubeconfig)
    deploy_lightspeed(args.lightspeed_image, args.storage_class)


if __name__ == "__main__":
    main()
