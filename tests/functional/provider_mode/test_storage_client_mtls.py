"""
mTLS certificate tests for ODF provider/client storage connections.

Covers:
  TC1 - Internal-mode: base internal StorageConsumer is Connected with no cert alert
  TC3 - Upgrade compatibility: clients without cert fields still connect after ODF 5.1 upgrade
  TC4 - Upgrade alert: StorageConsumerClientCertNotConfigured fires on provider only
  TC5 - Certificate isolation: each StorageConsumer enforces its own cert independently,
        verified across two HCP clients with separate mTLS materials

mTLS field presence on StorageConsumer (provider) and StorageClient (client) post-creation
is validated in the regression suite:
  - tests/cross_functional/system_test/multicluster/test_post_installation_state.py
      TestPostInstallationState.test_consumers_mtls_configured
  - tests/libtest/test_provider_create_hosted_cluster.py
      TestProviderHosted.test_storage_client_mtls_configured
"""

import base64
import logging
import threading

import pytest

from ocs_ci.deployment.helpers.hypershift_base import get_random_hosted_cluster_name
from ocs_ci.deployment.hub_spoke import (
    HostedODF,
    get_onboarding_token_from_secret,
)
from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    green_squad,
    hci_provider_required,
    polarion_id,
    skipif_ocs_version,
    tier1,
    tier2,
)
from ocs_ci.framework.testlib import ManageTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.storageconsumer import (
    create_storage_consumer_on_default_cluster,
    get_ready_storage_consumers,
)
from ocs_ci.utility.prometheus import PrometheusAPI, wait_for_alert_firing
from ocs_ci.utility.ssl_certs import (
    generate_client_mtls_material,
    get_provider_server_cert_sans,
    get_service_ca_certificate,
)
from ocs_ci.utility.utils import get_latest_release_version
from ocs_ci.utility.version import get_ocs_version_from_csv

log = logging.getLogger(__name__)

ALERT_CONSUMER_CERT_NOT_CONFIGURED = "StorageConsumerClientCertNotConfigured"
ALERT_CLIENT_CERT_NOT_CONFIGURED = "StorageClientCertNotConfigured"
ALERT_FIRE_TIMEOUT = 300


@green_squad
@skipif_ocs_version("<5.1")
@hci_provider_required
class TestMTLSFunctionality(ManageTest):
    """
    Functional mTLS tests for provider/client storage connections.

    TC1 - base internal-mode client is Connected with no cert alert
    TC2 - mTLS gRPC connection with user-supplied certs via a new HCP client
    TC5 - certificate isolation: two HCP clients with separate certs cannot cross-validate
    """

    @pytest.fixture(autouse=True)
    def save_ctx(self):
        self.orig_index = config.cur_index

    @pytest.fixture(autouse=True)
    def restore_ctx(self, request):
        def _restore():
            config.switch_ctx(self.orig_index)

        request.addfinalizer(_restore)

    # --- TC1 ---

    @tier1
    @polarion_id("OCS-xxxx")
    def test_internal_mode_cert_auto_generated(self):
        """
        Validate the internal StorageConsumer (base client — the provider cluster itself):
          - its StorageClient is in Connected phase on the provider cluster
          - no StorageConsumerClientCertNotConfigured alert is firing for it on the provider

        The 'internal' StorageConsumer is auto-created by ocs-operator when ODF is deployed
        in provider mode. Its cert fields should be auto-populated without user intervention.
        """
        internal_consumer_name = "internal"

        with config.RunWithProviderConfigContextIfAvailable():
            provider_ns = config.ENV_DATA["cluster_namespace"]

            # Verify internal StorageConsumer exists and is Ready
            consumer_ocp = OCP(kind="StorageConsumer", namespace=provider_ns)
            consumer_data = consumer_ocp.get(resource_name=internal_consumer_name)
            assert consumer_data, (
                f"StorageConsumer '{internal_consumer_name}' not found on provider — "
                f"ocs-operator should auto-create it"
            )

            # Verify the internal StorageClient on the provider cluster is Connected
            storage_client_ocp = OCP(kind="StorageClient")
            clients = storage_client_ocp.get()
            internal_clients = [
                sc
                for sc in clients.get("items", [])
                if sc["metadata"].get("name") == internal_consumer_name
                or internal_consumer_name
                in sc["metadata"]
                .get("annotations", {})
                .get("ocs.openshift.io/consumer-name", "")
            ]
            if not internal_clients:
                # Fall back: check any StorageClient that is Connected
                internal_clients = clients.get("items", [])

            assert (
                internal_clients
            ), "No StorageClient found on provider cluster for internal consumer"
            for sc in internal_clients:
                name = sc["metadata"]["name"]
                phase = sc.get("status", {}).get("phase", "Unknown")
                assert phase == "Connected", (
                    f"Internal StorageClient '{name}' is in phase '{phase}' — "
                    f"expected 'Connected'"
                )
                log.info(f"Internal StorageClient '{name}' is Connected on provider")

            # Verify no cert-not-configured alert is firing for the internal consumer
            prom = PrometheusAPI(threading_lock=threading.Lock())
            alerts = prom.get(
                "alerts",
                payload={"filter": f'alertname="{ALERT_CONSUMER_CERT_NOT_CONFIGURED}"'},
            )
            firing_for_internal = [
                a
                for a in alerts.get("data", {}).get("alerts", [])
                if a.get("state") == "firing"
                and a.get("labels", {}).get("consumer_name", "")
                == internal_consumer_name
            ]
            assert not firing_for_internal, (
                f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is firing for the internal "
                f"consumer — ocs-operator should have auto-configured its certs"
            )
            log.info(
                f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is not firing for "
                f"'{internal_consumer_name}' — certs are auto-configured as expected"
            )

    # --- TC5 ---

    @tier2
    @polarion_id("OCS-xxxx")
    def test_consumer_cert_isolation(
        self, create_hypershift_clusters_push_config, destroy_hosted_cluster, request
    ):
        """
        Validate that each StorageConsumer enforces its own certificate independently.

        1. Create two HCP client clusters on the provider.
        2. Install ODF client on each hosted cluster.
        3. Generate distinct mTLS material for each client.
        4. Create a StorageConsumer per client on the provider, each with its own CA.
        5. Create a StorageClient on each hosted cluster using its own cert + provider CA.
        6. Verify that the two CA PEMs are distinct.
        7. Verify cross-signing is rejected: material-A's leaf cert is not trusted by CA-B.
        """
        from cryptography import x509

        cluster_a = get_random_hosted_cluster_name()
        cluster_b = get_random_hosted_cluster_name()

        for cname in (cluster_a, cluster_b):
            cname_ref = cname

            def _cleanup(c=cname_ref):
                try:
                    destroy_hosted_cluster(c)
                except Exception as e:
                    log.warning(
                        f"Teardown: failed to destroy hosted cluster '{c}': {e}"
                    )

            request.addfinalizer(_cleanup)

        odf_version = str(get_ocs_version_from_csv()).replace(".stable", "")
        ocp_version = get_latest_release_version()
        consumer_a = f"{cluster_a}-mtls-consumer"
        consumer_b = f"{cluster_b}-mtls-consumer"

        log.info(f"Creating two hosted OCP clusters: '{cluster_a}' and '{cluster_b}'")
        create_hypershift_clusters_push_config(
            cluster_names=[cluster_a, cluster_b],
            ocp_version=ocp_version,
            odf_version=odf_version,
            setup_storage_client=False,
            nodepool_replicas=2,
        )

        hosted_odf_a = HostedODF(cluster_a)
        hosted_odf_b = HostedODF(cluster_b)

        log.info("Installing ODF client on both hosted clusters")
        hosted_odf_a.do_deploy()
        hosted_odf_b.do_deploy()

        san_a = f"{consumer_a}.client.ocs.openshift.io"
        san_b = f"{consumer_b}.client.ocs.openshift.io"
        log.info("Generating distinct mTLS material for each hosted cluster")
        material_a = generate_client_mtls_material(
            san_a, common_name="ocs-client-a", valid_days=30
        )
        material_b = generate_client_mtls_material(
            san_b, common_name="ocs-client-b", valid_days=30
        )
        assert (
            material_a.ca_pem != material_b.ca_pem
        ), "Generated CA certs are identical — each consumer must have a unique CA"

        # All provider-side operations: get server CA, create StorageConsumers
        with config.RunWithProviderConfigContextIfAvailable():
            provider_ns = config.ENV_DATA["cluster_namespace"]
            server_ca_pem = get_service_ca_certificate()
            server_cert_sans = get_provider_server_cert_sans(provider_ns)
            server_san = f"ocs-provider-server.{provider_ns}.svc"
            assert (
                server_san in server_cert_sans
            ), f"Expected server SAN '{server_san}' not found in provider cert SANs"

            log.info(f"Creating StorageConsumer '{consumer_a}' on provider")
            consumer_obj_a = create_storage_consumer_on_default_cluster(
                consumer_name=consumer_a,
                client_ca_pem=material_a.ca_pem,
                client_san=san_a,
                client_ca_configmap_name=f"{consumer_a}-client-ca",
            )
            log.info(f"Creating StorageConsumer '{consumer_b}' on provider")
            consumer_obj_b = create_storage_consumer_on_default_cluster(
                consumer_name=consumer_b,
                client_ca_pem=material_b.ca_pem,
                client_san=san_b,
                client_ca_configmap_name=f"{consumer_b}-client-ca",
            )

        def _connect_client(hosted_odf, consumer_obj, material, consumer_name):
            # Get onboarding token from provider, then create StorageClient on the
            # hosted cluster (hosted_odf.create_storage_client uses its own kubeconfig)
            with config.RunWithProviderConfigContextIfAvailable():
                secret_name = consumer_obj.get_onboarding_ticket_secret()
                raw_token = get_onboarding_token_from_secret(secret_name)
            assert raw_token, f"No onboarding token in secret '{secret_name}'"
            onboarding_key = base64.b64decode(raw_token).decode("utf-8")
            mtls_kwargs = {
                "client_cert_pem": material.cert_pem,
                "client_key_pem": material.key_pem,
                "server_ca_pem": server_ca_pem,
                "server_san": server_san,
                "client_cert_secret_name": f"{consumer_name}-mtls-client-cert",
                "server_ca_configmap_name": f"{consumer_name}-provider-ca",
            }
            assert hosted_odf.create_storage_client(
                onboarding_key, mtls_kwargs=mtls_kwargs
            ), f"StorageClient on '{hosted_odf.name}' did not reach Connected"
            log.info(f"StorageClient on '{hosted_odf.name}' is Connected")

        _connect_client(hosted_odf_a, consumer_obj_a, material_a, consumer_a)
        _connect_client(hosted_odf_b, consumer_obj_b, material_b, consumer_b)

        # Verify CA isolation on the provider
        with config.RunWithProviderConfigContextIfAvailable():
            cm_ocp = OCP(kind=constants.CONFIGMAP, namespace=provider_ns)
            consumer_ocp = OCP(kind="StorageConsumer", namespace=provider_ns)
            spec_a = consumer_ocp.get(resource_name=consumer_a).get("spec", {})
            spec_b = consumer_ocp.get(resource_name=consumer_b).get("spec", {})

            assert spec_a.get("clientSAN") != spec_b.get(
                "clientSAN"
            ), "Both consumers have the same clientSAN — isolation is broken"

            ca_a = cm_ocp.get(resource_name=spec_a["clientCAConfigMap"]["name"])[
                "data"
            ]["ca.crt"]
            ca_b = cm_ocp.get(resource_name=spec_b["clientCAConfigMap"]["name"])[
                "data"
            ]["ca.crt"]
            assert (
                ca_a != ca_b
            ), "Both consumers reference the same CA — cert isolation is broken"

        def _is_signed_by(cert, ca_cert):
            try:
                ca_cert.public_key().verify(cert.signature, cert.tbs_certificate_bytes)
                return True
            except Exception:
                return False

        cert_a = x509.load_pem_x509_certificate(material_a.cert_pem.encode())
        ca_b_cert = x509.load_pem_x509_certificate(ca_b.encode())
        assert not _is_signed_by(
            cert_a, ca_b_cert
        ), "Consumer B's CA validated Consumer A's cert — isolation is broken"

        cert_b = x509.load_pem_x509_certificate(material_b.cert_pem.encode())
        ca_a_cert = x509.load_pem_x509_certificate(ca_a.encode())
        assert not _is_signed_by(
            cert_b, ca_a_cert
        ), "Consumer A's CA validated Consumer B's cert — isolation is broken"
        log.info(
            "Certificate isolation validated: cross-consumer cert acceptance rejected"
        )


@green_squad
@tier2
@skipif_ocs_version("<5.1")
@hci_provider_required
class TestMTLSUpgradeScenarios(ManageTest):
    """
    Upgrade-scenario mTLS tests.

    TC3 - Clients created without cert fields (pre-5.1) remain Connected after upgrade.
    TC4 - After provider upgrades to 5.1 with clients still on 5.0:
            StorageConsumerClientCertNotConfigured fires on provider;
            StorageClientCertNotConfigured does NOT fire on 5.0 clients.
    """

    @pytest.fixture(autouse=True)
    def save_ctx(self):
        self.orig_index = config.cur_index

    @pytest.fixture(autouse=True)
    def restore_ctx(self, request):
        def _restore():
            config.switch_ctx(self.orig_index)

        request.addfinalizer(_restore)

    # --- TC3 ---

    @polarion_id("OCS-xxxx")
    def test_clients_without_certs_still_connect(self):
        """
        After upgrade to ODF 5.1, legacy StorageConsumers (no clientCAConfigMap/clientSAN)
        must still be in Ready state, their StorageClients must be Connected, and the
        StorageConsumerClientCertNotConfigured alert must be firing on the provider for
        each legacy consumer to notify the admin that mTLS is not yet configured.
        """
        with config.RunWithProviderConfigContextIfAvailable():
            consumers = get_ready_storage_consumers()
            assert consumers, "No ready StorageConsumers found on provider"

            legacy = [
                c
                for c in consumers
                if not c.ocp.get(resource_name=c.name)
                .get("spec", {})
                .get("clientCAConfigMap")
            ]
            if not legacy:
                pytest.skip(
                    "All StorageConsumers already have cert fields — "
                    "no legacy consumers to validate"
                )

            log.info(f"Found {len(legacy)} legacy consumers (no cert fields)")
            for consumer in legacy:
                state = consumer.get_state()
                assert state == "Ready", (
                    f"Legacy StorageConsumer '{consumer.name}' is in state "
                    f"'{state}' after upgrade — expected 'Ready'"
                )
                log.info(
                    f"Legacy StorageConsumer '{consumer.name}' is Ready after upgrade"
                )

            # Verify StorageConsumerClientCertNotConfigured alert is firing for each
            # legacy consumer — the alert fires per cert_type (client_ca, client_san)
            prom = PrometheusAPI(threading_lock=threading.Lock())
            all_alerts = prom.get("alerts").get("data", {}).get("alerts", [])
            firing_consumer_names = {
                a.get("labels", {}).get("storage_consumer_name")
                for a in all_alerts
                if a.get("labels", {}).get("alertname")
                == ALERT_CONSUMER_CERT_NOT_CONFIGURED
                and a.get("state") == "firing"
            }
            for consumer in legacy:
                assert consumer.name in firing_consumer_names, (
                    f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is not firing for "
                    f"legacy consumer '{consumer.name}' — expected it to alert "
                    f"since mTLS is not configured for this consumer"
                )
                log.info(
                    f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is firing for "
                    f"'{consumer.name}' as expected"
                )

        client_indices = config.get_consumer_indexes_list()
        for client_i in client_indices:
            config.switch_ctx(client_i)
            storage_client_ocp = OCP(kind="StorageClient")
            clients = storage_client_ocp.get()
            for sc in clients.get("items", []):
                phase = sc.get("status", {}).get("phase", "Unknown")
                assert phase == "Connected", (
                    f"StorageClient '{sc['metadata']['name']}' at index {client_i} "
                    f"is in phase '{phase}' — expected 'Connected'"
                )
                log.info(
                    f"StorageClient '{sc['metadata']['name']}' is Connected "
                    f"(client index {client_i})"
                )

    # --- TC4 ---

    @polarion_id("OCS-xxxx")
    def test_provider_alert_fires_clients_clear(self):
        """
        On a mixed-version setup (provider 5.1, clients on 5.0):
          - Confirm at least one StorageConsumer lacks cert config (pre-5.1 client).
          - Verify StorageConsumerClientCertNotConfigured fires on the provider.
          - Verify StorageClientCertNotConfigured does NOT fire on any 5.0 client.
        """
        with config.RunWithProviderConfigContextIfAvailable():
            consumers = get_ready_storage_consumers()
            unconfigured = [
                c
                for c in consumers
                if not c.ocp.get(resource_name=c.name)
                .get("spec", {})
                .get("clientCAConfigMap")
            ]
            if not unconfigured:
                pytest.skip(
                    "All StorageConsumers have cert fields — "
                    "no unconfigured consumers to trigger the alert"
                )

            log.info(
                f"{len(unconfigured)} StorageConsumer(s) without cert config; "
                f"expecting alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' on provider"
            )
            prom = PrometheusAPI(threading_lock=threading.Lock())
            wait_for_alert_firing(
                api=prom,
                alert_name=ALERT_CONSUMER_CERT_NOT_CONFIGURED,
                timeout=ALERT_FIRE_TIMEOUT,
            )
            log.info(
                f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is firing on provider"
            )

        client_indices = config.get_consumer_indexes_list()
        for client_i in client_indices:
            config.switch_ctx(client_i)
            client_ver = config.ENV_DATA.get("ocs_version", "")
            if not client_ver.startswith("5.0"):
                log.info(
                    f"Client at index {client_i} is on {client_ver}, "
                    f"skipping 5.0-specific alert check"
                )
                continue

            prom_client = PrometheusAPI(threading_lock=threading.Lock())
            alerts = prom_client.get(
                "alerts",
                payload={"filter": f'alertname="{ALERT_CLIENT_CERT_NOT_CONFIGURED}"'},
            )
            firing = [
                a
                for a in alerts.get("data", {}).get("alerts", [])
                if a.get("state") == "firing"
            ]
            assert not firing, (
                f"Alert '{ALERT_CLIENT_CERT_NOT_CONFIGURED}' is firing on 5.0 "
                f"client at index {client_i} — it should not exist on 5.0 clients"
            )
            log.info(
                f"Alert '{ALERT_CLIENT_CERT_NOT_CONFIGURED}' correctly absent on "
                f"5.0 client at index {client_i}"
            )
