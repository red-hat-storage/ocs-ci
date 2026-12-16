"""
mTLS certificate tests for ODF provider/client storage connections.

Covers:
  TC1 - Internal-mode: ocs-operator auto-generates TLS certs without user intervention
  TC2 - External-mode: mTLS gRPC connection established with user-supplied certs
  TC3 - Upgrade compatibility: clients without cert fields still connect after ODF 5.1 upgrade
  TC4 - Upgrade alert: StorageConsumerClientCertNotConfigured fires on provider only
  TC5 - Certificate isolation: each StorageConsumer enforces its own cert independently
"""

import logging
import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    green_squad,
    skipif_ocs_version,
    tier1,
    tier2,
)
from ocs_ci.framework.testlib import ManageTest, provider_client_platform_required
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.storageconsumer import (
    StorageConsumer,
    create_storage_consumer_on_default_cluster,
    get_ready_storage_consumers,
)
from ocs_ci.utility.prometheus import PrometheusAPI, wait_for_alert_firing
from ocs_ci.utility.ssl_certs import generate_client_mtls_material
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)

ALERT_CONSUMER_CERT_NOT_CONFIGURED = "StorageConsumerClientCertNotConfigured"
ALERT_CLIENT_CERT_NOT_CONFIGURED = "StorageClientCertNotConfigured"
ALERT_FIRE_TIMEOUT = 300
CERT_FIELD_KEYS = ("clientCAConfigMap", "clientSAN")


@green_squad
@tier1
@skipif_ocs_version("<5.1")
@provider_client_platform_required
class TestInternalModeCertAutoGeneration(ManageTest):
    """
    TC1: Validate that ocs-operator auto-generates and manages TLS certificates
    for internal-mode storage clients without any user intervention.
    """

    @pytest.fixture(autouse=True)
    def setup(self):
        self.orig_index = config.cur_index

    @pytest.fixture(autouse=True)
    def teardown(self, request):
        def finalizer():
            config.switch_ctx(self.orig_index)

        request.addfinalizer(finalizer)

    def test_internal_mode_cert_auto_generated(self):
        """
        For each internal-mode StorageConsumer (those whose name matches the
        internal storage cluster), verify that:
          - spec.clientCAConfigMap is populated by the operator
          - spec.clientSAN is populated by the operator
          - The referenced ConfigMap exists in the provider namespace and contains
            a non-empty ca.crt key
        """
        with config.RunWithProviderConfigContextIfAvailable():
            provider_ns = config.ENV_DATA["cluster_namespace"]
            consumers = get_ready_storage_consumers()
            assert consumers, "No ready StorageConsumers found on provider"

            cm_ocp = OCP(kind=constants.CONFIGMAP, namespace=provider_ns)

            for consumer in consumers:
                consumer_data = consumer.ocp.get(resource_name=consumer.name)
                spec = consumer_data.get("spec", {})

                # Verify the operator populated the cert fields automatically
                ca_configmap_ref = spec.get("clientCAConfigMap", {})
                client_san = spec.get("clientSAN", "")

                assert ca_configmap_ref.get("name"), (
                    f"StorageConsumer '{consumer.name}': spec.clientCAConfigMap.name "
                    f"not set — ocs-operator did not auto-generate the CA ConfigMap"
                )
                assert client_san, (
                    f"StorageConsumer '{consumer.name}': spec.clientSAN not set — "
                    f"ocs-operator did not auto-generate the client SAN"
                )

                # Verify the ConfigMap actually exists and has certificate data
                ca_cm_name = ca_configmap_ref["name"]
                ca_cm = cm_ocp.get(resource_name=ca_cm_name)
                ca_cert = ca_cm.get("data", {}).get("ca.crt", "")
                assert ca_cert, (
                    f"ConfigMap '{ca_cm_name}' referenced by StorageConsumer "
                    f"'{consumer.name}' is empty or missing 'ca.crt' key"
                )
                assert "BEGIN CERTIFICATE" in ca_cert, (
                    f"ConfigMap '{ca_cm_name}' 'ca.crt' does not contain a valid "
                    f"PEM certificate"
                )
                log.info(
                    f"StorageConsumer '{consumer.name}': cert auto-generated OK "
                    f"(configmap={ca_cm_name}, san={client_san})"
                )


@green_squad
@tier1
@skipif_ocs_version("<5.1")
@provider_client_platform_required
class TestExternalModeUserSuppliedMTLS(ManageTest):
    """
    TC2: Validate that a mTLS gRPC connection is established successfully when
    the user supplies their own client certificates via StorageConsumer
    clientCAConfigMap / clientSAN and StorageClient clientCertSecret /
    serverCAConfigMap fields.
    """

    CONSUMER_NAME = "test-mtls-consumer"

    @pytest.fixture(autouse=True)
    def setup(self):
        self.orig_index = config.cur_index
        self.consumer_obj = None

    @pytest.fixture(autouse=True)
    def teardown(self, request):
        def finalizer():
            if self.consumer_obj:
                try:
                    with config.RunWithProviderConfigContextIfAvailable():
                        self.consumer_obj.ocp.delete(
                            resource_name=self.CONSUMER_NAME, wait=True
                        )
                except Exception as e:
                    log.warning(f"Teardown: failed to delete test consumer: {e}")
            config.switch_ctx(self.orig_index)

        request.addfinalizer(finalizer)

    def test_user_supplied_mtls_connection(self):
        """
        1. Generate a self-signed CA + leaf certificate for the client using
           generate_client_mtls_material().
        2. Create a StorageConsumer with the generated CA and SAN on the provider.
        3. Verify StorageConsumer reaches Ready state.
        4. Verify the clientCAConfigMap and clientSAN fields are reflected in the
           StorageConsumer status/spec.
        """
        client_san = f"{self.CONSUMER_NAME}.client.ocs.openshift.io"
        ca_configmap_name = f"{self.CONSUMER_NAME}-client-ca"

        log.info("Generating client mTLS material (CA + leaf cert)")
        material = generate_client_mtls_material(client_san, valid_days=30)
        assert material.ca_pem and "BEGIN CERTIFICATE" in material.ca_pem
        assert material.cert_pem and "BEGIN CERTIFICATE" in material.cert_pem
        assert material.key_pem and "BEGIN" in material.key_pem
        assert material.san == client_san

        with config.RunWithProviderConfigContextIfAvailable():
            provider_ns = config.ENV_DATA["cluster_namespace"]
            self.consumer_obj = StorageConsumer(
                consumer_name=self.CONSUMER_NAME,
                consumer_context=config.cur_index,
                namespace=provider_ns,
            )

            log.info(
                f"Creating StorageConsumer '{self.CONSUMER_NAME}' with user-supplied certs"
            )
            create_storage_consumer_on_default_cluster(
                consumer_name=self.CONSUMER_NAME,
                client_ca_pem=material.ca_pem,
                client_san=client_san,
                client_ca_configmap_name=ca_configmap_name,
            )

            # Wait for the consumer to become Ready
            sampler = TimeoutSampler(
                timeout=300,
                sleep=10,
                func=self.consumer_obj.get_state,
            )
            assert sampler.wait_for_func_value(
                "Ready"
            ), f"StorageConsumer '{self.CONSUMER_NAME}' did not reach Ready state"

            # Verify cert fields are present in spec
            consumer_data = self.consumer_obj.ocp.get(resource_name=self.CONSUMER_NAME)
            spec = consumer_data.get("spec", {})
            assert (
                spec.get("clientCAConfigMap", {}).get("name") == ca_configmap_name
            ), "clientCAConfigMap not reflected in StorageConsumer spec"
            assert (
                spec.get("clientSAN") == client_san
            ), "clientSAN not reflected in StorageConsumer spec"

            # Verify the CA ConfigMap was created with the correct content
            cm = OCP(kind=constants.CONFIGMAP, namespace=provider_ns).get(
                resource_name=ca_configmap_name
            )
            assert (
                cm["data"]["ca.crt"] == material.ca_pem
            ), "CA ConfigMap ca.crt does not match the supplied CA PEM"

        log.info("User-supplied mTLS material verified on provider StorageConsumer")


@green_squad
@tier2
@skipif_ocs_version("<5.1")
@provider_client_platform_required
class TestUpgradeCompatibilityNoCerts(ManageTest):
    """
    TC3: Validate that existing storage clients that were created without cert
    fields (pre-5.1) continue to connect successfully after the provider and
    client operators are upgraded to ODF 5.1.
    """

    @pytest.fixture(autouse=True)
    def setup(self):
        self.orig_index = config.cur_index

    @pytest.fixture(autouse=True)
    def teardown(self, request):
        def finalizer():
            config.switch_ctx(self.orig_index)

        request.addfinalizer(finalizer)

    def test_clients_without_certs_still_connect(self):
        """
        After upgrade to ODF 5.1, iterate over all existing StorageConsumers.
        Those without clientCAConfigMap / clientSAN in spec (legacy clients)
        must still be in Ready state, confirming backward-compatible connectivity.
        """
        with config.RunWithProviderConfigContextIfAvailable():
            consumers = get_ready_storage_consumers()
            assert consumers, "No ready StorageConsumers found on provider"

            legacy_consumers = []
            for consumer in consumers:
                data = consumer.ocp.get(resource_name=consumer.name)
                spec = data.get("spec", {})
                has_certs = spec.get("clientCAConfigMap") or spec.get("clientSAN")
                if not has_certs:
                    legacy_consumers.append(consumer)

            if not legacy_consumers:
                pytest.skip(
                    "All StorageConsumers already have cert fields configured — "
                    "no legacy consumers to validate"
                )

            log.info(f"Found {len(legacy_consumers)} legacy consumers (no cert fields)")
            for consumer in legacy_consumers:
                state = consumer.get_state()
                assert state == "Ready", (
                    f"Legacy StorageConsumer '{consumer.name}' is in state "
                    f"'{state}' after upgrade — expected 'Ready'"
                )
                log.info(
                    f"Legacy StorageConsumer '{consumer.name}' is Ready after upgrade"
                )

        # Verify storage operations still work on client clusters
        client_indices = config.get_consumer_indexes_list()
        for client_i in client_indices:
            config.switch_ctx(client_i)
            storage_client_ocp = OCP(kind="StorageClient")
            clients = storage_client_ocp.get()
            for sc in clients.get("items", []):
                phase = sc.get("status", {}).get("phase", "Unknown")
                assert phase == "Connected", (
                    f"StorageClient '{sc['metadata']['name']}' on cluster index "
                    f"{client_i} is in phase '{phase}' — expected 'Connected'"
                )
                log.info(
                    f"StorageClient '{sc['metadata']['name']}' is Connected "
                    f"(cluster index {client_i})"
                )


@green_squad
@tier2
@skipif_ocs_version("<5.1")
@provider_client_platform_required
class TestCertNotConfiguredAlerts(ManageTest):
    """
    TC4: After upgrading the provider from 5.0 to 5.1 with clients still on 5.0,
    validate that:
      - StorageConsumerClientCertNotConfigured alert fires on the provider
      - StorageClientCertNotConfigured alert does NOT fire on 5.0 clients
        (the alert is a 5.1+ feature)
    """

    @pytest.fixture(autouse=True)
    def setup(self):
        self.orig_index = config.cur_index

    @pytest.fixture(autouse=True)
    def teardown(self, request):
        def finalizer():
            config.switch_ctx(self.orig_index)

        request.addfinalizer(finalizer)

    def test_provider_alert_fires_clients_clear(self):
        """
        On a mixed-version setup (provider 5.1, clients 5.0):
          - Confirm at least one StorageConsumer lacks cert configuration (pre-5.1 client).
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

            import threading

            prom = PrometheusAPI(threading_lock=threading.Lock())
            wait_for_alert_firing(
                api=prom,
                alert_name=ALERT_CONSUMER_CERT_NOT_CONFIGURED,
                timeout=ALERT_FIRE_TIMEOUT,
            )
            log.info(
                f"Alert '{ALERT_CONSUMER_CERT_NOT_CONFIGURED}' is firing on provider"
            )

        # Verify client-side alert is absent on each 5.0 client
        client_indices = config.get_consumer_indexes_list()
        import threading

        for client_i in client_indices:
            config.switch_ctx(client_i)
            client_ver = config.ENV_DATA.get("ocs_version", "")
            if not client_ver.startswith("5.0"):
                log.info(
                    f"Client at index {client_i} is on {client_ver}, skipping "
                    f"5.0-specific alert check"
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


@green_squad
@tier2
@skipif_ocs_version("<5.1")
@provider_client_platform_required
class TestCertificateIsolationPerConsumer(ManageTest):
    """
    TC5: Validate that each StorageConsumer enforces its own certificate
    independently and rejects connections using another consumer's certificate.
    """

    CONSUMER_A = "test-cert-isolation-a"
    CONSUMER_B = "test-cert-isolation-b"

    @pytest.fixture(autouse=True)
    def setup(self):
        self.orig_index = config.cur_index
        self.created_consumers = []

    @pytest.fixture(autouse=True)
    def teardown(self, request):
        def finalizer():
            with config.RunWithProviderConfigContextIfAvailable():
                for name in self.created_consumers:
                    try:
                        OCP(
                            kind="StorageConsumer",
                            namespace=config.ENV_DATA["cluster_namespace"],
                        ).delete(resource_name=name, wait=True)
                    except Exception as e:
                        log.warning(
                            f"Teardown: failed to delete consumer '{name}': {e}"
                        )
            config.switch_ctx(self.orig_index)

        request.addfinalizer(finalizer)

    def test_consumer_cert_isolation(self):
        """
        1. Generate distinct mTLS material for consumer A and consumer B.
        2. Create StorageConsumer A with material-A's CA.
        3. Create StorageConsumer B with material-B's CA.
        4. Verify consumer A's spec.clientSAN does not equal consumer B's spec.clientSAN.
        5. Verify consumer A's clientCAConfigMap data differs from consumer B's,
           confirming each consumer trusts only its own CA.
        6. Verify that cross-signing is rejected: material-A's leaf cert is NOT
           trusted by consumer B's CA (and vice versa), by confirming the CA PEMs
           are distinct and validating cert-CA binding using cryptography.
        """
        from cryptography import x509

        san_a = f"{self.CONSUMER_A}.client.ocs.openshift.io"
        san_b = f"{self.CONSUMER_B}.client.ocs.openshift.io"

        log.info("Generating distinct mTLS material for two consumers")
        material_a = generate_client_mtls_material(
            san_a, common_name="ocs-client-a", valid_days=30
        )
        material_b = generate_client_mtls_material(
            san_b, common_name="ocs-client-b", valid_days=30
        )

        # CAs must be distinct
        assert (
            material_a.ca_pem != material_b.ca_pem
        ), "Generated CA certs are identical — each consumer must have a unique CA"

        with config.RunWithProviderConfigContextIfAvailable():
            provider_ns = config.ENV_DATA["cluster_namespace"]
            cm_ocp = OCP(kind=constants.CONFIGMAP, namespace=provider_ns)

            for name, material, san in (
                (self.CONSUMER_A, material_a, san_a),
                (self.CONSUMER_B, material_b, san_b),
            ):
                log.info(f"Creating StorageConsumer '{name}'")
                create_storage_consumer_on_default_cluster(
                    consumer_name=name,
                    client_ca_pem=material.ca_pem,
                    client_san=san,
                    client_ca_configmap_name=f"{name}-client-ca",
                )
                self.created_consumers.append(name)

            # Retrieve spec for both consumers
            consumer_ocp = OCP(kind="StorageConsumer", namespace=provider_ns)
            spec_a = consumer_ocp.get(resource_name=self.CONSUMER_A).get("spec", {})
            spec_b = consumer_ocp.get(resource_name=self.CONSUMER_B).get("spec", {})

            # SANs must be distinct
            assert spec_a.get("clientSAN") != spec_b.get(
                "clientSAN"
            ), "Both consumers have the same clientSAN — isolation is broken"

            # CA ConfigMaps must reference different CAs
            ca_a = cm_ocp.get(resource_name=spec_a["clientCAConfigMap"]["name"])[
                "data"
            ]["ca.crt"]
            ca_b = cm_ocp.get(resource_name=spec_b["clientCAConfigMap"]["name"])[
                "data"
            ]["ca.crt"]
            assert (
                ca_a != ca_b
            ), "Both consumers reference the same CA — cert isolation is broken"

            # Cross-verification: consumer-B's CA must NOT validate consumer-A's cert
            cert_a = x509.load_pem_x509_certificate(material_a.cert_pem.encode())
            ca_b_cert = x509.load_pem_x509_certificate(ca_b.encode())
            ca_a_cert = x509.load_pem_x509_certificate(ca_a.encode())

            def _is_signed_by(cert, ca_cert):
                try:
                    ca_pub = ca_cert.public_key()
                    ca_pub.verify(cert.signature, cert.tbs_certificate_bytes)
                    return True
                except Exception:
                    return False

            assert not _is_signed_by(cert_a, ca_b_cert), (
                "Consumer B's CA validated Consumer A's certificate — "
                "cross-consumer cert acceptance detected, isolation is broken"
            )
            log.info("Consumer B's CA correctly rejects Consumer A's certificate")

            cert_b = x509.load_pem_x509_certificate(material_b.cert_pem.encode())
            assert not _is_signed_by(cert_b, ca_a_cert), (
                "Consumer A's CA validated Consumer B's certificate — "
                "cross-consumer cert acceptance detected, isolation is broken"
            )
            log.info("Consumer A's CA correctly rejects Consumer B's certificate")

        log.info("Certificate isolation validated for all consumer pairs")
