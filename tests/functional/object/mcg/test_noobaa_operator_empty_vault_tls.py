"""
Test that the NooBaa operator does not panic when Vault TLS fields are empty.

Bug: DFBUGS-11562 (fix odf-5.0, noobaa-operator PR #2132) and its z-stream
backports (e.g. DFBUGS-11599 odf-4.20.z, DFBUGS-11602 odf-4.22.z).

When the ``ocs-kms-connection-details`` ConfigMap (and the NooBaa CR
``spec.security.kms.connectionDetails``) carry empty strings for
``VAULT_CACERT`` / ``VAULT_CLIENT_CERT`` / ``VAULT_CLIENT_KEY``, the unfixed
operator called ``client.Get()`` with an empty resource name, panicking with
``Panic Attack: [] resource name may not be empty`` and crash-looping the
reconcile. The fix skips retrieval of the empty fields so the operator
reconciles gracefully (0 restarts, no panic).

The bug is deterministic (100% hit rate) and config-triggered - no data load is
required. This test therefore configures the empty Vault TLS fields and asserts
the operator logs no panic and does not restart.
"""

import json
import logging
import time

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    tier2,
    red_squad,
    mcg,
    runs_on_provider,
    skipif_ocs_version,
    skipif_managed_service,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.helpers.helpers import create_resource
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import get_noobaa_operator_pod, get_pod_logs

logger = logging.getLogger(__name__)

# Log signatures of the panic this bug is about
PANIC_SIGNATURES = [
    "Panic Attack",
    "resource name may not be empty",
    "level=panic",
]

KMS_CONNECTION_DETAILS = "ocs-kms-connection-details"
KMS_CA_SECRET = "ocs-kms-ca-secret"
TOKEN_SECRET = "vault-token-secret"
# A placeholder Vault address - it is intentionally unreachable; the panic (if
# present) fires before any Vault connection, so reachability is irrelevant.
FAKE_VAULT_ADDR = "https://vault.example.com:8200"

# How long to watch the operator after triggering the empty-TLS reconcile
OBSERVE_SECONDS = 90
SAMPLE_INTERVAL = 15


def _restart_count(pod_obj):
    """Return the restartCount of the pod's first container (0 if unknown)."""
    statuses = pod_obj.get().get("status", {}).get("containerStatuses", [])
    return statuses[0].get("restartCount", 0) if statuses else 0


def _count_panics(operator_pod_name, since):
    """Count operator-log lines matching any panic signature within a window."""
    try:
        logs = get_pod_logs(pod_name=operator_pod_name, since=since)
    except Exception as err:
        # pod may be momentarily unavailable while restarting - not fatal here
        logger.warning(f"Could not read operator logs: {err}")
        return 0
    return sum(
        1 for line in logs.splitlines() if any(sig in line for sig in PANIC_SIGNATURES)
    )


@mcg
@red_squad
@runs_on_provider
@skipif_managed_service
@skipif_ocs_version("<4.18")
class TestNoobaaOperatorEmptyVaultTLS(MCGTest):
    """
    Verify the NooBaa operator handles empty Vault TLS fields without panicking
    (DFBUGS-11562 and backports).
    """

    @pytest.fixture(autouse=True)
    def setup_teardown(self, request):
        self.namespace = config.ENV_DATA["cluster_namespace"]
        self.noobaa_ocp = OCP(
            kind="NooBaa", namespace=self.namespace, resource_name="noobaa"
        )
        # Do not clobber a real KMS configuration if one is present
        existing_kms = (
            self.noobaa_ocp.get().get("spec", {}).get("security", {}).get("kms", {})
        )
        if existing_kms.get("connectionDetails"):
            pytest.skip(
                "NooBaa CR already has KMS connectionDetails configured; "
                "skipping to avoid clobbering a real KMS setup"
            )

        self.created_resources = []

        def _teardown():
            # Restore the NooBaa CR by removing the test KMS config
            self.noobaa_ocp.patch(
                resource_name="noobaa",
                params=json.dumps(
                    {
                        "spec": {
                            "security": {
                                "kms": {
                                    "connectionDetails": None,
                                    "tokenSecretName": None,
                                }
                            }
                        }
                    }
                ),
                format_type="merge",
            )
            for obj in self.created_resources:
                try:
                    obj.delete(wait=False)
                except Exception as err:
                    logger.warning(f"Cleanup of {obj.name} failed: {err}")
            # The operator may have created the CA secret - remove it if present
            try:
                OCP(kind="Secret", namespace=self.namespace).delete(
                    resource_name=KMS_CA_SECRET
                )
            except Exception:
                pass

        request.addfinalizer(_teardown)

    @tier2
    def test_operator_no_panic_on_empty_vault_tls(self):
        """
        Configure empty Vault TLS fields and assert the NooBaa operator keeps
        reconciling without a panic or restart.
        """
        operator_pod = get_noobaa_operator_pod()
        baseline_restarts = _restart_count(operator_pod)
        logger.info(
            f"Operator pod {operator_pod.name}, baseline restarts="
            f"{baseline_restarts}"
        )

        # 1. Token secret so tokenSecretName resolves
        self.created_resources.append(
            create_resource(
                **{
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "metadata": {
                        "name": TOKEN_SECRET,
                        "namespace": self.namespace,
                    },
                    "stringData": {"token": "dummy-not-a-real-token"},
                }
            )
        )

        # 2. ocs-kms-connection-details ConfigMap with EMPTY Vault TLS fields
        self.created_resources.append(
            create_resource(
                **{
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {
                        "name": KMS_CONNECTION_DETAILS,
                        "namespace": self.namespace,
                    },
                    "data": {
                        "KMS_PROVIDER": "vault",
                        "KMS_SERVICE_NAME": "vault-kms",
                        "VAULT_ADDR": FAKE_VAULT_ADDR,
                        "VAULT_BACKEND_PATH": "secret/",
                        "VAULT_CACERT": "",
                        "VAULT_CLIENT_CERT": "",
                        "VAULT_CLIENT_KEY": "",
                        "VAULT_AUTH_METHOD": "token",
                        "VAULT_NAMESPACE": "",
                    },
                }
            )
        )

        # 3. Patch the NooBaa CR to force a KMS reconcile with the empty fields
        trigger_ts = time.time()
        assert self.noobaa_ocp.patch(
            resource_name="noobaa",
            params=json.dumps(
                {
                    "spec": {
                        "security": {
                            "kms": {
                                "connectionDetails": {
                                    "KMS_PROVIDER": "vault",
                                    "KMS_SERVICE_NAME": "vault-kms",
                                    "VAULT_ADDR": FAKE_VAULT_ADDR,
                                    "VAULT_CACERT": "",
                                    "VAULT_CLIENT_CERT": "",
                                    "VAULT_CLIENT_KEY": "",
                                },
                                "tokenSecretName": TOKEN_SECRET,
                            }
                        }
                    }
                }
            ),
            format_type="merge",
        ), "Failed to patch NooBaa CR with the empty Vault TLS KMS config"

        # 4. Watch the operator reconcile - it must not panic or restart
        panic_count = 0
        current_restarts = baseline_restarts
        deadline = time.time() + OBSERVE_SECONDS
        while time.time() < deadline:
            time.sleep(SAMPLE_INTERVAL)
            since = f"{int(time.time() - trigger_ts) + 5}s"
            panic_count = _count_panics(operator_pod.name, since)
            current_restarts = _restart_count(get_noobaa_operator_pod())
            logger.info(
                f"panics-since-trigger={panic_count}, restarts={current_restarts}"
            )
            if panic_count or current_restarts > baseline_restarts:
                break

        # 5. Verdict
        assert panic_count == 0, (
            f"Regression: the NooBaa operator logged {panic_count} panic line(s) "
            f"({', '.join(PANIC_SIGNATURES)}) after configuring empty Vault TLS "
            "fields - the DFBUGS-11562 fix is not working on this build"
        )
        assert current_restarts == baseline_restarts, (
            "Regression: the NooBaa operator restarted "
            f"({baseline_restarts} -> {current_restarts}) after configuring empty "
            "Vault TLS fields, indicating a reconcile crash-loop"
        )
        logger.info(
            "PASS: NooBaa operator reconciled empty Vault TLS fields with no "
            "panic and no restarts"
        )
