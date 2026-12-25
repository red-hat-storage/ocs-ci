"""
GKLM KMIP client onboarding for ODF deployment.

Vault and Thales KMIP consume certificates that are already base64-encoded in
the auth config. GKLM mints a client certificate per cluster at deploy time,
registers that certificate, and creates the AES-256 key ceph-csi reads as
UNIQUE_IDENTIFIER.
"""

import base64
import json
import logging
import os
import re
import subprocess
import time
from contextlib import contextmanager

import requests
import urllib3
from fauxfactory import gen_alphanumeric

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import KMIPDeploymentError, KMIPOperationError
from ocs_ci.utility.utils import encode

logger = logging.getLogger(__name__)


class GKLMClientMaterial:
    """
    Certificates and the KMIP unique identifier for one cluster registration.
    """

    def __init__(
        self,
        client_name,
        cert_alias,
        client_cert_pem,
        client_key_pem,
        client_cert_path,
        client_key_path,
        ca_cert_path,
        unique_identifier,
        unique_identifier_path,
        kmip_host,
        kmip_port,
        new_active_key_id=None,
        csi_unique_identifier=None,
    ):
        self.client_name = client_name
        self.cert_alias = cert_alias
        self.client_cert_pem = client_cert_pem
        self.client_key_pem = client_key_pem
        self.client_cert_path = client_cert_path
        self.client_key_path = client_key_path
        self.ca_cert_path = ca_cert_path
        self.unique_identifier = unique_identifier
        self.unique_identifier_path = unique_identifier_path
        self.kmip_host = kmip_host
        self.kmip_port = kmip_port
        self.new_active_key_id = new_active_key_id
        self.csi_unique_identifier = csi_unique_identifier

    @property
    def client_cert_base64(self):
        return encode(self.client_cert_pem)

    @property
    def client_key_base64(self):
        return encode(self.client_key_pem)


def build_gklm_client_name(cluster_name, suffix=None):
    """
    Build the GKLM client name `<CLUSTER_NAME>_<8 random characters>`.

    GKLM accepts only letters, digits, and underscores in a client name, and
    rejects anything else with CTGKM3429E. An OCP cluster name is RFC 1123, so
    it normally contains the hyphens that rejection is about; they become
    underscores here.

    The name is upper cased because GKLM stores it that way. Registering
    'pakamble_gkl_a5_abcd1234' and then listing clients returns
    'PAKAMBLE_GKL_A5_ABCD1234', so generating the stored form keeps the name
    written to GKLM_CLIENT_NAME_FILE, the certificate common name, and every
    later lookup in agreement.

    Args:
        cluster_name (str): OCP cluster name
        suffix (str): 8 character alphanumeric token. Generated when omitted.

    Returns:
        str: GKLM client name

    Raises:
        KMIPDeploymentError: cluster name is missing, holds no character GKLM
            accepts, or the suffix is not 8 alphanumeric characters
    """
    if not cluster_name:
        raise KMIPDeploymentError(
            "cluster_name is required to register the GKLM client"
        )
    token = (suffix or gen_alphanumeric(length=8)).lower()
    if len(token) != 8 or not token.isalnum():
        raise KMIPDeploymentError(
            "GKLM client suffix must be 8 alphanumeric characters, " f"got '{token}'"
        )
    stem = re.sub(r"[^A-Za-z0-9]", "_", cluster_name)
    # GKLM also refuses a name made only of underscores, which is what a
    # cluster name of punctuation alone would collapse to.
    if not any(character.isalnum() for character in stem):
        raise KMIPDeploymentError(
            "cluster_name must hold at least one letter or digit for a GKLM "
            f"client name, got '{cluster_name}'"
        )
    return f"{stem}_{token}".upper()


def generate_gklm_client_certificate(
    client_name,
    cert_path,
    key_path,
    days=constants.GKLM_CERT_VALIDITY_DAYS,
):
    """
    Write a self-signed KMIP client certificate and its private key.

    GKLM registers the certificate by alias, so the client certificate does
    not need to chain to the server CA. The CA in the cluster secret is what
    ceph-csi uses to trust the GKLM server.

    Args:
        client_name (str): certificate common name and GKLM client name
        cert_path (str): destination for client_cert.pem
        key_path (str): destination for clientkey.pem
        days (int): certificate lifetime

    Returns:
        tuple: PEM text of the certificate and the private key

    Raises:
        KMIPOperationError: openssl could not create a matching pair
    """
    os.makedirs(os.path.dirname(cert_path), exist_ok=True)
    command = [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-sha256",
        "-days",
        str(days),
        "-nodes",
        "-keyout",
        key_path,
        "-out",
        cert_path,
        "-subj",
        f"/CN={client_name}/O=ODF QE",
        "-addext",
        "basicConstraints=critical,CA:FALSE",
        "-addext",
        "keyUsage=critical,digitalSignature,keyEncipherment",
        "-addext",
        "extendedKeyUsage=clientAuth",
    ]
    logger.info(f"Generating GKLM client certificate for '{client_name}'")
    completed = subprocess.run(command, capture_output=True, text=True)
    if completed.returncode:
        detail = (completed.stderr or completed.stdout or "").strip()
        raise KMIPOperationError(
            f"Failed to generate the GKLM client certificate: {detail}"
        )
    os.chmod(key_path, 0o600)
    os.chmod(cert_path, 0o644)
    _require_matching_pem_pair(cert_path, key_path)
    with open(cert_path) as cert_file:
        cert_pem = cert_file.read()
    with open(key_path) as key_file:
        key_pem = key_file.read()
    logger.info(f"Wrote {cert_path} and {key_path}")
    return cert_pem, key_pem


def write_gklm_ca_certificate(ca_cert_base64, path):
    """
    Decode GKLM_CA_CERT and write data/gklm/gklm_ca.pem.

    Args:
        ca_cert_base64 (str): base64-encoded PEM from the deployment config
        path (str): destination under the data directory

    Returns:
        str: PEM text written to path

    Raises:
        KMIPDeploymentError: the value is missing or is not a PEM certificate
    """
    if not ca_cert_base64:
        raise KMIPDeploymentError(
            "GKLM_CA_CERT is required to write data/gklm/gklm_ca.pem"
        )
    try:
        pem = base64.b64decode(ca_cert_base64).decode()
    except (ValueError, UnicodeDecodeError) as exc:
        raise KMIPDeploymentError(f"GKLM_CA_CERT is not valid base64 PEM: {exc}")
    if "BEGIN CERTIFICATE" not in pem:
        raise KMIPDeploymentError("GKLM_CA_CERT did not decode to a PEM certificate")
    if not pem.endswith("\n"):
        pem = f"{pem}\n"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as ca_file:
        ca_file.write(pem)
    os.chmod(path, 0o644)
    completed = subprocess.run(
        ["openssl", "x509", "-in", path, "-noout"],
        capture_output=True,
        text=True,
    )
    if completed.returncode:
        detail = (completed.stderr or completed.stdout or "").strip()
        raise KMIPDeploymentError(f"{path} is not a usable PEM certificate: {detail}")
    logger.info(f"Wrote GKLM CA certificate to {path}")
    return pem


OCS_SECRET_FIELDS = (
    "CA_CERT",
    "CLIENT_CERT",
    "CLIENT_KEY",
    "NewActiveKeyID",
    "UniqueIdentifierNew",
)
CSI_SECRET_FIELDS = (
    "CA_CERT",
    "CLIENT_CERT",
    "CLIENT_KEY",
    "UNIQUE_IDENTIFIER",
)


def gklm_configuration_plan(encryption_at_rest, kms_service_name, sc_encryption):
    """
    Decide which GKLM resources a deployment has to create.

    Args:
        encryption_at_rest (bool): cluster encryption flag from the config
        kms_service_name (str): ``KMS_SERVICE_NAME``. GKLM runs only for ``gklm``.
        sc_encryption (bool): StorageClass encryption flag from the config

    Returns:
        dict: ``cluster_wide`` and ``storage_class`` booleans
    """
    service_name = (kms_service_name or "").lower()
    cluster_wide = (
        bool(encryption_at_rest) and service_name == constants.GKLM_KMS_PROFIDER
    )
    return {
        "cluster_wide": cluster_wide,
        "storage_class": cluster_wide and bool(sc_encryption),
    }


def gklm_secret_name(prefix, suffix=None):
    """
    Build ``gklm-kmip-ocs-<8>`` or ``gklm-kmip-csi-<8>``.

    Args:
        prefix (str): ``gklm-kmip-ocs-`` or ``gklm-kmip-csi-``
        suffix (str): 8 character alphanumeric token. Generated when omitted.

    Returns:
        str: secret name

    Raises:
        KMIPDeploymentError: the suffix is not 8 alphanumeric characters
    """
    token = (suffix or gen_alphanumeric(length=8)).lower()
    if len(token) != 8 or not token.isalnum():
        raise KMIPDeploymentError(
            "GKLM secret suffix must be 8 alphanumeric characters, " f"got '{token}'"
        )
    return f"{prefix}{token}"


def build_gklm_connection_name(suffix=None):
    """
    Build ``gklm-conn-<8>``.

    The deployment flag ``KMS_SERVICE_NAME`` stays ``gklm``. This name is the
    csi-kms-connection-details key, the StorageClass encryptionKMSID, and the
    ``KMS_SERVICE_NAME`` value stored in both KMS ConfigMaps.

    Args:
        suffix (str): 8 character alphanumeric token. Generated when omitted.

    Returns:
        str: connection name

    Raises:
        KMIPDeploymentError: the suffix is not 8 alphanumeric characters
    """
    token = (suffix or gen_alphanumeric(length=8)).lower()
    if len(token) != 8 or not token.isalnum():
        raise KMIPDeploymentError(
            "GKLM connection suffix must be 8 alphanumeric characters, "
            f"got '{token}'"
        )
    return f"{constants.GKLM_CONNECTION_PREFIX}{token}"


def gklm_connection_name_ok(name):
    """
    Return True when name is ``gklm-conn-<8 alphanumeric characters>``.

    Args:
        name (str): connection name

    Returns:
        bool: True when the name can be reused
    """
    prefix = constants.GKLM_CONNECTION_PREFIX
    if not name or not str(name).startswith(prefix):
        return False
    suffix = str(name)[len(prefix) :]
    return len(suffix) == 8 and suffix.isalnum()


def saved_gklm_connection_name():
    """
    Return the connection name already written under data/gklm.

    Returns:
        str: saved connection name, or None
    """
    name = _read_gklm_text(constants.GKLM_CONNECTION_NAME_FILE)
    if gklm_connection_name_ok(name):
        return name
    return None


def gklm_active_key_name():
    """
    Return the ODF active-key name stored in ``NewActiveKeyID``.

    A working cluster stores this as ``key-<unix nanos>`` next to
    ``UniqueIdentifierNew``, which is the GKLM object id for that key.

    Returns:
        str: active key name
    """
    return f"key-{time.time_ns()}"


def active_key_from_gklm_body(body):
    """
    Read NewActiveKeyID from a GKLM key response when GKLM supplies one.

    Args:
        body (dict): JSON body from the symmetric-key API

    Returns:
        str: active key name, or None when the response has only the object id
    """
    if not isinstance(body, dict):
        return None
    value = body.get("NewActiveKeyID") or body.get("newActiveKeyID")
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def gklm_response_already_recorded(status_code, response_text):
    """
    Return True when GKLM is reporting that a client or certificate is already there.

    Args:
        status_code (int): HTTP status
        response_text (str): response body

    Returns:
        bool: True when the caller can keep the existing GKLM record
    """
    if status_code is None or int(status_code) < 400:
        return False
    text = (response_text or "").lower()
    if "duplicate" in text:
        return True
    return "already" in text and (
        "exist" in text or "assign" in text or "present" in text
    )


def secret_has_fields(secret, fields):
    """
    Return True when every required secret data key is present and non-empty.

    Args:
        secret (dict): Kubernetes Secret
        fields (tuple): data keys that must be set

    Returns:
        bool: True when the secret can be reused
    """
    data = (secret or {}).get("data") or {}
    return all(data.get(field) for field in fields)


def reusable_gklm_secrets(secrets, prefix, fields):
    """
    Select GKLM secrets whose names and data can be reused on a retry.

    Args:
        secrets (list): Secret objects from ``oc get secrets``
        prefix (str): ``gklm-kmip-ocs-`` or ``gklm-kmip-csi-``
        fields (tuple): data keys required for this secret

    Returns:
        list: secrets that match the prefix and contain the required keys
    """
    found = []
    for secret in secrets or []:
        name = (secret.get("metadata") or {}).get("name") or ""
        if not name.startswith(prefix):
            continue
        suffix = name[len(prefix) :]
        if len(suffix) != 8 or not suffix.isalnum():
            continue
        if secret_has_fields(secret, fields):
            found.append(secret)
    return found


def build_gklm_ocs_secret(
    name,
    namespace,
    ca_cert_b64,
    client_cert_b64,
    client_key_b64,
    active_key_id,
    unique_identifier,
    client_name,
):
    """
    Build the cluster-wide GKLM secret.

    Args:
        name (str): ``gklm-kmip-ocs-<8>``
        namespace (str): usually ``openshift-storage``
        ca_cert_b64 (str): base64 CA certificate
        client_cert_b64 (str): base64 client certificate
        client_key_b64 (str): base64 client private key
        active_key_id (str): value stored as ``NewActiveKeyID``
        unique_identifier (str): GKLM object id stored as ``UniqueIdentifierNew``
        client_name (str): GKLM client, kept as an annotation

    Returns:
        dict: Secret manifest
    """
    return _gklm_secret(
        name,
        namespace,
        {
            "CA_CERT": ca_cert_b64,
            "CLIENT_CERT": client_cert_b64,
            "CLIENT_KEY": client_key_b64,
            "NewActiveKeyID": encode(active_key_id),
            "UniqueIdentifierNew": encode(unique_identifier),
        },
        client_name,
    )


def build_gklm_csi_secret(
    name,
    namespace,
    ca_cert_b64,
    client_cert_b64,
    client_key_b64,
    unique_identifier,
    client_name,
):
    """
    Build the StorageClass GKLM secret.

    ``CLIENT_CERT`` is included with the CA, client key, and unique identifier
    because KMIP client authentication uses the certificate.

    Args:
        name (str): ``gklm-kmip-csi-<8>``
        namespace (str): usually ``openshift-storage``
        ca_cert_b64 (str): base64 CA certificate
        client_cert_b64 (str): base64 client certificate
        client_key_b64 (str): base64 client private key
        unique_identifier (str): GKLM object id stored as ``UNIQUE_IDENTIFIER``
        client_name (str): GKLM client, kept as an annotation

    Returns:
        dict: Secret manifest
    """
    return _gklm_secret(
        name,
        namespace,
        {
            "CA_CERT": ca_cert_b64,
            "CLIENT_CERT": client_cert_b64,
            "CLIENT_KEY": client_key_b64,
            "UNIQUE_IDENTIFIER": encode(unique_identifier),
        },
        client_name,
    )


def build_gklm_ocs_connection(namespace, endpoint, secret_name, connection_name):
    """
    Build ``ocs-kms-connection-details`` for cluster-wide GKLM encryption.

    ``KMS_SERVICE_NAME`` in this ConfigMap is the connection name
    (``gklm-conn-<8>``). The deployment flag ``KMS_SERVICE_NAME: gklm`` is
    what selects this workflow.

    Args:
        namespace (str): ConfigMap namespace
        endpoint (str): ``host:port``
        secret_name (str): cluster secret created for this deployment
        connection_name (str): GKLM connection name

    Returns:
        dict: ConfigMap manifest
    """
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": constants.VAULT_KMS_CONNECTION_DETAILS_RESOURCE,
            "namespace": namespace,
        },
        "data": {
            "KMS_PROVIDER": "kmip",
            "KMS_SERVICE_NAME": connection_name,
            "KMIP_ENDPOINT": endpoint,
            "KMIP_SECRET_NAME": secret_name,
            "TLS_SERVER_NAME": "",
        },
    }


def build_gklm_csi_connection(namespace, endpoint, secret_name, connection_name):
    """
    Build ``csi-kms-connection-details`` for GKLM StorageClass encryption.

    Args:
        namespace (str): ConfigMap namespace
        endpoint (str): ``host:port``
        secret_name (str): CSI secret created for this deployment
        connection_name (str): ConfigMap key and encryptionKMSID

    Returns:
        dict: ConfigMap manifest

    Raises:
        KMIPDeploymentError: the connection value is not valid JSON
    """
    payload = {
        "KMS_PROVIDER": "kmip",
        "KMS_SERVICE_NAME": connection_name,
        "KMIP_ENDPOINT": endpoint,
        "KMIP_SECRET_NAME": secret_name,
        "TLS_SERVER_NAME": "",
        "USE_CRYPTO_RPC": "false",
    }
    encoded = json.dumps(payload, separators=(",", ":"))
    try:
        json.loads(encoded)
    except ValueError as exc:
        raise KMIPDeploymentError(
            f"GKLM CSI connection for {connection_name} is not valid JSON"
        ) from exc
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": constants.VAULT_KMS_CSI_CONNECTION_DETAILS,
            "namespace": namespace,
        },
        "data": {connection_name: encoded},
    }


def client_name_from_certificate(cert_pem):
    """
    Read the GKLM client name from the certificate common name.

    Args:
        cert_pem (str): PEM certificate

    Returns:
        str: common name

    Raises:
        KMIPDeploymentError: openssl could not read a CN
    """
    completed = subprocess.run(
        ["openssl", "x509", "-noout", "-subject", "-nameopt", "RFC2253"],
        input=cert_pem,
        capture_output=True,
        text=True,
    )
    if completed.returncode:
        raise KMIPDeploymentError(
            "Could not read the GKLM client name from the client certificate"
        )
    subject = completed.stdout.strip()
    if subject.lower().startswith("subject="):
        subject = subject.split("=", 1)[1].strip()
    for part in subject.split(","):
        if part.strip().startswith("CN="):
            return part.strip()[3:]
    raise KMIPDeploymentError("GKLM client certificate subject has no CN")


def load_saved_gklm_material(kmip_host, kmip_port):
    """
    Reload certificates and key ids already written under data/gklm.

    Args:
        kmip_host (str): GKLM KMIP host
        kmip_port (int): GKLM KMIP port

    Returns:
        GKLMClientMaterial: saved material, or None when it cannot be reused
    """
    cert_path = constants.GKLM_CLIENT_CERT_PEM
    key_path = constants.GKLM_CLIENT_KEY_PEM
    ca_path = constants.GKLM_CA_CERT_PEM
    name_path = constants.GKLM_CLIENT_NAME_FILE
    if not all(
        os.path.isfile(path) for path in (cert_path, key_path, ca_path, name_path)
    ):
        return None
    try:
        _require_matching_pem_pair(cert_path, key_path)
    except KMIPOperationError:
        logger.warning(
            "Saved GKLM client certificate does not match its key; "
            "a new client will be generated"
        )
        return None
    with open(ca_path) as ca_file:
        if "BEGIN CERTIFICATE" not in ca_file.read():
            logger.warning(
                f"{ca_path} is not a PEM certificate; generating a new GKLM client"
            )
            return None
    client_name = _read_gklm_text(name_path)
    if not client_name:
        return None
    with open(cert_path) as cert_file:
        cert_pem = cert_file.read()
    with open(key_path) as key_file:
        key_pem = key_file.read()
    return GKLMClientMaterial(
        client_name=client_name,
        cert_alias=client_name,
        client_cert_pem=cert_pem,
        client_key_pem=key_pem,
        client_cert_path=cert_path,
        client_key_path=key_path,
        ca_cert_path=ca_path,
        unique_identifier=_read_gklm_text(constants.GKLM_UNIQUE_IDENTIFIER_FILE),
        unique_identifier_path=constants.GKLM_UNIQUE_IDENTIFIER_FILE,
        kmip_host=kmip_host,
        kmip_port=kmip_port,
        new_active_key_id=_read_gklm_text(constants.GKLM_ACTIVE_KEY_FILE),
        csi_unique_identifier=_read_gklm_text(
            constants.GKLM_CSI_UNIQUE_IDENTIFIER_FILE
        ),
    )


def write_gklm_text(path, text, mode=0o644):
    """
    Write a GKLM id or client name without logging the value.

    Args:
        path (str): destination under data/gklm
        text (str): value to store
        mode (int): file mode

    Raises:
        KMIPDeploymentError: the value is empty
    """
    if text is None or not str(text).strip():
        raise KMIPDeploymentError(f"Refusing to write an empty value to {path}")
    payload = str(text)
    if not payload.endswith("\n"):
        payload = f"{payload}\n"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(payload)
    os.chmod(path, mode)
    logger.info(f"Wrote {path}")


def _gklm_secret(name, namespace, data, client_name):
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": name, "namespace": namespace},
        "type": "Opaque",
        "data": data,
    }
    if client_name:
        secret["metadata"]["annotations"] = {
            constants.GKLM_CLIENT_ANNOTATION: client_name
        }
    return secret


def _read_gklm_text(path):
    if not os.path.isfile(path):
        return None
    with open(path) as handle:
        text = handle.read().strip()
    return text or None


def write_unique_identifier(unique_identifier, path):
    """
    Write the GKLM key id where the deployment can read it.

    Args:
        unique_identifier (str): key id returned by GKLM
        path (str): destination under the data directory
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as identifier_file:
        identifier_file.write(f"{unique_identifier}\n")
    os.chmod(path, 0o644)
    logger.info(f"Wrote GKLM unique identifier to {path}")


def _require_matching_pem_pair(cert_path, key_path):
    """
    Reject a certificate and key that openssl will not load as a pair.

    Args:
        cert_path (str): PEM certificate
        key_path (str): PEM private key

    Raises:
        KMIPOperationError: either file is not PEM, or the moduli differ
    """
    cert_modulus = _openssl_modulus(
        ["openssl", "x509", "-noout", "-modulus", "-in", cert_path],
        cert_path,
    )
    key_modulus = _openssl_modulus(
        ["openssl", "rsa", "-noout", "-modulus", "-in", key_path],
        key_path,
    )
    if cert_modulus != key_modulus:
        raise KMIPOperationError(
            f"{key_path} does not match the certificate {cert_path}"
        )


def _openssl_modulus(command, path):
    completed = subprocess.run(command, capture_output=True, text=True)
    if completed.returncode or not completed.stdout.strip():
        detail = (completed.stderr or completed.stdout or "").strip()
        raise KMIPOperationError(f"{path} is not a usable PEM file: {detail}")
    return completed.stdout.strip()


def gklm_secret_cert_matches(secret):
    """
    Return True when the secret's client certificate and private key are a pair.

    A secret that fails this check is left in place and is not reused.

    Args:
        secret (dict): Kubernetes Secret

    Returns:
        bool: True when the moduli match
    """
    data = (secret or {}).get("data") or {}
    try:
        cert_pem = base64.b64decode(data["CLIENT_CERT"]).decode()
        key_pem = base64.b64decode(data["CLIENT_KEY"]).decode()
    except (KeyError, ValueError, UnicodeDecodeError):
        return False
    try:
        cert_modulus = _pem_modulus(["openssl", "x509", "-noout", "-modulus"], cert_pem)
        key_modulus = _pem_modulus(["openssl", "rsa", "-noout", "-modulus"], key_pem)
    except KMIPOperationError:
        return False
    return cert_modulus == key_modulus


def _pem_modulus(command, pem_text):
    completed = subprocess.run(command, input=pem_text, capture_output=True, text=True)
    if completed.returncode or not completed.stdout.strip():
        raise KMIPOperationError("PEM data is not usable")
    return completed.stdout.strip()


def gklm_auth_value(key, default=None):
    """
    Read one value from ``config.AUTH['gklm']``.

    Jenkins loads data/auth.yaml into ``config.AUTH`` before deployment, the
    same way Azure Key Vault reads ``config.AUTH['azure_auth']``.

    Args:
        key (str): key inside the gklm section
        default: value used when the key is unset

    Returns:
        The auth value, or default

    Raises:
        KMIPDeploymentError: the key is required and missing
    """
    gklm_conf = config.AUTH.get("gklm") or {}
    value = gklm_conf.get(key)
    if value not in (None, ""):
        return value
    if default is not None:
        return default
    raise KMIPDeploymentError(
        f"config.AUTH['gklm']['{key}'] is required. "
        "The Jenkins job supplies it in data/auth.yaml."
    )


class GKLM:
    """
    Register an ODF cluster with IBM Guardium Key Lifecycle Manager.

    Jenkins loads data/auth.yaml into ``config.AUTH``. This class reads the
    ``gklm`` section from there: GKLM_USER, GKLM_PASSWORD, GKLM_ENDPOINT,
    GKLM_PORT, GKLM_ADMIN_PORT, and GKLM_CA_CERT.
    """

    def __init__(self):
        self.host = gklm_auth_value("GKLM_ENDPOINT")
        self.admin_port = gklm_auth_value(
            "GKLM_ADMIN_PORT", default=constants.GKLM_ADMIN_PORT
        )
        self.kmip_port = gklm_auth_value("GKLM_PORT", default=constants.GKLM_KMIP_PORT)
        self.user = gklm_auth_value("GKLM_USER", default=constants.GKLM_DEFAULT_USER)
        self.password = gklm_auth_value("GKLM_PASSWORD")
        self.ca_cert = gklm_auth_value("GKLM_CA_CERT")
        self.key_prefix = (
            config.ENV_DATA.get("GKLM_KEY_PREFIX") or constants.GKLM_KEY_PREFIX
        )
        self._auth_id = None
        self._session = requests.Session()
        # Jenkins agents have no direct egress: everything leaves through
        # https_proxy=http://squid.corp.redhat.com:3128, so keep trust_env on.
        # That proxy only permits CONNECT to a fixed port list (443, 6443 and
        # 8443 are in it, 9443 and 5696 are not), so GKLM's admin REST API has
        # to be published on 443 and GKLM_ADMIN_PORT set accordingly. Pointing at
        # 9443 gets "403 Forbidden" from squid; bypassing the proxy instead gets
        # a connect timeout. Set gklm_bypass_http_proxy on a lab whose runners
        # do reach GKLM directly.
        if config.ENV_DATA.get("gklm_bypass_http_proxy", False):
            self._session.trust_env = False
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        self._validate_config()
        self.admin_url = f"https://{self.host}:{self.admin_port}/GKLM/rest/v1"
        logger.debug(
            f"GKLM admin API {self.host}:{self.admin_port}, "
            f"KMIP {self.host}:{self.kmip_port}, user {self.user}"
        )

    def _validate_config(self):
        if len(str(self.key_prefix)) != 3:
            raise KMIPDeploymentError(
                "GKLM key prefix must be exactly 3 characters "
                f"(CTGKM0425E), got '{self.key_prefix}'"
            )

    def onboard_cluster(self, cluster_name=None):
        """
        Create or reuse the GKLM client and the cluster encryption key.

        Args:
            cluster_name (str): cluster to register. Defaults to
                config.ENV_DATA['cluster_name'].

        Returns:
            GKLMClientMaterial: PEM files, the GKLM object id, and NewActiveKeyID
        """
        material = self.prepare_client(cluster_name)
        self.ensure_cluster_key(material)
        return material

    def probe(self):
        """
        Confirm the GKLM admin API answers before certificates or keys are created.

        Raises:
            KMIPOperationError: GKLM cannot be reached or rejected the login
        """
        with self.authenticated():
            logger.info(f"GKLM admin API at {self.host}:{self.admin_port} is reachable")

    def prepare_client(self, cluster_name=None):
        """
        Reuse saved certificates when they are valid. Otherwise generate a client.

        A saved unique identifier is kept so a retry does not create another key.

        Args:
            cluster_name (str): cluster to register when no client is saved

        Returns:
            GKLMClientMaterial: certificate material, with key ids when saved
        """
        saved = load_saved_gklm_material(self.host, self.kmip_port)
        if saved:
            logger.info(f"Reusing saved GKLM client '{saved.client_name}'")
            self.probe()
            with self.authenticated():
                self.register_client(saved.client_name, allow_existing=True)
                self.assign_client_certificate(
                    saved.client_name,
                    saved.cert_alias,
                    saved.client_cert_path,
                    allow_existing=True,
                )
            return saved
        self.probe()
        cluster_name = cluster_name or config.ENV_DATA.get("cluster_name")
        client_name = build_gklm_client_name(cluster_name)
        logger.info(
            f"Onboarding cluster '{cluster_name}' as GKLM client '{client_name}'"
        )
        self._discard_saved_key_ids()
        write_gklm_ca_certificate(
            self.ca_cert,
            constants.GKLM_CA_CERT_PEM,
        )
        cert_pem, key_pem = generate_gklm_client_certificate(
            client_name,
            constants.GKLM_CLIENT_CERT_PEM,
            constants.GKLM_CLIENT_KEY_PEM,
        )
        write_gklm_text(constants.GKLM_CLIENT_NAME_FILE, client_name)
        with self.authenticated():
            self.register_client(client_name)
            self.assign_client_certificate(
                client_name, client_name, constants.GKLM_CLIENT_CERT_PEM
            )
        return GKLMClientMaterial(
            client_name=client_name,
            cert_alias=client_name,
            client_cert_pem=cert_pem,
            client_key_pem=key_pem,
            client_cert_path=constants.GKLM_CLIENT_CERT_PEM,
            client_key_path=constants.GKLM_CLIENT_KEY_PEM,
            ca_cert_path=constants.GKLM_CA_CERT_PEM,
            unique_identifier=None,
            unique_identifier_path=constants.GKLM_UNIQUE_IDENTIFIER_FILE,
            kmip_host=self.host,
            kmip_port=self.kmip_port,
        )

    def ensure_cluster_key(self, material):
        """
        Create the cluster GKLM key once and remember its id.

        Args:
            material (GKLMClientMaterial): client that must own the key

        Returns:
            GKLMClientMaterial: material with unique_identifier and new_active_key_id
        """
        if material.unique_identifier:
            logger.info(
                f"Reusing GKLM cluster key {material.unique_identifier} "
                f"for client '{material.client_name}'"
            )
        else:
            with self.authenticated():
                unique_identifier, active_name = self.create_encryption_key(
                    material.client_name
                )
            material.unique_identifier = unique_identifier
            write_unique_identifier(
                unique_identifier, constants.GKLM_UNIQUE_IDENTIFIER_FILE
            )
            if active_name:
                material.new_active_key_id = active_name
        self.assert_client_owns_objects(material.client_name)
        if not material.new_active_key_id:
            material.new_active_key_id = gklm_active_key_name()
        write_gklm_text(constants.GKLM_ACTIVE_KEY_FILE, material.new_active_key_id)
        return material

    def ensure_csi_key(self, material):
        """
        Create the StorageClass GKLM key once and remember its id.

        Args:
            material (GKLMClientMaterial): client that must own the key

        Returns:
            GKLMClientMaterial: material with csi_unique_identifier set
        """
        if material.csi_unique_identifier:
            logger.info(
                f"Reusing GKLM StorageClass key {material.csi_unique_identifier} "
                f"for client '{material.client_name}'"
            )
            return material
        with self.authenticated():
            unique_identifier, _active_name = self.create_encryption_key(
                material.client_name
            )
        material.csi_unique_identifier = unique_identifier
        write_unique_identifier(
            unique_identifier, constants.GKLM_CSI_UNIQUE_IDENTIFIER_FILE
        )
        return material

    def _discard_saved_key_ids(self):
        """
        Drop key ids that belonged to a client we are replacing.
        """
        for path in (
            constants.GKLM_UNIQUE_IDENTIFIER_FILE,
            constants.GKLM_CSI_UNIQUE_IDENTIFIER_FILE,
            constants.GKLM_ACTIVE_KEY_FILE,
        ):
            if os.path.isfile(path):
                os.remove(path)
                logger.info(f"Removed stale GKLM key file {path}")

    @contextmanager
    def authenticated(self):
        """
        Log in to the GKLM admin API and log out when the block finishes.
        """
        self.login()
        try:
            yield
        finally:
            self.logout()

    def login(self):
        """
        Exchange the GKLM user and password for a UserAuthId.

        Returns:
            str: UserAuthId

        Raises:
            KMIPOperationError: the admin API refused the login
        """
        logger.info(f"Authenticating to GKLM at {self.host}:{self.admin_port}")
        try:
            response = self._session.post(
                f"{self.admin_url}/ckms/login",
                json={"userid": self.user, "password": self.password},
                timeout=60,
                verify=False,
            )
        except requests.RequestException as exc:
            detail = str(exc)
            if self.password and self.password in detail:
                detail = detail.replace(self.password, "*****")
            raise KMIPOperationError(
                f"GKLM admin API at {self.host}:{self.admin_port} "
                f"is not reachable: {detail}"
            ) from exc
        body = self._json_body(response, "login")
        auth_id = body.get("UserAuthId")
        if not auth_id:
            raise KMIPOperationError(f"GKLM login failed: {body.get('message', body)}")
        self._auth_id = auth_id
        return auth_id

    def logout(self):
        """
        Drop the current GKLM admin session. Failures are logged and ignored.
        """
        if not self._auth_id:
            return
        try:
            self._session.delete(
                f"{self.admin_url}/ckms/logout",
                headers=self._auth_headers(content_type=None),
                timeout=30,
                verify=False,
            )
        except requests.RequestException as exc:
            logger.warning(f"GKLM logout failed: {exc}")
        finally:
            self._auth_id = None

    def register_client(self, client_name, allow_existing=False):
        """
        Create a GKLM client for this cluster.

        Args:
            client_name (str): client name in the form
                `<cluster_name>-<8 random characters>`
            allow_existing (bool): keep going when this client is already registered

        Raises:
            KMIPOperationError: GKLM refused to create the client
        """
        logger.info(f"Creating GKLM client '{client_name}'")
        try:
            response = self._session.post(
                f"{self.admin_url}/clients",
                headers=self._auth_headers(),
                json={"clientName": client_name, "applicationUsage": "Generic"},
                timeout=60,
                verify=False,
            )
        except requests.RequestException as exc:
            raise KMIPOperationError(
                f"GKLM client registration for {client_name} failed: "
                f"the admin API is not reachable"
            ) from exc
        if allow_existing and gklm_response_already_recorded(
            response.status_code, response.text
        ):
            logger.info(f"GKLM client '{client_name}' is already registered")
            return
        self._json_body(response, f"client registration for {client_name}")

    def assign_client_certificate(
        self, client_name, cert_alias, cert_path, allow_existing=False
    ):
        """
        Import client_cert.pem and assign it to the GKLM client.

        The certText field is rejected. GKLM accepts the certificate only as
        a multipart file upload.

        Args:
            client_name (str): GKLM client that will own the certificate
            cert_alias (str): keystore alias for the certificate
            cert_path (str): PEM certificate to upload
            allow_existing (bool): keep going when this certificate is already assigned

        Raises:
            KMIPOperationError: the certificate was not assigned
        """
        logger.info(
            f"Assigning certificate alias '{cert_alias}' to GKLM client "
            f"'{client_name}'"
        )
        try:
            with open(cert_path, "rb") as cert_file:
                response = self._session.post(
                    f"{self.admin_url}/clients/{client_name}/assignCertificate",
                    headers=self._auth_headers(content_type=None),
                    files={"fileName": cert_file},
                    data={"alias": cert_alias, "format": "PEM"},
                    timeout=90,
                    verify=False,
                )
        except requests.RequestException as exc:
            raise KMIPOperationError(
                f"GKLM certificate assignment for {client_name} failed: "
                f"the admin API is not reachable"
            ) from exc
        if allow_existing and gklm_response_already_recorded(
            response.status_code, response.text
        ):
            logger.info(
                f"Certificate alias '{cert_alias}' is already assigned to "
                f"'{client_name}'"
            )
            return
        self._json_body(response, f"certificate assignment for {client_name}")

    def create_unique_identifier(self, client_name, prefix=None):
        """
        Create an AES-256 key bound to the GKLM client.

        Args:
            client_name (str): GKLM client that must own the key
            prefix (str): 3 character key alias prefix. Defaults to ``odf``.

        Returns:
            str: GKLM object id

        Raises:
            KMIPOperationError: GKLM did not return a key id
        """
        unique_identifier, _active_name = self.create_encryption_key(
            client_name, prefix=prefix
        )
        return unique_identifier

    def create_encryption_key(self, client_name, prefix=None):
        """
        Create an AES-256 key bound to the GKLM client.

        ceph-csi, with USE_CRYPTO_RPC false, does a KMIP Get of this id and
        wraps the volume passphrase locally. The key has to be bound to the
        client or the Get fails with CTGKM3090E. ``UniqueIdentifierNew`` and
        the CSI ``UNIQUE_IDENTIFIER`` are this object id. ``NewActiveKeyID``
        is taken from the response when GKLM sends it.

        Args:
            client_name (str): GKLM client that must own the key
            prefix (str): 3 character key alias prefix. Defaults to ``odf``.

        Returns:
            tuple: GKLM object id, and NewActiveKeyID when the response has one

        Raises:
            KMIPOperationError: GKLM did not return a key id
        """
        prefix = prefix or self.key_prefix
        if len(str(prefix)) != 3:
            raise KMIPOperationError(
                "GKLM key prefix must be exactly 3 characters "
                f"(CTGKM0425E), got '{prefix}'"
            )
        logger.info(f"Creating AES-256 key bound to GKLM client '{client_name}'")
        try:
            response = self._session.post(
                f"{self.admin_url}/objects/symmetrickey",
                headers=self._auth_headers(),
                json={
                    "clientName": client_name,
                    "prefixName": prefix,
                    "numberOfObjects": "1",
                    "algorithm": "AES",
                    "bitLength": "256",
                    "cryptoUsageMask": "Encrypt_Decrypt",
                },
                timeout=90,
                verify=False,
            )
        except requests.RequestException as exc:
            raise KMIPOperationError(
                f"GKLM key creation for {client_name} failed: "
                f"the admin API is not reachable"
            ) from exc
        body = self._json_body(response, f"symmetric key for {client_name}")
        unique_identifier = body.get("id")
        if not unique_identifier:
            raise KMIPOperationError(
                f"GKLM key creation for {client_name} returned no id"
            )
        logger.info(f"GKLM unique identifier for '{client_name}': {unique_identifier}")
        return unique_identifier, active_key_from_gklm_body(body)

    def assert_client_owns_objects(self, client_name, login=True):
        """
        Confirm the client has a certificate and at least one managed object.

        Args:
            client_name (str): GKLM client to check
            login (bool): log in for this call when the caller has no session

        Raises:
            KMIPOperationError: the client is missing, has no certificate,
                or owns no objects
        """
        if login:
            with self.authenticated():
                self._assert_client_owns_objects(client_name)
        else:
            self._assert_client_owns_objects(client_name)

    def _assert_client_owns_objects(self, client_name):
        response = self._session.get(
            f"{self.admin_url}/clients",
            headers=self._auth_headers(content_type=None),
            timeout=45,
            verify=False,
        )
        body = self._json_body(response, "client list")
        clients = body.get("client") or []
        # GKLM stores client names upper cased, so a name that round trips
        # through it does not compare equal to the one it was created from.
        # build_gklm_client_name already upper cases, but a name recovered
        # from a saved certificate common name need not have.
        wanted = (client_name or "").casefold()
        match = next(
            (
                client
                for client in clients
                if (client.get("clientName") or "").casefold() == wanted
            ),
            None,
        )
        if match is None:
            raise KMIPOperationError(f"GKLM client '{client_name}' was not found")
        owned = int(match.get("managedObjectCount") or 0)
        logger.info(
            f"GKLM client '{client_name}' certificate="
            f"{match.get('clientCert') or 'none'} managedObjectCount={owned}"
        )
        if not match.get("clientCert"):
            raise KMIPOperationError(
                f"GKLM client '{client_name}' has no certificate assigned"
            )
        if owned < 1:
            raise KMIPOperationError(
                f"GKLM client '{client_name}' owns no objects; "
                "the symmetric key was not bound"
            )

    def _auth_headers(self, content_type="application/json"):
        headers = {
            "Accept": "application/json",
            "Authorization": f"SKLMAuth UserAuthId={self._auth_id}",
        }
        if content_type:
            headers["Content-Type"] = content_type
        return headers

    def _json_body(self, response, action):
        try:
            body = response.json()
        except ValueError:
            detail = (response.text or "").strip()[:300]
            raise KMIPOperationError(
                f"GKLM {action} returned a non-JSON response "
                f"({response.status_code}): {detail}"
            )
        if not response.ok or body.get("error"):
            detail = body.get("error") or body.get("message") or body
            raise KMIPOperationError(f"GKLM {action} failed: {detail}")
        return body
