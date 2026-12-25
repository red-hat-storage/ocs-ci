"""
Helpers for authenticating against GitHub (Enterprise) using a GitHub App.

The GitHub App credentials are read from ``AUTH["ibm_github"]`` in auth.yaml::

    AUTH:
      ibm_github:
        githubAppID: <GitHub App ID>
        githubAppEnterpriseBaseURL: "https://<github enterprise host>/api/v3"
        githubAppPrivateKey: <base64 encoded PEM private key>

"""

import base64
import json
import logging
import time
from urllib.parse import urlparse

import requests

from ocs_ci.framework import config

logger = logging.getLogger(__name__)

# GitHub allows an App JWT to live for 10 minutes at most
JWT_LIFETIME = 540
# Clock drift allowance in seconds, recommended by GitHub
JWT_CLOCK_DRIFT = 60
REQUEST_TIMEOUT = 30


def _b64url(data):
    """
    Base64 URL-safe encode without padding

    Args:
        data (bytes): data to encode

    Returns:
        str: encoded data

    """
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def get_owner_and_repo(repo_url):
    """
    Get the owner and repository name from a GitHub repository URL.

    Supports web URLs (https://host/owner/repo.git), raw URLs
    (https://raw.host/owner/repo/refs/heads/master/file) and API URLs
    (https://host/api/v3/repos/owner/repo/...).

    Args:
        repo_url (str): URL pointing to a file or repository on GitHub

    Returns:
        tuple: (owner, repo)

    Raises:
        ValueError: if owner and repo can't be determined from the URL

    """
    parts = [part for part in urlparse(repo_url).path.split("/") if part]
    if parts[:3] == ["api", "v3", "repos"]:
        parts = parts[3:]
    if len(parts) < 2:
        raise ValueError(f"Can't get owner and repo from URL: {repo_url}")
    repo = parts[1]
    if repo.endswith(".git"):
        repo = repo[: -len(".git")]
    return parts[0], repo


def generate_app_jwt(app_id, private_key):
    """
    Generate a JWT, signed with the GitHub App private key, that is used to
    authenticate as the GitHub App.

    Args:
        app_id (str|int): GitHub App ID
        private_key (str): GitHub App private key in PEM format

    Returns:
        str: signed JWT

    """
    # imported here, as cryptography is needed only when GitHub App is used
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    now = int(time.time())
    header = {"alg": "RS256", "typ": "JWT"}
    payload = {
        "iat": now - JWT_CLOCK_DRIFT,
        "exp": now + JWT_LIFETIME,
        "iss": str(app_id),
    }
    signing_input = ".".join(
        _b64url(json.dumps(part, separators=(",", ":")).encode())
        for part in (header, payload)
    )
    key = serialization.load_pem_private_key(private_key.encode(), password=None)
    signature = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
    return f"{signing_input}.{_b64url(signature)}"


def _get_github_app_auth(github_app_auth=None):
    """
    Get the GitHub App credentials

    Args:
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        dict: GitHub App credentials

    Raises:
        ValueError: if GitHub App credentials are not configured

    """
    github_app_auth = github_app_auth or config.AUTH.get("ibm_github")
    if not github_app_auth:
        raise ValueError("GitHub App credentials (AUTH.ibm_github) are not configured")
    return github_app_auth


def _get_private_key(github_app_auth):
    """
    Get the GitHub App private key in PEM format. In auth.yaml the private key
    is stored base64 encoded.

    Args:
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml

    Returns:
        str: GitHub App private key in PEM format

    """
    return base64.b64decode(github_app_auth["githubAppPrivateKey"]).decode()


def get_installation_id(repo_url, github_app_auth=None):
    """
    Get the ID of the GitHub App installation that has access to the repository.

    Args:
        repo_url (str): URL of the repository (or of a file in it)
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        int: installation ID

    """
    github_app_auth = _get_github_app_auth(github_app_auth)
    owner, repo = get_owner_and_repo(repo_url)
    base_url = github_app_auth["githubAppEnterpriseBaseURL"].rstrip("/")
    app_jwt = generate_app_jwt(
        github_app_auth["githubAppID"], _get_private_key(github_app_auth)
    )
    response = requests.get(
        f"{base_url}/repos/{owner}/{repo}/installation",
        headers={"Authorization": f"Bearer {app_jwt}"},
        timeout=REQUEST_TIMEOUT,
    )
    if response.status_code == 404:
        logger.error(
            f"GitHub App {github_app_auth['githubAppID']} is not installed on "
            f"{owner}/{repo} (or has no access to it)"
        )
    response.raise_for_status()
    installation_id = response.json()["id"]
    logger.info(f"GitHub App installation {installation_id} found for {owner}/{repo}")
    return installation_id


def get_github_app_token(repo_url, github_app_auth=None):
    """
    Get a short-lived (1 hour) installation access token of the GitHub App,
    which can be used instead of a personal access token to access the repository.

    Args:
        repo_url (str): URL of the repository (or of a file in it)
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        str: installation access token

    """
    github_app_auth = _get_github_app_auth(github_app_auth)
    installation_id = get_installation_id(repo_url, github_app_auth)
    base_url = github_app_auth["githubAppEnterpriseBaseURL"].rstrip("/")
    app_jwt = generate_app_jwt(
        github_app_auth["githubAppID"], _get_private_key(github_app_auth)
    )
    response = requests.post(
        f"{base_url}/app/installations/{installation_id}/access_tokens",
        headers={"Authorization": f"Bearer {app_jwt}"},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    token_data = response.json()
    logger.info(
        f"GitHub App installation access token generated, valid until "
        f"{token_data.get('expires_at')}"
    )
    return token_data["token"]


def is_github_app_token_valid(token, github_app_auth=None):
    """
    Check whether a GitHub App installation access token is still alive (not
    expired or revoked).

    Args:
        token (str): installation access token
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        bool: True if the token is accepted by GitHub, False if it is expired
            or invalid

    """
    github_app_auth = _get_github_app_auth(github_app_auth)
    base_url = github_app_auth["githubAppEnterpriseBaseURL"].rstrip("/")
    response = requests.get(
        f"{base_url}/installation/repositories",
        headers={"Authorization": f"token {token}"},
        timeout=REQUEST_TIMEOUT,
    )
    if response.status_code == 401:
        return False
    response.raise_for_status()
    return True


def get_github_app_clone_token(repo_url, github_app_auth=None):
    """
    Get the credentials to be passed as clone_token to
    ocs_ci.utility.utils.clone_repo to clone a private repository using
    the GitHub App. The username for GitHub App installation access tokens
    has to be 'x-access-token'.

    Args:
        repo_url (str): URL of the repository
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        str: credentials in 'x-access-token:<token>' format

    """
    return f"x-access-token:{get_github_app_token(repo_url, github_app_auth)}"


def get_argocd_repo_secret_data(repo_url, github_app_auth=None):
    """
    Get the stringData of an ArgoCD repository Secret, which makes ArgoCD
    authenticate using the GitHub App (ArgoCD generates and renews the
    access tokens by itself).

    Args:
        repo_url (str): URL of the repository
        github_app_auth (dict): AUTH["ibm_github"] section of auth.yaml. If not
            provided, it is taken from the current cluster config.

    Returns:
        dict: stringData of the ArgoCD repository Secret

    """
    github_app_auth = _get_github_app_auth(github_app_auth)
    return {
        "url": repo_url,
        "githubAppID": str(github_app_auth["githubAppID"]),
        "githubAppInstallationID": str(get_installation_id(repo_url, github_app_auth)),
        "githubAppEnterpriseBaseUrl": github_app_auth["githubAppEnterpriseBaseURL"],
        "githubAppPrivateKey": _get_private_key(github_app_auth),
    }
