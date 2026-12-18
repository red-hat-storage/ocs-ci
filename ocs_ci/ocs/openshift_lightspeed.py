"""
OpenShift Lightspeed (OLS) API client

Provides a Python interface for interacting with the OpenShift Lightspeed
REST API without using the web console UI.

For operator installation and OLSConfig management see
:mod:`ocs_ci.deployment.openshift_lightspeed`.

Reference:
    https://docs.redhat.com/en/documentation/red_hat_openshift_lightspeed/1.0/html-single/operate/index
"""

import base64
import logging
import re
import time

import requests

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


def is_ols_available(namespace=None, route_name=None):
    """
    Return ``True`` when the OLS ``lightspeed-app-server`` Route exists on
    the current cluster context, ``False`` otherwise.

    This is intentionally lightweight — it only checks for the Route object,
    not for pod readiness or API reachability.  Use it as a fast pre-check
    before constructing an :class:`OpenShiftLightspeed` client.

    A ``CommandFailed`` error whose message contains ``"not found"`` is
    treated as a confirmed absence and returns ``False``.  Any other
    ``CommandFailed`` (e.g. RBAC / connectivity) is re-raised so the caller
    can decide how to handle it.

    Args:
        namespace (str): OLS namespace.  Defaults to ``constants.OLS_NAMESPACE``.
        route_name (str): OLS route name.  Defaults to ``constants.OLS_ROUTE_NAME``.

    Returns:
        bool: ``True`` if the OLS route exists, ``False`` if confirmed absent.

    Raises:
        CommandFailed: For non-404 failures such as RBAC or connectivity errors.
    """
    ns = namespace or constants.OLS_NAMESPACE
    rname = route_name or constants.OLS_ROUTE_NAME
    route_ocp = OCP(kind=constants.ROUTE, namespace=ns)
    try:
        route_ocp.get(resource_name=rname, silent=True)
        return True
    except CommandFailed as exc:
        if "not found" in str(exc).lower():
            return False
        raise


class OpenShiftLightspeed:
    """
    Client for the OpenShift Lightspeed (OLS) REST API.

    Authenticates using the current OpenShift user bearer token and
    communicates with the ``lightspeed-app-server`` route in the
    ``openshift-lightspeed`` namespace.

    Example::

        ols = OpenShiftLightspeed()
        response = ols.query("How do I create a DR Recipe for a busybox app?")
        print(response["response"])
    """

    # (connect_timeout, read_timeout) in seconds for every OLS HTTP call.
    # LLM responses can be slow (60–180 s) depending on model and prompt size;
    # read timeout is generous but bounded so a hung route cannot block the
    # test runner indefinitely.
    _REQUEST_TIMEOUT = (10, 300)

    def __init__(self, namespace=None, route_name=None, verify_tls=False):
        """
        Initialize the OLS client.

        Does not perform any cluster operations.  Callers that need automatic
        model failover should call :meth:`ensure_working_model` explicitly after
        construction.

        Args:
            namespace (str): Namespace where OLS is installed.
                Defaults to ``constants.OLS_NAMESPACE``.
            route_name (str): Name of the OLS route.
                Defaults to ``constants.OLS_ROUTE_NAME``.
            verify_tls (bool): Whether to verify TLS certificates.
                Set to False for clusters with self-signed certs (default).
        """
        self.namespace = namespace or constants.OLS_NAMESPACE
        self.route_name = route_name or constants.OLS_ROUTE_NAME
        self.verify_tls = verify_tls
        self._token = None
        self._base_url = None
        # Cluster context the Route is resolved in; tokens are minted in the
        # same context.  Bound lazily on first use.
        self._cluster_index = None

    def _cluster_context(self):
        """
        Context manager that runs ``oc`` calls in the cluster this client is
        bound to, binding it to the current context on first use.

        Returns:
            config.RunWithConfigContext: Context manager for the bound cluster.
        """
        if self._cluster_index is None:
            self._cluster_index = config.cur_index
        return config.RunWithConfigContext(self._cluster_index)

    def ensure_working_model(self):
        """
        Auto-failover: switch OLSConfig ``defaultModel`` to the first healthy
        model if the current default is unavailable, then wait until OLS
        serves a successful query again.

        See :meth:`_ensure_working_model` for details.
        """
        with self._cluster_context():
            self._ensure_working_model()

    def _wait_for_ols_serving(self, timeout=600, interval=20):
        """
        Wait until the OLS serving path answers a query successfully.

        The OLS operator rolls the app server after an OLSConfig change, so
        the Route may briefly return errors.  Failures are non-fatal: a
        warning is logged when the timeout expires.

        Args:
            timeout (int): Maximum seconds to wait (default 600).
            interval (int): Seconds between probes (default 20).
        """

        def _serving():
            try:
                result = self.query("ping", max_retries=1)
            except Exception as exc:
                logger.info(f"OLS not serving yet: {exc}")
                return False
            conversation_id = result.get("conversation_id")
            if conversation_id:
                try:
                    self.delete_conversation(conversation_id)
                except Exception as exc:
                    logger.debug(f"Could not delete probe conversation: {exc}")
            return True

        try:
            for ready in TimeoutSampler(timeout, interval, _serving):
                if ready:
                    logger.info("OLS is serving queries with the replacement model")
                    return
        except TimeoutExpiredError:
            logger.warning(
                f"OLS did not serve a successful query within {timeout}s after "
                "the defaultModel change — proceeding anyway"
            )

    def _ensure_working_model(self):
        """
        Auto-failover: read the live OLSConfig and switch ``defaultModel`` to
        the first healthy model if the current default is unavailable.

        Steps:

        1. Read ``spec.llm.providers[0]`` from the OLSConfig CR.
        2. Probe each model via ``/v1/chat/completions`` using the OLS Secret
           token; only 2xx responses are considered healthy.
        3. If the current ``defaultModel`` is unhealthy and a healthy
           alternative exists in the ``models`` list, patch the OLSConfig CR
           to set the new ``defaultModel``.

        Failures are non-fatal: if the OLSConfig cannot be read or all models
        fail the probe, a warning is logged and the method returns silently so
        that the normal ``is_authorized()`` / ``query()`` call flow can surface
        the real error to the test.
        """
        try:
            olsconfig_ocp = OCP(
                kind="OLSConfig",
                namespace=self.namespace,
                resource_name="cluster",
            )
            olsconfig = olsconfig_ocp.get()
        except Exception as exc:
            logger.warning(f"ensure_working_model: could not read OLSConfig: {exc}")
            return

        try:
            provider = olsconfig["spec"]["llm"]["providers"][0]
            provider_url = provider.get("url", "")
            secret_name = provider["credentialsSecretRef"]["name"]
            models = [m["name"] for m in provider.get("models", [])]
            current_default = olsconfig["spec"]["ols"].get("defaultModel", "")
            provider_name = olsconfig["spec"]["ols"].get("defaultProvider", "")
        except (KeyError, IndexError) as exc:
            logger.warning(f"ensure_working_model: unexpected OLSConfig shape: {exc}")
            return

        if not models or not provider_url:
            logger.warning(
                "ensure_working_model: no models or provider URL in OLSConfig"
            )
            return

        # Read the API token from the OLS Secret
        try:
            secret_ocp = OCP(kind="Secret", namespace=self.namespace)
            secret = secret_ocp.get(resource_name=secret_name)
            api_token = base64.b64decode(secret["data"].get("apitoken", "")).decode()
        except Exception as exc:
            logger.warning(
                f"ensure_working_model: could not read Secret '{secret_name}': {exc}"
            )
            return

        # Probe each model — send a tiny chat request directly to the provider
        def _probe(model_name):
            try:
                resp = requests.post(
                    f"{provider_url}/chat/completions",
                    headers={
                        "Authorization": f"Bearer {api_token}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": model_name,
                        "messages": [{"role": "user", "content": "ping"}],
                        "max_tokens": 1,
                    },
                    verify=self.verify_tls,
                    timeout=(10, 30),
                )
                return resp.status_code < 300
            except Exception:
                return False

        # Check if the current default is healthy
        if _probe(current_default):
            logger.info(
                f"ensure_working_model: default model '{current_default}' is healthy"
            )
            return

        logger.warning(
            f"ensure_working_model: default model '{current_default}' is unhealthy — "
            "probing fallback models"
        )

        # Find the first healthy alternative
        for model in models:
            if model == current_default:
                continue
            if _probe(model):
                logger.warning(
                    f"ensure_working_model: switching defaultModel "
                    f"'{current_default}' → '{model}'"
                )
                try:
                    olsconfig_ocp.patch(
                        resource_name="cluster",
                        params={"spec": {"ols": {"defaultModel": model}}},
                        format_type="merge",
                    )
                    logger.info(
                        f"ensure_working_model: OLSConfig patched — "
                        f"defaultModel is now '{model}' (provider: {provider_name})"
                    )
                except Exception as exc:
                    logger.warning(
                        f"ensure_working_model: failed to patch OLSConfig: {exc}"
                    )
                    return
                self._wait_for_ols_serving()
                return

        logger.warning(
            "ensure_working_model: all models are unhealthy — "
            "proceeding anyway, queries will likely fail"
        )

    def _ensure_test_sa(self):
        """
        Ensure a dedicated ``ols-test-user`` ServiceAccount exists in the OLS
        namespace and has the ``lightspeed-operator-query-access`` ClusterRole
        bound to it.

        This is used as the token source on cert-based kubeconfigs
        (``system:admin``) where ``oc whoami --show-token`` is unavailable.
        The SA is created idempotently; if it or the ClusterRoleBinding already
        exists the step is skipped.

        Returns:
            str: Name of the service account (``constants.OLS_TEST_SA_NAME``).
        """
        sa_name = constants.OLS_TEST_SA_NAME
        ocp = OCP(namespace=self.namespace)

        # Create the SA if it doesn't exist
        existing = ocp.exec_oc_cmd(
            f"get serviceaccount {sa_name} -n {self.namespace} --ignore-not-found"
            " -o jsonpath='{.metadata.name}'",
            out_yaml_format=False,
        ).strip()
        if not existing:
            logger.info(
                f"Creating ServiceAccount '{sa_name}' in namespace '{self.namespace}'"
            )
            ocp.exec_oc_cmd(
                f"create serviceaccount {sa_name} -n {self.namespace}",
                out_yaml_format=False,
            )
        else:
            logger.info(
                f"ServiceAccount '{sa_name}' already exists — skipping creation"
            )

        # Bind query-access ClusterRole if the binding doesn't exist yet
        crb_name = "ols-test-user-query-access"
        existing_crb = ocp.exec_oc_cmd(
            f"get clusterrolebinding {crb_name} --ignore-not-found"
            " -o jsonpath='{.metadata.name}'",
            out_yaml_format=False,
        ).strip()
        if not existing_crb:
            logger.info(
                f"Granting '{constants.OLS_QUERY_ACCESS_ROLE}' to SA '{sa_name}'"
            )
            ocp.exec_oc_cmd(
                f"create clusterrolebinding {crb_name}"
                f" --clusterrole={constants.OLS_QUERY_ACCESS_ROLE}"
                f" --serviceaccount={self.namespace}:{sa_name}",
                out_yaml_format=False,
            )
        else:
            # Validate that the existing binding targets the expected role and SA
            expected_role = constants.OLS_QUERY_ACCESS_ROLE
            expected_subject = f"{self.namespace}:{sa_name}"
            crb_data = ocp.exec_oc_cmd(
                f"get clusterrolebinding {crb_name}"
                ' -o jsonpath=\'{.roleRef.name}{"\\n"}'
                '{.subjects[0].namespace}{":"}{.subjects[0].name}\'',
                out_yaml_format=False,
            ).strip()
            crb_lines = crb_data.splitlines()
            actual_role = crb_lines[0] if crb_lines else ""
            actual_subject = crb_lines[1] if len(crb_lines) > 1 else ""
            if actual_role != expected_role or actual_subject != expected_subject:
                logger.warning(
                    f"ClusterRoleBinding '{crb_name}' has unexpected role/subject "
                    f"(role={actual_role!r}, subject={actual_subject!r}); "
                    f"expected role={expected_role!r}, subject={expected_subject!r}. "
                    f"Replacing the binding."
                )
                ocp.exec_oc_cmd(
                    f"delete clusterrolebinding {crb_name}",
                    out_yaml_format=False,
                )
                ocp.exec_oc_cmd(
                    f"create clusterrolebinding {crb_name}"
                    f" --clusterrole={constants.OLS_QUERY_ACCESS_ROLE}"
                    f" --serviceaccount={self.namespace}:{sa_name}",
                    out_yaml_format=False,
                )
            else:
                logger.info(
                    f"ClusterRoleBinding '{crb_name}' already exists with correct "
                    f"role and subject — skipping"
                )

        return sa_name

    @property
    def token(self):
        """
        Bearer token for the current OpenShift user or a short-lived SA token.

        Two kubeconfig styles are handled:

        1. **Session-based** (``oc login``): ``oc whoami --show-token`` returns
           the bearer token directly.
        2. **Certificate-based** (installer ``auth/kubeconfig``, ``system:admin``):
           ``oc whoami --show-token`` fails with *"no token is currently in use"*.
           Falls back to creating a dedicated ``ols-test-user`` ServiceAccount,
           granting it the ``lightspeed-operator-query-access`` ClusterRole, and
           minting a short-lived token via ``oc create token``.

        Returns:
            str: Bearer token string.
        """
        if not self._token:
            # Mint the token in the same cluster the Route is resolved in.
            with self._cluster_context():
                ocp = OCP(namespace=self.namespace)
                try:
                    self._token = ocp.get_user_token()
                    logger.info("Retrieved OLS bearer token via oc whoami --show-token")
                except CommandFailed as exc:
                    if "no token is currently in use" not in str(exc):
                        raise
                    logger.info(
                        "oc whoami --show-token failed (cert-based kubeconfig) — "
                        "creating ols-test-user SA and minting a token"
                    )
                    sa_name = self._ensure_test_sa()
                    # Request a 24-hour token so it outlives even the longest test
                    # session (default is ~1 hour which causes 403s mid-session).
                    self._token = ocp.exec_oc_cmd(
                        f"create token {sa_name} -n {self.namespace} --duration=24h",
                        out_yaml_format=False,
                    ).strip()
                    logger.info(
                        f"Retrieved OLS bearer token via oc create token {sa_name}"
                    )
        return self._token

    @property
    def base_url(self):
        """
        Base HTTPS URL of the OLS route.

        Returns:
            str: URL in the form ``https://<route-host>``.
        """
        if not self._base_url:
            with self._cluster_context():
                route_ocp = OCP(
                    kind=constants.ROUTE,
                    namespace=self.namespace,
                    resource_name=self.route_name,
                )
                host = route_ocp.get()["spec"]["host"]
            self._base_url = f"https://{host}"
            logger.info(f"OLS base URL resolved to: {self._base_url}")
        return self._base_url

    def _headers(self):
        """Build the common request headers."""
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

    def is_authorized(self):
        """
        Verify that the current user is authorized to use OLS.

        Returns:
            bool: True if the ``/authorized`` endpoint returns HTTP 200.

        Raises:
            requests.HTTPError: If the server returns an unexpected error.
        """
        url = f"{self.base_url}/authorized"
        logger.info(f"Checking OLS authorization at {url}")
        response = requests.post(
            url,
            headers=self._headers(),
            verify=self.verify_tls,
            timeout=self._REQUEST_TIMEOUT,
        )
        if response.status_code == 200:
            logger.info("OLS authorization check passed")
            return True
        if response.status_code in (401, 403):
            logger.warning(
                f"OLS authorization check failed: {response.status_code} {response.text}"
            )
            return False
        logger.warning(
            f"OLS authorization check unexpected status: "
            f"{response.status_code} {response.text}"
        )
        response.raise_for_status()
        # A non-error status other than 200 (e.g. 204, 3xx) is not authorization.
        raise requests.HTTPError(
            f"Unexpected OLS /authorized status {response.status_code}: "
            f"{response.text}",
            response=response,
        )

    def query(
        self,
        query_text,
        conversation_id=None,
        provider=None,
        model=None,
        attachments=None,
        max_retries=3,
        retry_backoff=15,
    ):
        """
        Send a question to the OLS service (``POST /v1/query``).

        Transient 5xx errors, read timeouts from the LLM backend and
        connection errors (e.g. ``ProxyError`` when the corporate proxy drops
        the connection) are retried automatically up to ``max_retries`` times
        with a ``retry_backoff``-second pause between attempts.  4xx errors
        are never retried (they indicate a bad request).

        Args:
            query_text (str): The question or prompt to send.
            conversation_id (str): Optional conversation ID for multi-turn
                conversations.  If provided OLS uses the prior history as
                context.
            provider (str): Optional LLM provider name to override the
                OLSConfig default.
            model (str): Optional model name to override the OLSConfig
                default.
            attachments (list): Optional list of attachment dicts, each
                containing ``attachment_type``, ``content_type`` and
                ``content`` keys.
            max_retries (int): Maximum number of retry attempts on 5xx /
                timeout (default 3).
            retry_backoff (int): Seconds to wait between retries (default 15).

        Returns:
            dict: Parsed JSON response from OLS, typically containing a
                ``response`` key with the LLM answer and a
                ``conversation_id`` key.

        Raises:
            requests.HTTPError: On HTTP 4xx responses or when all retries
                are exhausted on 5xx responses.
            requests.ReadTimeout: When all retries are exhausted on timeouts.
            requests.ConnectionError: When all retries are exhausted on
                connection errors (including ``requests.exceptions.ProxyError``).
        """
        if max_retries < 1:
            raise ValueError(f"max_retries must be at least 1, got {max_retries!r}")
        url = f"{self.base_url}/v1/query"
        payload = {"query": query_text}
        if conversation_id:
            payload["conversation_id"] = conversation_id
        if provider:
            payload["provider"] = provider
        if model:
            payload["model"] = model
        if attachments:
            payload["attachments"] = attachments

        last_exc = None
        for attempt in range(1, max_retries + 1):
            try:
                logger.info(
                    f"Sending OLS query (attempt {attempt}/{max_retries}): "
                    f"{query_text[:120]!r}..."
                )
                response = requests.post(
                    url,
                    json=payload,
                    headers=self._headers(),
                    verify=self.verify_tls,
                    timeout=self._REQUEST_TIMEOUT,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_exc = exc
                logger.warning(
                    f"OLS query timed out or connection failed "
                    f"(attempt {attempt}/{max_retries}): {exc}"
                )
                if attempt < max_retries:
                    time.sleep(retry_backoff)
                continue

            if not response.ok:
                logger.error(
                    f"OLS query failed — HTTP {response.status_code} "
                    f"(attempt {attempt}/{max_retries}): {response.text[:2000]}"
                )
                # 401/403 means the SA token expired.  Clear the cached token
                # so _headers() mints a fresh one on the next attempt, then
                # retry — don't raise immediately like other 4xx errors.
                if response.status_code in (401, 403):
                    self._token = None
                    if attempt < max_retries:
                        logger.info(
                            f"Token expired (HTTP {response.status_code}) — "
                            f"re-minting and retrying (attempt {attempt}/{max_retries})..."
                        )
                        continue
                    response.raise_for_status()
                # Other 4xx = bad request, no point retrying
                if response.status_code < 500:
                    response.raise_for_status()
                last_exc = None
                if attempt < max_retries:
                    logger.info(f"Retrying in {retry_backoff}s...")
                    time.sleep(retry_backoff)
                    # Re-mint token in case it expired during the backoff
                    self._token = None
                    continue
                response.raise_for_status()

            result = response.json()
            logger.info(
                f"OLS response received "
                f"(conversation_id={result.get('conversation_id')})"
            )
            return result

        # All retries exhausted — re-raise the last timeout exception if any
        if last_exc:
            raise last_exc
        response.raise_for_status()

    def list_conversations(self):
        """
        List all conversations for the current user (``GET /v1/conversations``).

        Returns:
            list: List of conversation summary dicts with ``conversation_id``,
                ``summary``, and ``message_count`` fields.
        """
        url = f"{self.base_url}/v1/conversations"
        logger.info("Listing OLS conversations")
        response = requests.get(
            url,
            headers=self._headers(),
            verify=self.verify_tls,
            timeout=self._REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        return response.json()

    def get_conversation(self, conversation_id):
        """
        Retrieve the full message history for a conversation
        (``GET /v1/conversations/{id}``).

        Args:
            conversation_id (str): The conversation ID to retrieve.

        Returns:
            dict: Conversation history object.
        """
        url = f"{self.base_url}/v1/conversations/{conversation_id}"
        logger.info(f"Getting OLS conversation: {conversation_id}")
        response = requests.get(
            url,
            headers=self._headers(),
            verify=self.verify_tls,
            timeout=self._REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        return response.json()

    def delete_conversation(self, conversation_id):
        """
        Delete a conversation's history
        (``DELETE /v1/conversations/{id}``).

        Args:
            conversation_id (str): The conversation ID to delete.

        Returns:
            bool: True on successful deletion (HTTP 204).
        """
        url = f"{self.base_url}/v1/conversations/{conversation_id}"
        logger.info(f"Deleting OLS conversation: {conversation_id}")
        response = requests.delete(
            url,
            headers=self._headers(),
            verify=self.verify_tls,
            timeout=self._REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        logger.info(f"Conversation {conversation_id} deleted")
        return True

    def submit_feedback(self, conversation_id, sentiment, feedback_text=None):
        """
        Submit sentiment feedback for a conversation
        (``POST /v1/feedback``).

        Args:
            conversation_id (str): The conversation ID to rate.
            sentiment (int): ``1`` for positive, ``-1`` for negative.
            feedback_text (str): Optional free-text feedback.

        Returns:
            dict: Response from the feedback endpoint.
        """
        url = f"{self.base_url}/v1/feedback"
        payload = {"conversation_id": conversation_id, "sentiment": sentiment}
        if feedback_text:
            payload["feedback_text"] = feedback_text
        logger.info(
            f"Submitting OLS feedback sentiment={sentiment} for conversation {conversation_id}"
        )
        response = requests.post(
            url,
            json=payload,
            headers=self._headers(),
            verify=self.verify_tls,
            timeout=self._REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        return response.json()


# ---------------------------------------------------------------------------
# DR Recipe prompt / response helpers
# ---------------------------------------------------------------------------

#: Minimal inline schema stub embedded in every OLS Recipe prompt so the model
#: never needs to search for it.  This avoids the model spending its entire
#: response budget on RAG / CRD-fetch tool calls when the doc search returns
#: off-topic results.
OLS_RECIPE_SCHEMA_STUB = """\
The ODF DR Recipe uses this schema (ramendr.openshift.io/v1alpha1):

apiVersion: ramendr.openshift.io/v1alpha1
kind: Recipe
metadata:
  name: <name>
  namespace: <app-namespace>
spec:
  appType: <app-name>
  groups:                        # resource groups (type: resource) or volume groups (type: volume)
    - name: <group-name>
      type: resource             # or: volume
      includedNamespaces: [<ns>]
      labelSelector:
        matchLabels:
          <key>: <value>
  volumes:                       # ALWAYS include when the app has PVCs; omit only when there are no PVCs
    name: <vol-group-name>       # IMPORTANT: volumes is a single object, NOT a list
    type: volume
    includedNamespaces: [<ns>]
    labelSelector:
      matchLabels:
        <key>: <value>
  hooks:                         # omit when no hooks are needed
    # exec/scale hook -- use 'ops' for type: exec and type: scale
    - name: <exec-hook-name>
      type: exec                 # or: scale
      namespace: <ns>
      labelSelector:
        matchLabels:
          <key>: <value>
      ops:
        - name: <op-name>
          command: '<shell-command-string>'  # must be a single string, NOT a list
          container: <container>
    # check hook -- use 'chks' (NOT 'ops') for type: check
    - name: <check-hook-name>
      type: check
      namespace: <ns>
      selectResource: deployment
      nameSelector: <app-name>-*    # use a wildcard suffix to match generated deployment names
      timeout: 120
      onError: fail
      chks:
        - name: <chk-name>
          timeout: 300
          onError: fail
          condition: "{$.spec.replicas} == {$.status.readyReplicas}"
  workflows:
    - name: backup
      sequence:
        - group: <group-name>             # reference a resource/volume group
        - hook: <hook-name>/<op-name>     # always use slash notation: hook-name/op-or-chk-name
    - name: restore
      sequence:
        - group: <group-name>
        - hook: <hook-name>/<chk-name>    # slash notation required for check hooks too

IMPORTANT RULES:
1. For type: check hooks, use 'chks' (NOT 'ops').  For type: exec/scale, use 'ops'.
2. Check conditions use JSONPath: condition: '{$.spec.replicas} == {$.status.readyReplicas}'
3. Workflow sequences MUST use slash notation: hook: <hook-name>/<op-or-chk-name>
4. spec.volumes is a single mapping object, never a YAML list.
5. ops[].command must be a plain string, never a YAML list.
6. For type: check hooks, use 'selectResource' and 'nameSelector' (with a wildcard suffix,
   e.g. busybox-*) instead of labelSelector to target the deployment by name.
7. ALWAYS include spec.volumes when the app has PVCs. Use labelSelector matching the PVC
   label from the user request. Never omit volumes just because a hooks section is present.

Respond with ONLY a ```yaml``` code block containing the complete Recipe manifest.
Do not search for documentation. Do not include explanatory text outside the code block.\
"""


def build_ols_recipe_prompt(user_request):
    """
    Prepend the inline Recipe schema stub to a user request string.

    This ensures the OLS model always has the Recipe CRD schema in context and
    does not spend its response budget on RAG / CRD-fetch tool calls.

    Args:
        user_request (str): The natural-language recipe request.

    Returns:
        str: Full prompt with schema context embedded.
    """
    logger.info(f"OLS query:\n{user_request}")
    return f"{OLS_RECIPE_SCHEMA_STUB}\n\n{user_request}"


def _iter_fenced_blocks(text):
    """
    Yield ``(info_string, body)`` for each markdown code fence in ``text``.

    Lines are scanned one by one: a fence opens with a line of at least three
    backticks (or tildes), and closes only with a line made of the same
    character, at least as long as the opening marker, with nothing else on
    it.  Any other backticks (e.g. inline or inside the body) are content.
    An unterminated fence runs to the end of the text.  Prose outside of
    fences is never yielded.

    Args:
        text (str): Markdown text to scan.

    Yields:
        tuple: (info_string (str), body (str)) for each fenced block.
    """
    fence_re = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
    marker = None
    info = ""
    body = []
    for line in text.splitlines():
        if marker is None:
            match = fence_re.match(line)
            if not match:
                continue
            opening, info = match.group(1), match.group(2).strip()
            # An info string of a backtick fence cannot contain backticks.
            if opening[0] == "`" and "`" in info:
                continue
            marker = opening
            body = []
            continue
        stripped = line.strip()
        if (
            stripped
            and stripped[0] == marker[0]
            and len(stripped) >= len(marker)
            and set(stripped) == {marker[0]}
            and len(line) - len(line.lstrip()) <= 3
        ):
            yield info, "\n".join(body)
            marker = None
        else:
            body.append(line)
    if marker is not None:
        yield info, "\n".join(body)


def extract_yaml_from_ols_response(response_text):
    """
    Extract the first YAML block from an OLS response string.

    OLS typically wraps the generated YAML in a markdown code fence
    (```yaml ... ```) or returns it inline.  This helper tries the fenced
    form first and falls back to parsing the full response body.

    Args:
        response_text (str): Raw text from the ``response`` key of an OLS
            query result.

    Returns:
        dict: Parsed YAML document, or ``None`` if no valid YAML was found.
    """
    import yaml

    # Try to extract a fenced YAML block.  OLS may use ```yaml, ```yml, or
    # an untagged ``` fence.  Accept any block whose content parses as a dict.
    # Skip blocks whose first token is a known non-yaml language tag.
    _SKIP_TAGS = {"python", "json", "bash", "sh", "text", "markdown"}
    _YAML_TAGS = {"yaml", "yml"}
    # Only the content of fenced blocks is considered here (prose is skipped).
    for info, body in _iter_fenced_blocks(response_text):
        tag = info.split()[0].lower() if info else ""
        # Known non-YAML language tag — skip this fence entirely.
        if tag in _SKIP_TAGS:
            continue
        if not info or tag in _YAML_TAGS:
            # Untagged or YAML-tagged fence — the body is the YAML document.
            content = body.strip()
        else:
            # Unknown text after the fence marker (could be YAML content such
            # as "apiVersion:") — keep it as part of the block.
            content = f"{info}\n{body}".strip()
        if not content:
            continue
        try:
            parsed = yaml.safe_load(content)
            if isinstance(parsed, dict):
                return parsed
        except yaml.YAMLError:
            continue

    # Fall back to parsing the whole response (only accept dicts, not bare strings)
    try:
        parsed = yaml.safe_load(response_text)
        return parsed if isinstance(parsed, dict) else None
    except yaml.YAMLError:
        return None
