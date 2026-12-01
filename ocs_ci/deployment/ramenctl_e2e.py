"""
This module runs ramendr e2e tests using the ramenctl tool after an RDR
deployment. It is split out of ocs_ci/deployment/deployment.py to keep the
deployment module focused on deployment and to group all ramenctl e2e logic
in one place.
"""

import logging
import os
import shutil
import tempfile

import yaml

from ocs_ci.framework import config
from ocs_ci.helpers.dr_helpers import get_cluster_set_name
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.utils import (
    get_non_acm_and_non_recovery_cluster_config,
    get_primary_cluster_config,
)
from ocs_ci.utility import templating
from ocs_ci.utility.utils import (
    clone_repo,
    exec_cmd,
    ocsci_log_path,
    run_cmd,
    TimeoutSampler,
)

logger = logging.getLogger(__name__)


class RamenctlE2E(object):
    """
    Run ramendr e2e tests using the ramenctl tool after an RDR deployment.

    The caller (the DR operators deployment) constructs this with the DR
    policy name created during deployment and the S3 metadata object used to
    poll DRPolicy status, then calls run().
    """

    def __init__(self, dr_policy_name, meta_obj):
        """
        Args:
            dr_policy_name (str): Name of the DRPolicy created during the RDR
                deployment (used to reuse its drClusters and as a fallback).
            meta_obj: S3 metadata object store instance; its ``_get_status``
                is used to poll the DRPolicy status.

        """
        self.dr_policy_name = dr_policy_name
        self.meta_obj = meta_obj

    def run(self):
        """
        Run ramendr e2e tests using ramenctl tool after RDR deployment.

        Activated by passing conf/ocsci/run_ramenctl_e2e.yaml via
        --ocsci-conf. Clones ramenctl repo, builds the binary, generates
        config via 'ramenctl init', and runs e2e tests.

        Must be called after deploy_dr_policy() to ensure all DR resources
        are configured and self.dr_policy_name is set.

        """
        run_e2e = config.ENV_DATA.get("run_ramenctl_e2e")
        if not run_e2e:
            return

        if not self.dr_policy_name:
            logger.error("[ramenctl-e2e] dr_policy_name not set, skipping e2e tests")
            return

        logger.info("[ramenctl-e2e] Starting ramenctl e2e test execution")

        # Create a dedicated DRPolicy for the e2e run and point
        # ramenctl at it. The existing deployment DRPolicy
        # is left intact, so both policies exist.
        # On failure, fall back to the existing policy so tests can still run.
        try:
            self.dr_policy_name = self._create_ramenctl_dr_policy()
        except Exception:
            logger.exception(
                "[ramenctl-e2e] Failed to create DRPolicy; "
                f"falling back to existing DRPolicy {self.dr_policy_name}"
            )

        ramenctl_repo_url = constants.RAMENCTL_REPO_URL
        ramenctl_branch = constants.RAMENCTL_REPO_BRANCH

        ramenctl_clone_dir = os.path.join(constants.EXTERNAL_DIR, "ramenctl-e2e")
        logger.info(f"[ramenctl-e2e] Using directory: {ramenctl_clone_dir}")

        try:
            logger.info(
                f"[ramenctl-e2e] Cloning ramenctl from {ramenctl_repo_url} "
                f"(branch: {ramenctl_branch})"
            )
            try:
                clone_repo(
                    url=ramenctl_repo_url,
                    location=ramenctl_clone_dir,
                    branch=ramenctl_branch,
                )
            except Exception:
                logger.exception("[ramenctl-e2e] Failed to clone ramenctl repo")
                logger.warning("[ramenctl-e2e] Skipping ramenctl e2e tests")
                return

            if not self._install_ramenctl(ramenctl_clone_dir):
                logger.warning("[ramenctl-e2e] Skipping e2e tests due to build failure")
                return

            config_file = self._generate_ramenctl_config(ramenctl_clone_dir)
            if not config_file:
                logger.warning(
                    "[ramenctl-e2e] Skipping e2e tests due to config generation failure"
                )
                return

            self._execute_ramenctl_e2e(ramenctl_clone_dir, config_file)

            logger.info("[ramenctl-e2e] Completed ramenctl e2e test execution")
        finally:
            logger.info(
                f"[ramenctl-e2e] Cleaning up temporary directory: {ramenctl_clone_dir}"
            )
            shutil.rmtree(ramenctl_clone_dir, ignore_errors=True)

    def _create_ramenctl_dr_policy(self):
        """
        Create a dedicated DRPolicy for the ramenctl e2e run.

        deploy_dr_policy() already created the standard RDR DRPolicy (e.g.
        odr-policy-5m). This creates an additional DRPolicy (default 1m,
        configurable via ENV_DATA.ramenctl_dr_policy_interval), reusing the
        same drClusters as the existing policy, so both policies exist on the hub.
        Idempotent: reuses the policy if it already exists.

        Returns:
            str: Name of the short-interval DRPolicy to use for the e2e run

        """
        interval = config.ENV_DATA.get("ramenctl_dr_policy_interval", 1)

        old_ctx = config.cur_index
        try:
            config.switch_acm_ctx()

            # Reuse the drClusters from the existing deployment DRPolicy.
            existing_policy = ocp.OCP(
                kind=constants.DRPOLICY,
                resource_name=self.dr_policy_name,
                namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
            )
            dr_clusters = existing_policy.get()["spec"]["drClusters"]

            # Include the DR cluster pair in the policy identity so multi-pair
            # (multi-RDR) runs do not collide on a shared odr-policy-<interval>m
            # name, matching the naming convention used by deploy_dr_policy().
            new_policy_name = f"odr-policy-{interval}m-" + "-".join(dr_clusters)

            new_policy = ocp.OCP(
                kind=constants.DRPOLICY,
                resource_name=new_policy_name,
                namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
            )
            if new_policy.is_exist():
                # Only reuse when the existing policy targets the same cluster
                # pair; a mismatch means a stale/foreign policy shares the name.
                existing_dr_clusters = new_policy.get()["spec"].get("drClusters", [])
                if existing_dr_clusters != dr_clusters:
                    raise UnexpectedBehaviour(
                        f"DRPolicy '{new_policy_name}' exists with drClusters "
                        f"{existing_dr_clusters}, expected {dr_clusters}"
                    )
                logger.info(
                    f"[ramenctl-e2e] DRPolicy '{new_policy_name}' already exists "
                    "— reusing"
                )
            else:
                policy_data = {
                    "apiVersion": "ramendr.openshift.io/v1alpha1",
                    "kind": "DRPolicy",
                    "metadata": {
                        "name": new_policy_name,
                        "labels": {
                            "cluster.open-cluster-management.io/backup": "resource"
                        },
                    },
                    "spec": {
                        "drClusters": dr_clusters,
                        "schedulingInterval": f"{interval}m",
                    },
                }
                policy_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="ramenctl_dr_policy_", delete=False
                )
                templating.dump_data_to_temp_yaml(policy_data, policy_yaml.name)
                logger.info(
                    f"[ramenctl-e2e] Creating {interval}m DRPolicy "
                    f"'{new_policy_name}' with drClusters {dr_clusters}"
                )
                exec_cmd(f"oc create -f {policy_yaml.name}")

            # Wait for the new DRPolicy to reach the Succeeded state.
            new_policy.get()
            sample = TimeoutSampler(
                timeout=600,
                sleep=3,
                func=self.meta_obj._get_status,
                resource_data=new_policy,
            )
            if not sample.wait_for_func_status(True):
                raise TimeoutExpiredError(
                    f"DRPolicy '{new_policy_name}' failed to reach Succeeded state"
                )
            logger.info(f"[ramenctl-e2e] DRPolicy '{new_policy_name}' is ready")
            return new_policy_name
        finally:
            config.switch_ctx(old_ctx)

    def _install_ramenctl(self, ramenctl_dir):
        """
        Build ramenctl binary from the cloned repository.

        Args:
            ramenctl_dir (str): Path to cloned ramenctl repository

        Returns:
            bool: True if build successful, False otherwise

        """
        logger.info("[ramenctl-e2e] Building ramenctl binary")
        logger.info(f"[ramenctl-e2e] Build directory: {ramenctl_dir}")

        build_cmd = f"cd {ramenctl_dir} && make ramenctl"
        logger.info(f"[ramenctl-e2e] Build command: {build_cmd}")
        try:
            output = run_cmd(build_cmd, timeout=600, shell=True)
            logger.info("[ramenctl-e2e] ramenctl binary built successfully")
            logger.info(f"[ramenctl-e2e] Build output:\n{output}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] Failed to build ramenctl binary: {e}")
            return False

        binary_path = f"{ramenctl_dir}/ramenctl"
        if not os.path.exists(binary_path):
            logger.error(
                f"[ramenctl-e2e] Binary not found at {binary_path} after build"
            )
            return False

        # Verify binary by running help command (ramenctl doesn't support --version)
        verify_cmd = f"cd {ramenctl_dir} && ./ramenctl help"
        logger.info(f"[ramenctl-e2e] Verifying binary with command: {verify_cmd}")
        try:
            run_cmd(verify_cmd, shell=True)
            logger.info(f"[ramenctl-e2e] ramenctl binary ready at {binary_path}")
        except CommandFailed as e:
            logger.warning(
                f"[ramenctl-e2e] Failed to verify binary, but it exists: {e}"
            )
            return False

        return True

    def _generate_ramenctl_config(self, ramenctl_dir):
        """
        Generate ramenctl configuration file using ramenctl init and
        populate it with cluster information.

        Args:
            ramenctl_dir (str): Path to cloned ramenctl repository

        Returns:
            str: Path to generated config file, or None if generation failed

        """
        logger.info("[ramenctl-e2e] Generating ramenctl configuration")

        init_cmd = f"cd {ramenctl_dir} && ./ramenctl init"
        logger.info(f"[ramenctl-e2e] Init command: {init_cmd}")
        try:
            output = run_cmd(init_cmd, timeout=60, shell=True)
            logger.info("[ramenctl-e2e] Generated default config with ramenctl init")
            logger.info(f"[ramenctl-e2e] Init output:\n{output}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] Failed to run ramenctl init: {e}")
            return None

        config_file = f"{ramenctl_dir}/config.yaml"

        logger.info("[ramenctl-e2e] Building config content with cluster details")
        try:
            ramenctl_config = self._build_ramenctl_config_content(ramenctl_dir)
        except Exception:
            logger.exception("[ramenctl-e2e] Failed to build ramenctl config")
            return None

        try:
            with open(config_file, "w") as f:
                yaml.dump(ramenctl_config, f, default_flow_style=False)
            logger.info(f"[ramenctl-e2e] Updated config at {config_file}")
            config_content = yaml.dump(ramenctl_config, default_flow_style=False)
            logger.info(f"[ramenctl-e2e] Config content:\n{config_content}")
        except IOError as e:
            logger.error(f"[ramenctl-e2e] Failed to write config file: {e}")
            return None

        return config_file

    def _build_ramenctl_config_content(self, ramenctl_dir):
        """
        Build ramenctl configuration content with cluster details.

        Copies kubeconfig files to ramenctl directory and generates config
        matching ramenctl expected format:
        - clusters: dict with hub, passive-hub, c1, c2, etc.
        - clusterSet: ManagedClusterSet name (fetched dynamically)
        - drPolicy: DR policy name (from self.dr_policy_name)
        - pvcSpecs: storage class configurations
        - deployers: deployment types to test
        - tests: test cases to run

        Args:
            ramenctl_dir (str): Path to ramenctl repository directory

        Returns:
            dict: Configuration dictionary for ramenctl

        """
        old_ctx = config.cur_index
        clusters_config = {}

        try:
            config.switch_acm_ctx()
            hub_kubeconfig = config.RUN.get("kubeconfig")

            if hub_kubeconfig and os.path.exists(hub_kubeconfig):
                hub_dest = os.path.join(ramenctl_dir, "hub.yaml")
                shutil.copy(hub_kubeconfig, hub_dest)
                clusters_config["hub"] = {"kubeconfig": "hub.yaml"}
                logger.info(
                    f"[ramenctl-e2e] Copied hub kubeconfig from {hub_kubeconfig} to {hub_dest}"
                )
            else:
                logger.warning(
                    f"[ramenctl-e2e] Hub kubeconfig not found at {hub_kubeconfig}"
                )

            clusters_config["passive-hub"] = {"kubeconfig": ""}

            dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
            if dr_cluster_relations:
                dr_cluster_names = dr_cluster_relations[0]
                managed_clusters = [
                    cluster
                    for cluster in config.clusters
                    if cluster.ENV_DATA["cluster_name"] in dr_cluster_names
                ]
            else:
                # Mirror deploy_dr_policy()'s DRPolicy membership: the policy
                # only includes the primary and secondary DR clusters and
                # excludes recovery clusters, so exclude them here too instead
                # of assigning a recovery cluster as c1/c2.
                managed_clusters = get_non_acm_and_non_recovery_cluster_config()

            if not managed_clusters:
                logger.warning("[ramenctl-e2e] No DR-policy managed clusters found")

            # Order managed clusters primary-then-secondary (matching the DR
            # policy's drClusters order) so the primary is assigned c1 downstream
            # rather than relying on config.clusters order.
            primary_cluster_name = get_primary_cluster_config().ENV_DATA["cluster_name"]
            managed_clusters = sorted(
                managed_clusters,
                key=lambda cluster: cluster.ENV_DATA.get("cluster_name")
                != primary_cluster_name,
            )

            for idx, cluster in enumerate(managed_clusters, start=1):
                cluster_name = cluster.ENV_DATA.get("cluster_name", f"cluster-{idx}")
                cluster_kubeconfig = cluster.RUN.get("kubeconfig")
                logger.info(
                    f"[ramenctl-e2e] Processing cluster c{idx} ({cluster_name}), "
                    f"kubeconfig: {cluster_kubeconfig}"
                )
                if cluster_kubeconfig and os.path.exists(cluster_kubeconfig):
                    cluster_dest = os.path.join(ramenctl_dir, f"c{idx}.yaml")
                    shutil.copy(cluster_kubeconfig, cluster_dest)
                    clusters_config[f"c{idx}"] = {"kubeconfig": f"c{idx}.yaml"}
                    logger.info(
                        f"[ramenctl-e2e] Copied c{idx} kubeconfig from {cluster_kubeconfig} to {cluster_dest}"
                    )

            dr_policy_name = self.dr_policy_name
            logger.info(f"[ramenctl-e2e] Using DRPolicy: {dr_policy_name}")

            cluster_set_list = get_cluster_set_name()
            cluster_set = cluster_set_list[0] if cluster_set_list else "default"
            logger.info(f"[ramenctl-e2e] Using ManagedClusterSet: {cluster_set}")

        finally:
            config.switch_ctx(old_ctx)

        pvc_specs = [
            {
                "name": "rbd",
                "storageClassName": "ocs-storagecluster-ceph-rbd",
                "accessModes": "ReadWriteOnce",
            },
            {
                "name": "cephfs",
                "storageClassName": "ocs-storagecluster-cephfs",
                "accessModes": "ReadWriteMany",
            },
        ]

        # Build deployers - match ramenctl init defaults
        deployers = [
            {
                "name": "appset",
                "type": "appset",
                "description": "ApplicationSet deployer for ArgoCD",
            },
            {
                "name": "subscr",
                "type": "subscr",
                "description": "Subscription deployer for OCM subscriptions",
            },
            {
                "name": "disapp",
                "type": "disapp",
                "description": "Discovered Application deployer",
            },
            {
                "name": "disapp-recipe",
                "type": "disapp",
                "recipe": {"type": "generate"},
                "description": "Discovered Application deployer with recipe",
            },
            {
                "name": "disapp-recipe-check",
                "type": "disapp",
                "recipe": {"type": "generate", "checkHook": True},
                "description": "Discovered Application deployer with recipe using check hook",
            },
            {
                "name": "disapp-recipe-exec",
                "type": "disapp",
                "recipe": {"type": "generate", "execHook": True},
                "description": "Discovered Application deployer with recipe using exec hook",
            },
            {
                "name": "disapp-recipe-check-exec",
                "type": "disapp",
                "recipe": {"type": "generate", "checkHook": True, "execHook": True},
                "description": "Discovered Application deployer with recipe using check and exec hooks",
            },
        ]

        tests = [
            {
                "workload": "deploy",
                "deployer": "appset",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "appset",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "subscr",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "subscr",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "disapp",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "disapp",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "disapp-recipe-check-exec",
                "pvcSpec": "rbd",
            },
        ]

        # Build final config structure matching ramenctl format
        ramenctl_config = {
            "clusters": clusters_config,
            "clusterSet": cluster_set,
            "drPolicy": dr_policy_name,
            "repo": {
                "url": "https://github.com/RamenDR/ocm-ramen-samples.git",
                "branch": "main",
            },
            "pvcSpecs": pvc_specs,
            "deployers": deployers,
            "tests": tests,
        }

        return ramenctl_config

    def _execute_ramenctl_e2e(self, ramenctl_dir, config_file):
        """
        Execute ramenctl test run command.

        Logs errors if tests fail but does not raise exceptions to allow
        deployment to continue.

        Args:
            ramenctl_dir (str): Path to ramenctl repository
            config_file (str): Path to ramenctl config file (should be config.yaml)

        """
        logger.info("[ramenctl-e2e] Executing ramenctl test run")

        # Store test results at a persistent path outside ramenctl_dir so they
        # survive cleanup of the cloned repository directory.
        output_path = os.path.join(ocsci_log_path(), "ramenctl-e2e-results")

        e2e_cmd = " ".join(
            [
                "cd",
                ramenctl_dir,
                "&&",
                "./ramenctl",
                "test",
                "run",
                "-o",
                output_path,
            ]
        )

        logger.info(f"[ramenctl-e2e] Running command: {e2e_cmd}")
        logger.info(f"[ramenctl-e2e] Test results will be saved to: {output_path}")

        e2e_timeout = 7200

        try:
            output = run_cmd(e2e_cmd, timeout=e2e_timeout, shell=True)
            logger.info("[ramenctl-e2e] E2E tests completed successfully")
            logger.info(f"[ramenctl-e2e] Test output:\n{output}")
            logger.info(f"[ramenctl-e2e] Test results available at: {output_path}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] E2E tests failed: {e}")
            logger.error(f"[ramenctl-e2e] Check detailed results at: {output_path}")
            # The results dir under the ocs-ci log path is not part of the job's
            # archived artifacts, so echo the ramenctl run log into the
            # deployment log (which is archived) to preserve the root cause.
            self._log_ramenctl_result_file(output_path)
        finally:
            self._make_ramenctl_results_readable(output_path)
            # Always attempt to tear down the test artifacts deployed on the
            # clusters by the test run, while config.yaml still exists in
            # ramenctl_dir. Best-effort: failures must not block workspace
            # deletion in the caller.
            self._clean_ramenctl_e2e(ramenctl_dir)

    def _make_ramenctl_results_readable(self, output_path):
        """
        Make a ramenctl results directory readable.

        ramenctl creates its output directory and files with owner-only
        permissions, so they are not accessible to the Jenkins artifact
        server that serves the ocs-ci log directory. Apply ``o+rX``
        recursively (read for files, read+traverse for directories) so the
        results can be browsed. Best-effort: never raises.

        Args:
            output_path (str): ramenctl output directory to make readable

        """
        if not os.path.isdir(output_path):
            return
        try:
            run_cmd(f"chmod -R o+rX {output_path}", shell=True)
            logger.info(f"[ramenctl-e2e] Made results readable at: {output_path}")
        except Exception as e:
            logger.warning(
                f"[ramenctl-e2e] Could not relax permissions on {output_path}: {e}"
            )

    def _log_ramenctl_result_file(self, output_path, max_lines=500):
        """
        Echo the ramenctl test run log into the deployment log.

        The results directory under the ocs-ci log path is not part of the
        Jenkins job's archived artifacts, so on failure its contents are lost
        once the agent workspace is reclaimed. Dumping the tail of
        ``test-run.log`` into the deployment log (which is archived) keeps the
        root cause available. Best-effort: never raises.

        Args:
            output_path (str): ramenctl test run output directory (``-o``)
            max_lines (int): maximum number of trailing lines to log

        """
        log_file = os.path.join(output_path, "test-run.log")
        try:
            if not os.path.exists(log_file):
                logger.warning(f"[ramenctl-e2e] Result log not found at {log_file}")
                return
            with open(log_file) as f:
                lines = f.readlines()
            tail = lines[-max_lines:]
            truncated = len(lines) > max_lines
            logger.error(
                f"[ramenctl-e2e] Contents of {log_file} "
                f"({'last ' + str(max_lines) + ' of ' + str(len(lines)) if truncated else str(len(lines))} lines):\n"
                + "".join(tail)
            )
        except Exception as e:
            logger.warning(f"[ramenctl-e2e] Could not read result log {log_file}: {e}")

    def _clean_ramenctl_e2e(self, ramenctl_dir):
        """
        Best-effort cleanup of test artifacts deployed by the ramenctl test run.

        Runs ``ramenctl test clean`` with a dedicated output directory so the
        test run's diagnostic results are preserved, and swallows any error so
        the caller can proceed with workspace deletion.

        Args:
            ramenctl_dir (str): Path to ramenctl repository

        """
        logger.info("[ramenctl-e2e] Cleaning up ramenctl test artifacts")

        # Keep cleanup diagnostics separate from the test run results so this
        # step does not overwrite or remove them.
        clean_output_path = os.path.join(ocsci_log_path(), "ramenctl-e2e-clean-results")

        clean_cmd = " ".join(
            [
                "cd",
                ramenctl_dir,
                "&&",
                "./ramenctl",
                "test",
                "clean",
                "-o",
                clean_output_path,
            ]
        )

        logger.info(f"[ramenctl-e2e] Running cleanup command: {clean_cmd}")
        try:
            output = run_cmd(clean_cmd, timeout=3600, shell=True)
            logger.info("[ramenctl-e2e] Test artifacts cleaned successfully")
            logger.info(f"[ramenctl-e2e] Cleanup output:\n{output}")
        except Exception as e:
            logger.warning(
                "[ramenctl-e2e] Test cleanup failed, continuing with workspace "
                f"deletion: {e}"
            )
        finally:
            # Make cleanup diagnostics browsable from the Jenkins log dir too.
            self._make_ramenctl_results_readable(clean_output_path)
