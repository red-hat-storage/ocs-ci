"""
General OCP object
"""

import inspect
import logging
import os
import re
import shlex
import tempfile
import time
import yaml
import json
import copy

from ocs_ci.ocs.exceptions import (
    CommandFailed,
    NotSupportedFunctionError,
    NonUpgradedImagesFoundError,
    ResourceWrongStatusException,
    ResourceNameNotSpecifiedException,
    TimeoutExpiredError,
)
from ocs_ci.utility.proxy import update_kubeconfig_with_proxy_url_for_client
from ocs_ci.utility.retry import retry, catch_exceptions
from ocs_ci.utility.utils import TimeoutSampler
from ocs_ci.utility.utils import (
    exec_cmd,
    run_cmd,
    update_container_with_mirrored_image,
    wait_for_machineconfigpool_status,
)
from ocs_ci.utility.templating import dump_data_to_temp_yaml, load_yaml
from ocs_ci.utility import version
from ocs_ci.ocs import constants
from ocs_ci.framework import config

log = logging.getLogger(__name__)


class OCP(object):
    """
    A basic OCP object to run basic 'oc' commands
    """

    # If the resource has the phase in its metadata, set this _has_phase
    # class member to True in the child class.
    _has_phase = False

    def __init__(
        self,
        api_version="v1",
        kind="Service",
        namespace=None,
        resource_name="",
        selector=None,
        field_selector=None,
        cluster_kubeconfig="",
        threading_lock=None,
        silent=False,
        skip_tls_verify=False,
    ):
        """
        Initializer function. Avoid shallow request, func is resource consuming

        Args:
            api_version (str): TBD
            kind (str): TBD
            namespace (str): The name of the namespace to use
            resource_name (str): Resource name
            selector (str): The label selector to look for. It has higher
                priority than resource_name and is used instead of the name.
            field_selector (str): Selector (field query) to filter on, supports
                '=', '==', and '!='. (e.g. status.phase=Running)
            cluster_kubeconfig (str): Path to the cluster kubeconfig file. Useful in a multicluster configuration
            threading_lock (threading.RLock): threading.RLock object that is used
                for handling concurrent oc commands
            silent (bool): If True will silent errors from the server, default false
            skip_tls_verify (bool): Adding '--insecure-skip-tls-verify' to oc command for
                exec_oc_cmd
        """
        self._api_version = api_version
        self._kind = kind
        self._namespace = namespace
        self._resource_name = resource_name
        self._data = {}
        self.selector = selector
        self.field_selector = field_selector
        # In provider mode multicluster run, certain kind of resources are available in the provider cluster only.
        # Setting cluster_kubeconfig of provider cluster in such cases will enable running "oc" commands seamlessly even
        # when dealing with two instances of this class simultaneously despite the cluster context. This is achievable
        # because all the methods use "exec_oc_cmd" method to run "oc" commmands. Primary cluster context being a
        # client cluster, the test cases need not switch context to provider cluster before initializing a resource of
        # the kinds listed in constants.PROVIDER_CLUSTER_RESOURCE_KINDS
        if (
            (not cluster_kubeconfig)
            and config.multicluster
            and (
                "hci_" in config.ENV_DATA["platform"]
                or "ibm_hci" in config.ENV_DATA["platform"]
            )
            and kind.lower() in constants.PROVIDER_CLUSTER_RESOURCE_KINDS
        ):
            provider_cluster_index = config.get_provider_index()
            provider_kubeconfig_path = os.path.join(
                config.clusters[provider_cluster_index].ENV_DATA["cluster_path"],
                config.clusters[provider_cluster_index].RUN.get("kubeconfig_location"),
            )
            self.cluster_kubeconfig = provider_kubeconfig_path
            # TODO : self.cluster_context = provider_cluster_index, remove cluster_kubeconfig check in if condition
        else:
            self.cluster_kubeconfig = cluster_kubeconfig
        self.threading_lock = threading_lock
        self.silent = silent
        self.skip_tls_verify = skip_tls_verify
        # TODO: Set cluster_context based on the conditions of setting cluster_kubeconfig. Currently, setting
        #  cluster_context expects the current context to be the cluster where the resource is present.
        #  This cannot deal with simultaneous usage of two instances in two different clusters.
        self.cluster_context = config.cluster_ctx.MULTICLUSTER.get("multicluster_index")

    @property
    def api_version(self):
        return self._api_version

    @property
    def kind(self):
        return self._kind

    @property
    def namespace(self):
        return self._namespace

    @property
    def resource_name(self):
        return self._resource_name

    @property
    def data(self, silent=False):
        if self._data:
            return self._data
        if self.silent:
            silent = True
        self._data = self.get(silent=silent)
        return self._data

    def reload_data(self):
        """
        Reloading data of OCP object
        """
        self._data = self.get()

    def exec_oc_cmd(
        self,
        command,
        out_yaml_format=True,
        secrets=None,
        timeout=600,
        ignore_error=False,
        silent=False,
        cluster_config=None,
        skip_tls_verify=False,
        output_file=None,
        **kwargs,
    ):
        """
        Executing 'oc' command

        Args:
            command (str): The command to execute (e.g. create -f file.yaml)
                without the initial 'oc' at the beginning
            out_yaml_format (bool): whether to return  yaml loaded python
                object or raw output
            secrets (list): A list of secrets to be masked with asterisks
                This kwarg is popped in order to not interfere with
                subprocess.run(``**kwargs``)
            timeout (int): timeout for the oc_cmd, defaults to 600 seconds
            ignore_error (bool): True if ignore non zero return code and do not
                raise the exception.
            silent (bool): If True will silent errors from the server, default false
            cluster_config (MultiClusterConfig): cluster_config will be used only in the context of multiclsuter
                executions
            skip_tls_verify (bool): Adding '--insecure-skip-tls-verify' to oc command
            output_file (str): path where to write output of stdout and stderr from command - apply only when
                silent mode is True

        Returns:
            dict: Dictionary represents a returned yaml file.
            str: If out_yaml_format is False.

        """
        # switch to a context where the resource was created
        original_context = None
        if (
            config.cluster_ctx.MULTICLUSTER.get("multicluster_index")
            != self.cluster_context
        ):
            original_context = config.cluster_ctx.MULTICLUSTER.get("multicluster_index")
            config.switch_ctx(self.cluster_context)

        oc_cmd = "oc "
        env_kubeconfig = None
        if not cluster_config:
            cluster_config = config
            env_kubeconfig = os.getenv("KUBECONFIG")
        kubeconfig_path = (
            self.cluster_kubeconfig if os.path.exists(self.cluster_kubeconfig) else None
        )

        if kubeconfig_path or not env_kubeconfig or not os.path.exists(env_kubeconfig):
            cluster_dir_kubeconfig = kubeconfig_path or os.path.join(
                cluster_config.ENV_DATA["cluster_path"],
                cluster_config.RUN.get("kubeconfig_location"),
            )
            if os.path.exists(cluster_dir_kubeconfig):
                oc_cmd += f"--kubeconfig {cluster_dir_kubeconfig} "

        if self.namespace:
            oc_cmd += f"-n {self.namespace} "
        if skip_tls_verify or self.skip_tls_verify:
            command += " --insecure-skip-tls-verify"

        oc_cmd += command
        out = run_cmd(
            cmd=oc_cmd,
            secrets=secrets,
            timeout=timeout,
            ignore_error=ignore_error,
            threading_lock=self.threading_lock,
            silent=silent,
            cluster_config=cluster_config,
            output_file=output_file,
            **kwargs,
        )

        try:
            if out.startswith("hints = "):
                out = out[out.index("{") :]
        except ValueError:
            pass

        if original_context is not None:
            config.switch_ctx(original_context)

        if out_yaml_format:
            return yaml.load(out, Loader=yaml.CSafeLoader)
        return out

    @retry(CommandFailed, tries=3, delay=30, backoff=1)
    def exec_oc_debug_cmd(
        self,
        node,
        cmd_list,
        timeout=300,
        namespace="default",
        use_root=True,
        secrets=None,
        silent=False,
    ):
        """
        Function to execute "oc debug" command on OCP node

        Args:
            node (str): Node name where the command to be executed
            cmd_list (list): List of commands eg: ['cmd1', 'cmd2']
            timeout (int): timeout for the exec_oc_cmd, defaults to 600 seconds
            namespace (str): Namespace name which will be used to create debug pods
                It will use default namespace if not specified. openshift-stroage
                namespace cannot be used from 4.19 because we are hitting: violates PodSecurity
            use_root (bool): Whether to use root user or not for running the command.
            secrets (list): A list of secrets to be masked with asterisks in logs.
            silent (bool): If True, suppress Command stderr WARNING (oc debug
                always prints Starting/Removing pod chatter on stderr).

        Returns:
            out (str): Returns output of the executed command/commands

        Raises:
            CommandFailed: When failure in command execution
        """
        # Appending one empty value in list for string manipulation
        create_cmd_list = copy.deepcopy(cmd_list)
        create_cmd_list.append(" ")
        err_msg = "CMD FAILED"
        if use_root:
            root_option = " chroot /host /bin/bash -c "
        else:
            root_option = " /bin/bash -c "
        cmd = f" || echo '{err_msg}';".join(create_cmd_list)
        debug_cmd = (
            f"debug nodes/{node} --to-namespace={namespace} "
            f' -- {root_option} "{cmd}"'
        )
        out = str(
            self.exec_oc_cmd(
                command=debug_cmd,
                out_yaml_format=False,
                timeout=timeout,
                secrets=secrets,
                silent=silent,
            )
        )
        if err_msg in out:
            raise CommandFailed
        else:
            return out

    def get(
        self,
        resource_name="",
        out_yaml_format=True,
        selector=None,
        all_namespaces=False,
        retry=0,
        wait=3,
        dont_raise=False,
        silent=False,
        field_selector=None,
        cluster_config=None,
        skip_tls_verify=False,
    ):
        """
        Get command - 'oc get <resource>'

        Args:
            resource_name (str): The resource name to fetch
            out_yaml_format (bool): Adding '-o yaml' to oc command
            selector (str): The label selector to look for.
            all_namespaces (bool): Equal to oc get <resource> -A
            retry (int): Number of attempts to retry to get resource
            wait (int): Number of seconds to wait between attempts for retry
            dont_raise (bool): If True will raise when get is not found
            field_selector (str): Selector (field query) to filter on, supports
                '=', '==', and '!='. (e.g. status.phase=Running)
            skip_tls_verify (bool): Adding '--insecure-skip-tls-verify' to oc command

        Example:
            get('my-pv1')

        Returns:
            dict: Dictionary represents a returned yaml file
            None: Incase dont_raise is True and get is not found

        """
        if not cluster_config:
            cluster_config = config
        resource_name = resource_name if resource_name else self.resource_name
        selector = selector if selector else self.selector
        field_selector = field_selector if field_selector else self.field_selector
        kind = self.kind
        if kind == constants.NETWORK_ATTACHMENT_DEFINITION:
            # https://github.com/k8snetworkplumbingwg/multus-cni/issues/295
            kind = "network-attachment-definition"
        if selector or field_selector:
            resource_name = ""
        command = f"get {kind} {resource_name}"
        if all_namespaces and not self.namespace:
            command += " -A"
        elif self.namespace:
            command += f" -n {self.namespace}"
        if selector is not None:
            command += f" --selector={selector}"
        if field_selector is not None:
            command += f" --field-selector={field_selector}"
        if out_yaml_format:
            command += " -o yaml"
        retry += 1
        while retry:
            try:
                return self.exec_oc_cmd(
                    command,
                    silent=silent,
                    cluster_config=cluster_config,
                    skip_tls_verify=skip_tls_verify,
                )
            except CommandFailed as ex:
                if not silent:
                    log.warning(
                        f"Failed to get resource: {resource_name} of kind: "
                        f"{kind}, selector: {selector}, Error: {ex}"
                    )
                retry -= 1
                if not retry:
                    if not silent:
                        log.warning("Number of attempts to get resource reached!")
                    if not dont_raise:
                        raise
                    else:
                        return None
                else:
                    log.info(
                        f"Number of attempts: {retry} to get resource: "
                        f"{resource_name}, selector: {selector}, remain! "
                        f"Trying again in {wait} sec."
                    )
                    time.sleep(wait if wait else 1)

    def describe(self, resource_name="", selector=None, all_namespaces=False):
        """
        Get command - 'oc describe <resource>'

        Args:
            resource_name (str): The resource name to fetch
            selector (str): The label selector to look for
            all_namespaces (bool): Equal to oc describe <resource> -A

        Example:
            describe('my-pv1')

        Returns:
            dict: Dictionary represents a returned yaml file
        """
        command = f"describe {self.kind} {resource_name}"
        if all_namespaces and not self.namespace:
            command += " -A"
        if selector is not None:
            command += f" --selector={selector}"
        return self.exec_oc_cmd(command, out_yaml_format=False)

    def create(self, yaml_file=None, resource_name="", out_yaml_format=True):
        """
        Creates a new resource

        Args:
            yaml_file (str): Path to a yaml file to use in 'oc create -f
                file.yaml
            resource_name (str): Name of the resource you want to create
            out_yaml_format (bool): Determines if the output should be
                formatted to a yaml like string

        Returns:
            dict: Dictionary represents a returned yaml file
        """
        if not (yaml_file or resource_name):
            raise CommandFailed(
                "At least one of resource_name or yaml_file have to " "be provided"
            )
        command = "create "
        if yaml_file:
            command += f"-f {yaml_file}"
            if config.RUN.get("resource_checker"):
                yaml_dct = load_yaml(yaml_file)
                kind = yaml_dct["kind"]
                if kind == "PersistentVolume":
                    config.RUN["RESOURCE_DICT_TEST"]["pv"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "Pod":
                    config.RUN["RESOURCE_DICT_TEST"]["pod"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "StorageClass":
                    config.RUN["RESOURCE_DICT_TEST"]["sc"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "PersistentVolumeClaim":
                    config.RUN["RESOURCE_DICT_TEST"]["pvc"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "Namespace":
                    config.RUN["RESOURCE_DICT_TEST"]["namespace"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "volumesnapshot":
                    config.RUN["RESOURCE_DICT_TEST"]["vs"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "CephFileSystem":
                    config.RUN["RESOURCE_DICT_TEST"]["cephfs"].append(
                        yaml_dct["metadata"]["name"]
                    )
                if kind == "CephBlockPool":
                    config.RUN["RESOURCE_DICT_TEST"]["cephbp"].append(
                        yaml_dct["metadata"]["name"]
                    )

        elif resource_name:
            # e.g "oc namespace my-project"
            command += f"{self.kind} {resource_name}"
            if config.RUN.get("resource_checker"):
                config.RUN["RESOURCE_DICT_TEST"][self.kind] = resource_name
        if out_yaml_format:
            command += " -o yaml"
        output = self.exec_oc_cmd(command)
        log.debug(f"{yaml.dump(output)}")
        self.cluster_context = config.cluster_ctx.MULTICLUSTER.get("multicluster_index")
        return output

    def delete(
        self, yaml_file=None, resource_name="", wait=True, force=False, timeout=600
    ):
        """
        Deletes a resource

        Args:
            yaml_file (str): Path to a yaml file to use in 'oc delete -f
                file.yaml
            resource_name (str): Name of the resource you want to delete
            wait (bool): Determines if the delete command should wait to
                completion
            force (bool): True for force deletion with --grace-period=0,
                False otherwise
            timeout (int): timeout for the oc_cmd, defaults to 600 seconds

        Returns:
            dict: Dictionary represents a returned yaml file

        Raises:
            CommandFailed: In case yaml_file and resource_name wasn't provided
        """
        if not (yaml_file or resource_name):
            raise CommandFailed(
                "At least one of resource_name or yaml_file have to " "be provided"
            )

        command = "delete "
        if resource_name:
            command += f"{self.kind} {resource_name}"
        else:
            command += f"-f {yaml_file}"
        if force:
            command += " --grace-period=0 --force"
        # oc default for wait is True
        if not wait:
            command += " --wait=false"
        return self.exec_oc_cmd(command, timeout=timeout)

    def apply(self, yaml_file):
        """
        Applies configuration changes to a resource

        Args:
            yaml_file (str): Path to a yaml file to use in 'oc apply -f
                file.yaml

        Returns:
            dict: Dictionary represents a returned yaml file
        """
        command = f"apply -f {yaml_file}"
        return self.exec_oc_cmd(command)

    def patch(self, resource_name="", params=None, format_type=""):
        """
        Applies changes to resources

        Args:
            resource_name (str): Name of the resource
            params (str): Changes to be added to the resource
            type (str): Type of the operation

        Returns:
            bool: True in case if changes are applied. False otherwise

        """
        resource_name = resource_name or self.resource_name
        params = "'" + f"{params}" + "'"
        command = f"patch {self.kind} {resource_name} -n {self.namespace} -p {params}"
        if format_type:
            command += f" --type {format_type}"
        log.info(f"Command: {command}")
        result = self.exec_oc_cmd(command)
        if "patched" in result:
            return True
        return False

    def wait(
        self,
        resource_name="",
        condition="Available",
        timeout=300,
        selector=None,
        namespace=None,
        jsonpath=None,
        delete=False,
    ):
        """
        Wait for a resource to meet a specific condition using 'oc wait' command.

        Args:
            resource_name (str): The name of the specific resource to wait for.
            condition (str): The condition to wait for (e.g.,'Available', 'Ready').
                Mutually exclusive with jsonpath and delete parameters. If you want to use
                other mutual exclusive parameters, set condition to None
            timeout (int): Timeout in seconds for the wait operation.
            selector (str): The label selector to look for
            namespace (str): The namespace of the resource. If not provided, the namespace
                of the current OCP instance will be used.
            jsonpath (str): JSONPath expression to wait for a specific value.
                Format: "jsonpath_expression=expected_value" or just "jsonpath_expression"
                Examples:
                    - "'{.status.phase}'=Running"
                    - "'{.status.readyReplicas}'=1"
                    - "'{.status.loadBalancer.ingress}'"
                Mutually exclusive with condition and delete parameters.
            delete (bool): If True, wait for the resource to be deleted.
                Mutually exclusive with condition and jsonpath parameters.

        Raises:
            ValueError: If multiple mutually exclusive parameters are provided.
            TimeoutExpiredError: If the resource does not meet the specified condition within the timeout.

        Examples:
            # Wait for condition (default behavior)
            ocp_obj.wait(resource_name="pod/busybox1", condition="Ready")

            # Wait for jsonpath
            ocp_obj.wait(resource_name="sts/noobaa-core", jsonpath="'{.status.readyReplicas}'=1")

            # Wait for deletion
            ocp_obj.wait(resource_name="pod/busybox1", delete=True)

        """
        # Validate mutual exclusivity
        wait_modes = sum([condition is not None, jsonpath is not None, delete is True])

        # If only default condition is set and no other modes, it's valid
        if wait_modes > 1:
            raise ValueError(
                "Parameters 'condition', 'jsonpath', and 'delete' are mutually exclusive. "
                "Please specify only one wait mode."
            )

        resource_name = resource_name if resource_name else self.resource_name
        # If not waiting for deletion, first wait for the resource to exist
        if not delete:
            start_time = time.time()
            sleep_time = 10
            resource_exists = False
            log.info(
                f"Checking if resource {self.kind}/{resource_name} exists before waiting for condition"
            )
            try:
                for sample in TimeoutSampler(
                    timeout=timeout,
                    sleep=sleep_time,
                    func=self.get,
                    resource_name=resource_name,
                    out_yaml_format=False,
                    selector=selector,
                    silent=True,
                ):
                    if sample:
                        resource_exists = True
                        log.info(
                            f"Resource {self.kind}/{resource_name} found, proceeding with wait command"
                        )
                        break
            except TimeoutExpiredError:
                log.error(
                    f"Timeout expired while waiting for resource {self.kind}/{resource_name} to be created"
                )
                return False
            if not resource_exists:
                log.error(
                    f"Resource {self.kind}/{resource_name} was not created within timeout of {timeout}s"
                )
                return False
            # Adjust timeout for the actual wait command based on time already spent
            elapsed_time = time.time() - start_time
            remaining_timeout = max(1, int(timeout - elapsed_time))
            timeout = remaining_timeout

        namespace: str | None = namespace if namespace else self.namespace
        base_cmd: str = f"wait {self.kind} {resource_name} --namespace {namespace}"
        # Build the wait command based on the mode
        if delete:
            command = f"{base_cmd} --for=delete"
        elif jsonpath is not None:
            command = f"{base_cmd} --for=jsonpath={jsonpath}"
        else:
            command = f"{base_cmd} --for=condition={condition}"
        if timeout:
            command += f" --timeout={timeout}s"
        if selector:
            command += f" --selector={selector}"
        try:
            self.exec_oc_cmd(command, out_yaml_format=False, timeout=timeout)
            return True
        except CommandFailed:
            return False

    def add_label(self, resource_name, label):
        """
        Adds a new label for this pod

        Args:
            resource_name (str): Name of the resource you want to label
            label (str): New label to be assigned for this pod
                E.g: "label=app='rook-ceph-mds'"
        """
        command = f"label {self.kind} {resource_name} {label}"
        status = self.exec_oc_cmd(command)
        return status

    def remove_label(self, resource_name, label):
        """
        Remove label from the resource.

        Args:
            resource_name (str): Name of the resource you want to remove label.
            label (str): Label Name to be remove.
        """
        command = f"label {self.kind} {resource_name} {label}-"
        status = self.exec_oc_cmd(command)
        return status

    def new_project(self, project_name, policy=constants.PSA_BASELINE):
        """
        Creates a new project

        Args:
            project_name (str): Name of the project to be created

        Returns:
            bool: True in case project creation succeeded, False otherwise
        """
        ocp = OCP(kind="namespace")
        if config.RUN.get("custom_kubeconfig_location"):
            cmd = f'oc --kubeconfig {config.RUN["custom_kubeconfig_location"]} new-project {project_name}'
        else:
            cmd = f"oc new-project {project_name}"
        exec_output = run_cmd(cmd, threading_lock=self.threading_lock)
        if any(
            pattern in exec_output
            for pattern in [
                f'Now using project "{project_name}"',
                f'Already on project "{project_name}"',
            ]
        ):
            if version.get_semantic_ocp_running_version() >= version.VERSION_4_12:
                label = (
                    "security.openshift.io/scc.podSecurityLabelSync=false "
                    f"pod-security.kubernetes.io/enforce={policy} "
                    f"pod-security.kubernetes.io/warn={policy} --overwrite"
                )
                ocp.add_label(resource_name=project_name, label=label)
            return True
        return False

    def delete_project(self, project_name):
        """
        Delete a project.  A project created by the new_project function does
        not have a corresponding yaml file so normal resource deletion calls
        do not work

        Args:
            project_name (str): Name of the project to be deleted

        Returns:
            bool: True in case project deletion succeeded.

        Raises:
            CommandFailed: When the project deletion does not succeed.

        """
        command = f"oc delete projects.project.openshift.io {project_name}"
        if f' "{project_name}" deleted' in run_cmd(
            f"{command}", threading_lock=self.threading_lock
        ):
            return True
        raise CommandFailed(f"{project_name} was not deleted")

    def login(self, user, password):
        """
        Logs user in

        Args:
            user (str): Name of user to be logged in
            password (str): Password of user to be logged in

        Returns:
            str: output of login command

        """
        command = ["oc", "login", "-u", user, "-p", password]
        if self.skip_tls_verify:
            command.append("--insecure-skip-tls-verify")
        status = exec_cmd(
            command, secrets=[password], threading_lock=self.threading_lock
        )
        # if on Proxy environment and if ENV_DATA["client_http_proxy"] is
        # defined, update kubeconfig file with proxy-url parameter to redirect
        # client access through proxy server
        if (
            config.DEPLOYMENT.get("proxy")
            or config.DEPLOYMENT.get("disconnected")
            or config.ENV_DATA.get("private_link")
        ) and config.ENV_DATA.get("client_http_proxy"):
            kubeconfig = config.RUN.get("kubeconfig")
            if not kubeconfig or not os.path.exists(kubeconfig):
                kubeconfig = os.path.join(
                    config.ENV_DATA["cluster_path"],
                    config.RUN.get("kubeconfig_location"),
                )
            update_kubeconfig_with_proxy_url_for_client(kubeconfig)
        return status

    @retry(
        CommandFailed,
        tries=3,
        delay=60,
        backoff=1,
        text_in_exception="Service Unavailable",
    )
    def login_as_user(self, user="system:admin"):
        """
        Logs in as specified user (by default 'system:admin'). This user should have valid token in kubeconfig file.

        Retries up to 3 times with 60-second delays on "Service Unavailable" errors to handle
        post-upgrade API server stabilization scenarios.

        Args:
            user (str): Name of user to be logged in (by default 'system:admin')

        Returns:
            str: output of login command

        """
        kubeconfig = config.RUN.get("kubeconfig")
        command = f"oc login -u {user} "
        if kubeconfig:
            command += f"--kubeconfig {kubeconfig}"
        status = run_cmd(command, threading_lock=self.threading_lock)
        return status

    def get_user_token(self):
        """
        Get user access token

        Returns:
            str: access token
        """
        command = "whoami --show-token"
        token = self.exec_oc_cmd(command, out_yaml_format=False).rstrip()
        return token

    def get_user_name(self):
        """
        Get user identity

        Returns:
            str: user identity
        """
        command = "whoami"
        identity = self.exec_oc_cmd(command, out_yaml_format=False).rstrip()
        return identity

    def get_user_identities(self):
        """
        Get user identities
        ! Important. We start see new user identity only after the first authentication

        Returns:
            list: user identities
        """
        command = "get identities"
        identities = self.exec_oc_cmd(command, out_yaml_format=False).rstrip()
        return identities

    def delete_identity(self, idp_name, user_name):
        """
        Delete identity.
        Users and identities are separate resources. Deleting one does not automatically delete the other.
        If you only delete the user, the identity remains. This can lead to unexpected behavior, such as
        The user may still be able to authenticate to the cluster.
        Records may cause confusion or conflicts

        Args:
            idp_name (str): identity type to delete
            user_name (str): username to delete

        Returns:
            str: output of delete command
        """
        command = f"delete identity {idp_name}:{user_name}"
        status = self.exec_oc_cmd(command, out_yaml_format=False)
        return status

    def wait_for_resource_oc_wait(
        self,
        condition,
        resource_name="",
        column="STATUS",
        selector=None,
        timeout=60,
        ignore_timeout=False,
        sleep=3,
    ):
        """
        This method is an alternative way to wait for a resource to reach a desired condition. Can not be used in more
        complex scenarios like waiting for multiple resources or when the condition is not a column value.
        With most common resources STATUS column is translated from phase, with rest "oc wait --for=condition" command
        is not implemented by k8s or not supported in ocs-ci, see implementation of self._process_oc_wait_cmd

        Args:
            condition (str): The desired state the resource that is sampled from 'oc get <kind> <resource_name>' command
            resource_name (str): The name of the resource to wait for (e.g.my-pv1)
            column (str): The name of the column to compare w/ (STATUS with most common resources means '.state.phase')
            selector (str): The resource selector to search with. If selector is used, all resources with that selector
                must match the condition.
                Example: 'app=rook-ceph-mds'
            timeout (int): Time in seconds to wait
            ignore_timeout (bool): If True, will not raise TimeoutExpiredError
            sleep (int): Sampling time in seconds in wait_for_resource_oc_wait waits using selector and there is
                no matching resources found on cluster

        Returns:
            bool: True in case resource reached desired condition, False otherwise
        """

        if not self._process_oc_wait_cmd(column, condition):
            # when we call wait_for_resource_oc_wait directly we expect that method can handle given parameters
            raise NotImplementedError(
                f"{inspect.currentframe().f_code.co_name}: Condition '{condition}' "
                f"is not supported for resource kind '{self.kind}'"
            )

        selector = selector or self.selector
        resource_name = resource_name or self.resource_name
        command = f"wait {self.kind} {resource_name} --for=jsonpath='{{.status.phase}}'={condition}"

        # if selector is used, all resources of kind self.kind with that selector must match the condition, e.g.
        # if 2 pods are matching, one is in Running state and the other is in ContainerCreating state, method
        # will produce TimeoutExpiredError
        if selector:
            command += f" --selector={selector}"

        if timeout:
            command += f" --timeout={timeout}s"

        start_time = time.time()

        while (time.time() - start_time) < timeout:
            try:
                # Pass timeout so exec_oc_cmd does not default to 600s for longer waits
                res = self.exec_oc_cmd(command, timeout=timeout)
            except CommandFailed as ex:
                res = ex.args[0] if ex.args else str(ex)
                elapsed_time = time.time() - start_time
                remaining_time = timeout - elapsed_time

                if "no matching resources found" in res or "(NotFound)" in res:
                    if remaining_time > 0:
                        log.warning(
                            f"Retrying 'oc wait' due to 'no matching resources found'. "
                            f"Remaining time: {remaining_time:.2f} seconds. Executing 'sleep {sleep}' sec"
                        )
                        time.sleep(sleep)
                        continue
                    else:
                        log.error("Timeout expired while waiting for resource.")
                        if ignore_timeout:
                            return False
                        raise TimeoutExpiredError(
                            f"{inspect.currentframe().f_code.co_name}: Timed out waiting for resource {resource_name} "
                            f"to reach condition {condition} at column {column}"
                        )
                elif "timed out" in res:
                    output = self.describe(resource_name, selector=selector)
                    log.warning(
                        f"{inspect.currentframe().f_code.co_name}: Description of the resource(s) "
                        f"we were waiting for:\n{output}"
                    )
                    if ignore_timeout:
                        return False
                    else:
                        raise TimeoutExpiredError(
                            f"{inspect.currentframe().f_code.co_name}: Timed out waiting for resource {resource_name} "
                            f"to reach condition {condition} at column {column}"
                        )
                else:
                    # we should not reach this line; all outputs must be processed in this except section
                    raise CommandFailed(
                        f"{inspect.currentframe().f_code.co_name}: Unexpected output from 'oc wait' command: {res}."
                    )

            if res:
                if "condition met" in res:
                    log.info(
                        f"{inspect.currentframe().f_code.co_name}: Resource {resource_name} "
                        f"has reached condition {condition}"
                    )
                    return True

        try:
            output = self.describe(resource_name, selector=selector)
            log.warning(
                f"{inspect.currentframe().f_code.co_name}: Description of the resource(s) "
                f"we were waiting for:\n{output}"
            )
        # we want to catch any error, since description of resource is not always possible
        except Exception:
            pass

        raise TimeoutExpiredError(
            f"{inspect.currentframe().f_code.co_name}: Timed out waiting for resource '{resource_name}', "
            f"selector '{selector}' to reach condition {condition} at column {column}"
        )

    @catch_exceptions(Exception)
    def _process_oc_wait_cmd(self, column, condition):
        """
        Process oc wait command for a resource kind and condition.
        This method is a helper function to determine if the given condition and cr kind are supported by the
        'oc wait' command. If the condition is not supported, it returns False, and we must proceed with the legacy
        approach of using 'oc get' and TimeoutSampler.
        """
        if not column == "STATUS":
            return False

        valid_conditions = {
            constants.POD.lower(): [
                constants.STATUS_PENDING,
                constants.STATUS_PROGRESSING,
                constants.STATUS_AVAILABLE,
                constants.STATUS_FAILED,
                constants.STATUS_RUNNING,
            ],
            constants.PVC.lower(): [
                constants.STATUS_BOUND,
                constants.STATUS_PENDING,
                constants.STATUS_FAILED,
            ],
            constants.PV.lower(): [
                constants.STATUS_BOUND,
                constants.STATUS_AVAILABLE,
                constants.STATUS_FAILED,
                constants.STATUS_RELEASED,
            ],
            constants.CLUSTER_SERVICE_VERSION.lower(): [
                constants.STATUS_PENDING,
                constants.STATUS_FAILED,
                constants.SUCCEEDED,
                constants.STATUS_REPLACING,
            ],
            constants.NAMESPACE.lower(): [
                constants.STATUS_ACTIVE,
                constants.STATUS_TERMINATING,
            ],
            constants.ACM_MULTICLUSTER_HUB.lower(): [
                constants.STATUS_RUNNING,
            ],
        }

        if (
            self.kind.lower() in valid_conditions
            and column == "STATUS"
            and condition in valid_conditions[self.kind.lower()]
        ):
            return True
        else:
            log.warning(
                f"{inspect.currentframe().f_code.co_name}: Condition '{condition}' is not supported for resource kind "
                f"'{self.kind}' at column '{column}'"
            )
            return False

    def wait_for_resource(
        self,
        condition,
        resource_name="",
        column="STATUS",
        selector=None,
        resource_count=0,
        timeout=60,
        sleep=3,
        dont_allow_other_resources=False,
        error_condition=None,
    ):
        """
        Wait for a resource to reach to a desired condition

        Args:
            condition (str): The desired state the resource that is sampled
                from 'oc get <kind> <resource_name>' command
            resource_name (str): The name of the resource to wait
                for (e.g.my-pv1)
            column (str): The name of the column to compare with
            selector (str): The resource selector to search with.
                Example: 'app=rook-ceph-mds'
            resource_count (int): How many resources expected to be
            timeout (int): Time in seconds to wait
            sleep (int): Sampling time in seconds
            dont_allow_other_resources (bool): If True it will not allow other
                resources in different state. For example you are waiting for 2
                resources and there are currently 3 (2 in running state,
                1 in ContainerCreating) the function will continue to next
                iteration to wait for only 2 resources in running state and no
                other exists.
            error_condition (str): State of the resource that is sampled
                from 'oc get <kind> <resource_name>' command, which makes this
                method to fail immediately without waiting for a timeout. This
                is optional and makes sense only when there is a well defined
                unrecoverable state of the resource(s) which is not expected to
                be part of a workflow under test, and at the same time, the
                timeout itself is large.

        Returns:
            bool: True in case all resources reached desired condition,
                False otherwise

        """
        if condition == error_condition:
            # when this fails, this method is used in a wrong way
            raise ValueError(
                f"Condition '{condition}' we are waiting for must be different"
                f" from error condition '{error_condition}'"
                " which describes unexpected error state."
            )

        # if dont_allow_other_resources or resource_count or error_condition are used, don't try build command with
        # oc wait, but use the old way with oc get and TimeoutSampler
        if not (dont_allow_other_resources or resource_count or error_condition):
            if not self._process_oc_wait_cmd(column, condition):
                # continue with legacy approach
                pass
            else:
                return self.wait_for_resource_oc_wait(
                    condition=condition,
                    resource_name=resource_name,
                    column=column,
                    selector=selector,
                    timeout=timeout,
                    sleep=sleep,
                )

        log.info(
            (
                f"Waiting for a resource(s) of kind {self._kind}"
                f" identified by name '{resource_name}'"
                f" using selector {selector}"
                f" at column name {column}"
                f" to reach desired condition {condition}"
            )
        )
        resource_name = resource_name if resource_name else self.resource_name
        selector = selector if selector else self.selector

        # actual status of the resource we are waiting for, setting it to None
        # now prevents UnboundLocalError raised when waiting timeouts
        actual_status = None

        try:
            for sample in TimeoutSampler(
                timeout, sleep, self.get, resource_name, True, selector
            ):
                # Only 1 resource expected to be returned
                if resource_name:
                    retry = int(timeout / sleep if sleep else timeout / 1)
                    try:
                        status = self.get_resource(
                            resource_name,
                            column,
                            retry=retry,
                            wait=sleep,
                        )
                    except IndexError:
                        # The column header may be present while the row has no
                        # value for it yet (e.g. a freshly created
                        # ManagedCluster whose AVAILABLE/JOINED columns are
                        # still empty during import). Treat this as "not ready
                        # yet" and keep waiting until the real timeout instead
                        # of aborting early.
                        log.info(
                            f"status of {resource_name} at column {column} is "
                            "not populated yet, but we were waiting for "
                            f"{condition}"
                        )
                        actual_status = None
                        continue
                    if status == condition:
                        log.info(
                            f"status of {resource_name} at column {column}"
                            f" reached desired condition: {condition}"
                        )
                        return True
                    if status != actual_status:
                        log.info(
                            f"status of {resource_name} at column {column} "
                            f"changed: {actual_status} -> {status} "
                            f"(waiting for {condition})"
                        )
                    else:
                        log.debug(
                            f"status of {resource_name} at column {column} was {status},"
                            f" but we were waiting for {condition}"
                        )
                    actual_status = status
                    if error_condition is not None and status == error_condition:
                        raise ResourceWrongStatusException(
                            resource_name,
                            column=column,
                            expected=condition,
                            got=status,
                        )
                # More than 1 resources returned
                elif sample.get("kind") == "List":
                    in_condition = []
                    in_condition_len = 0
                    current_status = []
                    sample = sample["items"]
                    sample_len = len(sample)
                    for item in sample:
                        try:
                            item_name = item.get("metadata").get("name")
                            status = self.get_resource(item_name, column)
                            current_status.append(status)
                            if status == condition:
                                in_condition.append(item)
                                in_condition_len = len(in_condition)
                            if (
                                error_condition is not None
                                and status == error_condition
                            ):
                                raise ResourceWrongStatusException(
                                    item_name,
                                    column=column,
                                    expected=condition,
                                    got=status,
                                )
                        except CommandFailed as ex:
                            log.info(
                                f"Failed to get status of resource: {item_name} at column {column}, "
                                f"Error: {ex}"
                            )
                        if resource_count:
                            if in_condition_len == resource_count:
                                log.info(
                                    f"{in_condition_len} resources already "
                                    f"reached condition!"
                                )
                                if (
                                    dont_allow_other_resources
                                    and sample_len != in_condition_len
                                ):
                                    log.info(
                                        f"There are {sample_len} resources in "
                                        f"total. Continue to waiting as "
                                        f"you don't allow other resources!"
                                    )
                                    continue
                                return True
                        elif len(sample) == len(in_condition):
                            return True
                    # preparing logging message with expected number of
                    # resource items we are waiting for
                    if resource_count > 0:
                        exp_num_str = f"all {resource_count}"
                    else:
                        exp_num_str = "all"
                    if current_status != actual_status:
                        log.info(
                            f"status of {resource_name} at column {column} "
                            f"changed: {in_condition_len}/{len(sample)} "
                            f"reached {condition} (waiting for {exp_num_str})"
                        )
                    else:
                        log.debug(
                            f"status of {resource_name} at column {column} "
                            f"- {in_condition_len}/{len(sample)} "
                            f"reached {condition} (waiting for {exp_num_str})"
                        )
                    actual_status = current_status
        except TimeoutExpiredError as ex:
            log.error(f"timeout expired: {ex}")
            # run `oc describe` on the resources we were waiting for to provide
            # evidence so that we can understand what was wrong
            output = self.describe(resource_name, selector=selector)
            log.warning(
                "Description of the resource(s) we were waiting for:\n%s", output
            )
            log.error(
                (
                    f"Wait for {self._kind} resource {resource_name} at column {column}"
                    f" to reach desired condition {condition} failed,"
                    f" last actual status was {actual_status}"
                )
            )
            raise (ex)
        except ResourceWrongStatusException:
            output = self.describe(resource_name, selector=selector)
            log.warning(
                "Description of the resource(s) we were waiting for:\n%s", output
            )
            log.error(
                (
                    "Waiting for %s resource %s at column %s"
                    " to reach desired condition %s was aborted"
                    " because at least one is in unexpected %s state."
                ),
                self._kind,
                resource_name,
                column,
                condition,
                error_condition,
            )
            raise

        return False

    def wait_for_delete(
        self,
        resource_name="",
        timeout=60,
        sleep=3,
        ignore_command_failed_exception=False,
    ):
        """
        Wait for a resource to be deleted

        Args:
            resource_name (str): The name of the resource to wait
                for (e.g.my-pv1)
            timeout (int): Time in seconds to wait
            sleep (int): Sampling time in seconds
            ignore_command_failed_exception (bool): If True, it will ignore the CommandFailed Exception
                if it differs from the "NotFound" exception and wait until the given timeout. If False, it will
                raise the CommandFailed Exception if it differs from the "NotFound" exception.

        Raises:
            CommandFailed: If failed to verify the resource deletion
            TimeoutError: If resource is not deleted within specified timeout

        Returns:
            bool: True in case resource deletion is successful

        """
        if config.ENV_DATA["platform"].lower() == constants.IBM_POWER_PLATFORM:
            timeout = 720
        start_time = time.time()
        while True:
            try:
                self.get(resource_name=resource_name)
            except CommandFailed as ex:
                if "NotFound" in str(ex):
                    log.info(f"{self.kind} {resource_name} got deleted successfully")
                    return True
                elif ignore_command_failed_exception:
                    log.warning(
                        f"Failed to get the resource {resource_name} due to the exception: {str(ex)}"
                    )
                else:
                    raise ex

            if timeout < (time.time() - start_time):
                describe_out = self.describe(resource_name=resource_name)
                msg = (
                    f"Timeout when waiting for {resource_name} to delete. "
                    f"Describe output: {describe_out}"
                )
                raise TimeoutError(msg)
            time.sleep(sleep)

    @retry(IndexError, tries=4, delay=20, backoff=1)
    def get_resource(self, resource_name, column, retry=0, wait=3, selector=None):
        """
        Get a column value for a resource based on:
        'oc get <resource_kind> <resource_name>' command

        Args:
            resource_name (str): The name of the resource to get its column value
            column (str): The name of the column to retrive
            retry (int): Number of attempts to retry to get resource
            wait (int): Number of seconds to wait beteween attempts for retry
            selector (str): The resource selector to search with.

        Returns:
            str: The output returned by 'oc get' command not in the 'yaml'
                format
        """
        resource_name = resource_name if resource_name else self.resource_name
        selector = selector if selector else self.selector
        # Get the resource in str format
        resource = self.get(
            resource_name=resource_name,
            out_yaml_format=False,
            retry=retry,
            wait=wait,
            selector=selector,
        )
        resource = re.split(r"\s{2,}", resource)
        exception_list = ["RWO", "RWX", "ROX"]
        # get the list of titles
        titles = [i for i in resource if (i.isupper() and i not in exception_list)]

        # Get the values from the output including access modes in capital
        # letters
        resource_info = [
            i for i in resource if (not i.isupper() or i in exception_list)
        ]

        temp_list = shlex.split(resource_info.pop(0))

        for i in temp_list:
            if i.isupper():
                titles.append(i)
                temp_list.remove(i)
        resource_info = temp_list + resource_info

        # Fix for issue:
        # https://github.com/red-hat-storage/ocs-ci/issues/6503
        title_last_item = shlex.split(titles[-1])
        updated_last_title_item = []
        if len(title_last_item) > 1:
            for i in title_last_item:
                if i.isupper() and i not in exception_list:
                    updated_last_title_item.append(i)
                else:
                    resource_info.insert(0, i)
        if updated_last_title_item:
            titles[-1] = " ".join(updated_last_title_item)

        # Get the index of column
        column_index = titles.index(column)

        # WA, Failed to parse "oc get build" command
        # https://github.com/red-hat-storage/ocs-ci/issues/2312
        try:
            if self.data["items"][0]["kind"].lower() == "build" and (
                "jax-rs-build" in self.data["items"][0].get("metadata").get("name")
            ):
                return resource_info[column_index - 1].strip()
        except Exception:
            pass

        # Strip trailing newline/whitespace from the last tabular column so
        # wait_for_resource comparisons (e.g. PHASE == Ready) can match.
        return resource_info[column_index].strip()

    def get_resource_status(self, resource_name, column="STATUS"):
        """
        Get the resource STATUS column based on:
        'oc get <resource_kind> <resource_name>' command

        Args:
            resource_name (str): The name of the resource to get its STATUS

        Returns:
            str: The status returned by 'oc get' command not in the 'yaml'
                format
        """

        return self.get_resource(resource_name, column)

    def check_name_is_specified(self, resource_name=""):
        """
        Check if the name of the resource is specified in class level and
        if not raise the exception.

        Raises:
            ResourceNameNotSpecifiedException: in case the name is not
                specified.

        """
        resource_name = resource_name if resource_name else self.resource_name
        if not resource_name:
            raise ResourceNameNotSpecifiedException(
                "Resource name has to be specified in class!"
            )

    def check_function_supported(self, support_var):
        """
        Check if the resource supports the functionality based on the
        support_var.

        Args:
            support_var (bool): True if functionality is supported, False
                otherwise.

        Raises:
            NotSupportedFunctionError: If support_var == False

        """
        if not support_var:
            raise NotSupportedFunctionError(
                "Resource name doesn't support this functionality!"
            )

    def check_phase(self, phase):
        """
        Check phase of resource

        Args:
            phase (str): Phase of resource object

        Returns:
            bool: True if phase of object is the same as passed one, False
                otherwise.

        Raises:
            NotSupportedFunctionError: If resource doesn't have phase!
            ResourceNameNotSpecifiedException: in case the name is not
                specified.

        """
        self.check_function_supported(self._has_phase)
        self.check_name_is_specified()
        try:
            data = self.get()
        except CommandFailed:
            log.info(f"Cannot find resource object {self.resource_name}")
            return False
        try:
            if self.kind == constants.APPLICATION_ARGOCD:
                current_phase = data["status"]["operationState"]["phase"]
            else:
                current_phase = data["status"]["phase"]
            last_phase = getattr(self, "_last_logged_phase", None)
            if current_phase != last_phase:
                log.info(f"Resource {self.resource_name} is in phase: {current_phase}!")
                self._last_logged_phase = current_phase
            else:
                log.debug(
                    f"Resource {self.resource_name} is in phase: {current_phase}!"
                )
            return current_phase == phase
        except KeyError:
            log.info(
                f"Problem while reading phase status of resource "
                f"{self.resource_name}, data: {data}"
            )
        return False

    @retry(ResourceWrongStatusException, tries=4, delay=5, backoff=1)
    def wait_for_phase(self, phase, timeout=300, sleep=5):
        """
        Wait till phase of resource is the same as required one passed in
        the phase parameter.

        Args:
            phase (str): Desired phase of resource object
            timeout (int): Timeout in seconds to wait for desired phase
            sleep (int): Time in seconds to sleep between attempts

        Raises:
            ResourceWrongStatusException: In case the resource is not in expected
                phase.
            NotSupportedFunctionError: If resource doesn't have phase!
            ResourceNameNotSpecifiedException: in case the name is not
                specified.

        """
        self.check_function_supported(self._has_phase)
        self.check_name_is_specified()
        sampler = TimeoutSampler(timeout, sleep, func=self.check_phase, phase=phase)
        if not sampler.wait_for_func_status(True):
            # Log detailed status information for debugging
            try:
                resource_data = self.get()
                current_phase = resource_data.get("status", {}).get("phase", "Unknown")
                conditions = resource_data.get("status", {}).get("conditions", [])
                log.error(
                    f"Resource {self.resource_name} failed to reach expected phase '{phase}'. "
                    f"Current phase: {current_phase}. Status conditions: {conditions}"
                )
            except Exception as e:
                log.warning(
                    f"Could not retrieve detailed status for {self.resource_name}: {e}"
                )

            raise ResourceWrongStatusException(
                f"Resource: {self.resource_name} is not in expected phase: " f"{phase}"
            )

    def is_exist(self, resource_name="", selector=None):
        """
        Check if at least one of the resource exists.

        Args:
            resource_name (str): Name of the resource.
            selector (str): Selector of the resource.

        Raises:
            ResourceNameNotSpecifiedException: In case the name is not
                specified.

        Returns:
            bool: True if the resource exists False otherwise.

        """
        resource_name = resource_name or self.resource_name
        selector = selector or self.selector
        log.info(f"Check if resource: {resource_name} exists.")
        self.check_name_is_specified(resource_name)
        try:
            self.get(resource_name, selector=selector, silent=True)
            log.info(f"Resource: '{resource_name}', selector: '{selector}' was found.")
            return True
        except CommandFailed:
            log.info(
                f"Resource: '{resource_name}', selector: '{selector}' was not found."
            )
            return False

    def get_logs(
        self,
        name,
        container_name=None,
        all_containers=False,
        secrets=None,
        timeout=None,
        ignore_error=False,
    ):
        """
        Execute ``oc logs`` command to fetch logs for a given k8s resource.

        Since the log is stored as a string in memory, this will be
        problematic when the log is large.

        Args:
            name (str): name of the resource to fetch logs from
            container_name (str): name of the container (optional)
            all_containers (bool): fetch logs from all containers of the
                resource
            secrets (list): A list of secrets to be masked with asterisks
            timeout (int): timeout for the oc_cmd
            ignore_error (bool): True if ignore non zero return code and do not
                raise the exception.

        Returns:
            str: container logs

        """
        log.info("fetching logs from %s/%s", self.kind, name)
        oc_cmd = f"logs {self.kind}/{name}"
        if container_name is not None:
            oc_cmd += f" --container='{container_name}'"
        if all_containers:
            oc_cmd += " --all-containers=true"
        output = self.exec_oc_cmd(
            oc_cmd,
            out_yaml_format=False,
            secrets=secrets,
            timeout=timeout,
            ignore_error=ignore_error,
        )
        return output

    def check_resource_existence(
        self, should_exist, timeout=60, resource_name="", selector=None
    ):
        """
        Checks whether an OCP() resource exists

        Args:
            should_exist (bool): Whether the resource should or shouldn't be found
            timeout (int): How long should the check run before moving on
            resource_name (str): Name of the resource.
            selector (str): Selector of the resource.

        Returns:
            bool: True if the resource was found, False otherwise
        """

        def _check_existence(ocp_obj, should_exist, resource_name, selector):
            return ocp_obj.is_exist(resource_name, selector) == should_exist

        try:
            for expected_state in TimeoutSampler(
                timeout,
                3,
                _check_existence,
                self,
                should_exist,
                resource_name,
                selector,
            ):
                if expected_state:
                    return True
        except TimeoutExpiredError:
            log.error(
                f"{self.resource_name} did not reach the expected state within the time limit."
            )
            return False

    def annotate(self, annotation, resource_name="", overwrite=True):
        """
        Update the annotations on resource.

        Args:
            annotation (str): Annotation string (key=value pair or key- for
                removing annotation) E.g: 'cluster.x-k8s.io/paused=""'
            resource_name (str): Name of the resource you want to label
            overwrite (bool): Overwrite existing annotation with the same key,
                (default: True)

        Returns:
            dict: Dictionary represents a returned yaml file
        """
        resource_name = resource_name or self.resource_name
        cmd = f"annotate {self.kind} {resource_name} {annotation}"
        if overwrite:
            cmd += " --overwrite"
        log.info(f"Annotate {self.kind} {resource_name} with '{annotation}'")
        result = self.exec_oc_cmd(cmd)
        return result


def get_all_resource_names_of_a_kind(kind):
    """
    Returns all the resource names of a particular type

    Args:
        kind (str): The resource type to look for

    Returns:
        (list): A list of strings
    """
    return [
        resource.get("metadata").get("name")
        for resource in OCP(namespace=config.ENV_DATA["cluster_namespace"], kind=kind)
        .get()
        .get("items")
    ]


def get_all_resource_of_kind_containing_string(search_string, kind):
    """
    Return all the resource names of kind which name contain search_string
    Args:
         search_string (str): The string to search in name of the resource
         kind (str): Kind of the resource to search for
    Returns:
        (list): List of resource names
    """

    resource_list = []
    for resource in (
        OCP(kind=kind, namespace=config.ENV_DATA["cluster_namespace"])
        .get()
        .get("items")
    ):
        if search_string in resource["metadata"]["name"]:
            resource_list.append(resource.get("metadata").get("name"))
    return resource_list


def get_clustername():
    """
    Return the name (DNS short name) of the cluster

    Returns:
         str: the short DNS name of the cluster

    """

    ocp_cluster = OCP(namespace="openshift-console", kind="", resource_name="route")
    return ocp_cluster.get()["items"][0]["spec"]["host"].split(".")[2]


def get_build():
    """
    Return the OCP Build Version

    Returns:
         str: The build version of the OCP

    """

    ocp_cluster = OCP(
        namespace=config.ENV_DATA["cluster_namespace"],
        kind="",
        resource_name="clusterversion",
    )
    return ocp_cluster.get()["items"][0]["status"]["desired"]["version"]


def get_ocp_channel():
    """
    Return the OCP Channel

    Returns:
         str: The channel of the OCP

    """

    ocp_cluster = OCP(
        namespace=config.ENV_DATA["cluster_namespace"],
        kind="",
        resource_name="clusterversion",
    )
    try:
        cnl = ocp_cluster.get()["items"][0]["spec"]["channel"]
    except Exception:
        cnl = "None"
    return cnl


def switch_to_project(project_name):
    """
    Switch to another project

    Args:
        project_name (str): Name of the project to be switched to

    Returns:
        bool: True on success, False otherwise
    """
    log.info(f"Switching to project {project_name}")
    cmd = f"oc project {project_name}"
    success_msgs = [
        f'Now using project "{project_name}"',
        f'Already on project "{project_name}"',
    ]
    ret = run_cmd(cmd)
    if any(msg in ret for msg in success_msgs):
        return True
    return False


def switch_to_default_rook_cluster_project():
    """
    Switch to default project

    Returns:
        bool: True on success, False otherwise
    """
    return switch_to_project(config.ENV_DATA["cluster_namespace"])


def rsync(src, dst, node, dst_node=True, extra_params=""):
    """
    This function will rsync source folder to destination path.
    You can rsync local folder to the node or vice versa depends on
    dst_node parameter. By default the rsync is from local to the node.

    Args:
        src (str): Source path of folder to rsync.
        dst (str): Destination path where to rsync.
        node (str): Node to/from copy.
        dst_node (bool): True if the destination (dst) is the node, False
            when dst is the local folder.
        extra_params (str): "See: oc rsync --help for the extra params"

    """
    pod_name = f"rsync-{node.replace('.', '-')}"
    pod_data = load_yaml(constants.RSYNC_POD_YAML)
    pod_data["metadata"]["name"] = pod_name
    pod_data["spec"]["nodeName"] = node
    update_container_with_mirrored_image(pod_data)
    pod = OCP(kind="pod", namespace=constants.DEFAULT_NAMESPACE)
    src = src if dst_node else f"{pod_name}:/host{src}"
    dst = f"{pod_name}:/host{dst}" if dst_node else dst
    try:
        with tempfile.NamedTemporaryFile() as rsync_pod_yaml:
            dump_data_to_temp_yaml(pod_data, rsync_pod_yaml.name)
            pod.create(yaml_file=rsync_pod_yaml.name)
        pod.wait_for_resource(condition=constants.STATUS_RUNNING, timeout=120)
        rsync_cmd = f"rsync {extra_params} {src} {dst}"
        out = pod.exec_oc_cmd(rsync_cmd)
        log.info(f"Rsync out: {out}")
    finally:
        try:
            pod.delete(resource_name=pod_name)
        except CommandFailed:
            log.warning(f"Pod {pod_name} wasn't successfully deleted!")
            raise


def get_images(data, images=None, image_key="image"):
    """
    Get the images from the ocp object like pod, CSV and so on.

    Args:
        data (dict): Yaml data from the object.
        images (dict): Dict where to put the images (doesn't have to be set!).
        images_key (str): Image key to get from container (Default: image), but you
            might use imageID for example.

    Returns:
        dict: Images dict like: {'image_name': 'image.url.to:tag', ...}
    """
    if images is None:
        images = dict()
    data_type = type(data)
    if data_type == dict:
        # Check if we have those keys: 'name' and 'value' in the data dict.
        # If yes and the value ends with '_IMAGE' we found the image.
        if set(("name", "value")) <= data.keys() and (
            isinstance(data["name"], str) and data["name"].endswith("_IMAGE")
        ):
            image_name = data["name"].rstrip("_IMAGE").lower()
            image = data["value"]
            images[image_name] = image
        else:
            for key, value in data.items():
                value_type = type(value)
                if value_type in (dict, list):
                    get_images(value, images)
                elif value_type == str and key == image_key:
                    image_name = data.get("name")
                    if image_name:
                        images[image_name] = value
    elif data_type == list:
        for item in data:
            get_images(item, images)
    return images


def get_sha256_digest(image):
    """
    Extract sha256 digest from image string.
    """
    return image.split("@")[-1] if "@" in image else image


def verify_images_upgraded(old_images, object_data, ignore_psql_12_verification=False):
    """
    Verify that all images in ocp object are upgraded.

    Args:
       old_images (set): Set with old images.
       object_data (dict): OCP object yaml data.
       ignore_psql_12_verification (bool): If True, psql 12 image is removed from current_images for verification

    Raises:
        NonUpgradedImagesFoundError: In case the images weren't upgraded.
    """
    name = object_data.get("metadata").get("name")
    current_images = get_images(object_data)
    log.debug(
        f"Current object {name} images: {current_images}, old images: {old_images}"
    )
    # from 4.15, noobaa-operator pod has NOOBAA_PSQL_12_IMAGE along with NOOBAA_DB_IMAGE
    if (
        ignore_psql_12_verification
        and "noobaa_psql_12" in current_images
        and constants.NOOBAA_OPERATOR_DEPLOYMENT in name
    ):
        log.info(f"deleting noobaa_psql_12 image from current images for {name}")
        del current_images["noobaa_psql_12"]

    old_digests = {get_sha256_digest(img) for img in old_images}
    not_upgraded_images = set()
    for img in current_images.values():
        digest = get_sha256_digest(img)
        if digest in old_digests:
            not_upgraded_images.add(img)

    if not_upgraded_images:
        raise NonUpgradedImagesFoundError(
            f"Images: {not_upgraded_images} weren't upgraded in: {name}!"
        )
    log.info(f"All images were successfully upgraded in: {name}")
    log.debug(f"Upgraded images for {name}: {current_images}")


def confirm_cluster_operator_version(target_version, cluster_operator):
    """
    Check if cluster operator upgrade process is completed:

    Args:
        cluster_operator: (str): ClusterOperator name
        target_version (str): expected OCP client

    Returns:
        bool: True if success, False if failed

    """
    cur_version = get_cluster_operator_version(cluster_operator)
    log.debug(f"current {cluster_operator} operator version is: {cur_version}")
    if cur_version == target_version or target_version.startswith(cur_version):
        log.info(
            f"{cluster_operator} cluster operator upgrade to build"
            f" {target_version} completed"
        )
        return True

    log.debug(f"{cluster_operator} upgrade not yet completed")
    return False


def upgrade_ocp(image_path, image):
    """
    upgrade OCP version

    Args:
        image (str): image to be installed
        image_path (str): path to image

    """
    ocp = OCP()
    ocp.exec_oc_cmd(
        f"adm upgrade --to-image={image_path}:{image} "
        f"--allow-explicit-upgrade --force "
    )
    log.info(f"Upgrading OCP to version: {image} ")


def get_current_oc_version():
    """
    Gets Current OCP client version

    Returns:
        str: current COP client version

    """
    ocp = OCP()
    oc_json = ocp.exec_oc_cmd("version -o json", out_yaml_format=False)
    log.debug(f"oc_json=: {oc_json}")
    oc_dict = json.loads(oc_json)
    log.debug(f"oc_dict=: {oc_dict}")

    return oc_dict.get("openshiftVersion")


def check_cluster_operator_versions(target_image, operator_upgrade_timeout):
    """
    Check if all cluster operators are upgraded to the target image.
    Function will wait for the operator upgrade to complete.
    In case of sample fail, it will log the operator that is not upgraded yet.
    In case of timeout reached, it will raise TimeoutExpiredError.

    Args:
        target_image (str): target image to be upgraded
        operator_upgrade_timeout (int): timeout for operator upgrade
    """
    log.info(f"Checking all cluster operators have upgraded to {target_image}")
    cluster_operators = get_all_cluster_operators()
    if "aro" in cluster_operators:
        log.debug("aro cluster operator check will be ignored!")
        cluster_operators.remove("aro")
    for ocp_operator in cluster_operators:
        for sampler in TimeoutSampler(
            timeout=operator_upgrade_timeout,
            sleep=60,
            func=confirm_cluster_operator_version,
            target_version=target_image,
            cluster_operator=ocp_operator,
        ):
            if sampler:
                log.info(f"{ocp_operator} upgrade is completed!")
                break
            else:
                log.debug(f"{ocp_operator} upgrade is not completed yet!")


def get_cluster_operator_version(cluster_operator_name):
    """
    Get the version of the "operator" component from a ClusterOperator resource.

    Args:
        cluster_operator_name (str): ClusterOperator name

    Returns:
        str: Cluster Operator version if found, otherwise None
    """
    ocp = OCP(kind="ClusterOperator")
    operator_info = ocp.get(cluster_operator_name)
    log.debug(f"operator info: {operator_info}")
    operator_status = operator_info.get("status", {})
    versions = operator_status.get("versions", [])

    # dependant operators may have different versioning than operator itself
    # determine the version of the operator by looking for the "operator" component
    for version_info in versions:
        if version_info.get("name") == "operator":
            return version_info.get("version").rstrip("_openshift")

    log.warning(
        f"Operator version not found for ClusterOperator {cluster_operator_name}"
    )
    return None


def get_all_cluster_operators():
    """
    Get all ClusterOperators names in OCP

    Returns:
        list: cluster-operator names

    """
    ocp = OCP(kind="ClusterOperator")
    operator_info = ocp.get("-o name", out_yaml_format=False, all_namespaces=True)
    operators_full_names = str(operator_info).split()
    operator_names = list()
    for name in operators_full_names:
        log.debug(f"original operator name: {name}")
        new_name = name.lstrip("clusteroperator.config.openshift.io").lstrip("/")
        log.debug(f"fixed operator name: {new_name}")
        operator_names.append(new_name)

    log.debug(f"ClusterOperators full list: {operator_names}")

    return operator_names


def verify_cluster_operator_status(cluster_operator, skip_tls_verify=False):
    """
    Checks if cluster operator status is degraded or progressing,
    as sign that upgrade not yet completed

    Args:
        cluster_operator (str): OCP cluster operator name
        skip_tls_verify (bool): True if allow skipping TLS verification

    Returns:
        bool: True if cluster operator status is valid, False if cluster operator status
        is "degraded" or "progressing"

    """
    ocp = OCP(kind="clusteroperators", skip_tls_verify=skip_tls_verify)
    operator_data = ocp.get(
        resource_name=f"{cluster_operator} -o json", out_yaml_format=False
    )
    conditions = operator_data["status"]["conditions"]
    for condition in conditions:
        if condition["type"] == "Degraded" and condition["status"] == "True":
            log.info(f"{cluster_operator} status is Degraded")
            return False
        elif condition["type"] == "Progressing" and condition["status"] == "True":
            log.info(f"{cluster_operator} status is Progressing")
            return False
    log.info(f"{cluster_operator} status is valid")

    return True


def validate_cluster_version_status():
    """
    Verify OCP upgrade is completed, by checking 'oc get clusterversion'
    status

    Returns:
        bool: False in case that one of condition flags is invalid:
            Progressing (should be False), Failing(should be False)
            or Available (should be True)

    """
    ocp = OCP(kind="clusterversion")
    operator_data = ocp.get("-o json", out_yaml_format=False)
    conditions = operator_data["items"][0].get("status").get("conditions", [])
    for condition in conditions:
        if condition["type"] == "Progressing" and condition["status"] == "True":
            log.info("cluster version status is Progressing")
            return False
        elif condition["type"] == "Failing" and condition["status"] == "True":
            log.info("cluster version status is Failing")
            return False
        elif condition["type"] == "Available" and condition["status"] != "True":
            log.info("cluster status is not available")
            return False

    log.info("Cluster version validation - OK!")
    return True


def get_ocp_upgrade_channel():
    """
    Gets OCP upgrade channel

    Returns:
        str: OCP upgrade channel name

    """
    ocp = OCP(kind="clusterversion")
    log.info("Gathering Subscription Channel information")
    operator_version = ocp.get("-o json", out_yaml_format=False)
    log.debug(f"cluster version: {operator_version}")
    channel = operator_version["items"][0].get("spec").get("channel")
    log.info(f"Subscription Channel: {channel}")

    return channel


def disable_default_cluster_image_policy(wait_for_mcp=True, timeout=1900):
    """
    Disable the default "openshift" ClusterImagePolicy shipped by the CVO since
    OCP 4.21.

    That policy makes CRI-O require a Red Hat sigstore signature for images from
    quay.io/openshift-release-dev. CI nightly payloads are not signed, so pulling
    their component images fails with "SignatureValidationFailed: A signature was
    required, but no signature exists" and the deployment or the upgrade never
    progresses.

    Clusters installed by openshift-install opt out of the policy through the
    OPENSHIFT_INSTALL_EXPERIMENTAL_DISABLE_IMAGE_POLICY environment variable set
    in Deployment.do_deploy_ocp(). With the Assisted Installer the installer runs
    on the assisted-service side, so that variable never reaches it and the
    equivalent ClusterVersion override has to be applied on the running cluster.

    Marking the policy as unmanaged only stops the CVO from recreating it, so the
    existing object has to be deleted as well. Deleting it makes the MCO rewrite
    /etc/containers/policy.json and
    /etc/containers/registries.d/sigstore-registries.yaml through the
    99-<pool>-generated-registries MachineConfig.

    Args:
        wait_for_mcp (bool): True to wait for the machineconfigpools to apply the
            updated container runtime configuration
        timeout (int): time in seconds to wait for the machineconfigpools

    """
    policy_name = constants.DEFAULT_CLUSTER_IMAGE_POLICY
    cluster_version = OCP(kind=constants.CLUSTER_VERSION, resource_name="version")
    overrides = cluster_version.get().get("spec", {}).get("overrides", [])
    is_unmanaged = any(
        override.get("kind") == constants.CLUSTER_IMAGE_POLICY
        and override.get("name") == policy_name
        for override in overrides
    )
    if is_unmanaged:
        log.info(
            f"ClusterImagePolicy {policy_name} is already marked as unmanaged in "
            "the ClusterVersion overrides"
        )
    else:
        overrides.append(
            {
                "group": "config.openshift.io",
                "kind": constants.CLUSTER_IMAGE_POLICY,
                "name": policy_name,
                "namespace": "",
                "unmanaged": True,
            }
        )
        params = json.dumps({"spec": {"overrides": overrides}})
        log.info(
            f"Marking ClusterImagePolicy {policy_name} as unmanaged in the "
            "ClusterVersion overrides"
        )
        OCP().exec_oc_cmd(f"patch clusterversions/version --type=merge -p '{params}'")

    policy = OCP(kind=constants.CLUSTER_IMAGE_POLICY, resource_name=policy_name)
    if not policy.is_exist():
        log.info(f"ClusterImagePolicy {policy_name} does not exist, nothing to delete")
        return

    log.info(f"Deleting ClusterImagePolicy {policy_name}")
    policy.delete(resource_name=policy_name)
    if wait_for_mcp:
        log.info(
            "Waiting for the machineconfigpools to apply the updated container "
            "runtime configuration"
        )
        wait_for_machineconfigpool_status(node_type="all", timeout=timeout)


def patch_ocp_upgrade_channel(channel_variable=config.UPGRADE["ocp_channel"]):
    """
    Using 'oc patch clusterversion' if new OCP upgrade channel is
    different than current one

    Args:
        channel_variable (str): New OCP upgrade subscription channel

    """
    if get_ocp_upgrade_channel() != channel_variable:
        cmd = (
            f'patch clusterversions/version -p \'{{"spec":'
            f'{{"channel":"{channel_variable}"}}}}\' --type=merge'
        )
        ocp = OCP()
        log.info(f"Patching channel into {channel_variable}")
        ocp.exec_oc_cmd(cmd)

    else:
        log.info("No patch needed")


def verify_ocp_upgrade_channel(channel_variable=config.UPGRADE["ocp_channel"]):
    """
    When upgrade OCP version, verify that subscription channel is same
    as current one

    Args:
        channel_variable (str): New OCP upgrade subscription channel

    Returns:
        bool: True when OCP subscription channel is correct,
            and no patch needed

    """
    current_channel = get_ocp_upgrade_channel()
    if current_channel == channel_variable:
        log.info(f"Channel is {channel_variable}, no patch required")

        return True
    else:
        log.info(f"Current subscription channel is  {current_channel}")
        log.info(f"Required subscription channel is {channel_variable}")

        return False


def wait_for_cluster_connectivity(tries=200, delay=3):
    """
    Wait for the cluster to be reachable

    Args:
        tries (int): The number of retries
        delay (int): The delay in seconds between retries

    Returns:
        bool: True if cluster is reachable, False otherwise

    Raises:
        CommandFailed: In case the cluster is unreachable

    """
    service = OCP()
    log.info("Waiting for cluster connectivity")
    return retry(CommandFailed, tries=tries, delay=delay, backoff=1)(service.get)()


def get_services_by_label(label, namespace):
    """
    Fetches deployment resources with given label in given namespace

    Args:
        label (str): label which deployments might have
        namespace (str): Namespace in which to be looked up

    Return:
        list: deployment OCP instances

    """
    ocp_svc = OCP(kind=constants.SERVICE, namespace=namespace)
    svc = ocp_svc.get(selector=label).get("items")
    return svc


def get_ocp_url():
    """
    Getting default URL for OCP console
    Returns:
        str: OCP console URL

    """
    oc_cmd = OCP(namespace=config.ENV_DATA["cluster_namespace"])
    log.info("Get URL of OCP console")
    url = oc_cmd.exec_oc_cmd(
        "get consoles.config.openshift.io cluster -o" "jsonpath='{.status.consoleURL}'",
        out_yaml_format=False,
    )
    log.info(f"OCP URL: {url}")

    return str(url)


def clear_overprovision_spec(ignore_errors=False):
    """
    Remove cluster overprovision policy.

    Args:
       ignore_errors (bool): Flag to report errors.
    Return:
          bool: True on success and False on error.
    """
    log.info("Removing overprovisionControl from storage cluster.")
    storagecluster_obj = OCP(
        resource_name=constants.DEFAULT_CLUSTERNAME,
        namespace=config.ENV_DATA["cluster_namespace"],
        kind=constants.STORAGECLUSTER,
    )

    params = '[{"op": "remove", path: "/spec/overprovisionControl"}]'
    try:
        storagecluster_obj.patch(params=params, format_type="json")
    except Exception as e:
        log.error(e)
        if not ignore_errors:
            return False

    log.info("Verify storagecluster on Ready state")
    from ocs_ci.ocs.resources.storage_cluster import verify_storage_cluster

    verify_storage_cluster()
    return True


def set_overprovision_policy(capacity, quota_name, sc_name, label):
    """
    Set OverProvisionControl Policy.

    Args:
        capacity (str): storage capacity e.g. 50Gi
        quota_name (str): quota name.
        sc_name (str): storage class name
        label (dict): storage quota labels.

    Return:
        bool: True on success and False on error.
    """
    log.info("Add 'overprovisionControl' section to storagecluster yaml file")
    params = (
        '{"spec": {"overprovisionControl": [{"capacity": "' + capacity + '",'
        '"storageClassName":"' + sc_name + '", "quotaName": "' + quota_name + '",'
        '"selector": {"labels": {"matchLabels": '
        + label.__str__().replace("'", '"')
        + "}}}]}}"
    )

    storagecluster_obj = OCP(
        resource_name=constants.DEFAULT_CLUSTERNAME,
        namespace=config.ENV_DATA["cluster_namespace"],
        kind=constants.STORAGECLUSTER,
    )

    try:
        storagecluster_obj.patch(
            params=params,
            format_type="merge",
        )
    except Exception as e:
        log.error(e)
        return False

    log.info("Verify storagecluster on Ready state")
    from ocs_ci.ocs.resources.storage_cluster import verify_storage_cluster

    verify_storage_cluster()
    return True
