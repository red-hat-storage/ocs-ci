import binascii
import tempfile
from datetime import datetime, timedelta
from functools import reduce
import base64
import io
import json
import logging
import os
import sys
import platform
import random
import re
import shlex
import smtplib
import socket
import string
import subprocess
import time
import traceback
from typing import Match, Iterator
import stat
import shutil
from copy import deepcopy
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import pandas as pd
from scipy.stats import tmean, scoreatpercentile
from shutil import which, move, rmtree
import pexpect
import pytest
import unicodedata

import hcl2
import requests
from requests.adapters import HTTPAdapter
from urllib3 import Retry
import yaml
import git
from bs4 import BeautifulSoup
from paramiko import SSHClient, AutoAddPolicy
from paramiko.auth_handler import AuthenticationException, SSHException
from semantic_version import Version
from tempfile import NamedTemporaryFile, mkdtemp, TemporaryDirectory
from jinja2 import FileSystemLoader, Environment
from ocs_ci.framework import config
from ocs_ci.framework import GlobalVariables as GV
from ocs_ci.ocs import constants, defaults
from ocs_ci.utility.proxy import update_kubeconfig_with_proxy_url_for_client
from ocs_ci.utility.yaml_log_filter import filter_verbose_yaml
from ocs_ci.ocs.exceptions import (
    AuthError,
    CephHealthException,
    CephHealthRecoveredException,
    CephHealthNotRecoveredException,
    CommandFailed,
    ConfigurationError,
    NotFoundError,
    ResourceNotFoundError,
    TagNotFoundException,
    TimeoutException,
    TimeoutExpiredError,
    UnexpectedImage,
    UnknownCloneTypeException,
    UnsupportedOSType,
    InteractivePromptException,
    CephToolBoxNotFoundException,
    NoRunningCephToolBoxException,
    ClusterNotInSTSModeException,
)
from ocs_ci.utility import version as version_module
from ocs_ci.utility.flexy import load_cluster_info
from ocs_ci.utility.retry import retry
from ocs_ci.utility.jira import JiraHelper
from psutil._common import bytes2human
from ocs_ci.ocs.constants import HCI_PROVIDER_CLIENT_PLATFORMS

log = logging.getLogger(__name__)

# variables
_oc_plugin_list_cache = None
mounting_dir = "/mnt/cephfs/"
clients = []
md5sum_list1 = []
md5sum_list2 = []
fuse_clients = []
kernel_clients = []
mon_node = ""
mon_node_ip = ""
mds_nodes = []
md5sum_file_lock = []
active_mdss = []
RC = []
failure = {}
output = []
unique_test_names = []


# function for getting the clients
def get_client_info(ceph_nodes, clients):
    log.info("Getting Clients")
    for node in ceph_nodes:
        if node.role == "client":
            clients.append(node)
    # Identifying MON node
    for node in ceph_nodes:
        if node.role == "mon":
            mon_node = node
            out, err = mon_node.exec_command(cmd="sudo hostname -I")
            mon_node_ip = out.read().decode().rstrip("\n")
            break
    for node in ceph_nodes:
        if node.role == "mds":
            mds_nodes.append(node)
    for node in clients:
        node.exec_command(cmd="sudo yum install -y attr")

    fuse_clients = clients[0:2]  # seperating clients for fuse and kernel
    kernel_clients = clients[2:4]
    return (
        fuse_clients,
        kernel_clients,
        mon_node,
        mounting_dir,
        mds_nodes,
        md5sum_file_lock,
        mon_node_ip,
    )


# function for providing authorization to the clients from MON ndoe
def auth_list(clients, mon_node):
    for node in clients:
        log.info("Giving required permissions for clients from MON node:")
        mon_node.exec_command(
            cmd="sudo ceph auth get-or-create client.%s mon 'allow *' mds 'allow *, allow rw path=/' "
            "osd 'allow rw pool=cephfs_data' -o /etc/ceph/ceph.client.%s.keyring"
            % (node.hostname, node.hostname)
        )
        out, err = mon_node.exec_command(
            sudo=True, cmd="cat /etc/ceph/ceph.client.%s.keyring" % (node.hostname)
        )
        keyring = out.read().decode()
        key_file = node.write_file(
            sudo=True,
            file_name="/etc/ceph/ceph.client.%s.keyring" % (node.hostname),
            file_mode="w",
        )
        key_file.write(keyring)

        key_file.flush()

        node.exec_command(
            cmd="sudo chmod 644 /etc/ceph/ceph.client.%s.keyring" % (node.hostname)
        )
        # creating mounting directory
        node.exec_command(cmd="sudo mkdir %s" % (mounting_dir))


# MOunting single FS with ceph-fuse
def fuse_mount(fuse_clients, mounting_dir):
    try:
        for client in fuse_clients:
            log.info("Creating mounting dir:")
            log.info("Mounting fs with ceph-fuse on client %s:" % (client.hostname))
            client.exec_command(
                cmd="sudo ceph-fuse -n client.%s %s" % (client.hostname, mounting_dir)
            )
            out, err = client.exec_command(cmd="mount")
            mount_output = out.read().decode()
            mount_output.split()
            log.info("Checking if fuse mount is is passed of failed:")
            if "fuse" in mount_output:
                log.info("ceph-fuse mounting passed")
            else:
                log.error("ceph-fuse mounting failed")
        return md5sum_list1
    except Exception as e:
        log.error(e)


def kernel_mount(mounting_dir, mon_node_ip, kernel_clients):
    try:
        for client in kernel_clients:
            out, err = client.exec_command(
                cmd="sudo ceph auth get-key client.%s" % (client.hostname)
            )
            secret_key = out.read().decode().rstrip("\n")
            mon_node_ip = mon_node_ip.replace(" ", "")
            client.exec_command(
                cmd="sudo mount -t ceph %s:6789:/ %s -o name=%s,secret=%s"
                % (mon_node_ip, mounting_dir, client.hostname, secret_key)
            )
            out, err = client.exec_command(cmd="mount")
            mount_output = out.read().decode()
            mount_output.split()
            log.info("Checking if kernel mount is is passed of failed:")
            if "%s:6789:/" % (mon_node_ip) in mount_output:
                log.info("kernel mount passed")
            else:
                log.error("kernel mount failed")
        return md5sum_list2
    except Exception as e:
        log.error(e)


def fuse_client_io(client, mounting_dir):
    try:
        rand_count = random.randint(1, 5)
        rand_bs = random.randint(100, 300)
        log.info("Performing IOs on fuse-clients")
        client.exec_command(
            cmd="sudo dd if=/dev/zero of=%snewfile_%s bs=%dM count=%d"
            % (mounting_dir, client.hostname, rand_bs, rand_count),
            long_running=True,
        )
    except Exception as e:
        log.error(e)


def kernel_client_io(client, mounting_dir):
    try:
        rand_count = random.randint(1, 6)
        rand_bs = random.randint(100, 500)
        log.info("Performing IOs on kernel-clients")
        client.exec_command(
            cmd="sudo dd if=/dev/zero of=%snewfile_%s bs=%dM count=%d"
            % (mounting_dir, client.hostname, rand_bs, rand_count),
            long_running=True,
        )
    except Exception as e:
        log.error(e)


def fuse_client_md5(fuse_clients, md5sum_list1):
    try:
        log.info("Calculating MD5 sums of files in fuse-clients:")
        for client in fuse_clients:
            md5sum_list1.append(
                client.exec_command(
                    cmd="sudo md5sum %s* | awk '{print $1}' " % (mounting_dir),
                    long_running=True,
                )
            )

    except Exception as e:
        log.error(e)


def kernel_client_md5(kernel_clients, md5sum_list2):
    try:
        log.info("Calculating MD5 sums of files in kernel-clients:")
        for client in kernel_clients:
            md5sum_list2.append(
                client.exec_command(
                    cmd="sudo md5sum %s* | awk '{print $1}' " % (mounting_dir),
                    long_running=True,
                )
            )
    except Exception as e:
        log.error(e)


# checking file locking mechanism
def file_locking(client):
    try:
        to_lock_file = """
import fcntl
import subprocess
import time
try:
    f = open('/mnt/cephfs/to_test_file_lock', 'w+')
    fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print "locking file:--------------------------------"
    subprocess.check_output(["sudo","dd","if=/dev/zero","of=/mnt/cephfs/to_test_file_lock","bs=1M","count=2"])
except IOError as e:
    print e
finally:
    print "Unlocking file:------------------------------"
    fcntl.lockf(f,fcntl.LOCK_UN)
            """
        to_lock_code = client.write_file(
            sudo=True, file_name="/home/cephuser/file_lock.py", file_mode="w"
        )
        to_lock_code.write(to_lock_file)
        to_lock_code.flush()
        out, err = client.exec_command(cmd="sudo python /home/cephuser/file_lock.py")
        output = out.read().decode()
        output.split()
        if "Errno 11" in output:
            log.info("File locking achieved, data is not corrupted")
        elif "locking" in output:
            log.info("File locking achieved, data is not corrupted")
        else:
            log.error("Data is corrupted")

        out, err = client.exec_command(
            cmd="sudo md5sum %sto_test_file_lock | awk '{print $1}'" % (mounting_dir)
        )

        md5sum_file_lock.append(out.read().decode())

    except Exception as e:
        log.error(e)


def activate_multiple_mdss(mds_nodes):
    try:
        log.info("Activating Multiple MDSs")
        for node in mds_nodes:
            out1, err = node.exec_command(
                cmd="sudo ceph fs set cephfs allow_multimds true --yes-i-really-mean-it"
            )
            out2, err = node.exec_command(cmd="sudo ceph fs set cephfs max_mds 2")
            break

    except Exception as e:
        log.error(e)


def mkdir_pinning(clients, range1, range2, dir_name, pin_val):
    try:
        log.info("Creating Directories and Pinning to MDS %s" % (pin_val))
        for client in clients:
            for num in range(range1, range2):
                out, err = client.exec_command(
                    cmd="sudo mkdir %s%s_%d" % (mounting_dir, dir_name, num)
                )
                if pin_val != "":
                    client.exec_command(
                        cmd="sudo setfattr -n ceph.dir.pin -v %s %s%s_%d"
                        % (pin_val, mounting_dir, dir_name, num)
                    )
                else:
                    print("Pin val not given")
                print(out.read().decode())
                print(time.time())
            break
    except Exception as e:
        log.error(e)


def allow_dir_fragmentation(mds_nodes):
    try:
        log.info("Allowing directorty fragmenation for splitting")
        for node in mds_nodes:
            node.exec_command(cmd="sudo ceph fs set cephfs allow_dirfrags 1")
            break
    except Exception as e:
        log.error(e)


def mds_fail_over(mds_nodes):
    try:
        rand = random.randint(0, 1)
        for node in mds_nodes:
            log.info("Failing MDS %d" % (rand))
            node.exec_command(cmd="sudo ceph mds fail %d" % (rand))
            break

    except Exception as e:
        log.error(e)


def pinned_dir_io(clients, mds_fail_over, num_of_files, range1, range2):
    try:
        log.info("Performing IOs and MDSfailovers on clients")
        for client in clients:
            client.exec_command(cmd="sudo pip install crefi")
            for num in range(range1, range2):
                if mds_fail_over != "":
                    mds_fail_over(mds_nodes)
                out, err = client.exec_command(
                    cmd="sudo crefi -n %d %sdir_%d" % (num_of_files, mounting_dir, num)
                )
                rc = out.channel.recv_exit_status()
                print(out.read().decode())
                RC.append(rc)
                print(time.time())
                if rc == 0:
                    log.info("Client IO is going on,success")
                else:
                    log.error("Client IO got interrupted")
                    failure.update({client: out})
                    break
            break

    except Exception as e:
        log.error(e)


def custom_ceph_config(suite_config, custom_config, custom_config_file):
    """
    Combines and returns custom configuration overrides for ceph.
    Hierarchy is as follows::

        custom_config > custom_config_file > suite_config

    Args:
        suite_config: ceph_conf_overrides that currently exist in the test suite
        custom_config: custom config args provided by the cli (these all go to the global scope)
        custom_config_file: path to custom config yaml file provided by the cli

    Returns
        New value to be used for ceph_conf_overrides in test config
    """
    log.debug("Suite config: {}".format(suite_config))
    log.debug("Custom config: {}".format(custom_config))
    log.debug("Custom config file: {}".format(custom_config_file))

    full_custom_config = suite_config or {}
    cli_config_dict = {}
    custom_config_dict = {}

    # retrieve custom config from file
    if custom_config_file:
        with open(custom_config_file) as f:
            custom_config_dict = yaml.safe_load(f)
            log.info("File contents: {}".format(custom_config_dict))

    # format cli configs into dict
    if custom_config:
        cli_config_dict = dict(item.split("=") for item in custom_config)

    # combine file and cli configs
    if cli_config_dict:
        if not custom_config_dict.get("global"):
            custom_config_dict["global"] = {}
        for key, value in cli_config_dict.items():
            custom_config_dict["global"][key] = value

    # combine file and suite configs
    for key, value in custom_config_dict.items():
        subsection = {}
        if full_custom_config.get(key):
            subsection.update(full_custom_config[key])
        subsection.update(value)
        full_custom_config[key] = subsection

    log.info("Full custom config: {}".format(full_custom_config))
    return full_custom_config


def mask_secrets(plaintext, secrets):
    """
    Replace secrets in plaintext with asterisks

    Args:
        plaintext (str or list): The plaintext to remove the secrets from or
            list of strings to remove secrets from
        secrets (list): List of secret strings to replace in the plaintext

    Returns:
        str: The censored version of plaintext

    """
    if secrets:
        for secret in secrets:
            if secret is None:
                continue
            if isinstance(plaintext, list):
                plaintext = [string.replace(secret, "*" * 5) for string in plaintext]
            else:
                plaintext = plaintext.replace(secret, "*" * 5)
    return plaintext


def _is_base64_block(text_block: str, min_length: int = 100) -> bool:
    """
    Check if a text block is likely base64 encoded data.

    Args:
        text_block (str): Text to check for base64 encoding
        min_length (int): Minimum length to consider (default 100 chars)

    Returns:
        bool: True if text appears to be base64 encoded

    """
    if not text_block or len(text_block) < min_length:
        return False

    # Base64 alphabet: A-Z, a-z, 0-9, +, /, = (padding)
    # Using string module to avoid secret scanner false positive
    base64_chars = set(string.ascii_letters + string.digits + "+/=")
    non_whitespace = (
        text_block.replace("\n", "")
        .replace("\r", "")
        .replace(" ", "")
        .replace("\t", "")
    )

    if not non_whitespace:
        return False

    # Check character composition
    base64_char_count = sum(1 for char in non_whitespace if char in base64_chars)
    ratio = base64_char_count / len(non_whitespace)

    # Must be 95%+ base64 characters to allow YAML prefixes like "- key:"
    if ratio < 0.95:
        return False

    # Additional heuristic: reject if it looks like regular text
    # Regular text is heavily lowercase-skewed (80%+ lowercase)
    # Base64 can have any distribution, so we only reject obvious text patterns
    upper_count = sum(1 for c in non_whitespace if c.isupper())
    lower_count = sum(1 for c in non_whitespace if c.islower())

    # If there are letters, check if it's heavily lowercase (indicates text)
    if upper_count + lower_count > 0:
        lower_ratio = lower_count / (upper_count + lower_count)
        # Regular text typically has 80%+ lowercase
        if lower_ratio > 0.85:
            return False

    return True


def _extract_base64_blocks(lines: list) -> list:
    """
    Group consecutive base64 lines into blocks with their indices.

    Args:
        lines (list): List of output lines to process

    Returns:
        list: List of tuples (start_index, end_index, is_base64_block)

    """
    blocks = []
    current_block_start = None

    for i, line in enumerate(lines):
        stripped = line.strip()
        is_base64 = _is_base64_block(stripped, min_length=50)

        if is_base64:
            if current_block_start is None:
                current_block_start = i
        else:
            if current_block_start is not None:
                blocks.append((current_block_start, i - 1, True))
                current_block_start = None

    # Handle base64 block at end of output
    if current_block_start is not None:
        blocks.append((current_block_start, len(lines) - 1, True))

    return blocks


def truncate_large_base64(output: str, max_base64_size: int = 1024) -> str:
    """
    Truncate large base64 blocks in command output to reduce log noise.

    Only truncates base64 strings larger than max_base64_size to preserve
    small base64-encoded secrets that may need to be decoded for debugging.

    Args:
        output (str): Command output to process
        max_base64_size (int): Maximum size for base64 blocks (default 1024 chars)

    Returns:
        str: Output with large base64 blocks truncated

    """
    if not output or len(output) < max_base64_size:
        return output

    lines = output.split("\n")
    base64_blocks = _extract_base64_blocks(lines)

    if not base64_blocks:
        return output

    result_lines = []
    last_processed = -1

    for start_idx, end_idx, _ in base64_blocks:
        # Add non-base64 lines before this block
        result_lines.extend(lines[last_processed + 1 : start_idx])

        # Process base64 block
        block_lines = lines[start_idx : end_idx + 1]
        block_text = "\n".join(block_lines)

        if len(block_text) > max_base64_size:
            result_lines.append(
                f"[BASE64_TRUNCATED: {len(block_text)} chars removed for log brevity]"
            )
        else:
            # Block is small, keep it (might be a secret to decode)
            result_lines.extend(block_lines)

        last_processed = end_idx

    # Add remaining non-base64 lines after last block
    result_lines.extend(lines[last_processed + 1 :])

    return "\n".join(result_lines)


def run_cmd(
    cmd,
    secrets=None,
    timeout=600,
    ignore_error=False,
    threading_lock=None,
    silent=False,
    cluster_config=None,
    output_file=None,
    **kwargs,
):
    """
    *The deprecated form of exec_cmd.*
    Run an arbitrary command locally

    Args:
        cmd (str): command to run
        secrets (list): A list of secrets to be masked with asterisks
            This kwarg is popped in order to not interfere with
            subprocess.run(``**kwargs``)
        timeout (int): Timeout for the command, defaults to 600 seconds.
        ignore_error (bool): True if ignore non zero return code and do not
            raise the exception.
        threading_lock (threading.RLock): threading.RLock object that is used
            for handling concurrent oc commands
        silent (bool): If True will silent errors from the server, default false
        output_file (str): path where to write stderr from command - apply only when silent mode is True

    Raises:
        CommandFailed: In case the command execution fails

    Returns:
        (str) Decoded stdout of command
    """
    completed_process = exec_cmd(
        cmd,
        secrets,
        timeout,
        ignore_error,
        threading_lock,
        silent=silent,
        cluster_config=cluster_config,
        output_file=output_file,
        **kwargs,
    )
    return mask_secrets(completed_process.stdout.decode(), secrets)


def run_cmd_interactive(
    cmd, prompts_answers, timeout=300, string_answer=False, raise_exception=True
):
    """
    Handle interactive prompts with answers during subctl command

    Args:
        cmd(str): Command to be executed
        prompts_answers(dict): Prompts as keys and answers as values
        timeout(int): Timeout in seconds, for pexpect to wait for prompt
        string_answer (bool): string answer
        raise_exception (bool): raise excption
    Raises:
        InteractivePromptException: in case something goes wrong

    """
    env = os.environ.copy()
    env["KUBECONFIG"] = config.RUN.get("kubeconfig")
    child = pexpect.spawn(cmd, env=env)
    for prompt, answer in prompts_answers.items():
        if child.expect(prompt, timeout=timeout):
            if raise_exception:
                raise InteractivePromptException("Unexpected Prompt")
        if string_answer:
            send_line = answer
        else:
            send_line = "".join([answer, constants.ENTER_KEY])
        if not child.sendline(send_line):
            raise InteractivePromptException("Failed to provide answer to the prompt")


def run_cmd_multicluster(
    cmd, secrets=None, timeout=600, ignore_error=False, skip_index=None, **kwargs
):
    """
    Run command on multiple clusters. Useful in multicluster scenarios
    This is wrapper around exec_cmd

    Args:
        cmd (str): command to be run
        secrets (list): A list of secrets to be masked with asterisks
            This kwarg is popped in order to not interfere with
            subprocess.run(``**kwargs``)
        timeout (int): Timeout for the command, defaults to 600 seconds.
        ignore_error (bool): True if ignore non zero return code and do not
            raise the exception.
        skip_index (list of int): List of indexes that needs to be skipped from executing the command

    Raises:
        CommandFailed: In case the command execution fails

    Returns:
        list : of CompletedProcess objects as per cluster's index in config.clusters
            i.e. [cluster1_completedprocess, None, cluster2_completedprocess]
            if command execution skipped on a particular cluster then corresponding entry will have None

    """
    # Skip indexed cluster while running commands
    # Useful to skip operations on ACM cluster
    restore_ctx_index = config.cur_index
    completed_process = [None] * len(config.clusters)
    # this need's to be done to skip none value as skip_index accepts type none
    if not isinstance(skip_index, list):
        skip_index = [skip_index]
    for cluster in config.clusters:
        if cluster.MULTICLUSTER["multicluster_index"] in skip_index:
            log.warning(f"skipping index = {skip_index}")
            continue
        else:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            log.info(
                f"Switched the context to cluster:{cluster.ENV_DATA['cluster_name']}"
            )
            try:
                completed_process[cluster.MULTICLUSTER["multicluster_index"]] = (
                    exec_cmd(
                        cmd,
                        secrets=secrets,
                        timeout=timeout,
                        ignore_error=ignore_error,
                        **kwargs,
                    )
                )
            except CommandFailed:
                # In case of failure, restore the cluster context to where we started
                config.switch_ctx(restore_ctx_index)
                log.error(
                    f"Command {cmd} execution failed on cluster {cluster.ENV_DATA['cluster_name']} "
                )
                raise
    config.switch_ctx(restore_ctx_index)
    return completed_process


@retry(
    CommandFailed,
    tries=6,
    delay=10,
    backoff=1,
    text_in_exception=(
        "client connection lost",
        "proxyconnect tcp",
        "i/o timeout",
        "websocket: close 1006",
        "Service Unavailable",
    ),
)
def exec_cmd(
    cmd,
    secrets=None,
    timeout=600,
    ignore_error=False,
    threading_lock=None,
    silent=False,
    cluster_config=None,
    lock_timeout=7200,
    output_file=None,
    cmd_log_level=None,
    **kwargs,
):
    """
    Run an arbitrary command locally

    If the command is grep and matching pattern is not found, then this function
    returns "command terminated with exit code 1" in stderr.

    Args:
        cmd (str): command to run
        secrets (list): A list of secrets to be masked with asterisks
            This kwarg is popped in order to not interfere with
            subprocess.run(``**kwargs``)
        timeout (int): Timeout for the command, defaults to 600 seconds.
        ignore_error (bool): True if ignore non zero return code and do not
            raise the exception.
        threading_lock (threading.RLock): threading.RLock object that is used
            for handling concurrent oc commands
        silent (bool): If True will silent errors from the server, default false
        cluster_config (MultiClusterConfig): In case of multicluster environment this object
                will be non-null
        lock_timeout (int): maximum timeout to wait for lock to prevent deadlocks (default 2 hours)
        output_file (str): path where to write output of stderr from command - apply only when silent mode is True
        cmd_log_level (int or str): Log level for the "Executing command" message.
            Accepts a logging level int (logging.INFO) or a level name (``"INFO"``).
            When None (default), the level is read from the ``RUN["cmd_log_level"]``
            config value, which can be overridden via ``--ocsci-conf`` yaml files.

    Raises:
        CommandFailed: In case the command execution fails

    Returns:
        (CompletedProcess) A CompletedProcess object of the command that was executed
        CompletedProcess attributes:
        args: The list or str args passed to run().
        returncode (str): The exit code of the process, negative for signals.
        stdout     (str): The standard output (None if not captured).
        stderr     (str): The standard error (None if not captured).

    """
    if cmd_log_level is None:
        cmd_log_level = config.RUN.get("cmd_log_level", "DEBUG")
    if isinstance(cmd_log_level, str):
        resolved_level = logging.getLevelName(cmd_log_level.upper())
        # getLevelName returns a "Level X" string for unknown names
        cmd_log_level = (
            resolved_level if isinstance(resolved_level, int) else logging.DEBUG
        )
    _env = kwargs.pop("env", os.environ.copy())
    kubeconfig_path = config.RUN.get("kubeconfig")
    if kubeconfig_path:
        _env["KUBECONFIG"] = kubeconfig_path
    if cluster_config:
        kubeconfig_path = cluster_config.RUN.get("kubeconfig")
        if kubeconfig_path:
            _env["KUBECONFIG"] = cluster_config.RUN.get("kubeconfig")
    if isinstance(cmd, str) and not kwargs.get("shell"):
        cmd = shlex.split(cmd)
    if (
        kubeconfig_path
        and cmd[0] == "oc"
        and "--kubeconfig" not in cmd
        and "mirror" not in cmd
    ):
        kube_index = 1
        # check if we have an oc plugin in the command
        global _oc_plugin_list_cache
        if _oc_plugin_list_cache is None:
            cp = subprocess.run(
                shlex.split("oc plugin list"),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            if cp.returncode == 0:
                _oc_plugin_list_cache = cp.stdout.decode().splitlines()

        subcmd = cmd[1].split("-")
        if len(subcmd) > 1:
            subcmd = "_".join(subcmd)
        if not isinstance(subcmd, str) and isinstance(subcmd, list):
            subcmd = str(subcmd[0])

        plugin_lines = _oc_plugin_list_cache or []
        for l in plugin_lines:
            if subcmd in l:
                kube_index = 2
                log.info(f"Found oc plugin {subcmd}")
        cmd = list_insert_at_position(cmd, kube_index, ["--kubeconfig"])
        cmd = list_insert_at_position(cmd, kube_index + 1, [kubeconfig_path])
    try:
        if kwargs.get("shell"):
            masked_cmd = mask_secrets(cmd, secrets)
        else:
            masked_cmd = shlex.join(mask_secrets(cmd, secrets))
        log.log(cmd_log_level, f"Executing command: {masked_cmd}")
        if threading_lock and cmd[0] == "oc":
            threading_lock.acquire(timeout=lock_timeout)
        run_kw = {
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "timeout": timeout,
            "env": _env,
        }
        # subprocess.run forbids stdin= and input= together; when callers pass input,
        # stdin is managed internally. Do not inject stdin=PIPE if the caller set stdin.
        if "input" not in kwargs and "stdin" not in kwargs:
            run_kw["stdin"] = subprocess.PIPE
        completed_process = subprocess.run(cmd, **run_kw, **kwargs)
    finally:
        if threading_lock and cmd[0] == "oc":
            threading_lock.release()
    masked_stdout = mask_secrets(completed_process.stdout.decode(), secrets)
    log_stdout = filter_verbose_yaml(masked_stdout)
    truncated_stdout = truncate_long_lines(log_stdout)
    if len(completed_process.stdout) > 0:
        truncated_stdout = truncate_large_base64(truncated_stdout)
        log.debug(f"Command stdout: {truncated_stdout}")
    else:
        log.debug("Command stdout is empty")

    masked_stderr = mask_secrets(completed_process.stderr.decode(), secrets)
    if len(completed_process.stderr) > 0:
        if not silent:
            truncated_stderr = truncate_large_base64(masked_stderr)
            log.warning(f"Command stderr: {truncated_stderr}")
        else:
            if output_file:
                with open(output_file, "a") as out_fd:
                    out_fd.write(masked_stderr)
    else:
        if not silent:
            log.debug("Command stderr is empty")
    log.debug(f"Command return code: {completed_process.returncode}")
    if completed_process.returncode and not ignore_error:
        masked_stderr = bin_xml_escape(filter_out_emojis(masked_stderr))
        if (
            "grep" in masked_cmd
            and b"command terminated with exit code 1" in completed_process.stderr
        ):
            log.info(f"No results found for grep command: {masked_cmd}")
        else:
            raise CommandFailed(
                f"Error during execution of command: {masked_cmd}."
                f"\nError is {masked_stderr}"
            )
    return completed_process


def bin_xml_escape(arg):
    """
    Visually escape invalid XML characters.

    For example, transforms 'hello\aworld\b' into 'hello#x07world#x08'

    Args:
        arg (object) Object on top of which the invalid XML characters will be escaped

    Returns:
        str: string with escaped invalid characters

    """

    def repl(matchobj: Match[str]) -> str:
        i = ord(matchobj.group())
        if i <= 0xFF:
            return "#x%02X" % i
        else:
            return "#x%04X" % i

    # The spec range of valid chars is:
    # Char ::= #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF]
    # For an unknown(?) reason, we disallow #x7F (DEL) as well.
    illegal_xml_re = (
        "[^\u0009\u000a\u000d\u0020-\u007e\u0080-\ud7ff\ue000-\ufffd\u10000-\u10ffFF]"
    )
    return re.sub(illegal_xml_re, repl, str(arg))


def truncate_long_lines(output: str, max_line_length: int = 500) -> str:
    """
    Truncate individual lines that exceed max_line_length.

    Preserves:
    - First N/2 chars (includes log prefix and key info)
    - Last 50 chars (for context)
    - Adds truncation marker in middle

    Args:
        output (str): Command output to process.
        max_line_length (int): Maximum line length before truncation.

    Returns:
        str: Output with long lines truncated.

    """
    if not output:
        return output

    lines = output.split("\n")
    result = []

    for line in lines:
        if len(line) > max_line_length:
            # Keep prefix and suffix, truncate middle
            prefix_len = max_line_length // 2
            suffix_len = 50
            truncated_chars = max(0, len(line) - prefix_len - suffix_len)
            truncated_text = f"[...{truncated_chars} chars truncated...]"
            if truncated_chars > len(truncated_text):
                result.append(
                    f"{line[:prefix_len]}{truncated_text}{line[-suffix_len:]}"
                )
            else:
                result.append(line)  # Edge case: line just over threshold
        else:
            result.append(line)

    return "\n".join(result)


def download_file(url, filename, **kwargs):
    """
    ! Deprecated, use download_with_retries instead !

    Download a file from a specified url

    Args:
        url (str): URL of the file to download
        filename (str): Name of the file to write the download to
        kwargs (dict): additional keyword arguments passed to requests.get(...)

    """
    log.debug(f"Download '{url}' to '{filename}'.")
    if "timeout" not in kwargs:
        kwargs["timeout"] = 600
    with open(filename, "wb") as f:
        r = requests.get(url, **kwargs)
        assert r.ok, f"The URL {url} is not available! Status: {r.status_code}."
        f.write(r.content)


def download_with_retries(url, filename, max_retries=3, verify=False):
    """
    Download file with retries and proper error handling

    Args:
        url (str): URL of the file to download
        filename (str): Path where to save the downloaded file
        max_retries (int): Maximum number of retries for downloading the file
        verify (bool): True to verify the certificate of the server. Defaults
            to False, which is what the internal hosts most of the callers
            download from need. Pass True for anything that is executed or
            installed afterwards.

    Returns:
        str: Path to the downloaded file if successful, None otherwise
    """
    session = requests.Session()
    retry_strategy = Retry(
        total=max_retries,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)

    try:
        with session.get(
            url, stream=True, timeout=(10, 180), verify=verify
        ) as response:
            response.raise_for_status()
            total_size = int(response.headers.get("content-length", 0))

            with open(filename, "wb") as f:
                downloaded = 0
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        if total_size:
                            log.debug(
                                f"Downloaded {downloaded}/{total_size} bytes ({100 * downloaded // total_size}%)"
                            )

            log.info(f"Successfully downloaded ISO to {filename}")
            return filename
    except requests.exceptions.RequestException as e:
        log.error(f"Failed to download ISO: {e}")
        if os.path.exists(filename):
            os.remove(filename)
        return None


def get_url_content(url, **kwargs):
    """
    Return URL content

    Args:
        url (str): URL address to return
        kwargs (dict): additional keyword arguments passed to requests.get(...)
    Returns:
        str: Content of URL

    Raises:
        AssertionError: When couldn't load URL

    """
    log.debug(f"Download '{url}' content.")
    if "timeout" not in kwargs:
        kwargs["timeout"] = 600
    r = requests.get(url, **kwargs)
    assert r.ok, f"Couldn't load URL: {url} content! Status: {r.status_code}."
    return r.content


def expose_ocp_version(version):
    """
    This helper function exposes latest nightly version or GA version of OCP.
    When the version string ends with .nightly (e.g. 4.22.0-0.nightly) it will
    expose the version to latest accepted OCP build
    (e.g. 4.22.0-0.nightly-2026-06-10-151504).

    If the nightly service is unavailable, it will fallback to the latest GA
    version of the same major.minor version if available (e.g., 4.22.0).

    If the version ends with -ga it will find the latest GA OCP version
    and will expose 4.22-ga to for example 4.22.0.

    Args:
        version (str): Version of OCP (e.g., "4.22.0-0.nightly", "4.22-ga")

    Returns:
        str: Version of OCP exposed to full version. For nightly requests,
             returns either the nightly build name or GA fallback version.

    Raises:
        ValueError: When unable to get version info and no fallback is possible

    """
    if version.endswith(".nightly"):
        release_info = get_nightly_release_info(version)
        if release_info and release_info.get("name"):
            return release_info["name"]
        else:
            # Nightly service unavailable, try fallback to GA version
            log.warning(f"Nightly release service unavailable for {version}")

            # Extract major.minor version (e.g., "4.22.0-0.nightly" -> "4.22")
            try:
                major_minor = version.split(".nightly")[0]  # "4.22.0-0"
                major_minor = ".".join(major_minor.split(".")[0:2])  # "4.22"

                # Check if this major.minor version has GA releases available
                if is_ocp_version_gaed(major_minor):
                    log.warning(
                        f"OpenShift CI nightly service is unavailable. "
                        f"Falling back to latest GA version of {major_minor} instead of nightly."
                    )

                    # Get the latest GA version for this major.minor
                    ga_version = get_latest_ocp_version(f"stable-{major_minor}")
                    log.warning(
                        f"FALLBACK: Using GA version {ga_version} instead of nightly {version}. "
                        f"This may affect test behavior if nightly-specific features are expected."
                    )
                    return str(ga_version)
                else:
                    raise ValueError(
                        f"Unable to get nightly release info for version {version}. "
                        "The OpenShift CI nightly service is currently unavailable, "
                        f"and version {major_minor} is not yet GA'ed so no fallback is possible. "
                        "\n\nThis typically means:\n"
                        "1. The OpenShift CI release service "
                        "(amd64.ocp.releases.ci.openshift.org) is experiencing an outage\n"
                        f"2. Version {major_minor} is still under development and not yet GA'ed\n"
                        "\nPossible solutions:\n"
                        "- Wait for the OpenShift CI service to recover\n"
                        "- Use a different OCP version that is already GA'ed\n"
                        "- Check the service status at the OpenShift CI console"
                    )
            except Exception as parse_error:
                raise ValueError(
                    f"Unable to get nightly release info for version {version} "
                    f"and failed to parse version for GA fallback: {parse_error}"
                )
    if version.endswith("-ga"):
        channel = config.DEPLOYMENT.get("ocp_channel", "stable")
        ocp_version = version.rstrip("-ga")
        index = config.DEPLOYMENT.get("ocp_version_index", -1)
        return get_latest_ocp_version(f"{channel}-{ocp_version}", index)
    else:
        return version


@retry(
    exception_to_check=(requests.exceptions.RequestException, AssertionError),
    tries=6,  # 6 retries = ~1 minute total
    delay=10,  # 10 seconds between retries
    backoff=1,  # No backoff, keep it simple
    max_delay=10,  # Keep delay constant
    max_timeout=120,  # 2 minutes max
)
def _fetch_nightly_release_info_with_retry(url):
    """
    Fetch nightly release info with retry logic for temporary service outages.

    Args:
        url (str): The API endpoint URL to fetch from

    Returns:
        dict: Parsed JSON response

    Raises:
        requests.exceptions.RequestException: For network-related errors
        AssertionError: For HTTP error status codes
    """
    log.debug(f"Attempting to fetch nightly release info from: {url}")

    try:
        response = requests.get(url, timeout=30)

        # Check for HTTP errors and provide specific messages
        if response.status_code == 503:
            raise requests.exceptions.RequestException(
                "OCP release service temporarily unavailable (HTTP 503). "
                "This usually indicates the OpenShift CI release service is experiencing an outage."
            )
        elif response.status_code == 404:
            raise requests.exceptions.RequestException(
                "OCP release stream not found (HTTP 404). "
                "The requested nightly version may not exist."
            )
        elif not response.ok:
            raise requests.exceptions.RequestException(
                f"OCP release service returned HTTP {response.status_code}"
            )

        # Parse and return JSON response
        release_info = response.json()
        log.debug(
            f"Successfully retrieved release info: name={release_info.get('name')}, "
            f"pullSpec={release_info.get('pullSpec')}"
        )
        return release_info

    except requests.exceptions.Timeout:
        raise requests.exceptions.RequestException(
            "Timeout while fetching OCP release info. The service may be slow or unavailable."
        )
    except requests.exceptions.ConnectionError:
        raise requests.exceptions.RequestException(
            "Network connection error while fetching OCP release info. "
            "Check internet connectivity or if the OpenShift CI service is accessible."
        )


def get_nightly_release_info(version):
    """
    Get full release information for a nightly build including pullSpec.

    Args:
        version (str): Nightly version string (e.g., 4.22.0-0.nightly or
                      4.22.0-0.nightly-2026-04-18-162844)

    Returns:
        dict: Release information including 'name', 'pullSpec', 'downloadURL', etc.
              Returns None if unable to fetch the information.

    """
    if "nightly" not in version:
        return None

    # Extract the stream name (e.g., "4.22.0-0.nightly") from full version
    # The API expects just the stream name, not the full timestamp version
    if ".nightly" in version:
        stream_name = version.split(".nightly")[0] + ".nightly"
    else:
        # Shouldn't happen, but handle it gracefully
        stream_name = version

    latest_nightly_url = (
        f"https://amd64.ocp.releases.ci.openshift.org/api/v1/"
        f"releasestream/{stream_name}/latest"
    )

    try:
        return _fetch_nightly_release_info_with_retry(latest_nightly_url)
    except Exception as e:
        log.warning(
            f"Failed to get nightly release info for {version} after retrying for 1 minute. "
            f"Error: {e}"
        )
        return None


def download_ga_oc_client_as_bootstrap(bin_dir, target_version):
    """
    Download a GA oc client as bootstrap to enable extraction from pullSpec.

    This function downloads a GA version of the oc client (potentially N-1 or N-2)
    to use as a bootstrap client for extracting the correct nightly version from
    the release image pullSpec.

    Args:
        bin_dir (str): Directory to download the client to
        target_version (str): Target version to determine which GA version to use

    Returns:
        bool: True if successfully downloaded a bootstrap client, False otherwise

    """
    log.info(
        "Attempting to download a GA oc client as bootstrap for nightly extraction"
    )

    version_major_minor = str(
        version_module.get_semantic_version(target_version, only_major_minor=True)
    )

    previous_dir = os.getcwd()
    os.chdir(bin_dir)
    tarball = "openshift-client-bootstrap.tar.gz"

    try:
        # Try to download N, N-1, or N-2 GA version
        for current_version_count in range(3):
            previous_version = version_module.get_previous_version(
                version_major_minor, current_version_count
            )
            log.debug(
                f"Checking if version {previous_version} (offset {current_version_count}) is GA'ed"
            )

            if is_ocp_version_gaed(previous_version):
                log.info(
                    f"Version {previous_version} is GA'ed, downloading as bootstrap client"
                )
                # Temporarily set URL template for GA version
                original_template = config.DEPLOYMENT.get("ocp_url_template")
                config.DEPLOYMENT["ocp_url_template"] = (
                    "https://mirror.openshift.com/pub/openshift-v4/clients/"
                    "ocp/{version}/{file_name}-{os_type}-{version}.tar.gz"
                )

                try:
                    ga_version = expose_ocp_version(f"{previous_version}-ga")
                    url = get_openshift_mirror_url("openshift-client", ga_version)
                    download_file(url, tarball)
                    run_cmd(f"tar xzvf {tarball} oc kubectl")
                    delete_file(tarball)
                    log.info(
                        f"Successfully downloaded GA oc client {ga_version} as bootstrap"
                    )
                    return True
                except Exception as e:
                    log.warning(
                        f"Failed to download GA version {ga_version} as bootstrap: {e}"
                    )
                finally:
                    # Restore original template
                    if original_template:
                        config.DEPLOYMENT["ocp_url_template"] = original_template
                    else:
                        config.DEPLOYMENT.pop("ocp_url_template", None)

        log.warning("Could not find any GA'ed version to use as bootstrap")
        return False

    except Exception as e:
        log.error(f"Failed to download bootstrap GA oc client: {e}")
        return False
    finally:
        os.chdir(previous_dir)


def get_registry_svc(version, ga=False):
    """
    Get the release registry image path for the given OCP version.

    By default the CI registry (registry.ci.openshift.org) is used, which hosts
    nightly/CI payloads. When ``ga`` is True the officially published GA release
    registry (quay.io/openshift-release-dev/ocp-release) is used instead, so that
    a GA deployment records the GA pullspec in clusterversion rather than the CI
    registry (which only mirrors the same content).

    OCP 5.x uses a different image stream name (release-5) than
    OCP 4.x (release).

    Args:
        version (str): OCP version string (e.g. "5.0.0-0.nightly-2026-06-18-000016")
        ga (bool): When True, return the GA release registry
            (quay.io/openshift-release-dev/ocp-release) instead of the CI registry.
            quay hosts both 4.x and 5.x GA payloads in the same repo, so unlike
            the CI registry there is no separate release-5 path for GA.

    Returns:
        str: Registry image path (e.g. "registry.ci.openshift.org/ocp/release-5")

    """
    if ga:
        return constants.QUAY_REGISTRY_SVC
    major = version.split(".")[0]
    if int(major) == 5:
        return constants.REGISTRY_SVC_V5
    return constants.REGISTRY_SVC


def get_ocp_release_image_ref(version, ga=False):
    """
    Build the full OCP release image pullspec for the given resolved version.

    For CI/nightly (ga=False) the CI registry is used with a plain version tag
    (e.g. registry.ci.openshift.org/ocp/release:4.22.0-0.nightly-...). For GA
    (ga=True) the quay GA registry is used and the architecture suffix required
    by quay GA tags is appended (e.g.
    quay.io/openshift-release-dev/ocp-release:4.22.22-x86_64). The arch defaults
    to the host architecture (x86_64/aarch64/ppc64le/s390x, which match quay's
    suffixes) and can be overridden via ENV_DATA['release_image_arch']
    (e.g. "multi" for heterogeneous clusters).

    Args:
        version (str): Resolved OCP version (e.g. "4.22.22", not "4.22-ga").
        ga (bool): When True, target the quay GA registry with an arch suffix.

    Returns:
        str: Full release image reference (registry:tag).

    """
    registry = get_registry_svc(version, ga=ga)
    if ga:
        arch = config.ENV_DATA.get("release_image_arch") or get_architecture_host()
        return f"{registry}:{version}-{arch}"
    return f"{registry}:{version}"


def get_ocp_release_mirror_path(version):
    """
    Get the OCP release image mirror path for the given OCP version.

    OCP 5.x release images are published under ocp/release-5
    instead of ocp/release.

    Args:
        version (str): OCP version string (e.g. "5.0.0-0.nightly-2026-06-18-000016")

    Returns:
        str: Mirror path (e.g. "ocp/release-5")

    """
    major = version.split(".")[0]
    if int(major) == 5:
        return constants.OCP_RELEASE_IMAGE_MIRROR_PATH_V5
    return constants.OCP_RELEASE_IMAGE_MIRROR_PATH


@retry(CommandFailed, tries=2, delay=5, backoff=2)
def get_openshift_installer(
    version=None,
    bin_dir=None,
    force_download=False,
):
    """
    Download the OpenShift installer binary, if not already present.
    Update env. PATH and get path of the openshift installer binary.

    Args:
        version (str): Version of the installer to download
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
        force_download (bool): Force installer download even if already present

    Returns:
        str: Path to the installer binary

    """
    version = version or config.DEPLOYMENT["installer_version"]
    # capture GA intent before expose_ocp_version_safe() resolves "-ga" away
    is_ga = str(version).endswith("-ga")
    bin_dir_rel_path = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    bin_dir = os.path.abspath(bin_dir_rel_path)
    if (
        config.ENV_DATA.get("fips")
        and version_module.get_semantic_ocp_version_from_config()
        >= version_module.VERSION_4_16
    ):
        installer_filename = "openshift-install-fips"
        os.environ["OPENSHIFT_INSTALL_SKIP_HOSTCRYPT_VALIDATION"] = "True"
    else:
        installer_filename = "openshift-install"
    installer_binary_path = os.path.join(bin_dir, installer_filename)
    config.ENV_DATA["installer_path"] = installer_binary_path
    client_binary_path = os.path.join(bin_dir, "oc")
    client_exist = os.path.isfile(client_binary_path)
    custom_ocp_image = config.DEPLOYMENT.get("custom_ocp_image")
    if not client_exist:
        get_openshift_client()
        config.RUN["custom_client_downloaded_from_installer"] = True
    if custom_ocp_image:
        extract_ocp_binary_from_image("openshift-install", custom_ocp_image, bin_dir)
        return installer_binary_path
    if os.path.isfile(installer_binary_path) and force_download:
        delete_file(installer_binary_path)
    if os.path.isfile(installer_binary_path):
        log.debug(f"Installer exists ({installer_binary_path}), skipping download.")
        # TODO: check installer version
    else:
        version = expose_ocp_version_safe(version)

        log.info(f"Downloading openshift installer ({version}).")
        prepare_bin_dir()
        # record current working directory and switch to BIN_DIR
        previous_dir = os.getcwd()
        os.chdir(bin_dir)
        pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
        cmd = (
            f"oc adm release extract --registry-config {pull_secret_path} --command={installer_filename} "
            f"--to ./ {get_ocp_release_image_ref(version, ga=is_ga)}"
        )
        exec_cmd(cmd)
        # return to the previous working directory
        os.chdir(previous_dir)

    installer_version = run_cmd(f"{installer_binary_path} version")
    log.info(f"OpenShift Installer version: {installer_version}")
    return installer_binary_path


def expose_ocp_version_safe(version) -> str:
    """
    This helper function exposes latest nightly version or GA version of OCP.
    """
    try:
        version = expose_ocp_version(version)
    except Exception as e:
        log.warning(
            f"Failed to download the openshift installer {version}. Exception '{e}'"
        )
        # check given version is GA'ed or notbbb
        version_major_minor = str(
            version_module.get_semantic_version(version, only_major_minor=True)
        )
        # For GA'ed version, check for N, N-1 and N-2 versions
        for current_version_count in range(3):
            previous_version = version_module.get_previous_version(
                version_major_minor, current_version_count
            )
            log.debug(
                f"previous version with count {current_version_count} is {previous_version}"
            )
            if is_ocp_version_gaed(previous_version):
                # Download GA'ed version
                version = expose_ocp_version(f"{previous_version}-ga")
                break
            else:
                log.debug(f"version {previous_version} is not GA'ed")
    return version


def get_ocm_cli(
    version=None,
    bin_dir=None,
    force_download=False,
):
    """
    Download the OCM binary, if not already present.
    Update env. PATH and get path of the OCM binary.

    Args:
        version (str): Version of the OCM to download
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
        force_download (bool): Force OCM download even if already present

    Returns:
        str: Path to the OCM binary

    """
    bin_dir = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    ocm_filename = "ocm"
    ocm_binary_path = os.path.join(bin_dir, ocm_filename)
    if os.path.isfile(ocm_binary_path) and force_download:
        delete_file(ocm_binary_path)
    if os.path.isfile(ocm_binary_path):
        log.debug(f"ocm exists ({ocm_binary_path}), skipping download.")
    else:
        log.info(f"Downloading ocm cli ({version}).")
        prepare_bin_dir()
        # record current working directory and switch to BIN_DIR
        previous_dir = os.getcwd()
        os.chdir(bin_dir)
        url = f"https://github.com/openshift-online/ocm-cli/releases/download/v{version}/ocm-linux-amd64"
        download_file(url, ocm_filename)
        # return to the previous working directory
        os.chdir(previous_dir)

    current_file_permissions = os.stat(ocm_binary_path)
    os.chmod(
        ocm_binary_path,
        current_file_permissions.st_mode | stat.S_IEXEC,
    )
    ocm_version = run_cmd(f"{ocm_binary_path} version")
    log.info(f"OCM version: {ocm_version}")

    return ocm_binary_path


def get_rosa_cli(
    version=None,
    bin_dir=None,
    force_download=False,
):
    """
    Download the ROSA binary, if not already present.
    Update env. PATH and get path of the ROSA binary.

    Args:
        version (str): Version of the ROSA to download
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
        force_download (bool): Force ROSA download even if already present

    Returns:
        str: Path to the rosa binary

    """
    bin_dir = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    rosa_filename = "rosa"

    # Detect platform and architecture
    system = platform.system()
    machine = platform.machine()
    if system == "Darwin":
        if machine == "arm64":
            rosa_tarball_name = "rosa_Darwin_arm64.tar.gz"
        else:
            rosa_tarball_name = "rosa_Darwin_x86_64.tar.gz"
    elif system == "Linux":
        if machine == "aarch64":
            rosa_tarball_name = "rosa_Linux_arm64.tar.gz"
        else:
            rosa_tarball_name = "rosa_Linux_x86_64.tar.gz"
    else:
        raise NotImplementedError(f"Unsupported platform: {system} {machine}")

    rosa_binary_path = os.path.join(bin_dir, rosa_filename)
    if os.path.isfile(rosa_binary_path) and force_download:
        delete_file(rosa_binary_path)
    if os.path.isfile(rosa_binary_path):
        log.debug(f"rosa exists ({rosa_binary_path}), skipping download.")
    else:
        log.info(f"Downloading rosa cli ({version}).")
        prepare_bin_dir()
        # record current working directory and switch to BIN_DIR
        previous_dir = os.getcwd()
        os.chdir(bin_dir)
        # download rosa binary endpoints were changed to a tarball endpoints
        url = f"https://github.com/openshift/rosa/releases/download/v{version}/{rosa_tarball_name}"
        download_file(url, f"/tmp/{rosa_tarball_name}")
        run_cmd(f"tar xzvf /tmp/{rosa_tarball_name} {rosa_filename}")
        # return to the previous working directory
        os.chdir(previous_dir)

    current_file_permissions = os.stat(rosa_binary_path)
    os.chmod(
        rosa_binary_path,
        current_file_permissions.st_mode | stat.S_IEXEC,
    )
    rosa_version = run_cmd(
        f"{rosa_binary_path} version", ignore_error=True, timeout=1800
    )
    log.info(f"rosa version: {rosa_version}")

    return rosa_binary_path


def _try_extract_from_fallback_ga_image(binary, original_image, bin_dir):
    """
    Try to extract binary from GA fallback image when nightly registry is unavailable.

    Args:
        binary (str): type of binary (oc or openshift-install)
        original_image (str): original nightly image URL that failed
        bin_dir (str): path to bin folder where to extract the binary

    Returns:
        bool: True if fallback extraction succeeded, False otherwise
    """
    # Check if this looks like a nightly build that we can fallback
    if (
        "registry.ci.openshift.org/ocp/release" in original_image
        and "nightly" in original_image
    ):
        try:
            # Extract version from nightly image name
            # e.g., "registry.ci.openshift.org/ocp/release:4.22.0-0.nightly-2026-06-10-104337"
            # or "registry.ci.openshift.org/ocp/release-5:5.0.0-0.nightly-2026-06-18-000016"
            image_tag = original_image.split(":")[
                -1
            ]  # "4.22.0-0.nightly-2026-06-10-104337"

            if ".nightly" in image_tag:
                # Extract major.minor version
                major_minor = image_tag.split(".nightly")[0]  # "4.22.0-0"
                major_minor = ".".join(major_minor.split(".")[0:2])  # "4.22"

                # Check if this version is GA'ed
                if is_ocp_version_gaed(major_minor):
                    # Get the latest GA version
                    ga_version = get_latest_ocp_version(f"stable-{major_minor}")

                    # Construct GA image URL for quay.io
                    ga_image = (
                        f"quay.io/openshift-release-dev/ocp-release:{ga_version}-x86_64"
                    )

                    log.warning(
                        f"Nightly registry image unavailable: {original_image}. "
                        f"Attempting fallback to GA image: {ga_image}"
                    )

                    # Try extracting from the GA image
                    binary_path = os.path.join(bin_dir, binary)
                    binary_path_exists = os.path.isfile(binary_path)

                    with TemporaryDirectory() as temp_dir:
                        pull_secret_path = os.path.join(
                            constants.DATA_DIR, "pull-secret"
                        )
                        cmd = (
                            f"oc adm release extract -a {pull_secret_path} --to {temp_dir} "
                            f'--command={binary} "{ga_image}"'
                        )
                        exec_cmd(cmd)
                        temp_binary = os.path.join(temp_dir, binary)

                        if binary_path_exists:
                            backup_file = f"{binary_path}.bak"
                            os.rename(binary_path, backup_file)
                            try:
                                shutil.move(temp_binary, binary_path)
                                delete_file(backup_file)
                                log.info("Deleted backup binaries.")
                            except FileNotFoundError as ex:
                                log.error(
                                    "Something went wrong with copying binary, reverting backup file. "
                                    f"Exception: {ex}"
                                )
                                shutil.move(backup_file, binary_path)
                                raise ex
                        else:
                            shutil.move(temp_binary, binary_path)

                        # Set executable permissions
                        current_file_permissions = os.stat(binary_path)
                        os.chmod(
                            binary_path, current_file_permissions.st_mode | stat.S_IEXEC
                        )

                    log.warning(
                        f"FALLBACK SUCCESS: Extracted {binary} from GA image {ga_image} "
                        "instead of unavailable nightly image. "
                        "This may affect behavior if nightly-specific features are expected."
                    )
                    return True

        except Exception as e:
            log.warning(f"GA fallback extraction failed: {e}")

    return False


def extract_ocp_binary_from_image(binary, image, bin_dir):
    """
    Extract binary (oc client or openshift installer) from custom OCP image.

    If the image is a nightly build from registry.ci.openshift.org and extraction
    fails, automatically attempts fallback to GA version from quay.io.

    Args:
        binary (str): type of binary (oc or openshift-install)
        image (str): image URL
        bin_dir (str): path to bin folder where to extract the binary

    """
    try:
        binary_path = os.path.join(bin_dir, binary)
        binary_path_exists = os.path.isfile(binary_path)
        with TemporaryDirectory() as temp_dir:
            pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
            cmd = f'oc adm release extract -a {pull_secret_path} --to {temp_dir} --command={binary} "{image}"'
            exec_cmd(cmd)
            temp_binary = os.path.join(temp_dir, binary)
            if binary_path_exists:
                backup_file = f"{binary_path}.bak"
                os.rename(binary_path, backup_file)
                try:
                    shutil.move(temp_binary, binary_path)
                    delete_file(backup_file)
                    log.info("Deleted backup binaries.")
                except FileNotFoundError as ex:
                    log.error(
                        f"Something went wrong with copying binary, reverting backup file. Exception: {ex}"
                    )
                    shutil.move(backup_file, binary_path)
                    raise ex
            else:
                shutil.move(temp_binary, binary_path)

        # Set executable permissions
        current_file_permissions = os.stat(binary_path)
        os.chmod(binary_path, current_file_permissions.st_mode | stat.S_IEXEC)

    except Exception as e:
        log.warning(f"Failed to extract {binary} from image {image}: {e}")

        # Try fallback to GA image if this was a nightly build
        if _try_extract_from_fallback_ga_image(binary, image, bin_dir):
            return  # Fallback succeeded

        # Fallback didn't work or wasn't applicable, re-raise original error
        log.error(
            f"Failed to extract {binary} from {image} and no fallback was possible. "
            f"Error: {e}"
        )
        raise e


def get_openshift_client(version=None, bin_dir=None, force_download=False):
    """
    Download the OpenShift client binary, if not already present.
    Update env. PATH and get path of the oc binary.

    Args:
        version (str): Version of the client to download
            (default: config.RUN['client_version'])
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
        force_download (bool): Force client download even if already present

    Returns:
        str: Path to the client binary

    """
    version = version or config.RUN["client_version"]
    bin_dir_rel_path = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    bin_dir = os.path.abspath(bin_dir_rel_path)
    prepare_bin_dir(bin_dir)
    client_binary_path = os.path.join(bin_dir, "oc")
    kubectl_binary_path = os.path.join(bin_dir, "kubectl")
    client_exist = os.path.isfile(client_binary_path)
    use_system_available_oc_client = config.RUN.get(
        "use_system_available_oc_client", False
    )
    if use_system_available_oc_client and not client_exist:
        if use_system_available_client_and_kubectl(
            client_binary_path, kubectl_binary_path
        ):
            download_client = False
    else:
        download_client = True
    client_version = None
    skip_comparison = config.RUN.get("skip_oc_client_version_comparison", False)
    try:
        version = expose_ocp_version(version)
    except Exception:
        log.exception("Unable to expose OCP version, skipping client download.")
        skip_comparison = True
        download_client = False
        force_download = False

    custom_ocp_image = config.DEPLOYMENT.get("custom_ocp_image")
    skip_if_client_downloaded_from_installer = config.RUN.get(
        "custom_client_downloaded_from_installer"
    )
    if (
        client_exist
        and custom_ocp_image
        and not skip_if_client_downloaded_from_installer
    ):
        extract_ocp_binary_from_image("oc", custom_ocp_image, bin_dir)
        return
    if force_download:
        log.info("Forcing client download.")
    elif client_exist and not skip_comparison:
        current_client_version = get_client_version(client_binary_path)
        if current_client_version != version:
            log.info(
                f"Existing client version ({current_client_version}) does not match "
                f"configured version ({version})."
            )
        else:
            log.debug(
                f"Client exists ({client_binary_path}) and matches configured version, "
                f"skipping download."
            )
            download_client = False

    if download_client:
        # Download the client
        log.info(f"Downloading openshift client ({version}).")
        # record current working directory and switch to BIN_DIR
        previous_dir = os.getcwd()
        os.chdir(bin_dir)

        tarball = "openshift-client.tar.gz"
        download_successful = False
        backup_created = False
        client_binary_backup = f"{client_binary_path}.bak"
        kubectl_binary_backup = f"{kubectl_binary_path}.bak"

        # For nightly builds, try pullSpec extraction first (more reliable than downloadURL)
        if "nightly" in version and not custom_ocp_image:
            log.info(
                "Nightly build detected. Attempting to download via pullSpec "
                "(more reliable than downloadURL extraction)."
            )
            release_info = get_nightly_release_info(version)

            if release_info and release_info.get("pullSpec"):
                pullspec = release_info["pullSpec"]
                log.info(f"Using pullSpec: {pullspec}")

                # Check if oc client exists to perform extraction
                if not client_exist:
                    log.info(
                        "No existing oc client found. Downloading GA version as bootstrap "
                        "to enable extraction from pullSpec."
                    )
                    if download_ga_oc_client_as_bootstrap(bin_dir, version):
                        log.info("Bootstrap GA oc client downloaded successfully.")
                    else:
                        log.warning(
                            "Failed to download bootstrap GA client. "
                            "Will try downloadURL method as fallback."
                        )

                # Now try to extract from pullSpec using the available oc (existing or bootstrap)
                # Note: extract_ocp_binary_from_image() handles its own backup internally
                if os.path.isfile(client_binary_path):
                    try:
                        log.info(f"Extracting oc client from pullSpec: {pullspec}")
                        extract_ocp_binary_from_image("oc", pullspec, bin_dir)
                        download_successful = True
                        log.info(
                            "Successfully extracted oc client from pullSpec "
                            "(avoids downloadURL timeout issues)."
                        )
                    except Exception as e:
                        log.warning(
                            f"Failed to extract oc client from pullSpec: {e}. "
                            "Falling back to downloadURL method."
                        )
            else:
                log.warning(
                    "Could not retrieve pullSpec from release stream. "
                    "Falling back to downloadURL method."
                )

        # If pullSpec extraction wasn't attempted or failed, try traditional downloadURL method
        # Create backup before attempting methods that don't handle their own backup
        if not download_successful:
            # Move existing client binaries to backup location before trying other download methods
            try:
                os.rename(client_binary_path, client_binary_backup)
                os.rename(kubectl_binary_path, kubectl_binary_backup)
                backup_created = True
                log.debug("Created backup of existing client binaries.")
            except FileNotFoundError:
                pass

            try:
                url = get_openshift_mirror_url("openshift-client", version)
                download_file(url, tarball)
                run_cmd(f"tar xzvf {tarball} oc kubectl")
                delete_file(tarball)
                download_successful = True
            except Exception as e:
                log.error(f"Failed to download the openshift client. Exception '{e}'")
                # check given version is GA'ed or not
                if "nightly" in version:
                    get_nightly_oc_via_ga(version, tarball)
                    # Check if get_nightly_oc_via_ga succeeded
                    if os.path.isfile(client_binary_path):
                        download_successful = True

        if custom_ocp_image and not skip_if_client_downloaded_from_installer:
            extract_ocp_binary_from_image("oc", custom_ocp_image, bin_dir)
        # Verify the downloaded/extracted client works
        client_version_valid = False
        try:
            client_version = run_cmd(f"{client_binary_path} version --client")
            client_version_valid = True
        except CommandFailed:
            log.error("Unable to get version from downloaded client.")

        if client_version_valid:
            # Download/extraction successful - clean up backups
            try:
                delete_file(client_binary_backup)
                delete_file(kubectl_binary_backup)
                log.info("Deleted backup binaries.")
            except FileNotFoundError:
                pass
        else:
            # Download/extraction failed - handle fallback
            log.warning(
                "Failed to download/extract the correct oc client version. "
                "Attempting fallback strategies."
            )

            if backup_created:
                # Restore the backup (previous version)
                os.rename(client_binary_backup, client_binary_path)
                os.rename(kubectl_binary_backup, kubectl_binary_path)
                log.warning(
                    "Restored previous oc client version. Continuing with existing client "
                    "to avoid deployment failure. NOTE: Version mismatch may cause issues."
                )
                try:
                    client_version = run_cmd(f"{client_binary_path} version --client")
                except CommandFailed:
                    client_version = "unknown (restored from backup)"
            elif os.path.isfile(client_binary_path):
                # We have a bootstrap client from download_ga_oc_client_as_bootstrap
                log.warning(
                    "Using bootstrap GA oc client. Continuing with bootstrap client "
                    "to avoid deployment failure. NOTE: Version mismatch may cause issues."
                )
                try:
                    client_version = run_cmd(f"{client_binary_path} version --client")
                except CommandFailed:
                    client_version = "unknown (bootstrap)"
            else:
                # Try to use system available client as last resort
                if use_system_available_client_and_kubectl(
                    client_binary_path, kubectl_binary_path
                ):
                    log.warning(
                        "Using system-available oc client as last resort. "
                        "NOTE: Version mismatch may cause issues."
                    )
                    try:
                        client_version = run_cmd(
                            f"{client_binary_path} version --client"
                        )
                    except CommandFailed:
                        client_version = "unknown (system)"
                else:
                    log.error(
                        "All oc client download methods failed and no fallback available."
                    )
                    raise FileNotFoundError(
                        "Failed to download oc client and no fallback available!"
                    )

        if not os.path.exists("kubectl"):
            log.info("Creating kubectl link to oc binary.")
            os.link("oc", "kubectl")

        # return to the previous working directory
        os.chdir(previous_dir)

    log.info(f"OpenShift Client version: {client_version}")
    return client_binary_path


def use_system_available_client_and_kubectl(client_binary_path, kubectl_binary_path):
    """
    Use system available client and kubectl binaries.

    Args:
        client_binary_path (str): Path to the client binary
        kubectl_binary_path (str): Path to the kubectl binary

    Returns:
        bool: True if system available client and kubectl binaries are available and used
    """
    system_available_client = shutil.which("oc")
    system_available_kubectl = shutil.which("kubectl")
    if system_available_client and system_available_kubectl:
        shutil.copy2(system_available_client, client_binary_path)
        shutil.copy2(system_available_kubectl, kubectl_binary_path)
        log.info("Restored system available client and kubectl.")
        return True
    else:
        return False


def is_ocp_version_gaed(version):
    """
    Checks whether given OCP version is GA'ed or not

    Args:
        version (str): OCP version ( eg: 4.16, 4.15 )

    Returns:
        bool: True if OCP is GA'ed otherwise None

    """
    channel = f"stable-{version}"
    total_versions_count = len(get_available_ocp_versions(channel))
    if total_versions_count != 0:
        return True


def get_nightly_oc_via_ga(version, tarball="openshift-client.tar.gz"):
    """
    Downloads the nightly OC via GA'ed version

    Args:
        version (str): nightly OC version to download
        tarball (str): target name of the tarfile

    """
    version_major_minor = str(
        version_module.get_semantic_version(version, only_major_minor=True)
    )

    # For GA'ed version, check for N, N-1 and N-2 versions
    for current_version_count in range(3):
        previous_version = version_module.get_previous_version(
            version_major_minor, current_version_count
        )
        log.debug(
            f"previous version with count {current_version_count} is {previous_version}"
        )
        if is_ocp_version_gaed(previous_version):
            # Download GA'ed version
            pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
            log.info(
                f"version {previous_version} is GA'ed, use the same version to download oc"
            )
            config.DEPLOYMENT["ocp_url_template"] = (
                "https://mirror.openshift.com/pub/openshift-v4/clients/"
                "ocp/{version}/{file_name}-{os_type}-{version}.tar.gz"
            )
            ga_version = expose_ocp_version(f"{previous_version}-ga")
            url = get_openshift_mirror_url("openshift-client", ga_version)
            download_file(url, tarball)

            # extract to tmp location, since we need to download the nightly version again
            tmp_oc_path = "/tmp"
            run_cmd(f"tar xzvf {tarball} -C {tmp_oc_path}")

            # use appropriate oc based on glibc version
            glibc_version = get_glibc_version()
            if version_module.get_semantic_version(
                glibc_version
            ) < version_module.get_semantic_version("2.34"):
                oc_type = "oc.rhel8"
            else:
                oc_type = "oc"

            # extract oc
            cmd = (
                f"{tmp_oc_path}/oc adm release extract -a {pull_secret_path} --command={oc_type} "
                f"{get_registry_svc(version)}:{version} --to ."
            )
            exec_cmd(cmd)
            delete_file(tarball)
            break
        else:
            log.debug(f"version {previous_version} is not GA'ed")


def get_vault_cli(bind_dir=None, force_download=False):
    """
    Download vault based on platform
    basically for CLI purpose. Binary will be directly
    put into ocs_ci/bin/ directory

    Args:
        bind_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
        force_download (bool): Force vault cli download even if already present

    """
    res = requests.get(constants.VAULT_VERSION_INFO_URL, timeout=120)
    version = res.url.split("/")[-1].lstrip("v")
    bin_dir = os.path.expanduser(bind_dir or config.RUN["bin_dir"])
    system = platform.system()
    if "Darwin" not in system and "Linux" not in system:
        raise UnsupportedOSType("Not a supported platform for vault")

    system = system.lower()
    zip_file = f"vault_{version}_{system}_amd64.zip"
    vault_cli_filename = "vault"
    vault_binary_path = os.path.join(bin_dir, vault_cli_filename)
    if os.path.isfile(vault_binary_path):
        vault_ver = re.search(
            r"Vault\sv*([\d.]+)", run_cmd(f"{vault_binary_path} version")
        ).group(1)
        if (Version.coerce(version) > Version.coerce(vault_ver)) or force_download:
            delete_file(vault_binary_path)

    if os.path.isfile(vault_binary_path):
        log.debug(
            f"Vault CLI binary already exists {vault_binary_path}, skipping download."
        )
    else:
        log.info(f"Downloading vault cli {version}")
        prepare_bin_dir()
        previous_dir = os.getcwd()
        os.chdir(bin_dir)
        url = f"{constants.VAULT_DOWNLOAD_BASE_URL}/{version}/{zip_file}"
        download_file(url, zip_file)
        run_cmd(f"unzip -o {zip_file}")
        delete_file(zip_file)
        os.chdir(previous_dir)
    vault_ver = run_cmd(f"{vault_binary_path} version")
    log.info(f"Vault cli version:{vault_ver}")


def ensure_nightly_build_availability(build_url):
    base_build_url = build_url.rsplit("/", 1)[0] + "/"
    r = requests.get(base_build_url, timeout=120)
    extracting_condition = b"Extracting" in r.content
    failed_build = b"FAILED.md" in r.content
    if extracting_condition:
        log.info("Build is extracting now, may take up to a minute.")
    if failed_build:
        r = requests.get(base_build_url + "FAILED.md", timeout=120)
        log.info(
            f"Nightly build is not properly generated! Failed with reason: {r.content}"
        )
    return r.ok and not extracting_condition and not failed_build


def get_openshift_mirror_url(file_name, version):
    """
    Format url to OpenShift mirror (for client and installer download).

    Args:
        file_name (str): Name of file
        version (str): Version of the installer or client to download

    Returns:
        str: Url of the desired file (installer or client)

    Raises:
        UnsupportedOSType: In case the OS type is not supported
    """
    target_arch = ""
    rhel_version = ""
    arch = get_architecture_host()
    log.debug(f"Host architecture: {arch}")
    if platform.system() == "Darwin":
        os_type = "mac"
    elif platform.system() == "Linux":
        os_type = "linux"
        # form the target architecture and rhel version to download oc
        if "openshift-client" in file_name:
            # form the target architecture to download oc
            if "x86_64" in arch:
                target_arch = "-amd64"
            elif "arm" in arch or "aarch" in arch:
                target_arch = "-arm64"
            elif "ppc" in arch:
                target_arch = "-ppc64le"

            glibc_version = get_glibc_version()
            if version_module.get_semantic_version(
                glibc_version
            ) < version_module.get_semantic_version("2.34"):
                rhel_version = "-rhel8"
            else:
                rhel_version = "-rhel9"
    else:
        raise UnsupportedOSType
    url_template = config.DEPLOYMENT.get(
        "ocp_url_template",
        "https://openshift-release-artifacts.apps.ci.l2s4.p1.openshiftapps.com/"
        f"{version}/{file_name}-{os_type}{target_arch}{rhel_version}-{version}.tar.gz",
    )
    url = url_template.format(
        version=version,
        file_name=file_name,
        os_type=os_type,
    )
    sample = TimeoutSampler(
        timeout=300,
        sleep=5,
        func=ensure_nightly_build_availability,
        build_url=url,
    )
    if not sample.wait_for_func_status(result=True):
        latest_ga_client_url = (
            "https://mirror.openshift.com/pub/openshift-v4/x86_64/clients/ocp/"
            f"stable/openshift-client-{os_type}.tar.gz"
        )
        log.error(
            f"The build url {url} is not reachable, fallback to the latest GA client url: "
            f"{latest_ga_client_url}"
        )
        url = latest_ga_client_url
    return url


def prepare_bin_dir(bin_dir=None):
    """
    Prepare bin directory for OpenShift client and installer

    Args:
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])
    """
    bin_dir = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    try:
        os.mkdir(bin_dir)
        log.info(f"Directory '{bin_dir}' successfully created.")
    except FileExistsError:
        log.debug(f"Directory '{bin_dir}' already exists.")


def add_path_to_env_path(path):
    """
    Add path to the PATH environment variable (if not already there).

    Args:
        path (str): Path which should be added to the PATH env. variable

    """
    env_path = os.environ["PATH"].split(os.pathsep)
    if path not in env_path:
        os.environ["PATH"] = os.pathsep.join([path] + env_path)
        log.info(f"Path '{path}' added to the PATH environment variable.")
    log.debug(f"PATH: {os.environ['PATH']}")


def delete_file(file_name):
    """
    Delete file_name

    Args:
        file_name (str): Path to the file you want to delete
    """
    os.remove(file_name)


def delete_dir(dir_name):
    """
    Deletes the directory

    Args:
        dir_name (str): Directory path to delete

    """
    try:
        rmtree(dir_name)
    except OSError as e:
        log.error(f"Failed to delete the directory {dir_name}. Error: {e.strerror}")


class TimeoutSampler(object):
    """
    Samples the function output.

    This is a generator object that at first yields the output of function
    `func`. After the yield, it either raises instance of `timeout_exc_cls` or
    sleeps `sleep` seconds.

    Yielding the output allows you to handle every value as you wish.

    Feel free to set the instance variables.

    Once iteration starts, the following attributes are available for
    inspection: `attempt` (number of samples so far), `last_result` (most
    recent value returned by func) and `last_exception` (the exception raised
    by the most recent sample, None if that sample succeeded).

    Args:
        timeout (int): Timeout in seconds
        sleep (int): Sleep interval in seconds
        func (function): The function to sample
        func_args: Arguments for the function
        func_kwargs: Keyword arguments for the function
    """

    # How often (seconds, at most) to log the INFO-level progress heartbeat
    progress_log_interval = 60

    def __init__(self, timeout, sleep, func, *func_args, **func_kwargs):
        self.timeout = timeout
        self.sleep = sleep
        # check that given timeout and sleep values makes sense
        if self.timeout < self.sleep:
            raise ValueError("timeout should be larger than sleep time")

        self.func = func
        self.func_args = func_args
        self.func_kwargs = func_kwargs

        # In case of underlying func has timeout or sleep parameter, user needs to pass it
        # as func_timeout or func_sleep to avoid conflict.
        if "func_timeout" in func_kwargs:
            func_kwargs["timeout"] = func_kwargs["func_timeout"]
            del func_kwargs["func_timeout"]
        if "func_sleep" in func_kwargs:
            func_kwargs["sleep"] = func_kwargs["func_sleep"]
            del func_kwargs["func_sleep"]
        # Timestamps of the first and most recent samples
        self.start_time = None
        self.last_sample_time = None
        # Timestamp of the last INFO-level exception log (for rate limiting)
        self.last_exception_info_log_time = None
        # Number of sampling attempts made so far
        self.attempt = 0
        # Outcome of recent sampling attempts: the value func
        # returned last time it succeeded, and the exception it raised on the
        # most recent attempt (None if that attempt succeeded)
        self.last_result = None
        # Whether func has returned at least once, so a genuine None result is
        # distinguishable from "func never succeeded"
        self._has_result = False
        self.last_exception = None
        # Timestamp of the last INFO-level progress log (for rate limiting)
        self.last_progress_log_time = None
        # The exception to raise
        self.timeout_exc_cls = TimeoutExpiredError
        # Arguments that will be passed to the exception
        self.timeout_exc_args = [self.timeout]
        try:
            self.timeout_exc_args.append(
                f"Timed out after {timeout}s running {self._build_call_string()}"
            )
        except Exception:
            log.debug(
                "Failed to assemble call string. Not necessarily a test failure.",
                exc_info=True,
            )

    def _get_func_name(self):
        """
        Returns:
            str: Name of the sampled function, or its repr when it has no
                __name__ attribute (e.g. functools.partial objects)

        """
        return getattr(self.func, "__name__", repr(self.func))

    @staticmethod
    def _describe_exception(exc):
        """
        Args:
            exc (Exception): Exception to summarize

        Returns:
            str: One-line summary of the exception: its type and the first
                line of its message, truncated to keep log entries short

        """
        try:
            message_lines = str(exc).splitlines()
            first_line = message_lines[0] if message_lines else ""
        except Exception:
            first_line = "<unprintable exception>"
        return f"{type(exc).__name__}: {first_line[:150]}"

    def _describe_last_result(self):
        """
        Render last_result for logging: simple scalar values are shown
        verbatim, other objects only as their type, to keep error logs short
        and avoid dumping potentially sensitive content into them.

        Returns:
            str: Safe short representation of the last sampled value

        """
        if not self._has_result:
            return "<no successful sample>"
        if isinstance(self.last_result, (bool, int, float, type(None))):
            return repr(self.last_result)
        if isinstance(self.last_result, str) and len(self.last_result) <= 80:
            return repr(self.last_result)
        return f"<{type(self.last_result).__name__}>"

    def _raise_timeout(self):
        """
        Raise the configured timeout exception. When func raised an exception
        on the most recent attempt, chain to it so the root cause is visible
        directly in the resulting traceback.
        """
        if self.last_exception is not None:
            raise self.timeout_exc_cls(*self.timeout_exc_args) from self.last_exception
        raise self.timeout_exc_cls(*self.timeout_exc_args)

    def _build_call_string(self):
        def stringify(value):
            if isinstance(value, str):
                return f'"{value}"'
            return str(value)

        args = list(map(stringify, self.func_args))
        kwargs = [f"{stringify(k)}={stringify(v)}" for k, v in self.func_kwargs.items()]
        all_args_string = ", ".join(args + kwargs)
        return f"{self._get_func_name()}({all_args_string})"

    def _log_progress(self):
        """
        Log an INFO-level progress message at most once per
        `progress_log_interval` seconds, so that long-running samplers show
        a heartbeat without logging every iteration.
        """
        now = time.time()
        if self.last_progress_log_time is None:
            self.last_progress_log_time = self.start_time
        if (now - self.last_progress_log_time) < self.progress_log_interval:
            return
        log.info(
            "Still waiting for results of %s: elapsed %ss of %ss timeout, "
            "sleeping %ss between samples",
            self._get_func_name(),
            int(now - self.start_time),
            self.timeout,
            self.sleep,
        )
        self.last_progress_log_time = now

    def __iter__(self):
        if self.start_time is None:
            self.start_time = time.time()
        while True:
            self.last_sample_time = time.time()
            if self.timeout <= (self.last_sample_time - self.start_time):
                self._raise_timeout()
            self.attempt += 1
            try:
                result = self.func(*self.func_args, **self.func_kwargs)
                self.last_result = result
                self._has_result = True
                self.last_exception = None
                yield result
            except Exception as exc:
                self.last_exception = exc
                # Rate-limit INFO logging to once per minute to reduce log noise
                current_time = time.time()
                if (
                    self.last_exception_info_log_time is None
                    or (current_time - self.last_exception_info_log_time) >= 60
                ):
                    # Surface only the exception type here: this line is
                    # emitted at INFO, so keep it free of the (possibly
                    # sensitive) exception message. The full message and
                    # traceback are logged at DEBUG below.
                    log.info(
                        f"TimeoutSampler attempt {self.attempt} for function "
                        f"'{self._get_func_name()}' failed with "
                        f"{type(exc).__name__}, see debug level logs for details"
                    )
                    self.last_exception_info_log_time = current_time
                log.debug(
                    f"Exception raised during iteration attempt {self.attempt}:",
                    exc_info=True,
                )
            if self.timeout <= (time.time() - self.start_time):
                self._raise_timeout()
            self._log_progress()
            log.debug("Going to sleep for %s seconds before next iteration", self.sleep)
            time.sleep(self.sleep)

    def wait_for_func_value(self, value):
        """
        Implements common usecase of TimeoutSampler: waiting until func (given
        function) returns a given value.

        Args:
            value: Expected return value of func we are waiting for.
        """
        try:
            for i_value in self:
                if i_value == value:
                    break
        except self.timeout_exc_cls:
            last_attempt_info = f"last sampled value: {self._describe_last_result()}"
            if self.last_exception is not None:
                last_attempt_info += (
                    ", last attempt raised "
                    f"{self._describe_exception(self.last_exception)}"
                )
            log.error(
                "function %s failed to return expected value %s "
                "after multiple retries during %d second timeout (%s)",
                self._get_func_name(),
                value,
                self.timeout,
                last_attempt_info,
            )
            raise

    def wait_for_func_status(self, result):
        """
        Get function and run it for given time until success or timeout.
        (using __iter__ function)

        Args:
            result (bool): Expected result from func.

        Examples::

            sample = TimeoutSampler(
                timeout=60, sleep=1, func=some_func, func_arg1="1",
                func_arg2="2"
            )
            if not sample.wait_for_func_status(result=True):
                raise Exception

        """
        try:
            self.wait_for_func_value(result)
            return True
        except self.timeout_exc_cls:
            return False


class TimeoutIterator(TimeoutSampler):
    """
    Wrapper of TimeoutSampler which separates parameters of the class itself
    and func arguments in __init__ method. Such way of passing function with
    parameters is used in python standard library.

    This allows more explicit usage, which improves readability, eg.::

        t1 = TimeoutIterator(timeout=60, sleep=5, func=foo, func_args=[bar])
        t2 = TimeoutIterator(3600, sleep=10, func=foo, func_args=[bar])
    """

    def __init__(self, timeout, sleep, func, func_args=None, func_kwargs=None):
        if func_args is None:
            func_args = []
        if func_kwargs is None:
            func_kwargs = {}
        # In case of underlying func has timeout or sleep parameter, we need to pass it to the super class
        # so that it can be used in the super class without conflict.
        if "timeout" in func_kwargs:
            func_kwargs["func_timeout"] = func_kwargs["timeout"]
            del func_kwargs["timeout"]
        if "sleep" in func_kwargs:
            func_kwargs["func_sleep"] = func_kwargs["sleep"]
            del func_kwargs["sleep"]
        super().__init__(timeout, sleep, func, *func_args, **func_kwargs)


def get_random_str(size=13):
    """
    generates the random string of given size

    Args:
        size (int): number of random characters to generate

    Returns:
         str : string of random characters of given size

    """
    chars = string.ascii_lowercase + string.digits
    return "".join(random.choice(chars) for _ in range(size))


def get_random_letters(size=13):
    """
    Generates the random string of 3 characters

    Args:
        size (int): number of letter characters to generate

    Returns:
        str: string of random characters of given size
    """
    return "".join(random.choice(string.ascii_lowercase) for _ in range(size))


def date_in_minimal_format():
    """
    Get the current date in a minimal format, such as 61024 for 6 of October 2024. Suitable to add to resource names.

    Returns:
        str: The current date in a minimal
    """
    current_date = datetime.now()
    return f"{current_date.day}{current_date.month}{current_date.year % 100}"


def run_async(command):
    """
    Run command locally and return without waiting for completion

    Args:
        command (str): The command to run.

    Returns:
        An open descriptor to be used by the calling function.

    Example:
        command = 'oc delete pvc pvc1'
        proc = run_async(command)
        ret, out, err = proc.async_communicate()
    """
    log.info(f"Executing command: {command}")
    env = os.environ.copy()
    env["KUBECONFIG"] = config.RUN.get("kubeconfig")
    popen_obj = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        shell=True,
        encoding="utf-8",
        env=env,
    )

    def async_communicate():
        """
        Wait for command to complete and fetch the result

        Returns:
            retcode, stdout, stderr of the command
        """
        stdout, stderr = popen_obj.communicate()
        retcode = popen_obj.returncode
        return retcode, stdout, stderr

    popen_obj.async_communicate = async_communicate
    return popen_obj


def is_cluster_running(cluster_path):
    from ocs_ci.ocs.openshift_ops import OCP

    def _multicluster_is_cluster_running(cluster_path):
        return config.RUN["cli_params"].get(
            f"cluster_path{config.cluster_ctx.MULTICLUSTER['multicluster_index'] + 1}"
        ) and OCP.set_kubeconfig(
            os.path.join(cluster_path, config.RUN.get("kubeconfig_location"))
        )

    if config.multicluster:
        return _multicluster_is_cluster_running(cluster_path)
    return config.RUN["cli_params"].get("cluster_path") and OCP.set_kubeconfig(
        os.path.join(cluster_path, config.RUN.get("kubeconfig_location"))
    )


def is_fresh_ocp_deployment():
    """
    True when this run is deploying OCP from scratch.
    In that case kubeconfig is not expected to exist yet.

    OCS-only deploy uses skip_ocp_deployment=True -> returns False
    (kubeconfig must already exist).

    Returns:
        bool: True if fresh OCP deploy is in progress
    """
    deploy = config.RUN.get("cli_params", {}).get("deploy")
    if deploy is None:
        # marks import happens before cli_params is fully ready
        deploy = "--deploy" in sys.argv
    return bool(deploy) and not config.ENV_DATA.get("skip_ocp_deployment")


def get_kubeconfig_path(kubeconfig_path=None):
    """
    Resolve kubeconfig path for current (or provided) cluster context.

    Args:
        kubeconfig_path (str): Optional explicit kubeconfig path

    Returns:
        str | None: Resolved kubeconfig path, or None if unavailable
    """
    if kubeconfig_path:
        return kubeconfig_path
    path = config.RUN.get("kubeconfig")
    if path:
        return path
    cluster_path = config.ENV_DATA.get("cluster_path")
    if not cluster_path:
        return None
    return os.path.join(
        cluster_path,
        config.RUN.get("kubeconfig_location", defaults.KUBECONFIG_LOCATION),
    )


def should_probe_cluster(kubeconfig_path=None):
    """
    Whether live oc/cluster probes are valid right now.

    Returns False only for fresh OCP deploy while kubeconfig is missing.
    Teardown, OCS-only deploy, and normal runs return True.

    Args:
        kubeconfig_path (str): Optional explicit kubeconfig path (e.g. provider)

    Returns:
        bool: True if cluster probes should run
    """
    if not is_fresh_ocp_deployment():
        return True
    path = get_kubeconfig_path(kubeconfig_path)
    return bool(path and os.path.isfile(path))


def decompose_html_attributes(soup, attributes):
    """
    Decomposes the given html attributes

    Args:
        soup (obj): BeautifulSoup object
        attributes (list): attributes to decompose

    Returns: None

    """
    for attribute in attributes:
        tg = soup.find_all(attrs={"class": attribute})
        for each in tg:
            each.decompose()


def parse_html_for_email(soup):
    """
    Parses the html and filters out the unnecessary data/tags/attributes
    for email reporting

    Args:
        soup (obj): BeautifulSoup object

    """
    attributes_to_decompose = ["extra"]
    if not config.RUN.get("logs_url"):
        attributes_to_decompose.append("col-links")
    decompose_html_attributes(soup, attributes_to_decompose)
    soup.find(id="not-found-message").decompose()

    if not config.RUN.get("logs_url"):
        for tr in soup.find_all("tr"):
            for th in tr.find_all("th"):
                if "Links" in th.text:
                    th.decompose()

    for p in soup.find_all("p"):
        if "(Un)check the boxes to filter the results." in p.text:
            p.decompose()
        if "pytest-html" in p.text:
            data = p.text.split("by")[0]
            p.string = data

    for ip in soup.find_all("input"):
        if not ip.has_attr("disabled"):
            ip["disabled"] = "true"

    for td in soup.find_all("td"):
        if "pytest" in td.text or "html" in td.text:
            data = td.text.replace("&apos", "")
            td.string = data

    skips_ceph_health_ratio = config.RUN.get("skipped_on_ceph_health_ratio")
    if skips_ceph_health_ratio > 0:
        skipped = soup.body.find_all(attrs={"class": "skipped"})
        skipped_number = skipped[0].string.split(" ")[0]
        skipped[0].string.replace_with(
            f"{skipped_number} skipped ({skips_ceph_health_ratio * 100}% on Ceph health)"
        )

    main_header = soup.find("h1")
    main_header.string.replace_with("OCS-CI RESULTS")


def add_squad_analysis_to_email(session, soup):
    """
    Add squad analysis to the html test results used in email reporting

    Args:
        session (obj): Pytest session object
        soup (obj): BeautifulSoup object of HTML Report data

    """
    failed = {}
    skipped = {}
    # sort out failed and skipped test cases to failed and skipped dicts
    for result in session.results.values():
        if result.failed or result.skipped:
            squad_marks = [
                key[:-6].capitalize() for key in result.keywords if "_squad" in key
            ]
            if squad_marks:
                for squad in squad_marks:
                    if result.failed:
                        if squad not in failed:
                            failed[squad] = []
                        failed[squad].append(result.nodeid)

                    if result.skipped:
                        if squad not in skipped:
                            skipped[squad] = []
                        try:
                            skipped_message = result.longrepr[2][8:]
                        except TypeError:
                            skipped_message = "--unknown--"
                        skipped[squad].append((result.nodeid, skipped_message))

            else:
                # unassigned
                if result.failed:
                    if "UNASSIGNED" not in failed:
                        failed["UNASSIGNED"] = []
                    failed["UNASSIGNED"].append(result.nodeid)
                if result.skipped:
                    if "UNASSIGNED" not in skipped:
                        skipped["UNASSIGNED"] = []
                    try:
                        skipped_message = result.longrepr[2][8:]
                    except TypeError:
                        skipped_message = "--unknown--"
                    skipped["UNASSIGNED"].append((result.nodeid, skipped_message))

    # no failed or skipped tests - exit the function
    if not failed and not skipped:
        return

    # add CSS for the Squad Analysis report
    style = soup.find("style")
    # use colors for squad names from squad names
    style.string += "\n".join(
        [
            f"h4.squad-{color.lower()} {{\n    color: {color.lower()};\n}}"
            for color in constants.SQUADS
        ]
    )
    # few additional styles
    style.string += """
    .squad-analysis {
        color: black;
        font-family: monospace;
        background-color: #eee;
        padding: 5px;
        margin-top: 10px;
    }
    .squad-analysis h2 {
        margin: 0px;
    }
    .squad-analysis h3 {
        margin: 0px;
        margin-top: 10px;
    }
    .squad-analysis h4 {
        margin: 0px;
    }
    .squad-analysis ul {
        margin: 0px;
    }
    .squad-analysis ul li em {
        margin-left: 1em;
    }
    .squad-unassigned {
        background-color: #FFBA88;
    }
    h4.squad-yellow {
        color: black;
        background-color: yellow;
        display: inline;
    }
    h4.squad-white {
        color: black;
        background-color: white;
        display: inline;
    }
    """
    # prepare place for the Squad Analysis in the email
    squad_analysis_div = soup.new_tag("div")
    squad_analysis_div["class"] = "squad-analysis"
    main_header = soup.find("h1")
    main_header.insert_after(squad_analysis_div)
    failed_h2_tag = soup.new_tag("h2")
    failed_h2_tag.string = "Squad Analysis - please analyze:"
    squad_analysis_div.append(failed_h2_tag)
    if failed:
        # print failed testcases peer squad
        failed_div_tag = soup.new_tag("div")
        squad_analysis_div.append(failed_div_tag)
        failed_h3_tag = soup.new_tag("h3")
        failed_h3_tag.string = "Failures:"
        failed_div_tag.append(failed_h3_tag)
        for squad in failed:
            failed_h4_tag = soup.new_tag("h4")
            failed_h4_tag.string = f"{squad} squad"
            failed_h4_tag["class"] = f"squad-{squad.lower()}"
            failed_div_tag.append(failed_h4_tag)
            failed_ul_tag = soup.new_tag("ul")
            failed_ul_tag["class"] = f"squad-{squad.lower()}"
            failed_div_tag.append(failed_ul_tag)
            for test in failed[squad]:
                failed_li_tag = soup.new_tag("li")
                failed_li_tag.string = test
                failed_ul_tag.append(failed_li_tag)
    if skipped:
        # print skipped testcases with reason peer squad
        skips_div_tag = soup.new_tag("div")
        squad_analysis_div.append(skips_div_tag)
        skips_h3_tag = soup.new_tag("h3")
        skips_h3_tag.string = "Skips:"
        skips_div_tag.append(skips_h3_tag)
        if config.RUN.get("display_skipped_msg_in_email"):
            skip_reason_h4_tag = soup.new_tag("h4")
            skip_reason_h4_tag.string = config.RUN.get("display_skipped_msg_in_email")
            skips_div_tag.append(skip_reason_h4_tag)
        for squad in skipped:
            skips_h4_tag = soup.new_tag("h4")
            skips_h4_tag.string = f"{squad} squad"
            skips_h4_tag["class"] = f"squad-{squad.lower()}"
            skips_div_tag.append(skips_h4_tag)
            skips_ul_tag = soup.new_tag("ul")
            skips_ul_tag["class"] = f"squad-{squad.lower()}"
            skips_div_tag.append(skips_ul_tag)
            for test in skipped[squad]:
                skips_li_tag = soup.new_tag("li")
                skips_test_span_tag = soup.new_tag("span")
                skips_test_span_tag.string = test[0]
                skips_li_tag.append(skips_test_span_tag)
                skips_li_tag.append(soup.new_tag("br"))
                skips_reason_em_tag = soup.new_tag("em")
                skips_reason_em_tag.string = f"Reason: {test[1]}"
                skips_li_tag.append(skips_reason_em_tag)
                skips_ul_tag.append(skips_li_tag)


def move_summary_to_top(soup):
    """
    Move summary to the top of the eamil report

    """
    summary = []
    summary.append(soup.find("h2", string="Summary"))
    for tag in summary[0].next_siblings:
        if tag.name == "h2":
            break
        else:
            summary.append(tag)
    for tag in summary:
        tag.extract()
    main_header = soup.find("h1")
    # because we are inserting the tags just after the header one by one, we
    # have to insert them in reverse order
    summary.reverse()
    for tag in summary:
        main_header.insert_after(tag)


def add_mem_stats(soup):
    """
    Add performance summary to the soup to print the table:
    columns = ['TC name', 'Peak total RAM consumed', 'Peak total VMS consumed', 'RAM leak']
    """
    if "memory" in config.RUN and isinstance(config.RUN["memory"], pd.DataFrame):
        mem_table = config.RUN["memory"]
        mem_table["Peak RAM consumed"] = mem_table["Peak total RAM consumed"].apply(
            bytes2human
        )
        mem_table["Peak VMS consumed"] = mem_table["Peak total VMS consumed"].apply(
            bytes2human
        )
        mem_div = soup.new_tag("div")
        mem_h2_tag = soup.new_tag("h2")
        mem_h2_tag.string = "Memory Test Performance:"
        mem_div.append(mem_h2_tag)
        mem_div.append(
            pd.DataFrame(config.RUN["memory"]).to_markdown(
                headers="keys", index=False, tablefmt="grid"
            )
        )
    else:
        log.debug(
            "No memory records was found, skip Memory Test Performance email reporting"
        )


def add_info_about_mg_skips(soup):
    from ocs_ci.ocs import utils

    if utils.mg_fail_count:
        failed_mg_text = soup.new_tag("b")
        failed_mg_text.string = (
            f"Must Gather collection has failed: {utils.mg_fail_count} times!"
            f" Execution has skipped MG collection: {utils.mg_skip_count} times!"
            " Please check why this has happened!"
        )
        main_header = soup.find("h1")
        main_header.insert_after(failed_mg_text)


def email_reports(session):
    """
    Email results of test run

    """
    # calculate percentage pass
    # reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    # passed = len(reporter.stats.get("passed", []))
    # failed = len(reporter.stats.get("failed", []))
    # error = len(reporter.stats.get("error", []))
    # total = passed + failed + error
    # percentage_passed = (passed / total) * 100

    try:
        build_id = get_ocs_build_number()
    except Exception:
        build_id = ""
        log.exception("Getting OCS operator build number failed!")
    build_str = f"BUILD ID: {build_id} " if build_id else ""
    mailids = config.RUN["cli_params"]["email"]
    recipients = []
    [recipients.append(mailid) for mailid in mailids.split(",")]
    sender = "ocs-ci@redhat.com"
    msg = MIMEMultipart("alternative")
    aborted_message = ""
    if config.RUN.get("aborted"):
        aborted_message = "[JOB ABORTED] "

    cluster_names = ",".join(
        [cl_conf.ENV_DATA["cluster_name"] for cl_conf in config.clusters]
    )

    msg["Subject"] = (
        f"{aborted_message}"
        f"ocs-ci results for {cluster_names} {get_testrun_name()} "
        f"({build_str}"
        f"RUN ID: {config.RUN['run_id']}) "
        # f"Passed: {percentage_passed:.0f}%"
    )
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)

    html = config.RUN["cli_params"]["--html"]
    with open(os.path.expanduser(html)) as fd:
        html_data = fd.read()
    soup = BeautifulSoup(html_data, "html.parser")

    parse_html_for_email(soup)
    if config.RUN["cli_params"].get("squad_analysis"):
        add_squad_analysis_to_email(session, soup)
    move_summary_to_top(soup)
    add_info_about_mg_skips(soup)
    add_time_report_to_email(session, soup)
    part1 = MIMEText(soup.decode(formatter="minimal"), "html")
    add_mem_stats(soup)
    msg.attach(part1)
    try:
        s = smtplib.SMTP(config.REPORTING["email"]["smtp_server"])
        s.sendmail(sender, recipients, msg.as_string())
        s.quit()
        log.info(f"Results have been emailed to {recipients}")
    except Exception:
        log.exception("Sending email with results failed!")


def save_reports():
    """
    Save reports of test run to logs directory

    """
    try:
        if (
            "memory" in config.RUN
            and isinstance(config.RUN["memory"], pd.DataFrame)
            and not config.RUN["memory"].empty
        ):
            stats_dir = create_stats_dir()
            mem_report_file = os.path.join(stats_dir, "session_mem_report_file")
            config.RUN["memory"].to_csv(mem_report_file, index=False)
            log.info(f"Memory performance report saved to '{mem_report_file}'")
        else:
            log.info("Memory performance report not saved - no data")
    except Exception:
        log.exception("Failed save reports to logs directory")


def get_cluster_version_info():
    """
    Gets the complete cluster version information

    Returns:
        dict: cluster version information

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.ocp import OCP

    ocp = OCP(kind="clusterversion")
    cluster_version_info = ocp.get("version")
    return cluster_version_info


@retry(
    CommandFailed,
    tries=10,
    delay=30,
    backoff=1,
)
def label_nodes_platform_type(platform_type="vsphere"):
    """
    Label all nodes with the given platform-type.

    Retries the command on failure to handle transient errors (e.g. "infra
    config cache not synchronized") that can occur shortly after the nodes join
    the cluster (OCPBUGS-100052).

    Args:
        platform_type (str): Platform type value to set on the
            node.openshift.io/platform-type label (default: "vsphere").

    Raises:
        CommandFailed: If labeling the nodes keeps failing after all retries.

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.ocp import OCP

    ocp = OCP()
    ocp.exec_oc_cmd(
        f"label node --all node.openshift.io/platform-type={platform_type}"
        " --overwrite"
    )


def get_ocs_build_number():
    """
    Gets the build number for ocs operator

    Return:
        str: build number for ocs operator version

    """
    # OCP-only deploy (skip_ocs_deployment): openshift-storage / OCS CSV are not
    # expected yet — skip live lookup. OCS-only deploy and normal test runs still probe.
    if config.ENV_DATA.get("skip_ocs_deployment"):
        log.info(
            "Skipping OCS build number query: OCS deployment is skipped "
            "(OCP-only / no openshift-storage yet)"
        )
        return ""
    if not should_probe_cluster():
        log.info(
            "Skipping OCS build number query: kubeconfig not available during "
            "fresh OCP deploy"
        )
        return ""

    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix
    from ocs_ci.ocs.resources.catalog_source import CatalogSource
    from ocs_ci.ocs.resources.packagemanifest import get_selector_for_ocs_operator

    build_num = ""
    if (
        version_module.get_semantic_ocs_version_from_config()
        >= version_module.VERSION_4_9
    ):
        operator_name = defaults.ODF_OPERATOR_NAME
        if (
            config.ENV_DATA.get("platform") in constants.HCI_PROVIDER_CLIENT_PLATFORMS
            and config.ENV_DATA.get("cluster_type") == constants.HCI_CLIENT
        ):
            operator_name = defaults.HCI_CLIENT_ODF_OPERATOR_NAME
    else:
        operator_name = defaults.OCS_OPERATOR_NAME
    try:
        ocs_csvs = get_csvs_start_with_prefix(
            operator_name,
            config.ENV_DATA["cluster_namespace"],
        )
        ocs_csv = ocs_csvs[0]
        csv_labels = ocs_csv["metadata"]["labels"]
        if "full_version" in csv_labels:
            return csv_labels["full_version"]
        build_num = ocs_csv["spec"]["version"]
        operator_selector = get_selector_for_ocs_operator()
        # This is a temporary solution how to get the build id from the registry image.
        # Because we are now missing build ID in the CSV. If catalog source with our
        # internal label exists, we will be getting build id from the tag of the image
        # in catalog source. Boris is working on better way how to populate the internal
        # build version in the CSV.
        if operator_selector:
            catalog_source = CatalogSource(
                resource_name=constants.OPERATOR_CATALOG_SOURCE_NAME,
                namespace=constants.MARKETPLACE_NAMESPACE,
                selector=operator_selector,
            )
            cs_data = catalog_source.get()["items"][0]
            cs_image = cs_data["spec"]["image"]
            image_tag = cs_image.split(":")[1]
            if "-" in image_tag:
                build_id = image_tag.split("-")[1]
                build_num += f"-{build_id}"

    except (IndexError, AttributeError, CommandFailed, KeyError):
        log.exception("No version info found for OCS operator")
    return build_num


def get_cluster_version():
    """
    Gets the cluster version

    Returns:
         str: cluster version

    """
    return get_cluster_version_info()["status"]["desired"]["version"]


def get_cluster_image():
    """
    Gets the cluster image

    Returns:
         str: cluster image

    """
    return get_cluster_version_info()["status"]["desired"]["image"]


def get_ceph_version():
    """
    Gets the ceph version

    Returns:
         str: ceph version

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.resources import pod

    ct_pod = pod.get_ceph_tools_pod()
    ceph_version = ct_pod.exec_ceph_cmd("ceph version")
    return re.split(r"ceph version ", ceph_version["version"])[1]


def get_rook_version():
    """
    Gets the rook version

    Returns:
        str: rook version

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.resources import pod

    ct_pod = pod.get_ceph_tools_pod()
    rook_versions = ct_pod.exec_ceph_cmd("rook version", format="")
    return rook_versions["rook"]


def get_csi_versions():
    """
    Gets the CSI related version information

    Returns:
        dict: CSI related version information

    """
    csi_versions = {}
    # importing here to avoid circular imports
    from ocs_ci.ocs.ocp import OCP
    from ocs_ci.helpers.helpers import get_provisioner_label

    for provisioner in [
        get_provisioner_label(constants.CEPHFILESYSTEM),
        get_provisioner_label(constants.CEPHBLOCKPOOL),
    ]:
        ocp_pod_obj = OCP(
            kind=constants.POD,
            namespace=config.ENV_DATA["cluster_namespace"],
            selector=provisioner,
        )
        for container in ocp_pod_obj.data["items"][0]["spec"]["containers"]:
            try:
                name = container["name"]
                version = container["image"].split("/")[-1].split(":")[1]
                csi_versions[name] = version
            except ValueError:
                raise NotFoundError(
                    f"items | spec | containers " f"not found:\n {str(container)}"
                )
    return csi_versions


# TODO: remove this function and use the one in version.py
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


def get_running_ocp_version(separator=None, kubeconfig=None):
    """
    Get current running ocp version

    Args:
        separator (str): String that would separate major and
            minor version numbers
        kubeconfig (str): Path to kubeconfig. Optional.

    Returns:
        string : If separator is 'None', version string will be returned as is
            eg: '4.2', '4.3'.
            If separator is provided then '.' in the version string would be
            replaced by separator and resulting string will be returned.
            eg: If separator is '_' then string returned would be '4_2'

    """
    char = separator if separator else "."
    namespace = config.ENV_DATA["cluster_namespace"]
    try:
        # if the cluster exist, this part will be run
        cmd = f"oc get clusterversion -n {namespace} -o yaml"
        if kubeconfig:
            cmd = f"{cmd} --kubeconfig {kubeconfig}"
        results = run_cmd(cmd)
        build = yaml.safe_load(results)["items"][0]["status"]["desired"]["version"]
        return char.join(build.split(".")[0:2])
    except Exception:
        # this part will return version from the config file in case
        # cluster is not exists.
        return get_ocp_version(seperator=char)


def get_ocp_repo(rhel_major_version=None):
    """
    Get ocp repo file, name will be generated dynamically based on
    ocp version.

    Args:
        rhel_major_version (int): Major version of RHEL. If not specified it will
            take major version from config.ENV_DATA["rhel_version"]

    Returns:
        string : Path to ocp repo file

    """
    rhel_version = (
        rhel_major_version or Version.coerce(config.ENV_DATA["rhel_version"]).major
    )
    repo_path = os.path.join(
        constants.REPO_DIR, f"ocp_{get_ocp_version('_')}_rhel{rhel_version}.repo"
    )
    path = os.path.expanduser(repo_path)
    assert os.path.exists(path), f"OCP repo file {path} doesn't exists!"
    return path


def get_running_acm_version():
    """
    Get the currently deployed ACM version

    Returns:
        string: ACM version

    """
    kubeconfig = config.RUN.get("kubeconfig")
    occmd = f"oc get --kubeconfig {kubeconfig} mch multiclusterhub -n open-cluster-management -o json"
    jq_cmd = "jq -r .status.currentVersion"
    json_out = subprocess.Popen(shlex.split(occmd), stdout=subprocess.PIPE)
    acm_version = subprocess.Popen(
        shlex.split(jq_cmd), stdin=json_out.stdout, stdout=subprocess.PIPE
    )
    json_out.stdout.close()
    return acm_version.communicate()[0].decode()


def parse_pgsql_logs(data):
    """
    Parse the pgsql benchmark data from ripsaw and return
    the data in list format

    Args:
        data (str): log data from pgsql bench run

    Returns:
        list_data (list): data digestable by scripts with below format
            e.g.:

                [
                {1: {'num_clients': '2','num_threads': '7','latency_avg': '7',
                'lat_stddev': '0', 'tps_incl': '234', 'tps_excl': '243'},
                {2: {'num_clients': '2','num_threads': '7','latency_avg': '7',
                'lat_stddev': '0', 'tps_incl': '234', 'tps_excl': '243'},
                {3: {'num_clients': '2','num_threads': '7','latency_avg': '7',
                'lat_stddev': '0', 'tps_incl': '234', 'tps_excl': '243'},
                ]
                where keys{1,2,3} are run-IDs

    """
    match = data.split("PGBench Results")
    list_data = []
    for i in range(1, len(match)):
        log = "".join(match[i].split("\n"))
        pgsql_data = dict()
        pgsql_data[i] = {}
        clients = re.search(r"scaling_factor\':\s+(\d+),", log)
        if clients and clients.group(1):
            pgsql_data[i]["scaling_factor"] = clients.group(1)
        clients = re.search(r"number_of_clients\':\s+(\d+),", log)
        if clients and clients.group(1):
            pgsql_data[i]["num_clients"] = clients.group(1)
        threads = re.search(r"number_of_threads\':\s+(\d+)", log)
        if threads and threads.group(1):
            pgsql_data[i]["num_threads"] = threads.group(1)
        clients = re.search(r"number_of_transactions_per_client\':\s+(\d+),", log)
        if clients and clients.group(1):
            pgsql_data[i]["number_of_transactions_per_client"] = clients.group(1)
        clients = re.search(
            r"number_of_transactions_actually_processed\':\s+(\d+),", log
        )
        if clients and clients.group(1):
            pgsql_data[i]["number_of_transactions_actually_processed"] = clients.group(
                1
            )
        lat_avg = re.search(r"latency_average_ms\':\s+(\d+)", log)
        if lat_avg and lat_avg.group(1):
            pgsql_data[i]["latency_avg"] = lat_avg.group(1)
        lat_stddev = re.search(r"latency_stddev_ms\':\s+(\d+)", log)
        if lat_stddev and lat_stddev.group(1):
            pgsql_data[i]["lat_stddev"] = lat_stddev.group(1)
        tps_incl = re.search(r"tps_incl_con_est\':\s+(\w+)", log)
        if tps_incl and tps_incl.group(1):
            pgsql_data[i]["tps_incl"] = tps_incl.group(1)
        tps_excl = re.search(r"tps_excl_con_est\':\s+(\w+)", log)
        if tps_excl and tps_excl.group(1):
            pgsql_data[i]["tps_excl"] = tps_excl.group(1)
        list_data.append(pgsql_data)

    return list_data


def create_directory_path(path):
    """
    Creates directory if path doesn't exists
    """
    path = os.path.expanduser(path)
    if not os.path.exists(path):
        os.makedirs(path)
    else:
        log.debug(f"{path} already exists")


def create_stats_dir():
    """
    create directory for Test run performance stats
    """
    stats_log_dir = os.path.join(
        os.path.expanduser(config.RUN["log_dir"]),
        f"stats_log_dir_{config.RUN['run_id']}",
    )
    create_directory_path(stats_log_dir)
    return stats_log_dir


def ocsci_log_path():
    """
    Construct the full path for the log directory.

    Returns:
        str: full path for ocs-ci log directory

    """
    return os.path.expanduser(
        os.path.join(config.RUN["log_dir"], f"ocs-ci-logs-{config.RUN['run_id']}")
    )


def get_testrun_name():
    """
    Prepare testrun ID for Polarion (and other reports).

    Returns:
        str: String containing testrun name

    """
    markers = config.RUN["cli_params"].get("-m", "").replace(" ", "-")
    us_ds = config.REPORTING.get("us_ds")
    if us_ds.upper() == "US":
        us_ds = "Upstream"
    elif us_ds.upper() == "DS":
        us_ds = "Downstream"
    ocp_version = version_module.get_semantic_version(
        config.DEPLOYMENT.get("installer_version"), only_major_minor=True
    )
    ocp_version_string = f"OCP{ocp_version}" if ocp_version else ""
    ocs_version = config.ENV_DATA.get("ocs_version")
    fusion_version = config.ENV_DATA.get("fusion_version")
    fdf_version = config.ENV_DATA.get("fdf_version")
    if fdf_version:
        product_version = f"FDF{fdf_version}"
        us_ds = ""
    elif fusion_version:
        product_version = f"Fusion{fusion_version}"
        us_ds = ""
    elif ocs_version:
        product_version = f"OCS{ocs_version}"
    else:
        product_version = ""
    worker_os = "RHEL" if config.ENV_DATA.get("rhel_workers") else "RHCOS"
    build_user = None
    baremetal_config = None
    if config.ENV_DATA.get("mon_type"):
        baremetal_config = (
            f"MON {config.ENV_DATA.get('mon_type').upper()} "
            f"OSD {config.ENV_DATA.get('osd_type').upper()}"
        )

    lso_deployment = ""
    if not baremetal_config and config.DEPLOYMENT.get("local_storage"):
        lso_deployment = "LSO "

    if config.REPORTING.get("display_name"):
        testrun_name = config.REPORTING.get("display_name")
    else:
        build_user = config.REPORTING.get("build_user")
        testrun_name = (
            f"{config.ENV_DATA.get('platform', '').upper()} "
            f"{config.ENV_DATA.get('deployment_type', '').upper()} "
        )
        if baremetal_config:
            testrun_name = f"LSO {baremetal_config} {testrun_name}"
        if config.ENV_DATA.get("sno"):
            testrun_name = f"{testrun_name} SNO"
        if config.ENV_DATA.get("lvmo"):
            testrun_name = f"{testrun_name} LVMO"
        post_upgrade = config.REPORTING.get("post_upgrade", "")
        if post_upgrade:
            post_upgrade = "post-upgrade"
        testrun_name = (
            f"{testrun_name}"
            f"{get_az_count()}AZ "
            f"{worker_os} "
            f"{lso_deployment}"
            f"{config.ENV_DATA.get('master_replicas')}M "
            f"{config.ENV_DATA.get('worker_replicas')}W "
            f"{markers} {post_upgrade}".rstrip()
        )
    version_prefix = ""
    if product_version:
        version_prefix += f"{product_version} "
    if us_ds:
        version_prefix += f"{us_ds} "
    if ocp_version:
        version_prefix += f"{ocp_version_string} "
    version_prefix = version_prefix.rstrip()
    testrun_name = f"{version_prefix} {testrun_name}"
    if build_user:
        testrun_name = f"{build_user} {testrun_name}"
    # replace invalid character(s) by '-'
    testrun_name = testrun_name.translate(
        str.maketrans({key: "-" for key in """ \\/.:*"<>|~!@#$?%^&'*(){}+`,=\t"""})
    )
    log.info("testrun_name: %s", testrun_name)
    return testrun_name


def get_az_count():
    """
    Using a number of different configuration attributes, determine how many
    availability zones the cluster is configured for.

    Returns:
        int: number of availability zones

    """
    if config.ENV_DATA.get("availability_zone_count"):
        return int(config.ENV_DATA.get("availability_zone_count"))
    elif config.ENV_DATA.get("worker_availability_zones"):
        return len(config.ENV_DATA.get("worker_availability_zones"))
    elif config.ENV_DATA.get("platform") == "vsphere":
        return 1
    else:
        return 1


def wait_for_ceph_health_not_ok(timeout=300, sleep=10):
    """
    Wait until the ceph health is NOT OK

    """

    def check_ceph_health_not_ok():
        """
        Check if ceph health is NOT OK

        """

        status = run_ceph_health_cmd(config.ENV_DATA["cluster_namespace"])
        return str(status).strip() != "HEALTH_OK"

    sampler = TimeoutSampler(
        timeout=timeout, sleep=sleep, func=check_ceph_health_not_ok
    )
    sampler.wait_for_func_status(True)


def ceph_health_resolve_crash():
    """
    Fix ceph health issue with daemon crash
    """
    log.warning("Trying to fix the issue with crash by archiving crashes")
    from ocs_ci.ocs.resources.pod import get_ceph_tools_pod

    ct_pod = get_ceph_tools_pod()
    ceph_crash_info_display(ct_pod)
    archive_ceph_crashes(ct_pod)


def ceph_health_resolve_mon_slow_ops(health_status):
    """
    Fix Ceph health issue with mon slow ops.
    Supports both 'mon.e has slow ops' and 'daemons [mon.e,mon.f] have slow ops'
    """
    log.warning("Trying to fix the issue with mon slow ops by restarting MON pod(s)")

    # Extract ALL MON IDs appearing in the string
    # Matches mon.e → captures "e"
    mon_ids = re.findall(r"mon\.([a-z])", health_status)

    if not mon_ids:
        log.warning("No MON IDs found in health status. Cannot resolve slow ops.")
        return

    log.warning(f"Detected problematic MON IDs with slow ops: {mon_ids}")

    restart_mon_pods(mon_ids)


def mute_mon_netsplit(namespace=None):
    """
    Mute MON_NETSPLIT health warning in Ceph cluster.
    This is useful for arbiter deployments where network splits are expected.

    Args:
        namespace (str): Namespace of OCS
            (default: config.ENV_DATA['cluster_namespace'])
    """
    from ocs_ci.ocs.resources.pod import get_ceph_tools_pod

    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    log.info("Muting MON_NETSPLIT health warning for arbiter deployment")
    try:
        ct_pod = get_ceph_tools_pod(namespace=namespace)
        ct_pod.exec_ceph_cmd(
            ceph_cmd="ceph health mute MON_NETSPLIT --sticky",
            format=None,
            out_yaml_format=False,
            timeout=120,
        )
        log.info("Successfully muted MON_NETSPLIT health warning")
    except Exception as ex:
        log.warning(f"Failed to mute MON_NETSPLIT: {ex}")


def ceph_health_resolve_network_partition(health_status):
    """
    Fix Ceph health issue with mon network partition.
    """
    log.warning(
        "Trying to fix the issue with mon newtork parition by restarting MON pod(s)"
    )

    # Extract ALL MON IDs appearing in the string
    # Matches mon.e → captures "e"
    mon_ids = re.findall(r"mon\.([a-z])", health_status)

    if not mon_ids:
        log.warning(
            "No MON IDs found in health status. Cannot resolve network partition detected issue."
        )
        return

    log.warning(
        f"Detected problematic MON IDs with network partition detected: {mon_ids}"
    )

    mute_mon_netsplit()


def restart_mon_pods(mon_ids):
    """
    Restart the MON pods.

    Args:
        mon_ids (list): List of MON IDs
    """
    from ocs_ci.ocs import ocp

    for mon_id in mon_ids:
        log.warning(f"Restarting MON '{mon_id}' ...")
        ocp.OCP().exec_oc_cmd(
            f"delete pod -n {config.ENV_DATA['cluster_namespace']} -l ceph_daemon_id={mon_id}"
        )


def ceph_health_recover(
    health_status,
    namespace=None,
    update_jira=True,
    no_exception_if_jira_issue_updated=False,
):
    """
    Function which tries to recover ceph health to be HEALTH OK

    Args:
        health_status (str): Ceph health status
        namespace (str): Namespace of OCS
        update_jira (bool): If True, it will update the Jira issue with comment and MG logs
        no_exception_if_jira_issue_updated (bool): If True, it will not raise an exception if the Jira issue is updated
            and ceph health is recovered

    Raises:
        CephHealthNotRecoveredException: When Ceph health was not recovered
        CephHealthRecoveredException: When Ceph health was recovered

    """
    ceph_health_fixes = [
        {
            "pattern": r"daemons have recently crashed",
            "func": ceph_health_resolve_crash,
            "func_args": [],
            "func_kwargs": {},
            "ceph_health_tries": 5,
            "ceph_health_delay": 30,
        },
        {
            "pattern": r"modules have recently crashed",
            "func": ceph_health_resolve_crash,
            "func_args": [],
            "func_kwargs": {},
            "ceph_health_tries": 5,
            "ceph_health_delay": 30,
            "known_issues": [
                {
                    "issue": "DFBUGS-2781",
                    "pattern": r"mgr module prometheus crashed in",
                },
            ],
        },
        {
            "pattern": r"slow ops, oldest one blocked for \d+ sec, .*(?:has|have) slow ops",
            "func": ceph_health_resolve_mon_slow_ops,
            "func_args": [health_status],
            "func_kwargs": {},
            "ceph_health_tries": 6,
            "ceph_health_delay": 30,
            "known_issues": [
                {
                    "issue": "DFBUGS-2456",
                    "func": lambda: config.MULTICLUSTER.get("multicluster_mode")
                    == "regional-dr",
                },
            ],
        },
        {
            "pattern": r"HEALTH_WARN \d+ network partitions? detected",
            "func": ceph_health_resolve_network_partition,
            "func_args": [health_status],
            "func_kwargs": {},
            "ceph_health_tries": 6,
            "ceph_health_delay": 30,
            "known_issues": [
                {
                    "issue": "DFBUGS-4521",
                    "pattern": r"Netsplit detected between mon",
                },
            ],
        },
        # TODO: Add more patterns and fix functions
    ]
    for fix_dict in ceph_health_fixes:
        pattern = fix_dict["pattern"]
        jira_issues = fix_dict.get("known_issues", [])
        if re.search(pattern, health_status):
            log.info(
                "Trying to fix Ceph Health because we found in Health status the matching pattern"
                f": '{pattern}'!"
            )
            # Avoid circular dependencies, importing here
            from ocs_ci.ocs.utils import collect_ocs_logs
            from ocs_ci.framework.pytest_customization import ocscilib

            since_time_str = None
            test_start_time = ocscilib.test_start_time
            if test_start_time:
                time_with_buffer = test_start_time - timedelta(minutes=5)
                # RFC3339 format: YYYY-MM-DDTHH:MM:SSZ
                since_time_str = time_with_buffer.strftime("%Y-%m-%dT%H:%M:%SZ")
            # Collecting logs here before trying to fix issue
            timestamp = int(time.time())
            collect_ocs_logs(
                f"ceph_health_recover_{timestamp}",
                ocp=False,
                timeout=defaults.MUST_GATHER_TIMEOUT,
                since_time=since_time_str,
            )
            jenkins_build_url = config.RUN.get("jenkins_build_url", "")
            base_logs_url = config.RUN.get("logs_url", "")
            mg_log_url = (
                f"{base_logs_url}/failed_testcase_ocs_logs_{config.RUN['run_id']}/"
            )
            odf_registry_image = config.DEPLOYMENT.get("ocs_registry_image", "")
            try:
                odf_version = version_module.get_running_odf_version()
            except Exception:
                odf_version = version_module.get_ocs_version_from_csv()
            ocp_version = version_module.get_semantic_ocp_running_version()
            issue_confirmed = False
            issue_commented = False
            jira_issue_id = None
            for jira_issue in jira_issues:
                jira_issue_id = jira_issue["issue"]
                jira_issue_pattern = jira_issue.get("pattern")
                jira_issue_function = jira_issue.get("func")
                if jira_issue_pattern:
                    if re.search(jira_issue["pattern"], health_status):
                        issue_confirmed = True
                if jira_issue_function:
                    issue_confirmed = jira_issue_function()
                if issue_confirmed:
                    break
            if issue_confirmed and update_jira:
                msg_lines = [
                    "*OCS-CI report*",
                    f"ODF version: {odf_version}",
                    f"OCP version: {ocp_version}",
                ]
                if odf_registry_image:
                    msg_lines.append(f"ODF registry image: {odf_registry_image}")
                if jenkins_build_url:
                    msg_lines.append(f"Issue reproduced in job: {jenkins_build_url}")
                if mg_log_url:
                    msg_lines.append(f"MG logs collected here: {mg_log_url}")
                msg = "\n".join(msg_lines)
                try:
                    jira_helper = JiraHelper()
                    jira_issue = jira_helper.get_issue(jira_issue_id)
                    jira_issue_summary = jira_issue["fields"]["summary"]
                    log.error(
                        f"Hitting jira issue: {jira_issue_id} - {jira_issue_summary}"
                    )
                    jira_helper.add_comment(jira_issue_id, msg)
                    issue_commented = True
                except Exception as ex:
                    log.error(f"Failed to connect or comment to Jira: {ex}")

            fix_dict["func"](
                *fix_dict.get("func_args", []), **fix_dict.get("func_kwargs", {})
            )
            try:
                ceph_health_check(
                    namespace,
                    tries=fix_dict.get("ceph_health_tries", 5),
                    delay=fix_dict.get("ceph_health_delay", 30),
                )
            except Exception as ex:
                raise CephHealthNotRecoveredException(
                    f"Attempt to try to recover the Ceph Health failed! Exception: {ex}"
                )
            if update_jira and issue_commented and no_exception_if_jira_issue_updated:
                log.info(
                    f"Jira issue: {jira_issue_id} was updated and ceph health was recovered,"
                    " no exception will be raised"
                )
                return
            raise CephHealthRecoveredException(
                "Ceph health was not OK and got forcibly recovered to not block other tests"
                f" after the issue: {pattern} !"
                " This might be because of product bug, so please do not ignore this error and"
                " analyze why this has happened!"
            )
    raise CephHealthNotRecoveredException(
        f"No known fix pattern matched for health status: {health_status}"
    )


def ceph_health_check(
    namespace=None,
    tries=20,
    delay=30,
    fix_ceph_health=False,
    update_jira=True,
    no_exception_if_jira_issue_updated=False,
):
    """
    Args:
        namespace (str): Namespace of OCS
            (default: config.ENV_DATA['cluster_namespace'])
        tries (int): Number of retries
        delay (int): Delay in seconds between retries
        fix_ceph_health (bool): If True, it will try to fix the health to be OK
            even if it will recover, we will get an exception CephHealthRecoveredException
        update_jira (bool): If True, it will update the Jira issue with comment and MG logs
        no_exception_if_jira_issue_updated (bool): If True, it will not raise an exception if the Jira issue is updated
            and ceph health is recovered. Applicable only if fix_ceph_health is True.
    Returns:
        bool: ceph_health_check_base return value with default retries of 20,
            delay of 30 seconds if default values are not changed via args.

    """
    if config.ENV_DATA["platform"].lower() == constants.IBM_POWER_PLATFORM:
        delay = 60
    return retry(
        (
            CephHealthException,
            CommandFailed,
            subprocess.TimeoutExpired,
            NoRunningCephToolBoxException,
        ),
        tries=tries,
        delay=delay,
        backoff=1,
    )(ceph_health_check_base)(
        namespace, fix_ceph_health, update_jira, no_exception_if_jira_issue_updated
    )


def ceph_health_check_base(
    namespace=None,
    fix_ceph_health=False,
    update_jira=True,
    no_exception_if_jira_issue_updated=False,
):
    """
    Exec `ceph health` cmd on tools pod to determine health of cluster.

    Args:
        namespace (str): Namespace of OCS
            (default: config.ENV_DATA['cluster_namespace'])
        fix_ceph_health (bool): If True, it will try to fix the health to be OK
            even if it will recover, we will get an exception CephHealthRecoveredException
        update_jira (bool): If True, it will update the Jira issue with comment and MG logs
        no_exception_if_jira_issue_updated (bool): If True, it will not raise an exception if the Jira issue is updated
            and ceph health is recovered. Applicable only if fix_ceph_health is True.

    Raises:
        CephHealthException: If the ceph health returned is not HEALTH_OK
        CommandFailed: If the command to retrieve the tools pod name or the
            command to get ceph health returns a non-zero exit code

    Returns:
        boolean: True if HEALTH_OK

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    health = run_ceph_health_cmd(namespace, detail=True)

    if health.strip().startswith("HEALTH_OK"):
        if health.strip() != "HEALTH_OK":
            log.warning(f"Ceph cluster health: {health}")
        else:
            log.info("Ceph cluster health is HEALTH_OK.")
        return True
    else:
        log.warning(f"Ceph cluster health is not HEALTH_OK: {health}")
        if fix_ceph_health:
            ceph_health_recover(
                health,
                namespace,
                update_jira=update_jira,
                no_exception_if_jira_issue_updated=no_exception_if_jira_issue_updated,
            )
            return True
        else:
            raise CephHealthException(
                f"Ceph cluster health is not OK. Health: {health}"
            )


def create_ceph_health_cmd(namespace):
    """
    Forms the ceph health command

    Args:
        namespace (str): Namespace of OCS

    Returns:
        str: ceph health command

    """
    tools_pod = run_cmd(
        f"oc -n {namespace} get pod -l '{constants.TOOL_APP_LABEL}' "
        f"-o jsonpath='{{.items[0].metadata.name}}'",
        timeout=60,
    )
    ceph_health_cmd = f"oc -n {namespace} exec {tools_pod} -- ceph health"
    return ceph_health_cmd


def run_ceph_health_cmd(namespace, detail=False):
    """
    Run the ceph health command

    Args:
        namespace: Namespace of OCS
        detail: If True, it will run the ceph health command with detail option

    Raises:
        CommandFailed: In case the rook-ceph-tools pod failed to reach the Ready state.

    Returns:
        str: The output of the ceph health command

    """
    # Import here to avoid circular loop

    from ocs_ci.ocs.resources.pod import get_ceph_tools_pod

    try:
        ct_pod = get_ceph_tools_pod(namespace=namespace)
    except (AssertionError, CephToolBoxNotFoundException) as ex:
        raise CommandFailed(ex)
    ceph_cmd = "ceph health"
    if detail:
        ceph_cmd += " detail"
    return ct_pod.exec_ceph_cmd(
        ceph_cmd=ceph_cmd, format=None, out_yaml_format=False, timeout=120
    )


def ceph_health_multi_storagecluster_external_base():
    """
    Check ceph health for multi-storagecluster external implementation.

    Returns:
        bool: True if cluster health is ok.

    Raises:
        CephHealthException: Incase ceph health is not ok.

    """
    # Import here to avoid circular loop
    from ocs_ci.utility.connection import Connection
    from ocs_ci.deployment.helpers.external_cluster_helpers import (
        get_external_cluster_client,
    )

    host, user, password, ssh_key = get_external_cluster_client()
    connection_to_cephcluster = Connection(
        host=host, user=user, password=password, private_key=ssh_key
    )
    ceph_health_tuple = connection_to_cephcluster.exec_cmd("ceph health")
    health = ceph_health_tuple[1]
    if health.strip() == "HEALTH_OK":
        log.info("Ceph external multi-storagecluster health is HEALTH_OK.")
        return True
    else:
        raise CephHealthException(
            f"Ceph cluster health for external multi-storagecluster is not OK. Health: {health}"
        )


def ceph_health_check_multi_storagecluster_external(tries=20, delay=30):
    """
    Check ceph health for multi-storagecluster external.

    """
    return retry(
        (
            CephHealthException,
            CommandFailed,
        ),
        tries=tries,
        delay=delay,
        backoff=1,
    )(ceph_health_multi_storagecluster_external_base)()


def get_rook_repo(branch="master", to_checkout=None):
    """
    Clone and checkout the rook repository to specific branch/commit.

    Args:
        branch (str): Branch name to checkout
        to_checkout (str): Commit id or tag to checkout

    """
    cwd = constants.ROOK_REPO_DIR
    if not os.path.isdir(cwd):
        log.info(f"Cloning rook repository into {cwd}.")
        run_cmd(f"git clone {constants.ROOK_REPOSITORY} {cwd}")
    else:
        log.info(
            f"The rook directory {cwd} already exists, ocs-ci will skip the "
            f"clone of rook repository."
        )
        log.info("Fetching latest changes from rook repository.")
        run_cmd("git fetch --all", cwd=cwd)
    log.info(f"Checkout rook repository to specific branch: {branch}")
    run_cmd(f"git checkout {branch}", cwd=cwd)
    log.info(f"Reset branch: {branch} with latest changes")
    run_cmd(f"git reset --hard origin/{branch}", cwd=cwd)
    if to_checkout:
        run_cmd(f"git checkout {to_checkout}", cwd=cwd)


def clone_repo(
    url,
    location,
    tmp_repo=False,
    branch="master",
    to_checkout=None,
    clone_type="shallow",
    force_checkout=False,
    clone_token=None,
    sparse_checkout_dirs=None,
    timeout=3600,
):
    """
    Clone a repository or checkout latest changes if it already exists at
        specified location.

    Args:
        url (str): location of the repository to clone
        location (str): path where the repository will be cloned to
        tmp_repo (bool): temporary repo, means it will be copied to temp path, to 'location'
        branch (str): branch name to checkout
        to_checkout (str): commit id or tag to checkout
        clone_type (str): type of clone (shallow, blobless, treeless and normal)
            By default, shallow clone will be used. For normal clone use
            clone_type as "normal".
        force_checkout (bool): True for force checkout to branch.
            force checkout will ignore the unmerged entries.
        clone_token (str): Token to clone repo
        sparse_checkout_dirs (list): list of directories to include in sparse
            checkout. When provided, only the specified directories will be
            checked out, significantly reducing disk usage for large repos.
        timeout (int): Timeout in seconds for git clone/fetch commands.
            Defaults to 3600 (60 minutes).

    Raises:
        UnknownCloneTypeException: In case of incorrect clone_type is used

    """
    if clone_type == "shallow":
        if branch != "master":
            git_params = "--no-single-branch --depth=1"
        else:
            git_params = "--depth=1"
    elif clone_type == "blobless":
        git_params = "--filter=blob:none"
    elif clone_type == "treeless":
        git_params = "--filter=tree:0"
    elif clone_type == "normal":
        git_params = ""
    else:
        raise UnknownCloneTypeException
    """
    Workaround as a temp solution since sno installer git is different from ocp installer if directory already exist
    it checks if the repo already exist from SNO but the git is OCP it delete the installer directory and
    the other way around
    """
    installer_path_exist = os.path.isdir(location)
    if ("installer" in location) and installer_path_exist:
        if "coreos" not in location:
            installer_dir = os.path.join(constants.EXTERNAL_DIR, "installer")
            remote_output = exec_cmd(
                f"git -C {installer_dir} remote -v"
            ).stdout.decode()
            if (("srozen" in remote_output) and ("openshift" in url)) or (
                ("openshift" in remote_output) and ("srozen" in url)
            ):
                shutil.rmtree(installer_dir)
                log.info(
                    f"Waiting for 5 seconds to get all files and folder deleted from {installer_dir}"
                )
                time.sleep(5)

    if sparse_checkout_dirs:
        git_params += " --sparse"

    if not os.path.isdir(location) or (tmp_repo and os.path.isdir(location)):
        log.info("Cloning repository into %s", location)
        if clone_token:
            url = url.replace("https://", f"https://{clone_token}@")
            clone_token = [clone_token]
        exec_cmd(
            cmd=f"git clone {git_params} {url} {location}",
            secrets=clone_token,
            timeout=timeout,
        )
        if sparse_checkout_dirs:
            sparse_paths = " ".join(sparse_checkout_dirs)
            log.info("Setting sparse checkout for directories: %s", sparse_paths)
            exec_cmd(f"git sparse-checkout set {sparse_paths}", cwd=location)
    else:
        log.info("Repository already cloned at %s, skipping clone", location)
        log.info("Fetching latest changes from repository")
        exec_cmd("git fetch --all", cwd=location, timeout=timeout)
    log.info("Checking out repository to specific branch: %s", branch)
    if force_checkout:
        exec_cmd(f"git checkout --force {branch}", cwd=location)
    else:
        exec_cmd(f"git checkout {branch}", cwd=location)
    log.info("Reset branch: %s with latest changes", branch)
    exec_cmd(f"git reset --hard origin/{branch}", cwd=location)
    if to_checkout:
        exec_cmd(f"git checkout {to_checkout}", cwd=location)


def get_latest_ds_olm_tag(upgrade=False, latest_tag=None, stable_upgrade_version=False):
    """
    This function returns latest tag of OCS downstream registry or one before
    latest if upgrade parameter is True

    Args:
        upgrade (bool): If True then it returns one version of the build before
            the latest.
        latest_tag (str): Tag of the latest build. If not specified
            config.DEPLOYMENT['default_latest_tag'] or 'latest' will be used.
        stable_upgrade_version (bool): If True then it returns stable upgrade version.

    Returns:
        str: latest tag for downstream image from quay registry

    Raises:
        TagNotFoundException: In case no tag found

    """
    latest_tag = latest_tag or config.DEPLOYMENT.get("default_latest_tag", "latest")
    if stable_upgrade_version:
        latest_tag = config.UPGRADE.get("default_latest_stable_upgrade_tag", latest_tag)
    ocs_version = config.ENV_DATA["ocs_version"]
    upgrade_ocs_version = config.UPGRADE.get("upgrade_ocs_version")
    use_rc_build = config.UPGRADE.get("use_rc_build")
    previous_rc_build = config.UPGRADE.get("previous_rc_build")
    upgrade_version_change = upgrade_ocs_version and ocs_version != upgrade_ocs_version
    if upgrade and use_rc_build and previous_rc_build and not upgrade_version_change:
        latest_tag = previous_rc_build
    if upgrade_version_change:
        upgrade = False
    tags = get_ocs_olm_operator_tags(filter_tag_name=f"like:{ocs_version}")
    latest_image = None
    for tag in tags:
        if tag["name"] == latest_tag:
            latest_image = tag["manifest_digest"]
            break
    if not latest_image:
        log.warning(
            f"Tag '{latest_tag}' not found in version-filtered results, "
            "fetching all tags"
        )
        tags = get_ocs_olm_operator_tags()
        for tag in tags:
            if tag["name"] == latest_tag:
                latest_image = tag["manifest_digest"]
                break
        if not latest_image:
            raise TagNotFoundException("Couldn't find latest tag!")
    latest_tag_found = False
    for tag in tags:
        if not upgrade:
            if (
                not any(t in tag["name"] for t in constants.LATEST_TAGS)
                and tag["manifest_digest"] == latest_image
            ):
                return tag["name"]
        if upgrade:
            if not latest_tag_found and tag["name"] == latest_tag:
                latest_tag_found = True
                continue
            if not latest_tag_found:
                continue
            if (
                not any(t in tag["name"] for t in constants.LATEST_TAGS)
                and tag["manifest_digest"] != latest_image
                and ocs_version in tag["name"]
            ):
                if config.UPGRADE.get("use_rc_build") and "rc" not in tag["name"]:
                    continue
                return tag["name"]
    raise TagNotFoundException("Couldn't find any desired tag!")


def get_latest_ocp_multi_image(version: str = None) -> str:
    """
    Get latest OCP multi-arch image tag for given major.minor version.
    Optimized with paging early-exit and debug logging.

    Args:
        version (str): OCP version to get the latest multi-arch image for, if not
            provided, the current OCP version will be used.

    Returns:
        str: Latest OCP multi-arch image:tag

    Raises:
        TagNotFoundException: If no matching tag is found
    """
    if not version:
        version = str(version_module.get_semantic_ocp_version_from_config())
    tag_regex = re.compile(rf"^{re.escape(version)}\.\d+(-rc\.\d+|-ec\.\d+)?-multi$")

    page = 1

    while True:
        params = {
            "onlyActiveTags": "true",
            "limit": "100",
            "page": page,
        }

        response = requests.get(
            constants.OCP_MULTI_ARCH_QUAY_API_URL,
            params=params,
            timeout=120,
        )
        response.raise_for_status()
        data = response.json()

        tags = data.get("tags", [])
        log.debug(f"[OCP multi tag lookup] page={page}, tags_in_page={len(tags)}")

        for tag in tags:
            name = tag["name"]

            if name.startswith("v"):
                continue

            if not tag_regex.match(name):
                continue

            log.info(
                f"[OCP multi tag lookup] Found matching tag on page {page}: {name}"
            )
            return f"{constants.OCP_MULTI_ARCH_IMAGE}:{name}"

        if not data.get("has_additional"):
            log.debug(f"[OCP multi tag lookup] No more pages after page {page}")
            break

        page += 1

    raise TagNotFoundException(
        f"Couldn't find multi-arch OCP tag for version {version} "
        f"after scanning {page - 1} pages"
    )


def get_next_version_available_for_upgrade(current_tag):
    """
    This function returns the tag built after the current_version

    Args:
        current_tag (str): Current build tag from which to search the next one
            build tag.

    Returns:
        str: tag for downstream image from quay registry built after
            the current_tag.

    Raises:
        TagNotFoundException: In case no tag suitable for upgrade found

    """
    tags = get_ocs_olm_operator_tags()
    if any(t in current_tag for t in constants.LATEST_TAGS):
        return current_tag
    current_tag_index = None
    for index, tag in enumerate(tags):
        if tag["name"] == current_tag:
            if index < 2:
                raise TagNotFoundException("Couldn't find tag for upgrade!")
            current_tag_index = index
            break
    sliced_reversed_tags = tags[:current_tag_index]
    sliced_reversed_tags.reverse()
    ocs_version = config.ENV_DATA["ocs_version"]
    for tag in sliced_reversed_tags:
        if (
            not any(t in tag["name"] for t in constants.LATEST_TAGS)
            and ocs_version in tag["name"]
        ):
            if config.UPGRADE.get("use_rc_build") and "rc" not in tag["name"]:
                continue
            return tag["name"]
    raise TagNotFoundException("Couldn't find any tag!")


def load_auth_config():
    """
    Load the authentication config YAML from /data/auth.yaml

    Raises:
        FileNotFoundError: if the auth config is not found

    Returns:
        dict: A dictionary reprensenting the YAML file

    """
    log.info("Retrieving the authentication config dictionary")
    auth_file = os.path.join(constants.DATA_DIR, constants.AUTHYAML)
    try:
        with open(auth_file) as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        log.warning(
            f"Unable to find the authentication configuration at {auth_file}, "
            f"please refer to the getting started guide ({constants.AUTH_CONFIG_DOCS})"
        )
        return {}


def get_ocs_olm_operator_tags(limit=100, filter_tag_name=""):
    """
    Query the OCS OLM Operator repo and retrieve a list of tags. Since we are limited
    to 100 tags per page, we end up making several API calls and combining the results
    into a single list of tags.

    Args:
        limit: the number of tags to limit the request to
        filter_tag_name (str): Optional tag name filter (e.g. "like:4.22")

    Raises:
        KeyError: if the auth config isn't setup properly
        requests.RequestException: if the response return code is not ok

    Returns:
        list: OCS OLM Operator tags

    """
    try:
        quay_access_token = load_auth_config()["quay"]["access_token"]
    except (KeyError, TypeError):
        log.error(
            "Unable to retrieve the access token for quay, please refer to "
            f"the getting started guide ({constants.AUTH_CONFIG_DOCS}) "
            "to properly setup your authentication configuration"
        )
        raise
    headers = {"Authorization": f"Bearer {quay_access_token}"}
    image = "ocs-registry"
    try:
        ocs_version = version_module.get_semantic_ocs_version_from_config()
        if ocs_version < version_module.VERSION_4_5:
            image = "ocs-olm-operator"
    except (ValueError, TypeError):
        log.warning("Invalid ocs_version given, defaulting to ocs-registry image")
        pass
    all_tags = []
    page = 1
    while True:
        tags = query_quay_for_operator_tags(
            image, headers, limit, page, filter_tag_name=filter_tag_name
        )
        if len(tags) == 0:
            log.info("No more tags to retrieve")
            break
        log.debug(tags)
        all_tags.extend(tags)
        page += 1
    return all_tags


@retry(requests.RequestException, 20, 30, 1)
def query_quay_for_operator_tags(
    image: str, headers: dict, limit: int, page: int, filter_tag_name: str = ""
) -> list:
    """
    Query quay tags for the specified image.

    Args:
        image (str): Image to query tags for
        headers (dict): Request headers
        limit (int): Maximum number of tags to query
        page (int): Which page of results to return
        filter_tag_name (str): Optional tag name filter (e.g. "like:4.22")

    Raises:
        requests.RequestException: If we do not receive an ok response from quay after several retries.

    Returns:
        list: list of tags queried from quay

    """
    log.info(f"Retrieving OCS OLM Operator tags (limit {limit}, page {page})")
    url = constants.OPERATOR_CS_QUAY_API_QUERY.format(
        tag_limit=limit,
        image=image,
        page=page,
    )
    if filter_tag_name:
        url += f"&filter_tag_name={filter_tag_name}"
    resp = requests.get(
        url,
        headers=headers,
        timeout=120,
    )
    if not resp.ok:
        raise requests.RequestException(
            f"Quay API returned {resp.status_code}: {resp.text[:200]}"
        )
    tags = resp.json()["tags"]
    return tags


def check_if_executable_in_path(exec_name):
    """
    Checks whether an executable can be found in the $PATH

    Args:
        exec_name: Name of executable to look for

    Returns:
        Boolean: Whether the executable was found

    """
    return which(exec_name) is not None


def upload_file(
    server,
    localpath,
    remotepath,
    user=None,
    password=None,
    key_file=None,
    ssh_connection=None,
):
    """
    Upload a file to remote server

    Args:
        server (str): Name of the server to upload
        localpath (str): Local file to upload
        remotepath (str): Target path on the remote server. filename should be included
        user (str): User to use for the remote connection
        password (str): Password to use for the remote connection
        key_file (str): Key file to use for the remote connection
        ssh_connection (SSHClient): SSH connection to use for the remote connection

    """
    if not user:
        user = "root"
    try:
        if ssh_connection:
            sftp = ssh_connection.client.open_sftp()
            log.info(f"uploading {localpath} to {user}@{server}:{remotepath}")
            sftp.put(localpath, remotepath)
            sftp.close()
            return
        else:
            ssh = SSHClient()
            ssh.set_missing_host_key_policy(AutoAddPolicy())
            if password:
                ssh.connect(hostname=server, username=user, password=password)
            else:
                log.info(key_file)
                ssh.connect(hostname=server, username=user, key_filename=key_file)
            sftp = ssh.open_sftp()
            log.info(f"uploading {localpath} to {user}@{server}:{remotepath}")
            sftp.put(localpath, remotepath)
            sftp.close()
            ssh.close()
    except AuthenticationException as authException:
        log.error(f"Authentication failed: {authException}")
        raise authException
    except SSHException as sshException:
        log.error(f"SSH connection failed: {sshException}")
        raise sshException


def read_file_as_str(filepath):
    """
    Reads the file content

    Args:
        filepath (str): File to read

    Returns:
        str : File contents in string

    """
    with open(rf"{filepath}") as fd:
        content = fd.read()
    return content


def replace_content_in_file(
    file, old, new, match_and_replace_line=False, fail_if_not_found=False
):
    """
    Replaces contents in file, if old value is not found, it adds
    new value to the file

    Args:
        file (str): Name of the file in which contents will be replaced
        old (str): Data to search for
        new (str): Data to replace the old value
        match_and_replace_line (bool): If True, it will match a line if
            `old` pattern is found in the line. The whole line will be replaced
            with `new` content.
            Otherwise it will replace only `old` string with `new` string but
            the rest of the line will be intact. This is the default option.
        fail_if_not_found (bool): If True, raise NotFoundError when `old`
            pattern is not found in the file, instead of silently adding
            `new` as the first line of the file. Defaults to False, which
            preserves the original behavior.

    Raises:
        NotFoundError: if `fail_if_not_found` is True and `old` pattern is
            not found in the file

    """
    # Read the file
    with open(rf"{file}", "r") as fd:
        file_data = [line.rstrip("\n") for line in fd.readlines()]

    if match_and_replace_line:
        # Replace the whole line with `new` string if the line contains `old`
        # string pattern.
        file_data = [new if old in line else line for line in file_data]
    else:
        # Replace the old string by new
        file_data = [
            line.replace(old, new) if old in line else line for line in file_data
        ]
    updated_data = [line for line in file_data if new in line]
    if not updated_data:
        if fail_if_not_found:
            raise NotFoundError(
                f"Pattern '{old}' not found in file '{file}', nothing was replaced"
            )
        # In case the old pattern wasn't found it will be added as first line
        file_data.insert(0, new)
    file_data = [f"{line}\n" for line in file_data]
    # Write the file out again
    with open(rf"{file}", "w") as fd:
        fd.writelines(file_data)


@retry((CommandFailed), tries=100, delay=10, backoff=1)
def wait_for_co(operator):
    """
    Waits for ClusterOperator to created

    Args:
        operator (str): Name of the ClusterOperator

    """
    from ocs_ci.ocs.ocp import OCP

    ocp = OCP(kind="ClusterOperator")
    ocp.get(operator)


def censor_values(data_to_censor):
    """
    This function censor string and numeric values in dictionary based on
    keys that match pattern defined in config_keys_patterns_to_censor in
    constants. It is performed recursively for nested dictionaries.

    Args:
        data_to_censor (dict): Data to censor.

    Returns:
        dict: filtered data

    """
    for key in data_to_censor:
        if isinstance(data_to_censor[key], dict):
            censor_values(data_to_censor[key])
        elif isinstance(data_to_censor[key], (str, int, float)):
            for pattern in constants.config_keys_patterns_to_censor:
                if pattern in key.lower():
                    data_to_censor[key] = "*" * 5
            for expression in constants.config_keys_expressions_to_censor:
                if key == expression:
                    data_to_censor[key] = "*" * 5

    return data_to_censor


def filter_unrepresentable_values(data_to_filter):
    """
    This function filter values in dictionary or list which are not possible convert
    to yaml (e.g. objects), to prevent following error raised from yaml.safe_dump
    yaml.representer.RepresenterError("cannot represent an object",...)
    It is performed recursively for nested dictionaries or lists.

    Args:
        data_to_filter (dict|list|tuple): Data to censor.

    Returns:
        dict: filtered data

    """
    if isinstance(data_to_filter, tuple):
        data_to_filter = list(data_to_filter)
    if isinstance(data_to_filter, dict):
        for key in data_to_filter:
            if data_to_filter[key] is None:
                continue
            if isinstance(data_to_filter[key], tuple):
                data_to_filter[key] = list(data_to_filter[key])
            if isinstance(data_to_filter[key], (dict, list)):
                filter_unrepresentable_values(data_to_filter[key])
            elif not isinstance(
                data_to_filter[key], (dict, list, tuple, str, int, float)
            ):
                data_to_filter[key] = str(data_to_filter[key])
    if isinstance(data_to_filter, (list, tuple)):
        for i in range(len(data_to_filter)):
            if data_to_filter[i] is None:
                continue
            if isinstance(data_to_filter[i], tuple):
                data_to_filter[i] = list(data_to_filter[i])
            if isinstance(data_to_filter[i], (dict, list)):
                data_to_filter[i] = filter_unrepresentable_values(data_to_filter[i])
            elif not isinstance(
                data_to_filter[i], (dict, list, tuple, str, int, float)
            ):
                data_to_filter[i] = str(data_to_filter[i])
    return data_to_filter


def dump_config_to_file(file_path):
    """
    Dump the config to the yaml file with censored secret values.

    Args:
        file_path (str): Path to file where to write the configuration.

    """
    config_copy = deepcopy(config.to_dict())
    censor_values(config_copy)
    filter_unrepresentable_values(config_copy)
    with open(file_path, "w+") as fs:
        yaml.safe_dump(config_copy, fs)


def create_rhelpod(namespace, pod_name, rhel_version=8, timeout=300):
    """
    Creates the RHEL pod

    Args:
        namespace (str): Namespace to create RHEL pod
        pod_name (str): Pod name
        rhel_version (int): RHEL version to be used for ansible
        timeout (int): wait time for RHEL pod to be in Running state

    Returns:
        pod: Pod instance for RHEL

    """
    # importing here to avoid dependencies
    from ocs_ci.helpers import helpers
    from ocs_ci.ocs.utils import label_pod_security_admission

    label_pod_security_admission(namespace=namespace)

    if rhel_version >= 8:
        rhel_pod_yaml = constants.RHEL_8_7_POD_YAML
    else:
        rhel_pod_yaml = constants.RHEL_7_7_POD_YAML

    rhelpod_obj = helpers.create_pod(
        namespace=namespace,
        pod_name=pod_name,
        pod_dict_path=rhel_pod_yaml,
    )
    helpers.wait_for_resource_state(rhelpod_obj, constants.STATUS_RUNNING, timeout)
    return rhelpod_obj


def check_timeout_reached(start_time, timeout, err_msg=None):
    """
    Check if timeout reached and if so raise the exception.

    Args:
        start_time (time): Star time of the operation.
        timeout (int): Timeout in seconds.
        err_msg (str): Error message for the exception.

    Raises:
        TimeoutException: In case the timeout reached.

    """
    msg = f"Timeout {timeout} reached!"
    if err_msg:
        msg += f" Error: {err_msg}"

    if timeout < (time.time() - start_time):
        raise TimeoutException(msg)


def convert_yaml2tfvars(yaml):
    """
    Converts yaml file to tfvars. It creates the tfvars with the
    same filename in the required format which is used for deployment.

    Args:
        yaml (str): File path to yaml

    Returns:
        str: File path to tfvars

    """
    # importing here to avoid dependencies
    from ocs_ci.utility.templating import load_yaml

    data = load_yaml(yaml)
    tfvars_file = os.path.splitext(yaml)[0]
    log.debug(f"Converting {yaml} to {tfvars_file}")
    with open(tfvars_file, "w+") as fd:
        for key, val in data.items():
            if key == "control_plane_ignition":
                fd.write("control_plane_ignition = <<END_OF_MASTER_IGNITION\n")
                fd.write(f"{val}\n")
                fd.write("END_OF_MASTER_IGNITION\n")
                continue

            if key == "compute_ignition":
                fd.write("compute_ignition = <<END_OF_WORKER_IGNITION\n")
                fd.write(f"{val}\n")
                fd.write("END_OF_WORKER_IGNITION\n")
                continue

            if key == "vm_dns_addresses":
                fd.write(f'vm_dns_addresses = ["{val}"]\n')
                continue

            if key == "vm_dns_ipv6_addresses":
                fd.write(f'vm_dns_ipv6_addresses = ["{val}"]\n')
                continue

            fd.write(key)
            fd.write(" = ")
            fd.write('"')
            fd.write(f"{val}")
            fd.write('"\n')

    return tfvars_file


def remove_keys_from_tf_variable_file(tf_file, keys):
    """
    Removes the keys from the tf files and convert to json format

    Args:
        tf_file (str): path to tf file
        keys (list): list of keys to remove

    """
    # importing here to avoid dependencies
    from ocs_ci.utility.templating import dump_data_to_json

    with open(tf_file, "r") as fd:
        obj = hcl2.load(fd)
    for key in keys:
        obj["variable"].pop(key)

    dump_data_to_json(obj, f"{tf_file}.json")
    os.rename(tf_file, f"{tf_file}.backup")


def get_kubeadmin_password():
    filename = os.path.join(
        config.ENV_DATA["cluster_path"], config.RUN["password_location"]
    )
    with open(filename) as f:
        return f.read()


def get_infra_id(cluster_path):
    """
    Get infraID from metadata.json in given cluster_path

    Args:
        cluster_path: path to cluster install directory

    Returns:
        str: metadata.json['infraID']

    """
    metadata_file = os.path.join(cluster_path, "metadata.json")
    with open(metadata_file) as f:
        metadata = json.load(f)
    return metadata["infraID"]


def get_infra_id_from_openshift_install_state(cluster_path):
    """
    Get infraID from openshift_install_state.json in given cluster_path

    Args:
        cluster_path: path to cluster install directory

    Returns:
        str: cluster infraID

    """
    metadata_file = os.path.join(cluster_path, ".openshift_install_state.json")
    with open(metadata_file) as f:
        metadata = json.load(f)
    return metadata["*installconfig.ClusterID"]["InfraID"]


def get_cluster_name(cluster_path):
    """
    Get clusterName from metadata.json in given cluster_path

    Args:
        cluster_path: path to cluster install directory

    Returns:
        str: metadata.json['clusterName']

    """
    metadata_file = os.path.join(cluster_path, "metadata.json")
    with open(metadata_file) as f:
        metadata = json.load(f)
    return metadata["clusterName"]


def skipif_ocp_version(expressions):
    """
    This function evaluates the condition for test skip
    based on expression

    Args:
        expressions (str OR list): condition for which we need to check,
        eg: A single expression string '>=4.2' OR
            A list of expressions like ['<4.3', '>4.2'], ['<=4.3', '>=4.2']

    Return:
        'True' if test needs to be skipped else 'False'

    """
    ocp_version = get_running_ocp_version()
    expr_list = [expressions] if isinstance(expressions, str) else expressions
    return any(
        version_module.compare_versions(ocp_version + expr) for expr in expr_list
    )


def skipif_ocs_version(expressions):
    """
    This function evaluates the condition for test skip
    based on expression

    Args:
        expressions (str OR list): condition for which we need to check,
        eg: A single expression string '>=4.2' OR
            A list of expressions like ['<4.3', '>4.2'], ['<=4.3', '>=4.2']

    Return:
        'True' if test needs to be skipped else 'False'
    """
    expr_list = [expressions] if isinstance(expressions, str) else expressions
    return any(
        version_module.compare_versions(config.ENV_DATA["ocs_version"] + expr)
        for expr in expr_list
    )


def skipif_ui_not_support(ui_test):
    """
    This function evaluates the condition for ui test skip
    based on ui_test expression

    Args:
        ui_test (str): condition for which we need to check,

    Return:
        'True' if test needs to be skipped else 'False'

    """
    from ocs_ci.ocs.ui.views import locators_for_current_ocp_version

    if (
        (
            # Skip for IMB Cloud managed AKA ROKS
            config.ENV_DATA["platform"].lower() == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"].lower() == "managed"
        )
        or config.ENV_DATA["platform"].lower() == constants.OPENSHIFT_DEDICATED_PLATFORM
        or config.ENV_DATA["platform"].lower() == constants.ROSA_PLATFORM
    ):
        return True
    try:
        locators_for_current_ocp_version()[ui_test]
    except KeyError:
        return True
    return False


def get_ocs_version_from_image(image):
    """
    Parse major.minor version from OCS image tag.

    Args:
        image (str): image in format url:tag

    Returns
        str: Version in x.y format

    Raises:
        ValueError: In case of the tag which we cannot parse to version.

    """
    try:
        version = (
            image.rsplit(":", 1)[1]
            .lstrip("latest-")
            .lstrip("stable-")
            .lstrip("rc-")
            .lstrip("upgrade-")
            .lstrip("latest-konflux")
            .lstrip("konflux-upgrade-")
        )
        version = Version.coerce(version)
        return "{major}.{minor}".format(major=version.major, minor=version.minor)
    except ValueError:
        log.error(f"The version: {version} couldn't be parsed!")
        raise


def get_available_ocp_versions(channel):
    """
    Find all available OCP versions for specific channel.

    Args:
        channel (str): Channel of OCP (e.g. stable-4.2 or fast-4.2)

    Returns
        list: Sorted list with OCP versions for specified channel.

    """
    headers = {"Accept": "application/json"}
    req = requests.get(
        constants.OPENSHIFT_UPGRADE_INFO_API.format(channel=channel),
        headers=headers,
        timeout=120,
    )
    data = req.json()
    versions = [Version(node["version"]) for node in data["nodes"]]
    versions.sort()
    return versions


def get_latest_ocp_version(channel, index=-1):
    """
    Find latest OCP version for specific channel.

    Args:
        channel (str): Channel of OCP (e.g. stable-4.2 or fast-4.2)
        index (int): Index to get from all available versions list
            e.g. default -1 is latest version (version[-1]). If you want to get
            previous version pass index -2 and so on.

    Returns
        str: Latest OCP version for specified channel.

    """
    versions = get_available_ocp_versions(channel)
    return str(versions[index])


def load_config_file(config_file):
    """
    Loads config file to the ocs-ci config

    Args:
        config_file (str): Path to yaml config file.

    Raises:
        FileNotFoundError: In the case the config file not found.

    """
    config_file = os.path.expanduser(config_file)
    assert os.path.exists(config_file), f"Config file {config_file} doesn't exist!"
    with open(os.path.abspath(os.path.expanduser(config_file)), "r") as file_stream:
        custom_config_data = yaml.safe_load(file_stream)
        config.update(custom_config_data)


def destroy_cluster(installer, cluster_path, log_level="DEBUG"):
    """
    Destroy OCP cluster specific


    Args:
        installer (str): The path to the installer binary
        cluster_path (str): The path of the cluster
        log_level (str): log level openshift-installer (default: DEBUG)

    """
    destroy_cmd = (
        f"{installer} destroy cluster "
        f"--dir {cluster_path} "
        f"--log-level {log_level}"
    )

    try:
        # Execute destroy cluster using OpenShift installer
        log.info(f"Destroying cluster defined in {cluster_path}")
        run_cmd(destroy_cmd, timeout=1200)
    except CommandFailed as ex:
        error_message = str(ex)
        # Check for the specific "ResourceGroup not found" error
        if re.search(r"ResourceGroup .* not found", error_message):
            log.warning(
                f"Resource group not found. Assuming cluster is already destroyed. Exception {error_message}"
            )
        else:
            log.error(traceback.format_exc())
            raise
    except Exception:
        log.error(traceback.format_exc())


def config_to_string(config):
    """
    Convert ConfigParser object to string in INI format.

    Args:
        config (obj): ConfigParser object

    Returns:
        str: Config in one string

    """
    strio = io.StringIO()
    config.write(strio, space_around_delimiters=False)
    return strio.getvalue()


class AZInfo(object):
    """
    A class for getting different az numbers across calls
    """

    zone_number = 0

    def get_zone_number(self):
        """
        Increment current zone_number and perform modulus op
        to roll-on to next available number

        Returns:
           int: zone number index
        """
        prev = AZInfo.zone_number
        AZInfo.zone_number += 1
        AZInfo.zone_number %= get_az_count()
        return prev


def convert_device_size(unformatted_size, units_to_covert_to, convert_size=1000):
    """
    Convert a string representing a size to an int according to the given units
    to convert to

    Args:
        unformatted_size (str): The size to convert (i.e, '1Gi'/'100Mi')
            acceptable units are: "Ti", "Gi", "Mi", "Ki", "Bi"
        units_to_covert_to (str): The units to convert the size to (i.e, TB/GB/MB)
            acceptable units are: "TB", "GB", "MB", "KB", "BY"
        convert_size (int): set convert by 1000 or 1024

    Returns:
        int: The converted size

    """
    units = unformatted_size[-2:]
    abso = int(unformatted_size[:-2])
    conversion_1000 = {
        "TB": {
            "Ti": abso,
            "Gi": abso / 1000,
            "Mi": abso / 1e6,
            "Ki": abso / 1e9,
            "Bi": abso / 1e12,
        },
        "GB": {
            "Ti": abso * 1000,
            "Gi": abso,
            "Mi": abso / 1000,
            "Ki": abso / 1e6,
            "Bi": abso / 1000,
        },
        "MB": {
            "Ti": abso * 1e6,
            "Gi": abso * 1000,
            "Mi": abso,
            "Ki": abso / 1000,
            "Bi": abso / 1e6,
        },
        "KB": {
            "Ti": abso * 1e9,
            "Gi": abso * 1e6,
            "Mi": abso * 1000,
            "Ki": abso,
            "Bi": abso / 1000,
        },
        "BY": {
            "Ti": abso * 1e12,
            "Gi": abso * 1e9,
            "Mi": abso * 1e6,
            "Ki": abso * 1000,
            "Bi": abso,
        },
    }
    conversion_1024 = {
        "TB": {
            "Ti": abso,
            "Gi": abso / 1024,
            "Mi": abso / 1024**2,
            "Ki": abso / 1024**3,
            "Bi": abso / 1024**4,
        },
        "GB": {
            "Ti": abso * 1024,
            "Gi": abso,
            "Mi": abso / 1024,
            "Ki": abso / 1024**2,
            "Bi": abso / 1024**3,
        },
        "MB": {
            "Ti": abso * 1024**2,
            "Gi": abso * 1024,
            "Mi": abso,
            "Ki": abso / 1024,
            "Bi": abso / 1024**2,
        },
        "KB": {
            "Ti": abso * 1024**3,
            "Gi": abso * 1024**2,
            "Mi": abso * 1024,
            "Ki": abso,
            "Bi": abso / 1024,
        },
        "BY": {
            "Ti": abso * 1024**4,
            "Gi": abso * 1024**3,
            "Mi": abso * 1024**2,
            "Ki": abso * 1024,
            "Bi": abso,
        },
    }
    if convert_size == 1000:
        return conversion_1000[units_to_covert_to][units]
    elif convert_size == 1024:
        return conversion_1024[units_to_covert_to][units]


def convert_bytes_to_unit(bytes_to_convert):
    """
    Convert bytes to bigger units like Kb, Mb, Gb or Tb.

    Args:
        bytes_to_convert (str): The bytes to convert.

    Returns:
        str: The converted bytes as biggest unit possible

    """
    if not isinstance(bytes_to_convert, str):
        log.error("Unable to convert, expected string")
    if float(bytes_to_convert) < constants.BYTES_IN_KB:
        return f"{bytes_to_convert}B"
    if constants.BYTES_IN_KB <= float(bytes_to_convert) < constants.BYTES_IN_MB:
        size = float(bytes_to_convert) / constants.BYTES_IN_KB
        return f"{size:.2f}KB"
    if constants.BYTES_IN_MB <= float(bytes_to_convert) < constants.BYTES_IN_GB:
        size = float(bytes_to_convert) / constants.BYTES_IN_MB
        return f"{size:.2f}MB"
    if constants.BYTES_IN_GB <= float(bytes_to_convert) < constants.BYTES_IN_TB:
        size = float(bytes_to_convert) / constants.BYTES_IN_GB
        return f"{size:.2f}GB"
    if constants.BYTES_IN_TB <= float(bytes_to_convert):
        size = float(bytes_to_convert) / constants.BYTES_IN_TB
        return f"{size:.2f}TB"


def human_to_bytes_ui(size_str):
    """
    Convert human readable size to bytes.
    Use this function when working with UI pages or when format "MiB", "KiB" with space separation,  is used.

    Args:
        size_str (str): The size to convert (i.e, "1 GiB" is 1048576 bytes)
            acceptable units are: "EiB"/"Ei", "PiB"/"Pi" "TiB"/"Ti", "GiB"/"Gi", "MiB"/"Mi", "KiB"/"Ki", "B"/"Bytes"

    Returns:
        int: The converted size in bytes

    """
    units = {
        "E": 2**60,
        "P": 2**50,
        "T": 2**40,
        "G": 2**30,
        "M": 2**20,
        "K": 2**10,
        "B": 1,
    }
    size, unit = size_str.split()
    unit = unit[0]
    size = float(size)
    return int(size * units[unit])


def prepare_customized_pull_secret(images=None):
    """
    Prepare customized pull-secret containing auth section related to given
    image(s). If image(s) not defined or no related section is found, it will
    use whole content of pull-secret.

    Args:
        images (str, list): image (or images) to match with auth section

    Returns:
        NamedTemporaryFile: prepared pull-secret

    """
    log.debug(f"Prepare customized pull-secret for images: {images}")
    if isinstance(images, str):
        images = [images]
    # load pull-secret file to pull_secret dict
    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
    with open(pull_secret_path) as pull_secret_fo:
        pull_secret = json.load(pull_secret_fo)

    authfile_content = {"auths": {}}
    # if images defined, try to find auth section related to specified images
    if images:
        for image in images:
            # find all auths which might be related to the specified image
            tmp_auths = [auth for auth in pull_secret["auths"] if auth in image]
            # get the most specific auth for particular image
            tmp_auths = sorted(tmp_auths, key=len, reverse=True)
            if tmp_auths:
                # if there is match to particular auth, prepare authfile just with the
                # matching auth
                auth = tmp_auths[0]
                # as key use only server name, without namespace
                authfile_content["auths"][auth.split("/", 1)[0]] = pull_secret["auths"][
                    auth
                ]

    if not authfile_content["auths"]:
        authfile_content = pull_secret

    # create temporary auth file
    authfile_fo = NamedTemporaryFile(mode="w", prefix="authfile_")
    json.dump(authfile_content, authfile_fo)
    # ensure the content will be saved into the file
    authfile_fo.flush()
    return authfile_fo


def inspect_image(image, authfile_fo, cluster_config=None):
    """
    Inspect image remotely using skopeo (no local pull required).

    Uses ``skopeo inspect`` to query the registry API directly, avoiding
    the need to pull and extract image layers locally.  This eliminates
    UID/GID namespace issues that cause ``podman image pull`` to fail on
    containerized CI agents with restricted user-namespace mappings
    (e.g. disconnected Fusion HCI Jenkins agents).

    Args:
        image (str): image to inspect
        authfile_fo (NamedTemporaryFile): pull-secret required for pulling the given image
        cluster_config (MultiClusterConfig): Holds the context of a cluster

    Returns:
        list[dict]: a single-element list whose dict contains the keys
            ``RepoTags``, ``RepoDigests`` and ``Digest``, matching the
            structure previously returned by ``podman image inspect``.

    """
    cmd_result = exec_cmd(
        f"skopeo inspect --authfile {authfile_fo.name} docker://{image}",
        cluster_config=cluster_config,
    )
    skopeo_data = json.loads(cmd_result.stdout)

    repo_name = skopeo_data.get("Name", "")
    digest = skopeo_data.get("Digest", "")

    # For a digest-pinned reference the caller explicitly wants the immutable
    # image, so RepoTags is left empty to avoid selecting a mutable repo tag
    # (mirror_image falls back to RepoDigests in that case).
    is_digest_ref = "@sha256" in image

    # Extract the tag from the input image reference so it appears first
    # in RepoTags (callers use RepoTags[0]).
    input_tag = None
    if ":" in image and "@" not in image:
        input_tag = image.rsplit(":", 1)[-1]

    repo_tags = []
    if not is_digest_ref:
        if input_tag:
            repo_tags.append(f"{repo_name}:{input_tag}")
        for tag in skopeo_data.get("RepoTags", []):
            full_ref = f"{repo_name}:{tag}"
            if full_ref not in repo_tags:
                repo_tags.append(full_ref)

    repo_digests = [f"{repo_name}@{digest}"] if digest else []

    return [{"RepoTags": repo_tags, "RepoDigests": repo_digests, "Digest": digest}]


def get_image_with_digest(image):
    """
    Return image with sha256 digest for usage in disconnected environment

    Args:
        image (str): image

    Raises:
        UnexpectedImage: In case the image information is unexpected

    Returns:
        str: image with sha256 digest specification

    """
    if "@sha256:" in image:
        return image
    with prepare_customized_pull_secret(image) as authfile_fo:
        image_inspect = inspect_image(image, authfile_fo)

    # we expect, that 'Digest' will match one of the images in 'RepoDigests',
    # if not, raise UnexpectedImage
    for image in image_inspect[0]["RepoDigests"]:
        if image_inspect[0]["Digest"] in image:
            return image
    else:
        raise UnexpectedImage(
            f"Image digest ({image_inspect[0]['Digest']}) doesn't match with "
            f"any image from RepoDigests ({image_inspect[0]['RepoDigests']})."
        )


def login_to_mirror_registry(authfile, cluster_config=None):
    """
    Login to mirror registry

    Args:
        authfile (str): authfile (pull-secret) path

    """
    if not cluster_config:
        cluster_config = config
    # load cluster info
    load_cluster_info(cluster_config)

    mirror_registry = cluster_config.DEPLOYMENT["mirror_registry"]
    mirror_registry_user = cluster_config.DEPLOYMENT["mirror_registry_user"]
    mirror_registry_password = cluster_config.DEPLOYMENT["mirror_registry_password"]
    login_cmd = (
        f"podman login --authfile {authfile} "
        f"{mirror_registry} -u {mirror_registry_user} "
        f"-p {mirror_registry_password} --tls-verify=false"
    )
    exec_cmd(
        login_cmd,
        (mirror_registry_user, mirror_registry_password),
        cluster_config=cluster_config,
    )


def mirror_image(image, cluster_config=None):
    """
    Mirror image to mirror image registry.

    Args:
        image (str): image to be mirrored, can be defined just with name or
            with full url, with or without tag or digest
        cluster_config (MultiClusterConfig): Config object if single cluster, if its multicluster scenario
            then we will have MultiClusterConfig object

    Returns:
        str: the mirrored image link

    """
    if not cluster_config:
        cluster_config = config
    mirror_registry = cluster_config.DEPLOYMENT.get("mirror_registry", "").rstrip("/")
    mirror_registry_path = cluster_config.DEPLOYMENT.get(
        "mirror_registry_path", ""
    ).strip("/")
    if not mirror_registry:
        raise ConfigurationError(
            'DEPLOYMENT["mirror_registry"] parameter not configured!\n'
            "This might be caused by previous failure in OCP deployment or wrong configuration."
        )
    if image.startswith(mirror_registry):
        log.debug(f"Skipping mirror of image {image}, it is already mirrored.")
        return image
    with prepare_customized_pull_secret(image) as authfile_fo:
        # login to mirror registry
        login_to_mirror_registry(authfile_fo.name, cluster_config)

        # if there is any tag specified, use it in the full image url,
        # otherwise use url with digest
        image_inspect = inspect_image(image, authfile_fo, cluster_config)
        if image_inspect[0].get("RepoTags"):
            orig_image_full = image_inspect[0]["RepoTags"][0]
        else:
            orig_image_full = image_inspect[0]["RepoDigests"][0]
        # prepare mirrored image url
        # normalize and join properly
        mirror_base = mirror_registry
        if mirror_registry_path:
            mirror_base = f"{mirror_registry}/{mirror_registry_path}"

        mirrored_image = mirror_base + re.sub(r"^[^/]*", "", orig_image_full)
        # remove the sha256 hash from the mirrored image (if present) and replace it by temporary custom tag:
        if "@sha256" in mirrored_image:
            mirrored_image = mirrored_image.split("@")[0]
            mirrored_image += f":odf-qe-temp-tag-{get_random_str(10)}"
        # mirror the image using skopeo copy (direct registry-to-registry
        # transfer without pulling layers to local storage)
        log.info(
            f"Mirroring image '{image}' ('{orig_image_full}') to '{mirrored_image}'"
        )
        exec_cmd(
            f"skopeo copy --all --authfile {authfile_fo.name}"
            f" --dest-tls-verify=false"
            f" docker://{orig_image_full} docker://{mirrored_image}",
            cluster_config=cluster_config,
        )
    return mirrored_image


def update_container_with_mirrored_image(job_pod_dict):
    """
    Update Job or Pod configuration dict with mirrored image (required for
    disconnected installation).

    Args:
        job_pod_dict (dict): dictionary with Job or Pod configuration

    Returns:
        dict: for disconnected installation, returns updated Job or Pod dict,
            for normal installation return unchanged job_pod_dict

    """
    if config.DEPLOYMENT.get("disconnected"):
        if "containers" in job_pod_dict["spec"]:
            container = job_pod_dict["spec"]["containers"][0]
        else:
            container = job_pod_dict["spec"]["template"]["spec"]["containers"][0]
        if "/" in container["image"]:
            container["image"] = mirror_image(container["image"])
    return job_pod_dict


def get_trim_mean(values, percentage=20):
    """
    Get the trimmed mean of a list of values.
    Explanation: This function finds the arithmetic mean of given values,
    ignoring values outside the given limits.

    Args:
        values (list): The list of values
        percentage (int): The percentage to be trimmed

    Returns:
        float: Trimmed mean. In case trimmed mean calculation fails,
            the regular mean average is returned

    """
    lower_limit = scoreatpercentile(values, percentage)
    upper_limit = scoreatpercentile(values, 100 - percentage)
    try:
        return tmean(values, limits=(lower_limit, upper_limit))
    except ValueError:
        log.warning(
            f"Failed to calculate the trimmed mean of {values}. The "
            f"Regular mean average will be calculated instead"
        )
    return sum(values) / len(values)


def set_selinux_permissions(workers=None):
    """
    Workaround for #1777384 - enable container_use_cephfs on RHEL workers
    Ticket: RHSTOR-787, see more details in the issue: #1151

    Args:
        workers (list): List of worker nodes to set selinux permissions

    """
    log.info("Running WA for ticket: RHSTOR-787")
    from ocs_ci.ocs import ocp

    ocp_obj = ocp.OCP()
    cmd = ["/usr/sbin/setsebool -P container_use_cephfs on"]
    cmd_list = cmd.copy()
    if not workers:
        from ocs_ci.ocs.node import get_typed_worker_nodes

        if "rhel7" not in config.ENV_DATA.get("rhel_template", "None"):
            log.debug(
                f"selinux permission are not needed for {config.ENV_DATA.get('rhel_template')}"
            )
            return
        worker_nodes = get_typed_worker_nodes(os_id="rhel")
    else:
        worker_nodes = workers

    for worker in worker_nodes:
        node = worker.get().get("metadata").get("name") if not workers else worker
        log.info(f"{node} is a RHEL based worker - applying '{cmd_list}'")
        if config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM:
            retry(CommandFailed, tries=10, delay=3, backoff=2)(
                ocp_obj.exec_oc_debug_cmd
            )(node=node, cmd_list=cmd_list)
        else:
            retry(CommandFailed)(ocp_obj.exec_oc_debug_cmd)(
                node=node, cmd_list=cmd_list
            )


def set_registry_to_managed_state():
    """
    In order to be able to deploy from stage we need to change
    image registry config to Managed state.
    More described in BZs:
    https://bugzilla.redhat.com/show_bug.cgi?id=1806593
    https://bugzilla.redhat.com/show_bug.cgi?id=1807471#c3
    We need to change to managed state as described here:
    https://github.com/red-hat-storage/ocs-ci/issues/1436
    So this is not suppose to be deleted as WA case we really need to do
    this operation for OCS deployment as was originally done here:
    https://github.com/red-hat-storage/ocs-ci/pull/1437
    Currently it has to be moved here to enable CA certificate to be
    properly propagated for the stage deployment as mentioned in BZ.
    """
    # In RHV platform config is already set to Managed and storage pre-configured
    on_prem_platform_to_exclude = [constants.RHV_PLATFORM]
    platform_list_to_exclude = constants.CLOUD_PLATFORMS + on_prem_platform_to_exclude
    if config.ENV_DATA["platform"] not in platform_list_to_exclude:
        cluster_config = yaml.safe_load(
            exec_cmd(f"oc get {constants.IMAGE_REGISTRY_CONFIG} -o yaml").stdout
        )
        if "emptyDir" not in cluster_config["spec"].get("storage", {}).keys():
            run_cmd(
                f"oc patch {constants.IMAGE_REGISTRY_CONFIG} --type merge -p "
                f'\'{{"spec":{{"storage": {{"emptyDir":{{}}}}}}}}\''
            )
        if cluster_config["spec"].get("managementState") != "Managed":
            run_cmd(
                f"oc patch {constants.IMAGE_REGISTRY_CONFIG} --type merge -p "
                f'\'{{"spec":{{"managementState": "Managed"}}}}\''
            )


def add_stage_cert():
    """
    Deploy stage certificate to the cluster.
    """
    log.info("Create configmap stage-registry-config with stage CA.")
    run_cmd(
        f"oc -n openshift-config create configmap stage-registry-config"
        f" --from-file=registry.stage.redhat.io={constants.STAGE_CA_FILE}"
    )

    log.info("Add stage-registry-config to additionalTrustedCA.")
    additional_trusted_ca_patch = (
        '{"spec":{"additionalTrustedCA":{"name":"stage-registry-config"}}}'
    )
    run_cmd(
        f"oc patch image.config.openshift.io cluster --type=merge"
        f" -p '{additional_trusted_ca_patch}'"
    )


def get_terraform(version=None, bin_dir=None):
    """
    Downloads the terraform binary

    Args:
        version (str): Version of the terraform to download
        bin_dir (str): Path to bin directory (default: config.RUN['bin_dir'])

    Returns:
        str: Path to the terraform binary

    """
    if platform.system() == "Darwin":
        os_type = "darwin"
    elif platform.system() == "Linux":
        os_type = "linux"
    else:
        raise UnsupportedOSType

    version = version or config.DEPLOYMENT["terraform_version"]
    bin_dir = os.path.expanduser(bin_dir or config.RUN["bin_dir"])
    terraform_zip_file = f"terraform_{version}_{os_type}_amd64.zip"
    terraform_filename = "terraform"
    terraform_binary_path = os.path.join(bin_dir, terraform_filename)
    log.info(f"Downloading terraform version {version}")
    previous_dir = os.getcwd()
    os.chdir(bin_dir)
    url = f"https://releases.hashicorp.com/terraform/{version}/" f"{terraform_zip_file}"
    download_with_retries(url, terraform_zip_file)
    run_cmd(f"unzip -o {terraform_zip_file}")
    delete_file(terraform_zip_file)
    # return to the previous working directory
    os.chdir(previous_dir)

    return terraform_binary_path


def get_terraform_ignition_provider(terraform_dir, version=None):
    """
    Downloads the terraform ignition provider

    Args:
        terraform_dir (str): Path to terraform working directory
        version (str): Version of the terraform ignition provider to download

    """
    version = version or constants.TERRAFORM_IGNITION_PROVIDER_VERSION
    terraform_ignition_provider_zip_file = (
        f"terraform-provider-ignition_{version[1:]}_linux_amd64.zip"
    )
    terraform_plugins_path = ".terraform/plugins/linux_amd64/"
    terraform_ignition_provider = os.path.join(
        terraform_plugins_path, "terraform-provider-ignition"
    )
    log.info(f"Downloading terraform ignition provider version {version}")
    previous_dir = os.getcwd()
    os.chdir(terraform_dir)
    url = (
        "https://github.com/community-terraform-providers/"
        f"terraform-provider-ignition/releases/download/{version}/"
        f"{terraform_ignition_provider_zip_file}"
    )

    # Download and untar
    download_with_retries(url, terraform_ignition_provider_zip_file)
    run_cmd(f"unzip -o {terraform_ignition_provider_zip_file}")

    # move the ignition provider binary to plugins path
    # If the cluster is upgraded from OCP 4.10, target_terraform_ignition_provider should
    # be terraform_ignition_provider
    create_directory_path(terraform_plugins_path)
    if (
        version_module.get_semantic_ocp_version_from_config()
        >= version_module.VERSION_4_11
        and config.ENV_DATA.get("original_installed_ocp_version_major_minor_obj")
        != version_module.VERSION_4_10
    ):
        target_terraform_ignition_provider = terraform_plugins_path
    else:
        target_terraform_ignition_provider = terraform_ignition_provider
    move(
        f"terraform-provider-ignition_{version}",
        target_terraform_ignition_provider,
    )

    # delete the downloaded files
    delete_file(terraform_ignition_provider_zip_file)

    # return to the previous working directory
    os.chdir(previous_dir)


def get_module_ip(terraform_state_file, module):
    """
    Gets the node IP from terraform.tfstate file

    Args:
        terraform_state_file (str): Path to terraform state file
        module (str): Module name in terraform.tfstate file
            e.g: constants.LOAD_BALANCER_MODULE

    Returns:
        list: IP of the node

    """
    ips = []
    with open(terraform_state_file) as fd:
        obj = json.loads(fd.read())

        # Auto-detect terraform state file format
        # Newer terraform versions use "resources", older versions use "modules"
        if "resources" in obj:
            resources = obj["resources"]
            log.debug(f"Extracting module information for {module}")
            log.debug(f"Resources in {terraform_state_file}: {resources}")

            for resource in resources:
                if resource.get("module") == module and resource.get("mode") == "data":
                    for each_resource in resource["instances"]:
                        resource_body = each_resource["attributes"]["body"]
                        ips.append(resource_body.split('"')[3])

            return ips

        elif "modules" in obj:
            modules = obj["modules"]
            target_module = module.split("_")[1]
            log.debug(f"Extracting module information for {module}")
            log.debug(f"Modules in {terraform_state_file}: {modules}")

            for each_module in modules:
                if target_module in each_module["path"]:
                    return each_module["outputs"]["ip_addresses"]["value"]
        else:
            raise KeyError(
                f"Terraform state file {terraform_state_file} does not contain "
                "'resources' or 'modules' key. Unable to extract module information."
            )
    return ips


def set_aws_region(region=None):
    """
    Exports environment variable AWS_REGION

    Args:
        region (str): AWS region to export

    """
    log.debug("Exporting environment variable AWS_REGION")
    region = region or config.ENV_DATA["region"]
    os.environ["AWS_REGION"] = region


def get_system_architecture():
    """
    Get output from 'uname -m' command run on first worker node.

    Returns:
        str: Architecture of system

    """
    from ocs_ci.ocs.node import get_nodes

    log.info("Checking architecture of system")
    node = get_nodes(node_type=constants.WORKER_MACHINE)[0]
    return node.ocp.exec_oc_debug_cmd(node.data["metadata"]["name"], ["uname -m"])


def wait_for_machineconfigpool_status(
    node_type,
    timeout=1900,
    skip_tls_verify=False,
    force_delete_pods=False,
    cluster_kubeconfig="",
):
    """
    Check for Machineconfigpool status

    Args:
        node_type (str): The node type to check machineconfigpool
            status is updated.
            e.g: worker, master and all if we want to check for all nodes
        timeout (int): Time in seconds to wait
        skip_tls_verify (bool): True if allow skipping TLS verification
        force_delete_pods (bool): if True delete pods stuck at terminating forcefully
        cluster_kubeconfig (str): Path to kubeconfig file.
            Important! Does not work with option force_delete_pods=True

    """
    log.info("Sleeping for 60 sec to start update machineconfigpool status")
    time.sleep(60)
    # importing here to avoid dependencies
    from ocs_ci.ocs import ocp

    node_types = [node_type]
    if node_type == "all":
        node_types = [constants.WORKER_MACHINE, constants.MASTER_MACHINE]

    for role in node_types:
        if force_delete_pods:
            clean_up_pods_for_provider(node_type=role)
        log.info(f"Checking machineconfigpool status for {role} nodes")
        ocp_obj = ocp.OCP(
            kind=constants.MACHINECONFIGPOOL,
            resource_name=role,
            skip_tls_verify=skip_tls_verify,
            cluster_kubeconfig=cluster_kubeconfig,
        )
        machine_count = ocp_obj.get()["status"]["machineCount"]
        assert ocp_obj.wait_for_resource(
            condition=str(machine_count),
            column="READYMACHINECOUNT",
            timeout=timeout,
            sleep=5,
        )


def configure_chrony_and_wait_for_machineconfig_status(
    node_type=constants.WORKER_MACHINE, timeout=900
):
    """
    Configure chrony on the nodes

    Args:
        node_type (str): The node type to configure chrony
            e.g: worker, master and all if we want to configure on all nodes
        timeout (int): Time in seconds to wait

    """
    # importing here to avoid dependencies
    from ocs_ci.utility.templating import load_yaml
    from ocs_ci.ocs.resources.ocs import OCS

    chrony_data = load_yaml(constants.NTP_CHRONY_CONF)

    node_types = [node_type]
    if node_type == "all":
        node_types = [f"{constants.WORKER_MACHINE}", f"{constants.MASTER_MACHINE}"]

    for role in node_types:
        log.info(f"Creating chrony for {role} nodes")
        chrony_data["metadata"]["labels"][
            "machineconfiguration.openshift.io/role"
        ] = role
        chrony_data["metadata"]["name"] = f"{role}-chrony-configuration"
        chrony_obj = OCS(**chrony_data)
        chrony_obj.create()

        wait_for_machineconfigpool_status(role, timeout=timeout)


def modify_csv(csv, replace_from, replace_to):
    """
    Modify the CSV

    Args:
        csv (str): The CSV name
        replace_from (str): The pattern to replace from in the CSV
        replace_to (str): The pattern to replace to in the CSV

    """
    data = (
        f"oc -n openshift-storage get csv {csv} -o yaml | sed"
        f" 's,{replace_from},{replace_to},g' | oc replace -f -"
    )
    log.info(
        f"CSV {csv} will be modified: {replace_from} will be replaced "
        f"with {replace_to}.\nThe command that will be used for that is:\n{data}"
    )

    temp_file = NamedTemporaryFile(mode="w+", prefix="csv_modification", suffix=".sh")

    with open(temp_file.name, "w") as t_file:
        t_file.writelines(data)

    run_cmd(f"chmod 777 {temp_file.name}")
    run_cmd(f"sh {temp_file.name}")


def check_for_rhcos_images(url):
    """
    Check for rhcos images are present in given location

    Args:
        url (str): rhcos_images url
    Returns:
        (bool): True if images present if not false

    """
    r = requests.head(url)
    return r.status_code == requests.codes.ok


def download_file_from_git_repo(git_repo_url, path_to_file_in_git, filename):
    """
    Download a file from a specified git repository

    Args:
        git_repo_url (str): The git repository url
        path_to_file_in_git (str): Path to the file to download
            in git repository
        filename (str): Name of the file to write the download to

    """
    log.debug(
        f"Download file '{path_to_file_in_git}' from "
        f"git repository {git_repo_url} to local file '{filename}'."
    )
    temp_dir = mkdtemp()
    git.Repo.clone_from(git_repo_url, temp_dir, branch="master", depth=1)
    move(os.path.join(temp_dir, path_to_file_in_git), filename)
    rmtree(temp_dir)


def skipif_upgraded_from(version_list):
    """
    This function evaluates the condition to skip a test if the cluster
    is upgraded from a particular OCS version

    Args:
        version_list (list): List of versions to check

    Return:
        (bool): True if test needs to be skipped else False

    """
    try:
        from ocs_ci.ocs.resources.ocs import get_ocs_csv

        skip_this = False
        version_list = [version_list] if isinstance(version_list, str) else version_list
        ocs_csv = get_ocs_csv()
        csv_info = ocs_csv.get()
        prev_version = csv_info.get("spec").get("replaces", "")
        for version in version_list:
            if f".v{version}" in prev_version:
                skip_this = True
                break
        return skip_this
    except Exception as err:
        log.debug(f"Could not determine upgrade origin, skipping check: {err}")
        return False


def get_cluster_id(cluster_path):
    """
    Get ClusterID from metadata.json in given cluster_path

    Args:
        cluster_path: path to cluster install directory

    Returns:
        str: metadata.json['clusterID']

    """
    metadata_file = os.path.join(cluster_path, "metadata.json")
    with open(metadata_file) as f:
        metadata = json.load(f)
    return metadata["clusterID"]


def get_running_cluster_id():
    """
    Get cluster UUID
    Not relying on metadata.json as user sometimes want to run
    only with kubeconfig for some tests. For this function to work
    cluster has to be in running state

    Returns:
        str: cluster UUID

    """
    cluster_id = run_cmd(
        "oc get clusterversion version -o jsonpath='{.spec.clusterID}'"
    )
    return cluster_id


def get_ocp_upgrade_history():
    """
    Gets the OCP upgrade history for the cluster

    Returns:
        list: List of OCP upgrade paths. Latest version in the
            beginning of the list

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.ocp import OCP

    ocp = OCP(kind="clusterversion")
    cluster_version_info = ocp.get("version")
    upgrade_history_info = cluster_version_info["status"]["history"]
    upgrade_history = [each_upgrade["version"] for each_upgrade in upgrade_history_info]
    return upgrade_history


def get_attr_chain(obj, attr_chain):
    """
    Attempt to retrieve object attributes when uncertain about the existence of the attribute
    or a different attribute in a given attribute chain. If the retrieval fails, None is returned.
    The function can be used to retrieve a direct attribute, or a chain of attributes.
    i.e. - obj.attr_a, obj_attr_a.sub_attr

    Another example - trying to access "sub_attr_b" in object.attr.sub_attr_a.sub_attr_b -
    get_attr_chain(object, "attr.sub_attr_a.sub_attr_b")

    The function can be used to try and retrieve "sub_attribute_b" without an exception,
    even in cases where "attr" or "sub_attr_a" might not exist.
    In those cases, the function will return None.

    Args:
        obj: An object
        attr_chain (str): A string containing one attribute or several sub-attributes
            separated by dots (i.e. - "attr.sub_attr_a.sub_attr_b")

    Returns:
        The requested attribute if found, otherwise None
    """
    return reduce(
        lambda _obj, _attr: getattr(_obj, _attr, None), attr_chain.split("."), obj
    )


def get_default_if_keyval_empty(dictionary, key, default_val):
    """
    if Key has an empty value OR key doesn't exist
    then return default value

    Args:
        dictionary (dict): Dictionary where we have to lookup
        key (str): key to lookup
        default_val (str): If key doesn't have value then return
            this default_val

    Returns:
        dictionary[key] if value is present else default_val

    """
    if not dictionary.get(key):
        return default_val
    return dictionary.get(key)


def get_client_version(client_binary_path):
    """
    Get version reported by `oc version`.

    Args:
        client_binary_path (str): path to `oc` binary

    Returns:
        str: version reported by `oc version`.
            None if the client does not exist at the provided path.

    """
    if os.path.isfile(client_binary_path):
        cmd = f"{client_binary_path} version --client -o json"
        resp = exec_cmd(cmd)
        stdout = json.loads(resp.stdout.decode())
        return stdout["releaseClientVersion"]


def get_server_version():
    """
    Get version reported by `oc version`.

    Returns:
        str: version reported by `oc version`.

    """
    cmd = "oc version -o json"
    resp = exec_cmd(cmd)
    stdout = json.loads(resp.stdout.decode())
    return stdout["openshiftVersion"]


def clone_notify():
    """
    Repository contains the source code of notify tool,
    which is a python3 based tool wrapped by a container
    used to configure Ceph Bucket Notifications

    Returns:
        notify_path (str): Path location of the notify code

    """
    notify_dir = mkdtemp(prefix="notify_")
    log.info(f"cloning repo notify in {notify_dir}")
    git_clone_cmd = f"git clone {constants.RGW_KAFKA_NOTIFY}"
    subprocess.run(git_clone_cmd, shell=True, cwd=notify_dir, check=True)
    notify_path = f"{notify_dir}/notify/notify.py"
    return notify_path


def add_chrony_to_ocp_deployment():
    """
    Create and Add necessary chrony resources with dynamic NTP server configuration.

    The NTP server is read from ENV_DATA['ntp_server'], with 'clock.redhat.com'
    as the default. For disconnected deployments, ENV_DATA['disconnected_ntp_server']
    takes precedence if defined.

    This ensures the NTP server is set correctly from deployment start via MachineConfig,
    avoiding conflicts with Machine Config Operator (MCO) that would occur if the file
    is edited directly on nodes later.

    """
    # Get NTP server from config, fallback to default
    ntp_server = config.ENV_DATA.get("ntp_server", "clock.redhat.com")

    # Handle disconnected mode
    if config.ENV_DATA.get("disconnected_installation"):
        ntp_server = config.ENV_DATA.get("disconnected_ntp_server", ntp_server)

    log.info(f"Configuring chrony with NTP server: {ntp_server}")

    # Generate chrony.conf content dynamically
    chrony_conf_content = (
        f"server {ntp_server} iburst\n\n"
        "driftfile /var/lib/chrony/drift\n\n"
        "makestep 1.0 3\n\n"
        "rtcsync\n"
    )

    # Encode to base64 for data URL
    chrony_conf_base64 = base64.b64encode(chrony_conf_content.encode()).decode()

    for role in ["master", "worker"]:
        log.info(f"Creating Chrony MachineConfig for {role}")
        with open(constants.CHRONY_TEMPLATE) as file_stream:
            chrony_template_obj = yaml.safe_load(file_stream)

        # Update the base64 content with dynamic NTP server
        chrony_template_obj["spec"]["config"]["storage"]["files"][0]["contents"][
            "source"
        ] = f"data:text/plain;charset=utf-8;base64,{chrony_conf_base64}"

        chrony_template_obj["metadata"]["labels"][
            "machineconfiguration.openshift.io/role"
        ] = role
        chrony_template_obj["metadata"]["name"] = f"99-{role}-chrony-configuration"
        ignition_version = config.DEPLOYMENT["ignition_version"]
        chrony_template_obj["spec"]["config"]["ignition"]["version"] = ignition_version

        if Version.coerce(ignition_version) < Version.coerce("3.0"):
            chrony_template_obj["spec"]["config"]["storage"]["files"][0][
                "filesystem"
            ] = "root"

        chrony_template_str = yaml.safe_dump(chrony_template_obj)
        chrony_file = os.path.join(
            config.ENV_DATA["cluster_path"],
            "openshift",
            f"99-{role}-chrony-configuration.yaml",
        )
        with open(chrony_file, "w") as f:
            f.write(chrony_template_str)


def enable_huge_pages():
    """
    Applies huge pages

    """
    log.info("Enabling huge pages.")
    exec_cmd(f"oc apply -f {constants.HUGE_PAGES_TEMPLATE}")
    time.sleep(10)
    log.info("Waiting for machine config will be applied with huge pages")
    # Wait for Master nodes ready state when Compact mode 3M 0W config
    from ocs_ci.ocs.node import get_nodes

    num_nodes = (
        config.ENV_DATA["worker_replicas"]
        + config.ENV_DATA["master_replicas"]
        + config.ENV_DATA.get("infra_replicas", 0)
    )
    timeout = 1200
    if not len(get_nodes(node_type=constants.WORKER_MACHINE)):
        wait_for_machineconfigpool_status(
            node_type=constants.MASTER_MACHINE, timeout=timeout
        )
    else:
        if num_nodes >= 6:
            timeout = 2400
        wait_for_machineconfigpool_status(
            node_type=constants.WORKER_MACHINE, timeout=timeout
        )


def disable_huge_pages():
    """
    Removes huge pages

    """
    log.info("Disabling huge pages.")
    exec_cmd(f"oc delete -f {constants.HUGE_PAGES_TEMPLATE}")
    time.sleep(10)
    log.info("Waiting for machine config to be ready")
    wait_for_machineconfigpool_status(node_type=constants.WORKER_MACHINE, timeout=1200)


def encode(message):
    """
    Encodes the message in base64

    Args:
        message (str/list): message to encode

    Returns:
        str: encoded message in base64

    """
    message_bytes = message.encode("ascii")
    encoded_base64_bytes = base64.b64encode(message_bytes)
    encoded_message = encoded_base64_bytes.decode("ascii")
    return encoded_message


def decode(encoded_message):
    """
    Decodes the message in base64

    Args:
        encoded_message (str): encoded message

    Returns:
        str: decoded message

    """
    encoded_message_bytes = encoded_message.encode("ascii")
    decoded_base64_bytes = base64.b64decode(encoded_message_bytes)
    decoded_message = decoded_base64_bytes.decode("ascii")
    return decoded_message


def get_root_disk(node):
    """
    Fetches the root (boot) disk for node

    Args:
        node (str): Node name

    Returns:
        str: Root disk

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs import ocp

    ocp_obj = ocp.OCP()

    # get the root disk
    cmd = 'lsblk -n -o "KNAME,PKNAME,MOUNTPOINT" --json'
    out = ocp_obj.exec_oc_debug_cmd(node=node, cmd_list=[cmd])
    disk_info_json = json.loads(out)
    for blockdevice in disk_info_json["blockdevices"]:
        if blockdevice["mountpoint"] == "/boot":
            root_disk = blockdevice["pkname"]
            break
    log.info(f"root disk for {node}: {root_disk}")
    return root_disk


def wipe_partition(node, disk_path):
    """
    Wipes out partition for disk using sgdisk

    Args:
        node (str): Name of the node (OCP Node)
        disk_path (str): Disk to wipe partition

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs import ocp

    ocp_obj = ocp.OCP()

    log.info(f"wiping partition for disk {disk_path} on {node}")
    cmd = f"sgdisk --zap-all {disk_path}"
    out = ocp_obj.exec_oc_debug_cmd(node=node, cmd_list=[cmd])
    log.info(out)


def wipe_all_disk_partitions_for_node(node):
    """
    Wipes out partition for all disks which has "nvme" prefix

    Args:
        node (str): Name of the node (OCP Node)

    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs import ocp

    ocp_obj = ocp.OCP()

    # get the root disk
    root_disk = get_root_disk(node)

    cmd = "lsblk -nd -o NAME --json"
    out = ocp_obj.exec_oc_debug_cmd(node=node, cmd_list=[cmd])
    lsblk_json = json.loads(out)
    for blockdevice in lsblk_json["blockdevices"]:
        if "nvme" in blockdevice["name"]:
            disk_to_wipe = blockdevice["name"]
            # double check if disk to wipe is not root disk
            if disk_to_wipe != root_disk:
                disk_path = f"/dev/{disk_to_wipe}"
                wipe_partition(node, disk_path)


def convert_hostnames_to_ips(hostnames):
    """
    Gets the IP's from hostname with FQDN

    Args:
        hostnames (list): List of host names with FQDN

    Returns:
        list: Host IP's

    """
    return [socket.gethostbyname(host) for host in hostnames]


def string_chunkify(cstring, csize):
    """
    Create string chunks of size csize from cstring and
    yield chunk by chunk

    Args:
        cstring (str): Original string which need to be chunkified
        csize (int): size of each chunk

    """
    i = 0
    while len(cstring[i:]) > csize:
        yield cstring[i : i + csize]
        i += csize
    yield cstring[i:]


def get_pytest_fixture_value(request, fixture_name):
    """
    Get the value of a fixture name from the request

    Args:
        request (_pytest.fixtures.SubRequest'): The pytest request fixture
        fixture_name: Fixture for which this request is being performed

    Returns:
        Any: The fixture value

    """
    if fixture_name not in request.fixturenames:
        return None

    return request.getfixturevalue(fixture_name)


def get_client_type_by_name(cluster_name):
    """
    Get the client type by the cluster name

    Args:
        cluster_name (str): The cluster name

    Returns:
        str: The client type in lowercase(e.g. kubevirt, agent, non_hosted, etc.,)

    """
    from ocs_ci.deployment.helpers.hypershift_base import (
        is_hosted_cluster,
        get_hosted_cluster_type,
    )

    # Store original context index to restore later
    orig_index = config.cur_index
    try:
        config.switch_ctx(config.get_cluster_index_by_name(cluster_name))
        if not is_hosted_cluster(cluster_name):
            return constants.NON_HOSTED_CLUSTER

        return get_hosted_cluster_type(cluster_name)
    finally:
        config.switch_ctx(orig_index)


def switch_to_correct_client_type(client_type):
    """
    Switch to the correct client type

    Args:
        client_type (str): The client type(e.g. Kubevirt, Agent, non_hosted, etc.,)

    """
    client_indices = config.get_consumer_indexes_list()
    for client_i in client_indices:
        cluster_name = config.clusters[client_i].ENV_DATA["cluster_name"]
        if get_client_type_by_name(cluster_name) == client_type:
            # Switch to the correct client type
            log.info(f"Switching to the client with the type '{client_type}'")
            config.switch_ctx(client_i)
            return

    pytest.skip(f"The client type '{client_type}' does not exist in the run")


def switch_to_correct_cluster_at_setup(request):
    """
    Switch to the correct cluster index at setup, according to the 'cluster_type' fixture parameter
    provided in the test.

    Args:
        request (_pytest.fixtures.SubRequest'): The pytest request fixture

    """
    from ocs_ci.ocs.cluster import is_managed_service_cluster, is_hci_cluster

    cluster_type = get_pytest_fixture_value(request, "cluster_type")
    if not cluster_type:
        log.info(
            "The cluster type is not provided in the request params. "
            "Continue the test with the current cluster"
        )
        return

    if not (is_managed_service_cluster() or is_hci_cluster()):
        if cluster_type == constants.NON_MS_CLUSTER_TYPE:
            log.info(
                "The cluster is a non-MS cluster. Continue the test with the current cluster"
            )
            return
        else:
            pytest.skip(
                f"The test will not run on a non-MS cluster with the cluster type '{cluster_type}'"
            )

    # If the cluster is an MS cluster
    if not config.is_cluster_type_exist(cluster_type):
        pytest.skip(f"The cluster type '{cluster_type}' does not exist in the run")

    client_type = get_pytest_fixture_value(request, "client_type")
    if cluster_type == constants.HCI_CLIENT and client_type:
        switch_to_correct_client_type(client_type)
        return

    # Switch to the correct cluster type
    log.info(f"Switching to the cluster with the cluster type '{cluster_type}'")
    config.switch_to_cluster_by_cluster_type(cluster_type)


def list_insert_at_position(lst, index, element):
    """
    Insert an element into the list at a specific index
    while shifting all the element one setp right to the index

    """
    return lst[:index] + element + lst[index:]


def get_latest_acm_tag_unreleased(version):
    """
    Get Latest tag for acm unreleased image

     Args:
        version (str): version of acm for getting latest tag

    Returns:
        str: image tag for the specified version

    Raises:
        TagNotFoundException: When the given version is not found


    """
    params = {
        "onlyActiveTags": "true",
        "limit": "100",
    }
    response = requests.get(
        "https://quay.io/api/v1/repository/acm-d/acm-custom-registry/tag/",
        params=params,
        timeout=120,
    )
    responce_data = response.json()
    for data in responce_data["tags"]:
        if version in data["name"] and "v" not in data["name"]:
            log.info(f"Found Image Tag {data['name']}")
            return data["name"]

    raise TagNotFoundException("Couldn't find given ACM tag!")


def is_emoji(char):
    # Check if a character belongs to the "So" (Symbol, Other) Unicode category
    return unicodedata.category(char) == "So"


def filter_out_emojis(plaintext):
    """
    Filter out emojis from a string

    Args:
        string (str): String to filter out emojis from

    Returns:
        str: Filtered string

    """

    # Create a list of characters that are not emojis
    filtered_chars = [char for char in plaintext if not is_emoji(char)]
    # Join the characters back together to form the filtered string
    filtered_string = "".join(filtered_chars)
    return filtered_string


def remove_ceph_crashes(toolbox_pod):
    """
    Deletes the Ceph crashes

    Args:
        toolbox_pod (obj): Ceph toolbox pod object

    """
    ceph_crash_ids = get_ceph_crashes(toolbox_pod)
    archive_ceph_crashes(toolbox_pod)
    log.info(f"Removing all ceph crashes {ceph_crash_ids}")
    for each_ceph_crash in ceph_crash_ids:
        toolbox_pod.exec_ceph_cmd(f"ceph crash rm {each_ceph_crash}")


def get_ceph_crashes(toolbox_pod):
    """
    Gets all Ceph crashes

    Args:
        toolbox_pod (obj): Ceph toolbox pod object

    Returns:
        list: List of ceph crash ID's

    """
    try:
        ceph_crashes = toolbox_pod.exec_ceph_cmd("ceph crash ls")
        return [each_crash["crash_id"] for each_crash in ceph_crashes]
    except (CommandFailed, subprocess.TimeoutExpired) as ex:
        log.error(f"Failed to get ceph crash list: {ex}")
        return []


def archive_ceph_crashes(toolbox_pod):
    """
    Archive all Ceph crashes

    Args:
        toolbox_pod (obj): Ceph toolbox pod object

    """
    log.info("Archiving all ceph crashes")
    toolbox_pod.exec_ceph_cmd("ceph crash archive-all")


def format_ceph_crash_summary_lines(crashes):
    """Build per-crash summary lines for logs/assertions (every crash, no cap)."""
    lines = []
    for i, crash in enumerate(crashes, 1):
        if isinstance(crash, dict):
            crash_id = crash.get("crash_id", "unknown")
            timestamp = crash.get("timestamp", "unknown")
            entity = crash.get("entity_name", "unknown")
        else:
            crash_id = str(crash)
            timestamp = entity = "unknown"
        lines.append(
            f"  {i}. Crash ID: {crash_id}, Entity: {entity}, Time: {timestamp}"
        )
    return lines


def log_all_ceph_crash_details(toolbox_pod):
    """
    Log summary and full ``ceph crash info`` output for every unarchived crash.

    Args:
        toolbox_pod (obj): Ceph toolbox pod object

    Returns:
        list: Crash entries from ``ceph crash ls`` (dicts with crash_id, etc.)
    """
    crashes = []
    try:
        raw = toolbox_pod.exec_ceph_cmd("ceph crash ls")
        crashes = raw if raw else []
    except (CommandFailed, subprocess.TimeoutExpired) as ex:
        log.error("Failed to list ceph crashes: %s", ex)
        for crash_id in get_ceph_crashes(toolbox_pod):
            crashes.append({"crash_id": crash_id})

    if not crashes:
        return []

    total = len(crashes)
    log.error("Found %s Ceph crash(es); logging ``ceph crash info`` for each:", total)
    for index, crash in enumerate(crashes, start=1):
        if isinstance(crash, dict):
            crash_id = crash.get("crash_id", "unknown")
            entity = crash.get("entity_name", "unknown")
            timestamp = crash.get("timestamp", "unknown")
        else:
            crash_id = str(crash)
            entity = "unknown"
            timestamp = "unknown"
        log.error(
            "Ceph crash %s/%s — ID: %s, Entity: %s, Time: %s",
            index,
            total,
            crash_id,
            entity,
            timestamp,
        )
        try:
            crash_info = toolbox_pod.exec_ceph_cmd(
                f"ceph crash info {crash_id}", out_yaml_format=False
            )
            log.error("ceph crash info %s:\n%s", crash_id, crash_info)
        except (CommandFailed, subprocess.TimeoutExpired) as ex:
            log.error("Failed to get ceph crash info for %s: %s", crash_id, ex)
    return crashes


def ceph_crash_info_display(toolbox_pod):
    """
    Displays ceph crash information for every crash.

    Args:
        toolbox_pod (obj): Ceph toolbox pod object

    """
    log_all_ceph_crash_details(toolbox_pod)


def add_time_report_to_email(session, soup):
    """
    Takes the time report dictionary and converts it into HTML table
    """
    data = GV.TIMEREPORT_DICT
    sorted_data = dict(
        sorted(data.items(), key=lambda item: item[1].get("total", 0), reverse=True)
    )

    file_loader = FileSystemLoader(constants.HTML_REPORT_TEMPLATE_DIR)
    env = Environment(loader=file_loader)
    table_html_template = env.get_template("test_time_table.html.j2")
    data = list(sorted_data.items())
    table_html = table_html_template.render(sorted_data=data[:5])
    summary_tag = soup.find("h2", string="Summary")
    time_div = soup.new_tag("div")
    table = BeautifulSoup(table_html, "html.parser")
    time_div.append(table)
    summary_tag.insert_after(time_div)


def get_oadp_version(namespace=constants.OADP_NAMESPACE):
    """
    Returns:
        str: returns version string
    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix("oadp-operator", namespace=namespace)
    for csv in csv_list:
        if "oadp-operator" in csv["metadata"]["name"]:
            # extract version string
            return csv["spec"]["version"]


def get_acm_version(namespace=constants.ACM_HUB_NAMESPACE):
    """
    Get ACM version from CSV

    Returns:
        str: returns version string
    """
    # Importing here to avoid circular dependency
    from ocs_ci.ocs.resources.csv import get_csvs_start_with_prefix

    csv_list = get_csvs_start_with_prefix(
        "advanced-cluster-management", namespace=namespace
    )
    for csv in csv_list:
        if "advanced-cluster-management" in csv["metadata"]["name"]:
            # extract version string
            return re.sub(r"-.", "", csv["spec"]["version"])


def is_cluster_y_version_upgraded():
    """
    Checks whether cluster is upgraded or not

    Returns:
        bool: True if cluster is upgraded from previous versions

    """
    # importing here to avoid circular import
    from ocs_ci.ocs.resources.ocs import get_ocs_csv

    is_upgraded = False
    ocs_csv = get_ocs_csv()
    csv_info = ocs_csv.get()
    prev_version = csv_info.get("spec").get("replaces", "")
    csv_version = csv_info.get("spec").get("version", "")
    log.debug(f"Replaces version: {prev_version}")
    log.debug(f"csv_version: {csv_version}")
    if not prev_version:
        log.info("No previous version detected in cluster")
        return is_upgraded
    prev_version_num = prev_version.split("ocs-operator.")[1].lstrip("v")
    if version_module.get_semantic_version(
        csv_version, only_major_minor=True
    ) > version_module.get_semantic_version(prev_version_num, only_major_minor=True):
        is_upgraded = True
    return is_upgraded


def get_primary_nb_db_pod(namespace=None):
    """
    Get the NooBaa DB pod that has been assigned the
    primary role by the CNPG operator.

    Returns:
        Pod: The NooBaa DB pod object

    Raises:
        ResourceNotFoundError: If no NooBaa DB pod is found
    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    return get_nb_db_pod_by_cnpg_label(constants.NB_DB_PRIMARY_POD_LABEL, namespace)


def get_secondary_nb_db_pod(namespace=None):
    """
    Get the NooBaa DB pod that has been assigned the
    secondary role by the CNPG operator.

    Returns:
        Pod: The NooBaa DB pod object

    Raises:
        ResourceNotFoundError: If no NooBaa DB pod is found
    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    return get_nb_db_pod_by_cnpg_label(constants.NB_DB_SECONDARY_POD_LABEL, namespace)


@config.run_with_provider_context_if_available
def get_nb_db_pod_by_cnpg_label(cnpg_label, namespace=None):
    """
    Get one of the NooBaa DB CNPG pods

    Args:
        cnpg_label (str): The CNPG label that describes the pod role
        namespace (str): The namespace of the NooBaa DB pod

    Returns:
        Pod: The pod

    Raises:
        ResourceNotFoundError: If no NooBaa DB pod is found
    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]

    # importing here to avoid circular imports
    from ocs_ci.ocs.resources import pod

    try:
        nb_db_pod = pod.Pod(
            **pod.get_pods_having_label(label=cnpg_label, namespace=namespace)[0]
        )
    except IndexError:
        raise ResourceNotFoundError(
            f"The NooBaa DB pod with label {cnpg_label} "
            f"was not found in namespace {namespace}"
        )
    return nb_db_pod


@config.run_with_provider_context_if_available
def exec_nb_db_query(query):
    """
    Send a psql query to the Noobaa DB

    Example usage:
        exec_nb_db_query("SELECT data ->> 'key' FROM objectmds;")

    Args:
        query (str): The query to send

    Returns:
        list of str: The query result rows

    Raises:
        ResourceNotFoundError: If no NooBaa DB pod is found

    """
    nb_db_pod = get_primary_nb_db_pod()
    response = nb_db_pod.exec_cmd_on_pod(
        command=f'psql -U postgres -d nbcore -c "{query}"',
        out_yaml_format=False,
    )

    output = response.strip().split("\n")

    if len(output) >= 3:
        # Remove the two header rows and the summary row
        output = output[2:-1]

    return output


def get_role_arn_from_sub():
    """
    Get the RoleARN from the OCS subscription

    Returns:
        role_arn (str): Role ARN used for ODF deployment

    Raises:
        ClusterNotInSTSModeException (Exception) if cluster
        not in STS mode

    """
    from ocs_ci.ocs.ocp import OCP

    if config.DEPLOYMENT.get("sts_enabled"):
        role_arn = None
        odf_sub = OCP(
            kind=constants.SUBSCRIPTION,
            resource_name=constants.ODF_SUBSCRIPTION,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        for item in odf_sub.get()["spec"]["config"]["env"]:
            if item["name"] == "ROLEARN":
                role_arn = item["value"]
                break
        return role_arn
    else:
        raise ClusterNotInSTSModeException


def get_azure_sts_creds_from_sub():
    """
    Get Azure STS credentials (managed identity) from the ODF Subscription.

    Returns:
        dict: Keys are ``client_id``, ``tenant_id``,
            ``subscription_id``, and ``resource_group``.

    Raises:
        ClusterNotInSTSModeException: If cluster not in STS mode

    """
    from ocs_ci.ocs.ocp import OCP

    if not config.DEPLOYMENT.get("sts_enabled"):
        raise ClusterNotInSTSModeException

    env_key_map = {
        "CLIENTID": "client_id",
        "TENANTID": "tenant_id",
        "SUBSCRIPTIONID": "subscription_id",
        "RESOURCEGROUP": "resource_group",
    }
    odf_sub = OCP(
        kind=constants.SUBSCRIPTION,
        resource_name=constants.ODF_SUBSCRIPTION,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    creds = {}
    env_items = odf_sub.get().get("spec", {}).get("config", {}).get("env", [])
    for item in env_items:
        if item["name"] in env_key_map:
            creds[env_key_map[item["name"]]] = item["value"]

    required = {"client_id", "tenant_id", "subscription_id"}
    if not required.issubset(creds):
        raise ClusterNotInSTSModeException

    return creds


def get_gcp_sts_creds_from_sub():
    """
    Get GCP WIF/STS credentials from the ODF Subscription.

    GCP equivalent of ``get_azure_sts_creds_from_sub``.

    Returns:
        dict: Keys are ``project_number``, ``pool_id``,
            ``provider_id``, and ``service_account_email``.

    Raises:
        ClusterNotInSTSModeException: If cluster is not in STS
            mode or if any required env vars are missing

    """
    from ocs_ci.ocs.ocp import OCP

    if not config.DEPLOYMENT.get("sts_enabled"):
        raise ClusterNotInSTSModeException

    # Maps ODF Subscription env var names to the dict keys returned.
    # These env vars are injected by subscribe_ocs() during GCP STS
    # deployment - see Deployment.subscribe_ocs() in deployment.py.
    env_key_map = {
        "PROJECT_NUMBER": "project_number",
        "POOL_ID": "pool_id",
        "PROVIDER_ID": "provider_id",
        "SERVICE_ACCOUNT_EMAIL": "service_account_email",
    }
    odf_sub = OCP(
        kind=constants.SUBSCRIPTION,
        resource_name=constants.ODF_SUBSCRIPTION,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    creds = {}
    env_items = odf_sub.get().get("spec", {}).get("config", {}).get("env", [])
    for item in env_items:
        if item["name"] in env_key_map:
            creds[env_key_map[item["name"]]] = item["value"]

    # All four values are required for GCP WIF to function
    required = {"project_number", "pool_id", "provider_id", "service_account_email"}
    if not required.issubset(creds):
        raise ClusterNotInSTSModeException

    return creds


def get_glibc_version():
    """
    Gets the GLIBC version.

    Returns:
        str: GLIBC version

    """
    cmd = "ldd --version ldd"
    res = exec_cmd(cmd)
    out = res.stdout.decode("utf-8")
    version_match = re.search(r"ldd \((?:Ubuntu GLIBC|GNU libc)\D*(\d+\.\d+)", out)
    if version_match:
        return version_match.group(1)
    else:
        log.warning("GLIBC version number not found")


def get_architecture_host():
    """
    Gets the architecture of host

    Returns:
        str: Host architecture

    """
    return os.uname().machine


def get_latest_release_version():
    """
    Fetch the latest supported release version of OpenShift from its official mirror site.

    Returns:
        str: The latest release version. Example: As of 22 May 2024 the function returns string "4.15.14"

    """
    cmd = (
        "curl -sL https://mirror.openshift.com/pub/openshift-v4/clients/ocp/latest/release.txt | "
        "awk '/^Name:/ {print $2}'"
    )
    try:
        return exec_cmd(cmd, shell=True).stdout.decode("utf-8").strip()
    except CommandFailed:
        return


def sum_of_two_storage_sizes(storage_size1, storage_size2, convert_size=1024):
    """
    Calculate the sum of two storage sizes given as strings.
    Valid units: "Mi", "Gi", "Ti", "MB", "GB", "TB".

    Args:
        storage_size1 (str): The first storage size, e.g., "800Mi", "100Gi", "2Ti".
        storage_size2 (str): The second storage size, e.g., "700Mi", "500Gi", "300Gi".
        convert_size (int): Set convert by 1000 or 1024. The default value is 1024.

    Returns:
        str: The sum of the two storage sizes as a string, e.g., "1500Mi", "600Gi", "2300Gi".

    Raises:
        ValueError: If the units of the storage sizes are not match the Valid units

    """
    valid_units = {"Mi", "Gi", "Ti", "MB", "GB", "TB"}
    unit1 = storage_size1[-2:]
    unit2 = storage_size2[-2:]
    if unit1 not in valid_units or unit2 not in valid_units:
        raise ValueError(f"Storage sizes must have valid units: {valid_units}")

    storage_size1 = storage_size1.replace("B", "i")
    storage_size2 = storage_size2.replace("B", "i")

    if "Mi" in f"{storage_size1}{storage_size2}":
        unit, units_to_convert = "Mi", "MB"
    elif "Gi" in f"{storage_size1}{storage_size2}":
        unit, units_to_convert = "Gi", "GB"
    else:
        unit, units_to_convert = "Ti", "TB"

    size1 = convert_device_size(storage_size1, units_to_convert, convert_size)
    size2 = convert_device_size(storage_size2, units_to_convert, convert_size)
    size = size1 + size2
    new_storage_size = f"{size}{unit}"
    return new_storage_size


def validate_dict_values(input_dict: dict) -> bool:
    """
    Validate that all values in the dictionary are the same when ignoring the last two digits.

    Args:
        input_dict (dict: {str:int}): The dictionary to validate.

    Returns:
        bool: True if all values pass the validation, False otherwise.

    """
    values = list(input_dict.values())
    first_value = values[0] // 100
    for value in values[1:]:
        if value // 100 != first_value:
            return False
    return True


def compare_dictionaries(
    dict1: dict, dict2: dict, known_different_keys: list, tolerance: int = 10
) -> dict:
    """
    Compares two dictionaries and returns a dictionary with the keys that have different values,
    but allow a tolerance between this values.

    Args:
        dict1 (dict): dictionary to compare.
        dict2 (dict): dictionary to compare.
        known_different_keys (list): keys to ignore from the comparison.
        tolerance (int): level of tolerance by precentage. Defaults to 10.

    Returns:
        dict: difrerences between the two dictionaries.
    """
    differences = dict()

    for key in dict1.keys():
        if key not in known_different_keys:
            value1 = dict1[key]
            value2 = dict2[key]

            if isinstance(value1, (int)) and isinstance(value2, (int)):
                # Calculate percentage difference
                max_value = max(abs(value1), abs(value2))
                if max_value != 0:
                    diff_percentage = abs(value1 - value2) / max_value * 100

                    if diff_percentage > tolerance:
                        differences[key] = (value1, value2)
                    elif 1 <= diff_percentage <= tolerance:
                        log.warning(
                            f"Key '{key}' has a {diff_percentage:.2f}% difference (values: {value1}, {value2})"
                        )
            elif value1 != value2:
                differences[key] = (value1, value2)
    log.info(f"Differences: {differences}")
    return differences


def extract_image_urls(string_data):
    """
    Extract all image URLs from the string.

    Args:
        string_data (str): The string data that contains the image URLs to extract.

    Returns:
        list: List of image URLs found in the string, or an empty list if none are found.

    """
    # Find all URLs that start with 'registry.redhat.io'
    image_urls = re.findall(r'registry\.redhat\.io[^\s"]+', string_data)
    return image_urls


def is_z_stream_upgrade():
    """
    Check whether this is a z-stream upgrade scenario

    Returns:
        bool: True if its a z-stream upgrade else False

    """
    return config.UPGRADE.get("pre_upgrade_ocs_version", "") == config.UPGRADE.get(
        "upgrade_ocs_version", ""
    )


def create_config_ini_file(params):
    """
    This function will create a config ini file for the params given.

    Use case:
    can be used in external-cluster-exporter script --config-file argument

    Args:
        params (str): Parameter to pass to be converted into config.ini file.

    Returns:
        str: Path to the config.ini file.
    """
    data = "[Configurations]\n"

    pattern = r"--([\w-]+) ([.:\w-]+)"
    matches = re.finditer(pattern, params, re.MULTILINE)
    for match in matches:
        arg, val = match.groups()
        line = f"{arg} = {val}\n"
        data += line
    data = data.strip()
    config_ini_file = NamedTemporaryFile(
        mode="w+",
        prefix="external-cluster-config-",
        suffix=".ini",
        delete=False,
    )
    with open(config_ini_file.name, "w") as fd:
        fd.write(data)
    log.info(f"config.ini file for cluster is located at {config_ini_file.name}")

    return config_ini_file.name


def generate_folder_with_files(
    num_files: int = 300, max_workers: int = 4
) -> tuple[str, Iterator[str]]:
    """
    Generates a random folder and returns a generator that creates random text files on demand.
    Uses ThreadPoolExecutor for improved performance.

    Args:
        num_files (int): Maximum number of files to generate. Defaults to 300.
        max_workers (int): Maximum number of threads to use. Defaults to 4.

    Returns:
        tuple[str, Iterator[str]]: Tuple containing:
            - Full path to the generated folder
            - Generator yielding file paths as they are created

    Raises:
        OSError: If folder creation or file write fails.
    """
    # Create folder
    folder_name = "".join(random.choices(string.ascii_lowercase + string.digits, k=8))
    folder_path = os.path.join("/tmp", folder_name)
    os.makedirs(folder_path, exist_ok=True)

    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue, Empty
    import threading

    # Use a queue to maintain order and provide a generator-like interface
    file_queue = Queue()
    stop_event = threading.Event()

    def create_file(i):
        """Creates a single file and adds its path to the queue"""
        try:
            filename = (
                "".join(random.choices(string.ascii_lowercase + string.digits, k=8))
                + ".txt"
            )
            filepath = os.path.join(folder_path, filename)

            content = "".join(
                random.choices(string.ascii_letters + string.digits + " \n", k=100)
            )

            with open(filepath, "w") as f:
                f.write(content)
                f.flush()
                os.fsync(f.fileno())  # Ensure data is written to disk

            file_queue.put(filepath)
        except Exception as e:
            log.error(f"Error creating file: {e}")

    def file_generator():
        """Generator that yields file paths from the queue as they are created"""
        files_received = 0

        # Start the executor in a background thread to avoid blocking
        executor = ThreadPoolExecutor(max_workers=max_workers)
        futures = [executor.submit(create_file, i) for i in range(num_files)]

        # Yield files as they become available
        while files_received < num_files and not stop_event.is_set():
            try:
                # Wait for a file to be available with a timeout to check the stop event
                filepath = file_queue.get(timeout=0.1)
                files_received += 1
                yield filepath
            except Empty:
                # Check if all futures are done
                if all(future.done() for future in futures):
                    break

        # Clean up
        executor.shutdown(wait=False)

    return folder_path, file_generator()


def wait_custom_resource_defenition_available(crd_name, timeout=600):
    """
    Wait for the custom resource definition to be available

    Args:
        crd_name (str): Name of the custom resource definition
        timeout (int): Time in seconds to wait for the CRD to be available
    Returns:
        bool: True if CRD is available, False otherwise

    """
    from ocs_ci.ocs.ocp import OCP

    wait = 10
    retry_num = timeout // wait
    crd_obj = OCP(kind=constants.CRD_KIND)
    return bool(
        crd_obj.get(
            resource_name=crd_name,
            out_yaml_format=False,
            retry=retry_num,
            wait=wait,
            dont_raise=True,
        )
    )


def clean_up_pods_for_provider(node_type, max_retries=45, retry_delay_seconds=30):
    """
    Manually clean up pods if nodes get stuck in Ready,SchedulingDisabled during OCP upgrade.
    Checks machine-config-controller logs for eviction errors or completion messages.

    The following pods may get stuck during cleanup in the hcpclusters namespace:
    - openshift-oauth-apiserver
    - oauth-openshift
    - openshift-apiserver
    - kube-apiserver
    - etcd-0
    - virt-launcher pods

    Args:
        node_type (str): Type of nodes (e.g., "worker", "master") for which pods should be cleaned up.
        max_retries (int): Maximum number of times to check nodes before giving up.
        retry_delay_seconds (int): Seconds to wait between checks if no progress is made.
    """
    from ocs_ci.ocs.node import get_nodes, wait_for_nodes_status
    from ocs_ci.ocs.ocp import OCP
    from ocs_ci.ocs.resources import pod

    # Regex to capture pod name and namespace from lines like:
    # "... error when evicting pods ... pods/"<pod_name>" -n "<namespace>" ..."
    # The (?:.*?-n\s*"([^"]+)") part makes the namespace capture optional and handles potential variations
    eviction_error_pattern = re.compile(
        r'error when evicting pods/"([^"]+)"(?:.*?-n\s*"([^"]+)")'
    )
    mcc_pod_info = None  # Cache MCC pod info

    for attempt in range(max_retries):
        log.info(f"Node cleanup check: Attempt {attempt + 1}/{max_retries}")
        try:
            # api server can be unresponsive for short periods during the node drain, so wrap in a safe get
            def _safe_get_nodes():
                try:
                    return get_nodes()
                except CommandFailed as ex:
                    log.warning(f"get_nodes failed (retrying): {ex}")
                    return []

            current_nodes = None
            for nodes_sample in TimeoutSampler(300, 30, _safe_get_nodes):
                if nodes_sample:
                    current_nodes = nodes_sample
                    break
                log.warning("get_nodes returned no nodes; retrying...")
        except TimeoutExpiredError:
            log.error("Timed out (300s) waiting for nodes list; aborting cleanup loop")
            return False

        if not current_nodes:
            log.warning(
                f"No nodes found for type '{node_type}'. Assuming task is complete or not applicable."
            )
            continue

        if not mcc_pod_info:
            try:
                mcc_pod_obj = pod.get_machine_config_controller_pod()
                if not mcc_pod_obj:
                    log.warning("Machine Config Controller pod not found. Retrying...")
                    continue
                mcc_pod_info = {"name": mcc_pod_obj.name}
            except Exception as e:
                log.error(
                    f"Error getting Machine Config Controller pod: {e}. Retrying..."
                )
                time.sleep(retry_delay_seconds)
                continue

        all_target_nodes_resolved = (
            True  # Assume all relevant nodes are resolved initially
        )
        action_taken_this_iteration = False

        for node in current_nodes:
            if node.status() != constants.NODE_READY_SCHEDULING_DISABLED:
                log.info(f"Node {node.name} is in {node.status()} status. Skipping.")
                continue  # Skip this node and go to the next
            # If we found a node in the target state.
            all_target_nodes_resolved = False
            if node.status() == constants.NODE_READY_SCHEDULING_DISABLED:
                log.info(
                    f"Node {node.name} is in {constants.NODE_READY_SCHEDULING_DISABLED} status. Checking logs..."
                )

                # collect machine config log
                try:
                    mcc_logs = pod.get_pod_logs(
                        pod_name=mcc_pod_info["name"],
                        container="machine-config-controller",
                        namespace=constants.OPENSHIFT_MACHINE_CONFIG_OPERATOR_NAMESPACE,
                        tail="50",
                    )  # Check logs from the last 10 seconds
                    mcc_log_lines = mcc_logs.split("\n")
                except Exception as e:
                    log.error(
                        f"Failed to get logs from {mcc_pod_info['name']}: {e}. Retrying..."
                    )
                    mcc_pod_info = (
                        None  # Reset to re-fetch MCC pod next time in case it restarted
                    )
                    time.sleep(retry_delay_seconds)

            node_completed = False
            completion_msg_for_node = f"node {node.name}: operation successful; applying completion annotation"
            # Iterate logs (newest first can be useful if logs are long)

            for line in reversed(mcc_log_lines):
                if completion_msg_for_node in line:
                    log.info(f"Node {node.name}: Operation successful message found.")
                    node_completed = True
                    action_taken_this_iteration = True  # Seeing completion is progress
                    wait_for_nodes_status(
                        node_names=[node.name], timeout=360, sleep=30
                    )  # After the drain completed, nodes take sometime to move to Ready
                    break  # Stop checking logs for this node for this iteration

                # Check for eviction error only if node hasn't completed
                match = eviction_error_pattern.search(line)
                if match:

                    pod_name_to_delete = match.group(1)
                    ns_to_delete_from = match.group(2)
                    if not ns_to_delete_from:
                        log.warning(
                            f"Eviction error seen for '{pod_name_to_delete}' but ns not clear in log line: '{line}'. "
                            f"Skipping deletion of line. Pod should be in specific namespaces like 'hcpclusters'."
                        )
                        continue  # Try next log line

                    log.warning(
                        f"Eviction error found '{pod_name_to_delete}' in namespace '{ns_to_delete_from}'"
                        f"(related {node.name} being stuck)."
                    )
                    # Ceph OSD, MON, MDS and MGR pods are protected by PodDisruptionBudgets.
                    # Force-deleting them bypasses PDB protection and can cause data
                    # inconsistency or stalled Ceph recovery. The MCO drain controller
                    # retries automatically once PDB headroom opens up.
                    pdb_protected_prefixes = (
                        "rook-ceph-osd-",
                        "rook-ceph-mon-",
                        "rook-ceph-mds-",
                        "rook-ceph-mgr-",
                    )
                    if any(
                        pod_name_to_delete.startswith(prefix)
                        for prefix in pdb_protected_prefixes
                    ):
                        log.warning(
                            f"Skipping force-delete of '{pod_name_to_delete}': "
                            f"Ceph daemon pods are protected by PodDisruptionBudget. "
                            f"The MCO drain controller will retry automatically once "
                            f"Ceph recovers."
                        )
                        continue
                    try:
                        # Prefer using the ocs_ci resource object for deletion
                        pod_to_delete_obj = OCP(
                            kind=constants.POD,
                            namespace=ns_to_delete_from,
                            resource_name=pod_name_to_delete,
                        )
                        # Force delete with no grace period
                        output = pod_to_delete_obj.exec_oc_cmd(
                            f"delete pod {pod_name_to_delete} -n {ns_to_delete_from} --force"
                        )
                        log.info(
                            f"Force deleted pod {pod_name_to_delete} from {ns_to_delete_from}. Output: {output}"
                        )
                        action_taken_this_iteration = True
                        # After deleting a pod, break from log checking for this node;
                        # The system needs time to react. The next iteration will re-evaluate.
                    except CommandFailed:
                        log.info(
                            f"Pod {pod_name_to_delete} in {ns_to_delete_from} likely already deleted or not found."
                        )
                    except Exception as ex:
                        log.error(
                            f"Failed to delete pod {pod_name_to_delete} in {ns_to_delete_from}: {ex}"
                        )

            if not node_completed and not action_taken_this_iteration:
                log.warning(
                    f"Node {node.name} is still {constants.NODE_READY_SCHEDULING_DISABLED} "
                    f"and no actionable logs found in this pass."
                )
                # all_target_nodes_resolved remains False due to this node.

        # After checking all nodes in this iteration:
        if all_target_nodes_resolved:
            log.info(
                f"All nodes of type '{node_type}' are either in a healthy state or have completed their operations."
            )
            return True  # Success

        if action_taken_this_iteration:
            log.info("Progress made in this iteration. Re-checking status shortly...")
            time.sleep(
                max(5, retry_delay_seconds // 2)
            )  # Shorter delay if progress was made
        else:
            log.warning(
                f"No progress made in attempt {attempt + 1}. Waiting {retry_delay_seconds}s before next check."
            )
            time.sleep(retry_delay_seconds)

    log.error(
        f"Max retries ({max_retries}) reached. "
        f"Nodes may still be stuck in {constants.NODE_READY_SCHEDULING_DISABLED} state."
    )
    return False  # Failure


def skip_for_provider_or_client_if_ocs_version(expressions):
    """
    This function evaluates the condition for test skip
    for provider/client clusters based on expression

    Args:
        expressions (str OR list): condition for which we need to check,
        eg: A single expression string '>=4.2' OR
            A list of expressions like ['<4.3', '>4.2'], ['<=4.3', '>=4.2']

    Return:
        'True' if test needs to be skipped else 'False'
    """
    expr_list = [expressions] if isinstance(expressions, str) else expressions
    if (
        config.ENV_DATA["platform"].lower() in HCI_PROVIDER_CLIENT_PLATFORMS
        or config.hci_provider_exist()
        or config.hci_client_exist()
    ):
        return any(
            version_module.compare_versions(config.ENV_DATA["ocs_version"] + expr)
            for expr in expr_list
        )


def get_noobaa_cli_config():
    """
    Get the appropriate NooBaa CLI path and command prefix based on OCS version.

    For OCS version >= 4.20: Returns odf-cli path with 'noobaa' prefix
    For OCS version < 4.20: Returns mcg-cli path with empty prefix

    Returns:
        tuple: (cli_path, command_prefix) where cli_path is the path to CLI binary
               and command_prefix is the prefix to use with the command
    """

    ocs_version = version_module.get_semantic_ocs_version_from_config()

    if ocs_version >= version_module.VERSION_4_20:
        return constants.ODF_CLI_LOCAL_PATH, "noobaa"
    else:
        return constants.NOOBAA_OPERATOR_LOCAL_CLI_PATH, ""


def get_acm_mce_build_tag(quay_path, version):
    """
    Get Downstream tag from ACM/MCE latest tags

    Args:
        quay_path (str): quay image path for acm/mce builds
        version (str): Version of acm/mce

    Return:
        str: ACM/MCE associated tag
    """
    pull_secret = os.path.join(constants.DATA_DIR, "pull-secret")
    cmd = (
        "skopeo inspect --no-tags --format '{{ index .Labels \"konflux.additional-tags\" }}' "
        f"docker://{quay_path}:latest-{version} --authfile {pull_secret} --override-os "
        "linux --override-arch amd64 --override-os linux"
    )
    downstream_tag_search = "DOWNSTREAM"
    catalog_data = run_cmd(cmd)
    catalog_data_list = catalog_data.split(",")
    downstream_tag = [
        val.strip() for val in catalog_data_list if downstream_tag_search in val
    ]

    return downstream_tag[0]


def is_acm_mce_art_fbc_flow():
    """
    Check if unreleased ACM/MCE should be installed from the ART FBC catalog
    (quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc), which is used
    starting with OCP 5.1.

    In a multicluster run with ACM cluster(s) the OCP version of the active ACM
    cluster is the single authority, so the same decision (and the same IDMS) applies
    to all hubs and to the managed clusters, regardless of the cluster context the
    method is called from and of the order of the clusters in the configuration.
    If there is no ACM cluster in the run (for example MCE only), the OCP version of
    the current cluster is used.

    Returns:
        bool: True if OCP version is 5.1 or higher, False otherwise

    """
    ocp_version = version_module.get_semantic_ocp_version_from_config()
    if config.multicluster:
        acm_index = config.get_active_acm_index()
        if acm_index is not None:
            ocp_version = version_module.get_semantic_version(
                config.clusters[acm_index].DEPLOYMENT["installer_version"], True
            )
    return ocp_version >= version_module.VERSION_5_1


def get_art_fbc_digest(tag):
    """
    Get the image digest of the ART FBC image with the given tag

    Args:
        tag (str): Tag of the ART FBC image, for example
            ``acm-2.16__v4.22__multiclusterhub-rhel9``

    Returns:
        str: Image digest, for example sha256:92cae8a8a76996ce48329e18e2f7dd96fc140a5c704e852920884bc4c2f77160

    Raises:
        CommandFailed: If the digest is not found in the 'oc image info' output

    """
    cmd = (
        f"oc image info --filter-by-os linux/amd64 "
        f"{constants.ART_FBC_IMAGE}:{tag} -o json"
    )
    pull_secret = os.path.join(constants.DATA_DIR, "pull-secret")
    if os.path.exists(pull_secret):
        cmd += f" --registry-config {pull_secret}"
    digest = json.loads(exec_cmd(cmd).stdout.decode()).get("digest")
    if not digest:
        raise CommandFailed(
            f"Digest not found for image {constants.ART_FBC_IMAGE}:{tag}"
        )
    return digest


def get_art_fbc_catsrc_image(component):
    """
    Get the ART FBC CatalogSource image of unreleased ACM or MCE.
    The acm_unreleased_image/mce_unreleased_image ENV_DATA can be set to:

    * a full image reference (contains "/"), used as is
    * a digest (sha256:...), used as ``<art-fbc image>@<digest>``
    * a tag of the art-fbc image (e.g. ``mce-5.1__v4.22__backplane-rhel9-operator``),
      resolved to a digest with 'oc image info'

    If not set, the tag is built from ACM/MCE and OCP versions and resolved the same way.

    Args:
        component (str): "acm" or "mce"

    Returns:
        str: CatalogSource image

    """
    if component == "acm":
        version = config.ENV_DATA["acm_version"]
        bundle = constants.ACM_ART_FBC_BUNDLE
        override = config.ENV_DATA.get("acm_unreleased_image")
    elif component == "mce":
        version = config.ENV_DATA["mce_version"]
        bundle = constants.MCE_ART_FBC_BUNDLE
        override = config.ENV_DATA.get("mce_unreleased_image")
    else:
        raise ValueError(f"Unsupported component '{component}', use 'acm' or 'mce'")
    if override and "/" in override:
        return override
    if override and override.startswith("sha256:"):
        digest = override
    else:
        if override:
            tag = override
        else:
            ocp_version = version_module.get_semantic_ocp_version_from_config()
            tag = f"{component}-{version}__v{ocp_version}__{bundle}"
        digest = get_art_fbc_digest(tag)
    return f"{constants.ART_FBC_IMAGE}@{digest}"


def parse_k8s_timestamp(ts: str) -> datetime:
    """
    Parse RFC3339 timestamp like '2024-10-30T12:34:56Z' to a datetime.

    Args:
        ts (str): Timestamp string in RFC3339 format.

    Returns:
        datetime: Parsed datetime object, or datetime.min if parsing fails.

    """
    # K8s typically uses Zulu time; fallback to min if missing
    try:
        return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError):
        return datetime.min


def apply_oadp_workaround(namespace):
    """
    Apply the hostpath WA for IBMCloud's
    https://access.redhat.com/articles/5456281#known-issues-with-cloud-providers-and-hyperscalers-18

    Args:
        namespace (str): Namespace where oadp is running
    """

    from ocs_ci.ocs.resources.csv import CSV, get_csvs_start_with_prefix
    from ocs_ci.utility import templating

    oadp_hostpath_map = {
        "FS_PV_HOSTPATH": "/var/lib/kubelet/pods",
        "PLUGINS_HOSTPATH": "/var/lib/kubelet/plugins",
    }
    csv_list = get_csvs_start_with_prefix("oadp-operator", namespace=namespace)
    try:
        oadp_csv_name = csv_list[0]["metadata"]["name"]
        oadp_csv = CSV(resource_name=oadp_csv_name, namespace=namespace)
        oadp_csv_dict = oadp_csv.get()
        path_item = oadp_csv_dict["spec"]["install"]["spec"]["deployments"][0]["spec"][
            "template"
        ]["spec"]["containers"][0]["env"]

        for wa_name in path_item:
            if wa_name["name"] in oadp_hostpath_map:
                wa_name["value"] = oadp_hostpath_map[wa_name["name"]]
        oadp_wa_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="oadp_wa", delete=False
        )
        templating.dump_data_to_temp_yaml(oadp_csv_dict, oadp_wa_yaml.name, log=False)
        run_cmd(f"oc apply -f {oadp_wa_yaml.name}")
    except IndexError:
        log.error(f"OADP not found in given Namespace {namespace}")


def create_kubeconfig(kubeconfig_path):
    """
    Create kubeconfig if doesn't exist and OCP url and kubeadmin password is provided

    Args:
        kubeconfig_path (str): kubeconfig file location

    """
    if config.RUN.get("kubeadmin_password") and config.RUN.get("ocp_url"):
        log.info(
            "Generating kubeconfig file from provided kubeadmin password and OCP URL"
        )
        # check and correct OCP URL (change it to API url if console url provided and add port if needed
        ocp_api_url = config.RUN.get("ocp_url").replace(
            "console-openshift-console.apps", "api"
        )
        if ":6443" not in ocp_api_url:
            ocp_api_url = ocp_api_url.rstrip("/") + ":6443"

        kubeconfig_dir = os.path.dirname(kubeconfig_path)
        os.makedirs(kubeconfig_dir, exist_ok=True)

        # `oc login` creates a token-based kubeconfig directly at
        # kubeconfig_path. This token expires after 24h, but it's a known
        # working fallback in case the permanent kubeconfig creation below
        # fails.
        cmd = (
            f"oc login --username {config.RUN['username']} "
            f"--password {config.RUN['kubeadmin_password']} "
            f"{ocp_api_url} "
            f"--kubeconfig {kubeconfig_path} "
            "--insecure-skip-tls-verify=true"
        )
        secrets = (config.RUN["kubeadmin_password"],)
        # ignore_error is required here, otherwise exec_cmd raises CommandFailed
        # on its own and the more descriptive AuthError below is never raised
        result = exec_cmd(cmd, secrets=secrets, ignore_error=True)
        if result.returncode:
            log.warning(f"executed command: {mask_secrets(cmd, secrets)}")
            log.warning(f"returncode: {result.returncode}")
            log.warning(f"stdout: {mask_secrets(result.stdout.decode(), secrets)}")
            log.warning(f"stderr: {mask_secrets(result.stderr.decode(), secrets)}")
            raise AuthError(f"Failed to login to OCP cluster at {ocp_api_url}")
        log.info(f"Kubeconfig file was created: {kubeconfig_path}.")

        # Try to upgrade the token-based kubeconfig to a permanent
        # (certificate-based) one that never expires. `oc config
        # new-admin-kubeconfig` doesn't actually honor its own --kubeconfig
        # flag, only the KUBECONFIG env var, and exec_cmd always overwrites
        # KUBECONFIG from the global config.RUN["kubeconfig"], which in a
        # multicluster run may not be the cluster this function was called
        # for. Prefix KUBECONFIG inline in the shell command instead, which
        # overrides the inherited env var for this one invocation only.
        # Capture the output in Python instead of shell-redirecting it
        # (`> {kubeconfig_path}`) directly to kubeconfig_path: the shell
        # truncates the redirection target before `oc` starts, and since
        # KUBECONFIG also points at kubeconfig_path, `oc` would read an
        # already-emptied file and silently fall back to the in-cluster
        # service account instead of the intended cluster.
        cmd = f"KUBECONFIG={kubeconfig_path} oc config new-admin-kubeconfig"
        result = exec_cmd(cmd, shell=True, ignore_error=True)
        if result.returncode:
            log.warning(f"executed command: {cmd}")
            log.warning(f"returncode: {result.returncode}")
            log.warning(f"stdout: {result.stdout.decode()}")
            log.warning(f"stderr: {result.stderr.decode()}")
            log.warning(
                "Failed to create permanent kubeconfig via 'oc config "
                "new-admin-kubeconfig', falling back to the token-based "
                f"kubeconfig created by 'oc login' at {kubeconfig_path}."
            )
        else:
            with open(kubeconfig_path, "wb") as fd:
                fd.write(result.stdout)
            log.info(f"Permanent kubeconfig file was created: {kubeconfig_path}.")
        update_kubeconfig_with_proxy_url_for_client(kubeconfig_path)

        kubeadmin_password_file = os.path.join(
            config.ENV_DATA["cluster_path"], config.RUN["password_location"]
        )
        if not os.path.isfile(kubeadmin_password_file):
            with open(kubeadmin_password_file, "w") as fd:
                fd.write(config.RUN.get("kubeadmin_password"))
            log.info("Created kubeadmin-password file")

    elif not os.path.isfile(kubeconfig_path):
        raise ConfigurationError(
            "Kubeconfig doesn't exists and RUN['kubeadmin_password'] and RUN['ocp_url'] "
            "environment variables were not provided."
        )


def genereate_cred_file_rack():
    """
    Generate credentials file for rack based on cluster name

    This function retrieves the cluster name from config, fetches all kickstart configmaps
    from the ibm-spectrum-fusion-ns namespace, parses the compute node data, fetches
    credentials from node secrets, and generates a dictionary mapping rack serial numbers
    to node details (OCPRole, ipv6, ipv4, manufacturer, role, username, password) along with
    rack information. The file is saved as <cluster_name>.json.

    Returns:
        dict: Dictionary with rack serial numbers as keys, each containing nodes and rackInfo.

              - nodes: dict of nodes with their OCPRole, ipv6, ipv4, manufacturer, role, username,
                and password information (credentials fetched from node secrets)
              - rackInfo: dict containing rack information including ibmSerialNumber

    Example::

            {
                "l001": {
                    "nodes": {
                        "control-2-ru2": {
                            "ipv6": "2001:db8::1",
                            "ipv4": "0.0.0.0",
                            "manufacturer": "Lenovo",
                            "role": "master",
                            "username": "USERNAME",
                            "password": "PASSWORD"
                        },
                        "compute-2-ru3": {
                            "ipv6": "2001:db8::2",
                            "ipv4": "0.0.0.0",
                            "manufacturer": "Lenovo",
                            "role": "worker",
                            "username": "USERNAME",
                            "password": "PASSWORD"
                        }
                    },
                    "rackInfo": {
                        "SerialNumber": "RACK_NUMBER",
                        "ibmMTM": "R42",
                        "rackGen": 2,
                        "storageType": "fdf"
                    }
                }
            }

    """
    # importing here to avoid circular imports
    from ocs_ci.ocs.ocp import OCP

    # Get cluster name from config
    cluster_name = config.ENV_DATA.get("cluster_name")
    log.info(f"Using cluster name: {cluster_name}")

    rack_dict = {}

    # Fetch rack IP mapping from GitHub
    rack_ip_mapping = {}
    try:
        # Get GitHub configuration from auth.yaml
        github_config = config.AUTH.get("ibm_hci", {})
        rack_config_url = github_config.get(
            "rack_config_url",
        )
        github_token = github_config.get("github_token")

        # Prepare headers with authentication token if available
        headers = {}
        if github_token:
            headers["Authorization"] = f"token {github_token}"
            log.info("Using GitHub personal access token for authentication")
        else:
            log.warning(
                "No GitHub token found in auth.yaml, attempting unauthenticated request"
            )

        response = requests.get(rack_config_url, headers=headers, timeout=30)
        response.raise_for_status()
        rack_config_data = response.json()

        # Build a mapping of rack_name to IP
        for key, value in rack_config_data.items():
            # Key format is "IP_RACKNAME", e.g., "10.0.0.0_L001"
            if "_" in key:
                ip_address = key.split("_")[0]
                rack_name = value.get("rack_name", "").upper()
                if rack_name:
                    rack_ip_mapping[rack_name] = ip_address
    except Exception as e:
        log.warning(f"Failed to fetch rack IP mapping from GitHub: {e}")

    # Get all configmaps in the fusion namespace
    cm_obj = OCP(kind=constants.CONFIGMAP, namespace=constants.FUSION_NAMESPACE)
    configmaps = cm_obj.get()

    # Filter configmaps that start with "kickstart-"
    for cm in configmaps.get("items", []):
        cm_name = cm.get("metadata", {}).get("name", "")

        if not cm_name.startswith("kickstart-"):
            continue

        # Extract rack serial number from configmap name (e.g., "kickstart-l001" -> "l001")
        rack_serial = cm_name.replace("kickstart-", "")

        # Get the data from the configmap
        cm_data = cm.get("data", {})

        # The configmap data is stored as a JSON string in a key
        # Find the key that contains the JSON data (usually the rack serial or similar)
        json_data = None
        for key, value in cm_data.items():
            try:
                json_data = json.loads(value)
                break
            except (json.JSONDecodeError, TypeError):
                continue

        if not json_data:
            log.warning(f"No valid JSON data found in configmap {cm_name}")
            continue

        # Initialize rack entry if not exists
        if rack_serial not in rack_dict:
            rack_dict[rack_serial] = {"nodes": {}, "rackInfo": {}}

        # Extract rack information
        rack_info = json_data.get("rackInfo", {})
        if rack_info:
            rack_dict[rack_serial]["rackInfo"] = {
                "ibmSerialNumber": rack_info.get("ibmSerialNumber"),
                "ibmMTM": rack_info.get("ibmMTM"),
                "serial": rack_info.get("serial"),
                "rackGen": rack_info.get("rackGen"),
                "storageType": rack_info.get("storageType"),
                "isfModel": rack_info.get("isfModel"),
                "ipStack": rack_info.get("ipStack"),
            }

            # Add rack IP from the mapping if available
            rack_serial_upper = rack_serial.upper()
            if rack_serial_upper in rack_ip_mapping:
                rack_dict[rack_serial]["rackInfo"]["rackIP"] = rack_ip_mapping[
                    rack_serial_upper
                ]

        # Extract compute node information
        compute_nodes = json_data.get("computeNodeIntegratedManagementModules", [])

        # Get all nodes from the cluster to determine roles
        node_obj = OCP(kind=constants.NODE)
        all_nodes = node_obj.get()

        for node in compute_nodes:
            ocp_role = node.get("OCPRole")
            ipv6 = node.get("ipv6")
            ipv4 = node.get("ipv4")
            manufacturer = node.get("manufacturer")
            secret_name = node.get("secretName")

            if ocp_role and (ipv6 or ipv4) and manufacturer:
                # Find the actual node in the cluster by matching the OCPRole name
                role = "unknown"
                for k8s_node in all_nodes.get("items", []):
                    node_name = k8s_node.get("metadata", {}).get("name", "")
                    # Check if the OCPRole matches the beginning of the node name
                    if node_name.startswith(ocp_role):
                        # Get the role from node labels
                        labels = k8s_node.get("metadata", {}).get("labels", {})
                        # Check for master/control-plane role
                        if (
                            labels.get("node-role.kubernetes.io/master") == ""
                            or labels.get("node-role.kubernetes.io/control-plane") == ""
                        ):
                            role = "master"
                        # Check for worker role
                        elif labels.get("node-role.kubernetes.io/worker") == "":
                            role = "worker"
                        else:
                            # If no standard role found, try to get any role from labels
                            for label_key in labels:
                                if label_key.startswith("node-role.kubernetes.io/"):
                                    role = label_key.replace(
                                        "node-role.kubernetes.io/", ""
                                    )
                                    break
                        break

                # Initialize node entry with both IPv6 and IPv4
                node_entry = {
                    "ipv6": ipv6,
                    "ipv4": ipv4,
                    "manufacturer": manufacturer,
                    "role": role,
                }

                # Fetch credentials from the node secret if secret_name is available
                if secret_name:
                    try:
                        secret_obj = OCP(
                            kind=constants.SECRET,
                            namespace=constants.FUSION_NAMESPACE,
                            resource_name=secret_name,
                        )
                        secret_data = secret_obj.get()

                        if not secret_data:
                            log.error(
                                f"Failed to retrieve secret {secret_name} for node {ocp_role}: "
                                "Secret data is empty"
                            )
                            raise ValueError(f"Empty secret data for {secret_name}")

                        data = secret_data.get("data", {})

                        # Verify required fields exist
                        if (
                            "isfmgmtUserName" not in data
                            or "isfmgmtUserPasswrd" not in data
                        ):
                            log.error(
                                f"Secret {secret_name} for node {ocp_role} is missing required fields: "
                                f"isfmgmtUserName={'present' if 'isfmgmtUserName' in data else 'MISSING'}, "
                                f"isfmgmtUserPasswrd={'present' if 'isfmgmtUserPasswrd' in data else 'MISSING'}"
                            )
                            raise KeyError(
                                f"Secret {secret_name} missing required credential fields"
                            )

                        username_encoded = data.get("isfmgmtUserName")
                        password_encoded = data.get("isfmgmtUserPasswrd")

                        # Decode from base64 with error handling
                        try:
                            username = base64.b64decode(username_encoded).decode(
                                "utf-8"
                            )
                            password = base64.b64decode(password_encoded).decode(
                                "utf-8"
                            )
                        except (binascii.Error, UnicodeDecodeError) as decode_err:
                            log.error(
                                f"Failed to decode credentials from secret {secret_name} "
                                f"for node {ocp_role}: {decode_err}"
                            )
                            raise ValueError(
                                f"Invalid base64 encoding in secret {secret_name}"
                            ) from decode_err

                        node_entry["username"] = username
                        node_entry["password"] = password

                    except Exception as e:
                        log.error(
                            f"Failed to fetch/decode secret {secret_name} for node {ocp_role}: {e}"
                        )
                        # Re-raise to fail fast instead of continuing with missing credentials
                        raise

                rack_dict[rack_serial]["nodes"][ocp_role] = node_entry

    # Save rack_dict to JSON file with cluster name
    from pathlib import Path
    from datetime import datetime

    # Create directory if it doesn't exist
    rack_dir = Path(constants.IBM_HCI_RACK_DIR)
    rack_dir.mkdir(parents=True, exist_ok=True)

    # Define file path using cluster name
    file_path = rack_dir / f"{cluster_name}.json"

    # Create backup if file already exists
    if file_path.exists():
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_path = rack_dir / f"{cluster_name}_backup_{timestamp}.json"
        shutil.copy2(file_path, backup_path)
        # Set restrictive permissions on backup (owner read/write only)
        backup_path.chmod(0o600)
        log.info(f"Created backup of existing file: {backup_path}")

    # Write to JSON file with restrictive permissions
    # Create file with owner-only read/write permissions
    import os

    fd = os.open(file_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(rack_dict, f, indent=2)
    log.info(f"Rack details saved to {file_path} with restrictive permissions (0o600)")

    # Verify BMC connectivity for every node via ping from the MGem.
    # Any rackIP corrections discovered are applied to rack_dict and persisted
    # back to the primary JSON file before the backup is written, so the backup
    # always reflects the final corrected rackIP values.
    if not config.ENV_DATA.get("skip_bmc_verification"):
        rack_dict = _verify_bmc_connectivity_rack(
            rack_dict=rack_dict,
            file_path=str(file_path),
        )

    # Save a timestamped backup copy in home directory — written after ping
    # verification so the backup contains any corrected rackIP values.
    try:
        home_dir = Path.home()
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        home_backup_path = home_dir / f"{cluster_name}_rack_backup_{timestamp}.json"

        # Write backup to home directory with restrictive permissions
        fd_backup = os.open(
            home_backup_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600
        )
        with os.fdopen(fd_backup, "w") as f_backup:
            json.dump(rack_dict, f_backup, indent=2)
        log.info(f"Backup copy saved to home directory: {home_backup_path}")
    except Exception as e:
        log.warning(f"Failed to create backup in home directory: {e}")

    # Log summary without exposing credentials
    num_racks = len(rack_dict)
    total_nodes = sum(
        len(rack_data.get("nodes", {})) for rack_data in rack_dict.values()
    )
    log.info(
        f"Rack details summary: {num_racks} rack(s), {total_nodes} node(s) configured. "
        f"File location: {file_path}"
    )

    return rack_dict


def _verify_bmc_connectivity_rack(rack_dict, file_path):
    """
    Ping every node BMC IP (IPv6 then IPv4) from its rack's MGem (SSH hop host)
    and verify reachability.  Any rackIP corrections are applied in-place and
    persisted back to ``file_path``.

    Multi-AZ clusters have one MGem (rackIP) per rack.  If a node's BMC is not
    reachable from its own rack's MGem, every other rack's MGem is tried.  The
    first MGem that responds is recorded as the working rackIP for that rack
    (and propagated to every other rack that shared the same broken rackIP).

    Args:
        rack_dict (dict): Rack details as returned by genereate_cred_file_rack.
        file_path (str): Path to the JSON file — rackIP corrections are written
            back here so the on-disk file stays consistent.

    Returns:
        dict: rack_dict with any rackIP corrections applied.

    Raises:
        NodeBMCUnreachableError: If any node has no reachable BMC IP from any MGem.
    """
    import ipaddress
    from paramiko import SSHClient, AutoAddPolicy
    from ocs_ci.framework import config

    rack_ssh_username = config.AUTH.get("ibm_hci", {}).get("rack_ssh_username")
    rack_ssh_password = config.AUTH.get("ibm_hci", {}).get("rack_ssh_password")

    def _ssh_ping(rack_ip, node_ip):
        """Return True if node_ip responds to a ping executed on rack_ip via SSH."""
        if not node_ip:
            return False
        try:
            addr = ipaddress.ip_address(node_ip)
        except ValueError:
            log.debug(f"_ssh_ping: invalid IP '{node_ip}', skipping")
            return False
        cmd = (
            f"ping -6 -c 1 -W 5 {node_ip}"
            if addr.version == 6
            else f"ping -c 1 -W 5 {node_ip}"
        )
        ssh = SSHClient()
        ssh.set_missing_host_key_policy(AutoAddPolicy())
        try:
            ssh.connect(
                rack_ip,
                username=rack_ssh_username,
                password=rack_ssh_password,
                timeout=30,
            )
            _, stdout, _ = ssh.exec_command(cmd)
            return stdout.channel.recv_exit_status() == 0
        except Exception as e:
            log.debug(f"SSH ping from MGem {rack_ip} to {node_ip} failed: {e}")
            return False
        finally:
            ssh.close()

    # Collect all rackIP values available across all racks
    all_rack_ips = {
        serial: data.get("rackInfo", {}).get("rackIP")
        for serial, data in rack_dict.items()
        if data.get("rackInfo", {}).get("rackIP")
    }

    unreachable = []
    rackip_fixes = {}

    for rack_serial, rack_data in rack_dict.items():
        rack_ip = rack_data.get("rackInfo", {}).get("rackIP")
        if not rack_ip:
            log.warning(f"Rack {rack_serial} has no rackIP, skipping BMC ping check")
            continue

        for node_role, node_info in rack_data.get("nodes", {}).items():
            ipv6 = node_info.get("ipv6")
            ipv4 = node_info.get("ipv4")
            node_label = f"{node_role}.{rack_serial}"

            if not ipv6 and not ipv4:
                log.warning(f"No BMC IP configured for {node_label}, skipping ping")
                continue

            bmc_ips = [(t, ip) for t, ip in [("IPv6", ipv6), ("IPv4", ipv4)] if ip]
            mgem_candidates = [rack_ip] + [
                ip
                for s, ip in all_rack_ips.items()
                if s != rack_serial and ip != rack_ip
            ]

            log.info(
                f"Verifying BMC connectivity for {node_label} "
                f"(trying {len(mgem_candidates)} MGem(s))"
            )

            working_mgem = None
            for mgem_ip in mgem_candidates:
                for ip_type, bmc_ip in bmc_ips:
                    log.info(
                        f"Pinging BMC {ip_type} ({bmc_ip}) for {node_label} from MGem {mgem_ip}"
                    )
                    if _ssh_ping(mgem_ip, bmc_ip):
                        log.info(
                            f"BMC {ip_type} ({bmc_ip}) reachable for {node_label} via MGem {mgem_ip}"
                        )
                        working_mgem = mgem_ip
                        break
                    else:
                        log.warning(
                            f"BMC {ip_type} ({bmc_ip}) not reachable for {node_label} from MGem {mgem_ip}"
                        )
                if working_mgem:
                    break

            if working_mgem is None:
                unreachable.append(node_label)
                continue

            if working_mgem != rack_ip:
                log.warning(
                    f"rack {rack_serial} rackIP {rack_ip} could not reach "
                    f"{node_label}; updating to working MGem {working_mgem}"
                )
                rackip_fixes[rack_ip] = working_mgem

    # Apply rackIP corrections and persist to disk
    if rackip_fixes:
        for serial, rack_data in rack_dict.items():
            current_ip = rack_data.get("rackInfo", {}).get("rackIP")
            if current_ip in rackip_fixes:
                new_ip = rackip_fixes[current_ip]
                rack_data["rackInfo"]["rackIP"] = new_ip
                log.info(f"Updated rackIP for rack {serial}: {current_ip} -> {new_ip}")
        fd = os.open(file_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(rack_dict, f, indent=2)
        log.info(f"Persisted rackIP corrections to {file_path}")

    if unreachable:
        from ocs_ci.ocs.exceptions import NodeBMCUnreachableError

        raise NodeBMCUnreachableError(
            f"BMC unreachable for the following nodes (tried all MGems, "
            f"no IPv6 or IPv4 responded to ping): {unreachable}"
        )

    log.info("BMC connectivity verified for all nodes")
    return rack_dict


def auto_configure_acm():
    """
    Auto-configure ACM as released or unreleased based on OCP version
    If explicitly configured by user, skips auto-configuration.
    Uses OCP version mappings with safe defaults (unreleased) for unknown versions.
    """
    # If explicitly configured by user, skip auto-configuration
    if config.ENV_DATA.get("acm_hub_unreleased") is not None:
        log.info(
            f"ACM explicitly configured: acm_hub_unreleased={config.ENV_DATA['acm_hub_unreleased']}"
        )
        return
    # Get OCP version
    ocp_version = version_module.get_semantic_ocp_version_from_config()
    # Look up in mapping, default to True (unreleased) for unknown versions
    acm_unreleased = defaults.ocp_to_acm_unreleased_mapping.get(f"{ocp_version}", True)
    config.ENV_DATA["acm_hub_unreleased"] = acm_unreleased
    if f"{ocp_version}" in defaults.ocp_to_acm_unreleased_mapping:
        log.info(
            f"OCP {ocp_version} → ACM: {'UNRELEASED' if acm_unreleased else 'RELEASED'}"
        )
    else:
        log.info(f"OCP {ocp_version} not in mapping → ACM: UNRELEASED (safe default)")


def auto_configure_submariner():
    """
    Auto-configure Submariner as released or unreleased based on OCP version.
    If explicitly configured by user, skips auto-configuration.
    Uses OCP version mappings with safe defaults (unreleased) for unknown versions.
    """
    # Set submariner_source default if not provided by user
    if config.ENV_DATA.get("submariner_source") is None:
        config.ENV_DATA["submariner_source"] = "downstream"
        log.info("Submariner source not specified, defaulting to: downstream")

    # If explicitly configured by user, skip auto-configuration
    if config.ENV_DATA.get("submariner_release_type") is not None:
        log.info(
            f"Submariner explicitly configured: release_type={config.ENV_DATA['submariner_release_type']}"
        )
        return
    # Get OCP version
    ocp_version = version_module.get_semantic_ocp_version_from_config()
    # Look up in mapping, default to True (unreleased) for unknown versions
    submariner_unreleased = defaults.ocp_to_submariner_unreleased_mapping.get(
        f"{ocp_version}", True
    )
    config.ENV_DATA["submariner_release_type"] = (
        "unreleased" if submariner_unreleased else "released"
    )

    if f"{ocp_version}" in defaults.ocp_to_submariner_unreleased_mapping:
        log.info(
            f"OCP {ocp_version} → Submariner: {'UNRELEASED' if submariner_unreleased else 'RELEASED'}"
        )
    else:
        log.info(
            f"OCP {ocp_version} not in mapping → Submariner: UNRELEASED (safe default)"
        )
