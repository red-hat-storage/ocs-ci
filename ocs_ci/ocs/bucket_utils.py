"""
Helper functions file for working with object buckets
"""

import base64
import hashlib
import json
import logging
import os
import shlex
import time
from string import Template

from subprocess import TimeoutExpired

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import boto3
from botocore.handlers import disable_signing
import botocore.exceptions as boto3exception

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.s3_batch_deleter import S3BatchDeleter
from ocs_ci.utility import templating
from ocs_ci.utility.retry import retry
from ocs_ci.utility.ssl_certs import get_root_ca_cert
from ocs_ci.utility.utils import (
    TimeoutSampler,
    run_cmd,
    exec_nb_db_query,
    exec_cmd,
)
from ocs_ci.helpers.helpers import create_resource, remove_port_from_url
from ocs_ci.ocs.resources.pod import (
    get_pods_having_label,
    Pod,
)
from ocs_ci.utility import version
from ocs_ci.utility.prometheus import PrometheusAPI

logger = logging.getLogger(__name__)

# The noobaa CLI waits for the backingstore to become healthy by itself. It only needs
# to stay alive long enough to create the CR, so cap its share of the create timeout
PV_BACKINGSTORE_CLI_CREATE_TIMEOUT = 120


def craft_s3_command(
    cmd, mcg_obj=None, api=False, signed_request_creds=None, max_attempts=8
):
    """
    Crafts the AWS CLI S3 command including the
    login credentials and command to be ran

    Args:
        mcg_obj: An MCG class instance
        cmd: The AWSCLI command to run
        api: True if the call is for s3api, false if s3
        signed_request_creds: a dictionary containing AWS S3 creds for a signed request
        max_attempts: The maximum number of AWSCLI retry attempts
                     max_attempts=8 means a maximum of one minute
                     additional waiting time in case of failure

    Returns:
        str: The crafted command, ready to be executed on the pod

    """
    api = "api" if api else ""
    # TODO(fbalak): generate correct ssl certificate for multicluster scenarios that use external endpoint
    no_ssl = (
        "--no-verify-ssl"
        if (
            (signed_request_creds and signed_request_creds.get("ssl") is False)
            or (mcg_obj and getattr(mcg_obj, "ssl", None) is False)
            or (
                config.multicluster
                and not config.DEPLOYMENT.get("use_custom_ingress_ssl_cert")
            )
        )
        else ""
    )
    if mcg_obj:
        if mcg_obj.region:
            region = f"AWS_DEFAULT_REGION={mcg_obj.region} "
        else:
            region = ""
        base_command = (
            f'sh -c "AWS_CA_BUNDLE={constants.AWSCLI_CA_BUNDLE_PATH} '
            f"AWS_ACCESS_KEY_ID={mcg_obj.access_key_id} "
            f"AWS_SECRET_ACCESS_KEY={mcg_obj.access_key} "
            f"AWS_MAX_ATTEMPTS={max_attempts} "
            f"{region}"
            f"aws s3{api} "
            f"--endpoint={mcg_obj.s3_internal_endpoint} "
            f"{no_ssl} "
        )
        string_wrapper = '"'
    elif signed_request_creds:
        if signed_request_creds.get("region"):
            region = f'AWS_DEFAULT_REGION={signed_request_creds.get("region")} '
        else:
            region = ""
        base_command = (
            f'sh -c "AWS_ACCESS_KEY_ID={signed_request_creds.get("access_key_id")} '
            f'AWS_SECRET_ACCESS_KEY={signed_request_creds.get("access_key")} '
            f"AWS_MAX_ATTEMPTS={max_attempts} "
            f'region={signed_request_creds.get("region")} '
            f"aws s3{api} "
            f'--endpoint={signed_request_creds.get("endpoint")} '
            f"{no_ssl} "
        )
        string_wrapper = '"'
    else:
        base_command = f"aws s3{api} --no-sign-request "
        string_wrapper = ""

    return f"{base_command}{cmd}{string_wrapper}"


def craft_sts_command(cmd, mcg_obj=None, signed_request_creds=None):
    """
    Crafts the AWS CLI STS command including the
    login credentials and command to be ran

    Args:
        cmd: The AWSCLI STS command to run
        mcg_obj: An MCG class instance
        signed_request_creds: a dictionary containing AWS S3 creds for a signed request

    Returns:
        str: The crafted command, ready to be executed on the pod

    """

    no_ssl = (
        "--no-verify-ssl"
        if signed_request_creds and signed_request_creds.get("ssl") is False
        else ""
    )
    if mcg_obj:
        if mcg_obj.region:
            region = f"AWS_DEFAULT_REGION={mcg_obj.region} "
        else:
            region = ""
        base_command = (
            f'sh -c "AWS_CA_BUNDLE={constants.SERVICE_CA_CRT_AWSCLI_PATH} '
            f"AWS_ACCESS_KEY_ID={mcg_obj.access_key_id} "
            f"AWS_SECRET_ACCESS_KEY={mcg_obj.access_key} "
            f"{region}"
            f"aws sts "
            f"--endpoint={mcg_obj.sts_internal_endpoint} "
        )
        string_wrapper = '"'
    elif signed_request_creds:
        if signed_request_creds.get("region"):
            region = f'AWS_DEFAULT_REGION={signed_request_creds.get("region")} '
        else:
            region = ""
        base_command = (
            f'sh -c "AWS_ACCESS_KEY_ID={signed_request_creds.get("access_key_id")} '
            f'AWS_SECRET_ACCESS_KEY={signed_request_creds.get("access_key")} '
            f"{region}"
            f"aws sts "
            f'--endpoint={signed_request_creds.get("endpoint")} '
            f"{no_ssl} "
        )
        string_wrapper = '"'
    else:
        base_command = "aws sts --no-sign-request "
        string_wrapper = ""

    return f"{base_command}{cmd}{string_wrapper}"


def craft_s3cmd_command(cmd, mcg_obj=None, signed_request_creds=None):
    """
    Crafts the S3cmd CLI command including the
    login credentials amd command to be ran

    Args:
        mcg_obj: An MCG class instance
        cmd: The s3cmd command to run
        signed_request_creds: a dictionary containing S3 creds for a signed request

    Returns:
        str: The crafted command, ready to be executed on the pod

    """
    no_ssl = "--no-ssl"

    if mcg_obj:
        signed_request_creds = {
            "access_key_id": mcg_obj.access_key_id,
            "access_key": mcg_obj.access_key,
            "endpoint": mcg_obj.s3_endpoint,
            "region": mcg_obj.region,
        }

    if signed_request_creds:
        access_key_id = signed_request_creds.get("access_key_id")
        access_key = signed_request_creds.get("access_key")
        endpoint = signed_request_creds.get("endpoint")
        region = signed_request_creds.get("region")

        # s3cmd doesn't support port suffix under host
        endpoint = remove_port_from_url(endpoint)

        base_command = (
            "s3cmd "
            f"--access_key={access_key_id} "
            f"--secret_key={access_key} "
            f"--host={endpoint} "
            f"--host-bucket={endpoint} "
            f"{no_ssl} "
        )
        base_command += f"--region={region} " if region else ""

    else:
        base_command = f"s3cmd {no_ssl}"
    return f"{base_command}{cmd}"


def verify_s3_object_integrity(
    original_object_path, result_object_path, awscli_pod, result_pod=None
):
    """
    Verifies checksum between original object and result object on an awscli pod

    Args:
        original_object_path (str): The Object that is uploaded to the s3 bucket
        result_object_path (str):  The Object that is downloaded from the s3 bucket
        awscli_pod (pod): A pod running the AWSCLI tools

    Returns:
        bool: True if checksum matches, False otherwise

    """
    if result_pod:
        origin_md5 = shlex.split(
            awscli_pod.exec_cmd_on_pod(command=f"md5sum {original_object_path}")
        )
        result_md5 = shlex.split(
            result_pod.exec_cmd_on_pod(command=f"md5sum {result_object_path}")
        )
        md5sum = origin_md5 + result_md5
    else:
        md5sum = shlex.split(
            awscli_pod.exec_cmd_on_pod(
                command=f"md5sum {original_object_path} {result_object_path}"
            )
        )
    try:
        logger.info(
            f"\nMD5 of {md5sum[1]}: {md5sum[0]} \nMD5 of {md5sum[3]}: {md5sum[2]}"
        )
    except IndexError as e:
        logger.error(f"Failed to parse md5sum output: {md5sum}")
        raise e
    if md5sum[0] == md5sum[2]:
        logger.info(
            f"Passed: MD5 comparison for {original_object_path} and {result_object_path}"
        )
        return True
    else:
        logger.error(
            f"Failed: MD5 comparison of {original_object_path} and {result_object_path} - "
            f"{md5sum[0]} ≠ {md5sum[2]}"
        )
        return False


def retrieve_test_objects_to_pod(podobj, target_dir):
    """
    Downloads all the test objects to a given directory in a given pod.

    Args:
        podobj (OCS): The pod object to download the objects to
        target_dir:  The fully qualified path of the download target folder

    Returns:
        list: A list of the downloaded objects' names

    """
    sync_object_directory(podobj, f"s3://{constants.TEST_FILES_BUCKET}", target_dir)
    downloaded_objects = podobj.exec_cmd_on_pod(f"ls -A1 {target_dir}").split(" ")
    logger.info(f"Downloaded objects: {downloaded_objects}")
    return downloaded_objects


def check_objects_in_bucket(bucket_name, objects_list, mcg_obj, s3pod, timeout=60):
    """
    Checks object list present in bucket and compare it with uploaded object Lists
    """

    def _check_objects_in_bucket(bucket_name, objects_list, mcg_obj, s3pod):
        obj_list = list_objects_from_bucket(
            s3pod,
            f"s3://{bucket_name}",
            s3_obj=mcg_obj,
        )
        if set(objects_list).issubset(obj_list):
            logger.info(f"Object list {obj_list}")
            return True
        else:
            return False

    try:
        return any(
            result
            for result in TimeoutSampler(
                timeout,
                10,
                _check_objects_in_bucket,
                bucket_name,
                objects_list,
                mcg_obj,
                s3pod,
            )
        )
    except TimeoutExpiredError:
        logger.error("Objects are not synced within the time limit.")
        return False


def retrieve_anon_s3_resource():
    """
    Returns an anonymous boto3 S3 resource by creating one and disabling signing

    Disabling signing isn't documented anywhere, and this solution is based on
    a comment by an AWS developer:
    https://github.com/boto/boto3/issues/134#issuecomment-116766812

    Returns:
        boto3.resource(): An anonymous S3 resource

    """
    anon_s3_resource = boto3.resource("s3")
    anon_s3_resource.meta.client.meta.events.register(
        "choose-signer.s3.*", disable_signing
    )
    return anon_s3_resource


def list_objects_from_bucket(
    pod_obj,
    target,
    prefix=None,
    s3_obj=None,
    signed_request_creds=None,
    timeout=600,
    recursive=False,
    **kwargs,
):
    """
    Lists objects in a bucket using s3 ls command

    Args:
        pod_obj (Pod): Pod object that is used to perform copy operation
        target (str): target bucket
        prefix (str, optional): Prefix to perform the list operation on
        s3_obj (MCG, optional): The MCG object to use in case the target or source
        signed_request_creds (dictionary, optional): the access_key, secret_key,
            endpoint and region to use when willing to send signed aws s3 requests
        timeout (int): timeout for the exec_oc_cmd
        recursive (bool): If true, list objects recursively using the --recursive option

    Returns:
        List of objects in a bucket
    """

    if prefix:
        retrieve_cmd = f"ls {target}/{prefix}"
    else:
        retrieve_cmd = f"ls {target}"
    if recursive:
        retrieve_cmd += " --recursive"

    if s3_obj:
        secrets = [s3_obj.access_key_id, s3_obj.access_key, s3_obj.s3_internal_endpoint]
    elif signed_request_creds:
        secrets = [
            signed_request_creds.get("access_key_id"),
            signed_request_creds.get("access_key"),
            signed_request_creds.get("endpoint"),
        ]
    else:
        secrets = None
    cmd_output = pod_obj.exec_cmd_on_pod(
        command=craft_s3_command(
            retrieve_cmd, s3_obj, signed_request_creds=signed_request_creds
        ),
        out_yaml_format=False,
        secrets=secrets,
        timeout=timeout,
        **kwargs,
    )

    obj_list = []
    try:
        obj_list = [row.split()[3] for row in cmd_output.splitlines()]
    except Exception:
        logger.warn(f"Failed to parse output of {retrieve_cmd} command: {cmd_output}")
    return obj_list


def copy_objects(
    podobj,
    src_obj,
    target,
    s3_obj=None,
    signed_request_creds=None,
    recursive=False,
    timeout=600,
    **kwargs,
):
    """
    Copies a object onto a bucket using s3 cp command

    Args:
        podobj: Pod object that is used to perform copy operation
        src_obj: full path to object
        target: target bucket
        s3_obj: obc/mcg object
        recursive: On true, copy directories and their contents/files. False otherwise
        timeout: timeout for the exec_oc_cmd, defaults to 600 seconds

    Returns:
        None
    """

    logger.info(f"Copying object {src_obj} to {target}")
    no_ssl = (
        "--no-verify-ssl"
        if (signed_request_creds and signed_request_creds.get("ssl")) is False
        else ""
    )
    if recursive:
        retrieve_cmd = f"cp {src_obj} {target} --recursive {no_ssl}"
    else:
        retrieve_cmd = f"cp {src_obj} {target} {no_ssl}"
    if s3_obj:
        secrets = [s3_obj.access_key_id, s3_obj.access_key, s3_obj.s3_internal_endpoint]
    elif signed_request_creds:
        secrets = [
            signed_request_creds.get("access_key_id"),
            signed_request_creds.get("access_key"),
            signed_request_creds.get("endpoint"),
        ]
    else:
        secrets = None
    podobj.exec_cmd_on_pod(
        command=craft_s3_command(
            retrieve_cmd, s3_obj, signed_request_creds=signed_request_creds
        ),
        out_yaml_format=False,
        secrets=secrets,
        timeout=timeout,
        **kwargs,
    )


def copy_random_individual_objects(
    podobj, file_dir, target, amount, pattern="test-obj-", s3_obj=None, **kwargs
):
    """
    Generates random objects and then copies them individually one after the other

    podobj: Pod object used to perform the operation
    file_dir: file directory name where the generated objects are placed
    pattern: pattern to follow for objects naming
    target: target bucket name
    amount: number of objects to generate
    s3_obj: MCG/OBC object

    Returns:
        None
    """
    logger.info(f"create objects in {file_dir}")
    podobj.exec_cmd_on_pod(f"mkdir -p {file_dir}")
    object_files = write_random_objects_in_pod(
        podobj, pattern=pattern, file_dir=file_dir, amount=amount
    )
    objects_to_upload = [obj for obj in object_files]
    for obj in objects_to_upload:
        src_obj = f"{file_dir}/{obj}"
        copy_objects(podobj, src_obj, target, s3_obj, **kwargs)
        logger.info(f"Copied {src_obj}")


def upload_objects_with_javasdk(javas3_pod, s3_obj, bucket_name, is_multipart=False):
    """
    Performs upload operation using java s3 pod

    Args:
        javas3_pod: java s3 sdk pod session
        s3_obj: MCG object
        bucket_name: bucket on which objects are uploaded
        is_multipart: By default False, set to True if you want
                      to perform multipart upload
    Returns:
          Output of the command execution

    """

    access_key = s3_obj.access_key_id
    secret_key = s3_obj.access_key
    endpoint = s3_obj.s3_internal_endpoint

    # compile the src code
    javas3_pod.exec_cmd_on_pod(
        command="mvn clean compile -Dmaven.repo.local=/app/s3test/.m2/repository",
        out_yaml_format=False,
    )

    # execute the upload application
    command = (
        "mvn -Dmaven.repo.local=/app/s3test/.m2/repository "
        + 'exec:java -Dexec.mainClass=amazons3.s3test.ChunkedUploadApplication -Dexec.args="'
        + f"{endpoint} {access_key} {secret_key} {bucket_name} {is_multipart}"
        + '" -Dmaven.test.skip=true package'
    )
    return javas3_pod.exec_cmd_on_pod(command=command, out_yaml_format=False)


def sync_object_directory(
    podobj,
    src,
    target,
    s3_obj=None,
    signed_request_creds=None,
    **kwargs,
):
    """
    Syncs objects between a target and source directories

    Args:
        podobj (OCS): The pod on which to execute the commands and download the objects to
        src (str): Fully qualified object source path
        target (str): Fully qualified object target path
        s3_obj (MCG, optional): The MCG object to use in case the target or source
                                 are in an MCG
        signed_request_creds (dictionary, optional): the access_key, secret_key,
            endpoint and region to use when willing to send signed aws s3 requests

    """
    logger.info(f"Syncing all objects and directories from {src} to {target}")
    retrieve_cmd = f"sync {src} {target}"
    if s3_obj:
        secrets = [s3_obj.access_key_id, s3_obj.access_key, s3_obj.s3_internal_endpoint]
    elif signed_request_creds:
        secrets = [
            signed_request_creds.get("access_key_id"),
            signed_request_creds.get("access_key"),
            signed_request_creds.get("endpoint"),
        ]
    else:
        secrets = None
    podobj.exec_cmd_on_pod(
        command=craft_s3_command(
            retrieve_cmd, s3_obj, signed_request_creds=signed_request_creds
        ),
        out_yaml_format=False,
        secrets=secrets,
        **kwargs,
    ), "Failed to sync objects"
    # Todo: check that all objects were synced successfully


def download_objects_using_s3cmd(
    podobj,
    src,
    target,
    s3_obj=None,
    recursive=False,
    signed_request_creds=None,
    **kwargs,
):
    """
    Download objects from bucket to target directories using s3cmd utility

    Args:
        podobj (OCS): The pod on which to execute the commands and download the objects to
        src (str): Fully qualified object source path
        target (str): Fully qualified object target path
        s3_obj (MCG, optional): The MCG object to use in case the target or source
                                 are in an MCG
        signed_request_creds (dictionary, optional): the access_key, secret_key,
            endpoint and region to use when willing to send signed aws s3 requests

    """
    logger.info(f"Download all objects from {src} to {target} using s3cmd utility")
    if recursive:
        retrieve_cmd = f"get --recursive {src} {target}"
    else:
        retrieve_cmd = f"get {src} {target}"
    if s3_obj:
        signed_request_creds = {
            "access_key_id": s3_obj.access_key_id,
            "access_key": s3_obj.access_key,
            "endpoint": s3_obj.s3_external_endpoint,
            "region": s3_obj.region,
        }
    podobj.exec_cmd_on_pod(
        command=craft_s3cmd_command(
            retrieve_cmd, signed_request_creds=signed_request_creds
        ),
        out_yaml_format=False,
        **kwargs,
    ), "Failed to download objects"


def rm_object_recursive(podobj, target, mcg_obj, option="", prefix=None, timeout=600):
    """
    Remove bucket objects with --recursive option

    Args:
        podobj  (OCS): The pod on which to execute the commands and download
                       the objects to
        target (str): Fully qualified bucket target path
        mcg_obj (MCG, optional): The MCG object to use in case the target or
                                 source are in an MCG
        option (str): Extra s3 remove command option

    """

    rm_command = (
        f"rm s3://{target} --recursive {option}"
        if prefix is None
        else f"rm s3://{target}/{prefix} --recursive {option}"
    )
    podobj.exec_cmd_on_pod(
        command=craft_s3_command(rm_command, mcg_obj),
        out_yaml_format=False,
        secrets=[
            mcg_obj.access_key_id,
            mcg_obj.access_key,
            mcg_obj.s3_internal_endpoint,
        ],
        timeout=timeout,
    )


def get_rgw_restart_counts():
    """
    Gets the restart count of the RGW pods

    Returns:
        list: restart counts of RGW pods

    """
    # Internal import in order to avoid circular import
    from ocs_ci.ocs.resources.pod import get_rgw_pods

    rgw_pods = get_rgw_pods()
    return [rgw_pod.restart_count for rgw_pod in rgw_pods]


def write_individual_s3_objects(
    mcg_obj, awscli_pod, bucket_factory, downloaded_files, target_dir, bucket_name=None
):
    """
    Writes objects one by one to an s3 bucket

    Args:
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials
        awscli_pod (pod): A pod running the AWSCLI tools
        bucket_factory: Calling this fixture creates a new bucket(s)
        downloaded_files (list): List of downloaded object keys
        target_dir (str): The fully qualified path of the download target folder
        bucket_name (str): Name of the bucket
            (default: none)

    """
    bucketname = bucket_name or bucket_factory(1)[0].name
    logger.info("Writing objects to bucket")
    for obj_name in downloaded_files:
        full_object_path = f"s3://{bucketname}/{obj_name}"
        copycommand = f"cp {target_dir}{obj_name} {full_object_path}"
        assert "Completed" in awscli_pod.exec_cmd_on_pod(
            command=craft_s3_command(copycommand, mcg_obj),
            out_yaml_format=False,
            secrets=[
                mcg_obj.access_key_id,
                mcg_obj.access_key,
                mcg_obj.s3_internal_endpoint,
            ],
        )


def upload_parts(
    mcg_obj, awscli_pod, bucketname, object_key, body_path, upload_id, uploaded_parts
):
    """
    Uploads individual parts to a bucket

    Args:
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials
        awscli_pod (pod): A pod running the AWSCLI tools
        bucketname (str): Name of the bucket to upload parts on
        object_key (list): Unique object Identifier
        body_path (str): Path of the directory on the aws pod which contains the parts to be uploaded
        upload_id (str): Multipart Upload-ID
        uploaded_parts (list): list containing the name of the parts to be uploaded

    Returns:
        list: List containing the ETag of the parts

    """
    parts = []
    secrets = [mcg_obj.access_key_id, mcg_obj.access_key, mcg_obj.s3_internal_endpoint]
    for count, part in enumerate(uploaded_parts, 1):
        upload_cmd = (
            f"upload-part --bucket {bucketname} --key {object_key}"
            f" --part-number {count} --body {body_path}/{part}"
            f" --upload-id {upload_id}"
        )
        # upload_cmd will return ETag, upload_id etc which is then split to get just the ETag
        part = (
            awscli_pod.exec_cmd_on_pod(
                command=craft_s3_command(upload_cmd, mcg_obj, api=True),
                out_yaml_format=False,
                secrets=secrets,
            )
            .split('"')[-3]
            .split("\\")[0]
        )
        parts.append({"PartNumber": count, "ETag": f'"{part}"'})
    return parts


def oc_create_aws_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with aws underlying storage using oc create command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": "aws-s3",
        "awsS3": {
            "targetBucket": uls_name,
            "region": region,
            "secret": {
                "name": cld_mgr.aws_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_aws_backingstore(mcg_obj, cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with aws underlying storage using noobaa cli command

    Args:
        mcg_obj (MCG): Used for execution for the NooBaa CLI command
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    region = region or "us-east-1"
    mcg_obj.exec_mcg_cmd(
        f"backingstore create aws-s3 {backingstore_name} "
        f"--secret-name {cld_mgr.aws_client.secret.name} "
        f"--target-bucket {uls_name} --region {region}",
        use_yes=True,
    )


def cli_create_aws_sts_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore of type aws-sts-s3 with aws underlying storage and the role-ARN

    Args:
        mcg_obj (MCG): Used for execution for the NooBaa CLI command
        cld_mgr (CloudManager): holds roleARN for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    region = region or "us-east-1"
    mcg_obj.exec_mcg_cmd(
        f"backingstore create aws-sts-s3 {backingstore_name} "
        f"--aws-sts-arn {cld_mgr.aws_sts_client.role_arn} "
        f"--target-bucket {uls_name} --region {region}",
        use_yes=True,
    )


def cli_create_azure_sts_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore of type azure-sts-blob using managed identity credentials

    Args:
        mcg_obj (MCG): Used for execution for the NooBaa CLI command
        cld_mgr (CloudManager): holds Azure STS credentials for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create azure-sts-blob {backingstore_name} "
        f"--target-blob-container {uls_name} "
        f"--tenant-id {cld_mgr.azure_sts_client.tenant_id} "
        f"--client-id {cld_mgr.azure_sts_client.client_id} "
        f"--account-name {cld_mgr.azure_sts_client.account_name}",
        use_yes=True,
    )


def cli_create_gcp_sts_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore of type google-cloud-storage-sts via the NooBaa
    CLI, passing the four WIF parameters inline so NooBaa auto-creates a new
    secret with external_account credentials.

    Args:
        mcg_obj (MCG): Used for execution for the NooBaa CLI command
        cld_mgr (CloudManager): holds GCP STS (WIF) credentials for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create google-cloud-storage-sts {backingstore_name} "
        f"--target-bucket {uls_name} "
        f"--project-number {cld_mgr.gcp_sts_client.project_number} "
        f"--pool-id {cld_mgr.gcp_sts_client.pool_id} "
        f"--provider-id {cld_mgr.gcp_sts_client.provider_id} "
        f"--service-account-email {cld_mgr.gcp_sts_client.service_account_email}",
        use_yes=True,
    )


def oc_create_azure_sts_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with Azure STS (managed identity) using oc create command

    Args:
        cld_mgr (CloudManager): holds Azure STS credentials for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": constants.BACKINGSTORE_TYPE_AZURE,
        "azureBlob": {
            "targetBlobContainer": uls_name,
            "clientId": cld_mgr.azure_sts_client.client_id,
            "secret": {
                "name": cld_mgr.azure_sts_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def oc_create_gcp_sts_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore of type google-cloud-storage-sts via oc apply,
    referencing the existing WIF secret from the default GCP STS backingstore

    Args:
        cld_mgr (CloudManager): holds GCP STS credentials for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    default_bs = OCP(
        kind="backingstore",
        namespace=namespace,
        resource_name=constants.DEFAULT_NOOBAA_BACKINGSTORE,
    ).get()
    secret_name = default_bs["spec"]["googleCloudStorage"]["secret"]["name"]
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = namespace
    bs_data["spec"] = {
        "type": constants.BACKINGSTORE_TYPE_GOOGLE,
        "googleCloudStorage": {
            "targetBucket": uls_name,
            "secret": {
                "name": secret_name,
                "namespace": namespace,
            },
        },
    }
    create_resource(**bs_data)


def oc_create_google_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with GCP underlying storage using oc create command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": constants.BACKINGSTORE_TYPE_GOOGLE,
        "googleCloudStorage": {
            "targetBucket": uls_name,
            "secret": {
                "name": cld_mgr.gcp_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_google_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore with GCP underlying storage using a NooBaa CLI command

    Args:
        mcg_obj (MCG): Used for execution for the NooBaa CLI command
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create google-cloud-storage {backingstore_name} "
        f"--private-key-json-file {constants.GOOGLE_CREDS_JSON_PATH} "
        f"--target-bucket {uls_name}",
        use_yes=True,
    )


def oc_create_azure_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with Azure underlying storage using oc create command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": constants.BACKINGSTORE_TYPE_AZURE,
        "azureBlob": {
            "targetBlobContainer": uls_name,
            "secret": {
                "name": cld_mgr.azure_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_azure_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore with aws underlying storage using noobaa cli command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create azure-blob {backingstore_name} "
        f"--account-key {cld_mgr.azure_client.credential} "
        f"--account-name {cld_mgr.azure_client.account_name} "
        f"--target-blob-container {uls_name}",
        use_yes=True,
    )


def oc_create_ibmcos_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with IBM COS underlying storage using oc create command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": "ibm-cos",
        "ibmCos": {
            "targetBucket": uls_name,
            "signatureVersion": "v2",
            "endpoint": constants.IBM_COS_GEO_ENDPOINT_TEMPLATE.format(
                cld_mgr.ibmcos_client.region.lower()
            ),
            "secret": {
                "name": cld_mgr.ibmcos_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_ibmcos_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new backingstore with IBM COS underlying storage using a NooBaa CLI command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create ibm-cos {backingstore_name} "
        f"--access-key {cld_mgr.ibmcos_client.access_key} "
        f"--secret-key {cld_mgr.ibmcos_client.secret_key} "
        f"""--endpoint {
            constants.IBM_COS_GEO_ENDPOINT_TEMPLATE.format(
                cld_mgr.ibmcos_client.region.lower()
            )
        } """
        f"--target-bucket {uls_name}",
        use_yes=True,
    )


def oc_create_rgw_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with RGW underlying storage using oc create command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """

    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": "s3-compatible",
        "s3Compatible": {
            "targetBucket": uls_name,
            "endpoint": cld_mgr.rgw_client.s3_internal_endpoint,
            "signatureVersion": "v2",
            "secret": {
                "name": cld_mgr.rgw_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_rgw_backingstore(mcg_obj, cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new backingstore with IBM COS underlying storage using a NooBaa CLI command

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): which region to create backingstore (should be the same as uls)

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create s3-compatible {backingstore_name} "
        f"--endpoint {cld_mgr.rgw_client.s3_internal_endpoint} "
        f"--access-key {cld_mgr.rgw_client.access_key} "
        f"--secret-key {cld_mgr.rgw_client.secret_key} "
        f"--target-bucket {uls_name}",
        use_yes=True,
    )


def oc_create_self_ref_mcg_backingstore(cld_mgr, backingstore_name, uls_name, region):
    """
    Create a new self-ref MCG backingstore using oc create command.
    Self-ref MCG is an S3-compatible store backed by an MCG's own
    bucket on the same cluster.

    Args:
        cld_mgr (CloudManager): holds secret for backingstore creation
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): unused, kept for interface compatibility

    """
    bs_data = templating.load_yaml(constants.MCG_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"] = {
        "type": "s3-compatible",
        "s3Compatible": {
            "targetBucket": uls_name,
            "endpoint": cld_mgr.self_ref_mcg_client.s3_internal_endpoint,
            "signatureVersion": "v4",
            "secret": {
                "name": cld_mgr.self_ref_mcg_client.secret.name,
                "namespace": bs_data["metadata"]["namespace"],
            },
        },
    }
    create_resource(**bs_data)


def cli_create_self_ref_mcg_backingstore(
    mcg_obj, cld_mgr, backingstore_name, uls_name, region
):
    """
    Create a new self-ref MCG backingstore using the NooBaa CLI.
    Self-ref MCG is an S3-compatible store backed by an MCG's own
    bucket on the same cluster.

    Args:
        mcg_obj (MCG): MCG object for executing CLI commands
        cld_mgr (CloudManager): holds self-ref MCG client credentials
        backingstore_name (str): backingstore name
        uls_name (str): underlying storage name
        region (str): unused, kept for interface compatibility

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create s3-compatible {backingstore_name} "
        f"--endpoint {cld_mgr.self_ref_mcg_client.s3_internal_endpoint} "
        f"--access-key {cld_mgr.self_ref_mcg_client.access_key} "
        f"--secret-key {cld_mgr.self_ref_mcg_client.secret_key} "
        f"--target-bucket {uls_name}",
        use_yes=True,
    )


def oc_create_pv_backingstore(
    backingstore_name,
    vol_num,
    size,
    storage_class,
    req_cpu=None,
    req_mem=None,
    lim_cpu=None,
    lim_mem=None,
):
    """
    Create a new backingstore with pv underlying storage using oc create command

    Args:
        backingstore_name (str): backingstore name
        vol_num (int): number of pv volumes
        size (int): each volume size in GB
        storage_class (str): which storage class to use
        req_cpu (str): requested cpu value for the agent pods
        req_mem (str): requested memory value for the agent pods
        lim_cpu (str): cpu limit for the agent pods
        lim_mem (str): memory limit for the agent pods

    """
    bs_data = templating.load_yaml(constants.PV_BACKINGSTORE_YAML)
    bs_data["metadata"]["name"] = backingstore_name
    bs_data["metadata"]["namespace"] = config.ENV_DATA["cluster_namespace"]
    bs_data["spec"]["pvPool"]["resources"]["requests"]["storage"] = str(size) + "Gi"
    bs_data["spec"]["pvPool"]["numVolumes"] = vol_num
    if storage_class:
        bs_data["spec"]["pvPool"]["storageClass"] = storage_class
    # spec.pvPool.resources is a VolumeResources: its cpu/memory keys override
    # the performance profile's pvPoolResources for the agent pods, while its
    # storage key sizes the PVC. requests.storage is always set above, which is
    # required - the noobaa admission webhook rejects a backingstore whose
    # volume size is unset or below the minimum.
    if req_cpu:
        bs_data["spec"]["pvPool"]["resources"]["requests"]["cpu"] = req_cpu
    if req_mem:
        bs_data["spec"]["pvPool"]["resources"]["requests"]["memory"] = req_mem
    if lim_cpu or lim_mem:
        limits = bs_data["spec"]["pvPool"]["resources"].setdefault("limits", {})
        if lim_cpu:
            limits["cpu"] = lim_cpu
        if lim_mem:
            limits["memory"] = lim_mem
    create_resource(**bs_data)
    wait_for_pv_backingstore(backingstore_name, config.ENV_DATA["cluster_namespace"])


def cli_create_pv_backingstore(
    mcg_obj,
    backingstore_name,
    vol_num,
    size,
    storage_class,
    req_cpu=None,
    req_mem=None,
    lim_cpu=None,
    lim_mem=None,
    timeout=600,
):
    """
    Create a new backingstore with pv underlying storage using noobaa cli command

    Args:
        backingstore_name (str): backingstore name
        vol_num (int): number of pv volumes
        size (int): each volume size in GB
        storage_class (str): which storage class to use
        req_cpu (str): requested cpu value
        req_mem (str): requested memory value
        lim_cpu (str): limit cpu value
        lim_mem (str): limit memory value
        timeout (int): total time to wait for the backingstore to become healthy

    """
    cmd = (
        f"backingstore create pv-pool {backingstore_name} --num-volumes "
        f"{vol_num} --pv-size-gb {size}"
    )
    if storage_class:
        cmd += f" --storage-class {storage_class}"
    if req_cpu:
        cmd += f" --request-cpu {req_cpu}"
    if req_mem:
        cmd += f" --request-memory {req_mem}"
    if lim_cpu:
        cmd += f" --limit-cpu {lim_cpu}"
    if lim_mem:
        cmd += f" --limit-memory {lim_mem}"

    # The noobaa CLI blocks until the backingstore is healthy, so on a slow cluster
    # the subprocess timeout kills it and raises an opaque TimeoutExpired even though
    # the backingstore CR itself was created. Keep the CLI on a short leash and let
    # wait_for_pv_backingstore decide whether the creation actually succeeded.
    cli_timeout = min(PV_BACKINGSTORE_CLI_CREATE_TIMEOUT, timeout // 2)
    try:
        mcg_obj.exec_mcg_cmd(cmd, timeout=cli_timeout)
    except TimeoutExpired:
        logger.warning(
            f"The noobaa CLI did not return within {cli_timeout} seconds while waiting "
            f"for backingstore {backingstore_name} to become healthy. Falling back to "
            "polling the backingstore CR."
        )
    wait_for_pv_backingstore(
        backingstore_name,
        config.ENV_DATA["cluster_namespace"],
        timeout=max(timeout - cli_timeout, 60),
    )


def wait_for_pv_backingstore(backingstore_name, namespace=None, timeout=360):
    """
    wait for existing pv backing store to reach OPTIMAL state

    Args:
        backingstore_name (str): backingstore name
        namespace (str): backing store's namespace
        timeout (int): time to wait for the backing store to become healthy

    """

    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    sample = TimeoutSampler(
        timeout=timeout,
        sleep=15,
        func=check_pv_backingstore_status,
        backingstore_name=backingstore_name,
        namespace=namespace,
    )
    if not sample.wait_for_func_status(result=True):
        raise TimeoutExpiredError(
            f"Backing Store {backingstore_name} never reached OPTIMAL state. "
            f"{get_pv_backingstore_unhealthy_reason(backingstore_name, namespace)}"
        )
    else:
        logger.info(f"Backing Store {backingstore_name} created successfully")


def get_pv_backingstore_unhealthy_reason(backingstore_name, namespace=None):
    """
    Collect why a pv backing store hasn't become healthy.

    Meant for enriching timeout messages, so it never raises - a failure to collect
    the details is reported in the returned string instead.

    Args:
        backingstore_name (str): backingstore name
        namespace (str): backing store's namespace

    Returns:
        str: The backing store phase and conditions, plus the phase and the
            scheduling reason of every pv pool pod that isn't running

    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    details = []
    try:
        status = (
            OCP(
                kind=constants.BACKINGSTORE,
                namespace=namespace,
                resource_name=backingstore_name,
            )
            .get()
            .get("status", {})
        )
        details.append(f"Backing store phase: {status.get('phase')}")
        for condition in status.get("conditions", []):
            details.append(
                f"condition {condition.get('type')}={condition.get('status')} "
                f"({condition.get('reason')}): {condition.get('message')}"
            )

        pods = OCP(kind=constants.POD, namespace=namespace).get(
            selector=f"pool={backingstore_name}"
        )["items"]
        for pod_data in pods:
            pod_status = pod_data.get("status", {})
            if pod_status.get("phase") == constants.STATUS_RUNNING:
                continue
            reasons = [
                f"{cond.get('reason')}: {cond.get('message')}"
                for cond in pod_status.get("conditions", [])
                if cond.get("reason")
            ]
            details.append(
                f"pod {pod_data['metadata']['name']} is "
                f"{pod_status.get('phase')} - {'; '.join(reasons) or 'no reason given'}"
            )
    except Exception as ex:
        details.append(f"Could not collect the backing store details: {ex}")
    return " | ".join(details)


def check_pv_backingstore_status(
    backingstore_name, namespace=None, desired_status=constants.HEALTHY_PV_BS
):
    """
    check if existing pv backing store is in OPTIMAL state

    Args:
        backingstore_name (str): backingstore name
        namespace (str): backing store's namespace
        desired_status (list): desired state for the backing store, if None is given then desired
        is the Healthy status

    Returns:
        bool: True if backing store is in the desired state

    """
    kubeconfig = config.RUN.get("kubeconfig")
    kubeconfig = f"--kubeconfig {kubeconfig}" if kubeconfig else ""
    namespace = namespace or config.ENV_DATA["cluster_namespace"]

    cmd = (
        f"oc get backingstore -n {namespace} {kubeconfig} {backingstore_name} "
        "-o=jsonpath='{.status.mode.modeCode}'"
    )
    res = run_cmd(cmd=cmd)
    return True if res in desired_status else False


@retry((AssertionError), tries=10, delay=10)
def check_pv_backingstore_type(
    backingstore_name=constants.DEFAULT_NOOBAA_BACKINGSTORE,
    namespace=config.ENV_DATA["cluster_namespace"],
):
    """
    check if existing pv backing store is in READY state

    Args:
        backingstore_name (str): backingstore name
        namespace (str): backing store's namespace

    Returns:
        backingstore_type: type of the backing store

    """
    kubeconfig = config.RUN.get("kubeconfig")
    kubeconfig = f"--kubeconfig {kubeconfig}" if kubeconfig else ""
    namespace = namespace or config.ENV_DATA["cluster_namespace"]

    cmd = (
        f"oc get backingstore -n {namespace} {kubeconfig} {backingstore_name} "
        "-o=jsonpath='{.status.phase}'"
    )
    res = exec_cmd(cmd=cmd, shell=True)
    if res.returncode != 0:
        logger.error(f"Failed to fetch backingstore details\n{res.stderr}")

    assert (
        res.stdout.decode() == constants.STATUS_READY
    ), f"output is {res.stdout.decode()}, it is not as expected"
    cmd = (
        f"oc get backingstore -n {namespace} {kubeconfig} {backingstore_name} "
        "-o=jsonpath='{.spec.type}'"
    )
    res = exec_cmd(cmd=cmd, shell=True)
    if res.returncode != 0:
        logger.error(f"Failed to fetch backingstore type\n{res.stderr}")
    return res.stdout.decode()


def create_multipart_upload(s3_obj, bucketname, object_key, **kwargs):
    """
    Initiates Multipart Upload

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket on which multipart upload to be initiated on
        object_key (str): Unique object Identifier
        **kwargs: Additional boto3 create_multipart_upload parameters, e.g.
            ChecksumAlgorithm="SHA512"

    Returns:
        str : Multipart Upload-ID

    """
    mpu = s3_obj.s3_client.create_multipart_upload(
        Bucket=bucketname, Key=object_key, **kwargs
    )
    upload_id = mpu["UploadId"]
    return upload_id


def list_multipart_upload(s3_obj, bucketname):
    """
    Lists the multipart upload details on a bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : Dictionary containing the multipart upload details

    """
    return s3_obj.s3_client.list_multipart_uploads(Bucket=bucketname)


def list_uploaded_parts(s3_obj, bucketname, object_key, upload_id):
    """
    Lists uploaded parts and their ETags

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        upload_id (str): Multipart Upload-ID

    Returns:
        dict : Dictionary containing the multipart upload details

    """
    return s3_obj.s3_client.list_parts(
        Bucket=bucketname, Key=object_key, UploadId=upload_id
    )


def complete_multipart_upload(s3_obj, bucketname, object_key, upload_id, parts):
    """
    Completes the Multipart Upload

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        upload_id (str): Multipart Upload-ID
        parts (list): List containing the uploaded parts which includes ETag and part number

    Returns:
        dict : Dictionary containing the completed multipart upload details

    """
    result = s3_obj.s3_client.complete_multipart_upload(
        Bucket=bucketname,
        Key=object_key,
        UploadId=upload_id,
        MultipartUpload={"Parts": parts},
    )
    return result


def abort_all_multipart_upload(s3_obj, bucketname, object_key):
    """
    Abort all Multipart Uploads for this Bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier

    Returns:
        list : List of aborted upload ids

    """
    multipart_list = s3_obj.s3_client.list_multipart_uploads(Bucket=bucketname)
    logger.info(f"Aborting{len(multipart_list)} uploads")
    if "Uploads" in multipart_list:
        return [
            s3_obj.s3_client.abort_multipart_upload(
                Bucket=bucketname, Key=object_key, UploadId=upload["UploadId"]
            )
            for upload in multipart_list["Uploads"]
        ]
    else:
        return None


def abort_multipart(s3_obj, bucketname, object_key, upload_id):
    """
    Aborts a Multipart Upload for this Bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        upload_id (str): Multipart Upload-ID

    Returns:
        str : aborted upload id

    """

    return s3_obj.s3_client.abort_multipart_upload(
        Bucket=bucketname, Key=object_key, UploadId=upload_id
    )


def put_bucket_policy(s3_obj, bucketname, policy):
    """
    Adds bucket policy to a bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        policy (str): Bucket policy in Json format

    Returns:
        dict : Bucket policy response

    """
    return s3_obj.s3_client.put_bucket_policy(Bucket=bucketname, Policy=policy)


def put_public_access_block_config(s3_obj, bucketname, public_access_block):
    """
    Adds public access block configuration to a bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        public_access_block (dict): Desired public access block configuration

    Returns:
        dict : Bucket public access block response

    """
    return s3_obj.s3_client.put_public_access_block(
        Bucket=bucketname, PublicAccessBlockConfiguration=public_access_block
    )


def get_public_access_block(s3_obj, bucketname):
    """
    Gets public access block configuration from a bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : Get Bucket public access block response

    """
    return s3_obj.s3_client.get_public_access_block(Bucket=bucketname)


def get_bucket_policy(s3_obj, bucketname):
    """
    Gets bucket policy from a bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : Get Bucket policy response

    """
    return s3_obj.s3_client.get_bucket_policy(Bucket=bucketname)


def delete_bucket_policy(s3_obj, bucketname):
    """
    Deletes bucket policy

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : Delete Bucket policy response

    """
    return s3_obj.s3_client.delete_bucket_policy(Bucket=bucketname)


def sha512_b64(data):
    """
    Compute the base64-encoded SHA512 digest of ``data``.

    S3 flexible-checksum headers (``x-amz-checksum-sha512``) carry the base64
    encoding of the raw binary digest, which is exactly the form S3 echoes back
    in ``ChecksumSHA512`` on PUT/HEAD/GetObjectAttributes responses.

    Args:
        data (bytes): The content to hash

    Returns:
        str: base64-encoded SHA512 digest

    """
    return base64.b64encode(hashlib.sha512(data).digest()).decode("ascii")


def composite_sha512_b64(part_digests):
    """
    Compute the S3 COMPOSITE object-level SHA512 checksum from the raw per-part
    digests.

    For a multipart upload created with ``ChecksumType=COMPOSITE`` (the default
    when a ChecksumAlgorithm is supplied), the object-level checksum is the
    checksum-of-checksums: SHA512 of the concatenation of the raw part digests,
    base64-encoded, with a ``-<number-of-parts>`` suffix.

    Args:
        part_digests (list): Ordered list of raw (bytes) SHA512 part digests

    Returns:
        str: base64-encoded composite digest with the ``-N`` part-count suffix

    """
    concatenated = b"".join(part_digests)
    digest = base64.b64encode(hashlib.sha512(concatenated).digest()).decode("ascii")
    return f"{digest}-{len(part_digests)}"


@retry(boto3exception.ClientError, tries=4, delay=15)
def s3_put_object(
    s3_obj,
    bucketname,
    object_key,
    data,
    content_type="",
    content_encoding="",
    **kwargs,
):
    """
    Simple Boto3 client based Put object

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        data (str): string content to write to a new S3 object
        content_type (str): Type of object data. eg: html, txt etc,
        content_encoding (str): Content encoding of the object data
        **kwargs: Additional boto3 put_object parameters, e.g.
            StorageClass="DEEP_ARCHIVE"

    Returns:
        dict : Put object response

    """
    return s3_obj.s3_client.put_object(
        Bucket=bucketname,
        Key=object_key,
        Body=data,
        ContentType=content_type,
        ContentEncoding=content_encoding,
        **kwargs,
    )


def s3_get_object(s3_obj, bucketname, object_key, versionid=""):
    """
    Simple Boto3 client based Get object

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        versionid (str): Unique version number of an object

    Returns:
        dict : Get object response

    """
    if versionid:
        return s3_obj.s3_client.get_object(
            Bucket=bucketname, Key=object_key, VersionId=versionid
        )
    else:
        return s3_obj.s3_client.get_object(Bucket=bucketname, Key=object_key)


def s3_delete_object(s3_obj, bucketname, object_key, versionid=None, **kwargs):
    """
    Simple Boto3 client based Delete object

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        versionid (str): Unique version number of an object
        **kwargs: Additional boto3 delete_object parameters, e.g.
            BypassGovernanceRetention=True

    Returns:
        dict : Delete object response

    """
    call_kwargs = {"Bucket": bucketname, "Key": object_key, **kwargs}
    if versionid:
        call_kwargs["VersionId"] = versionid
    return s3_obj.s3_client.delete_object(**call_kwargs)


def s3_restore_object(s3_obj, bucketname, object_key, days=1, tier="Bulk"):
    """
    Initiate restore of a Glacier/Deep Archive object

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        days (int): Number of days the restored copy should be available
        tier (str): Retrieval tier - Bulk, Standard, or Expedited

    Returns:
        dict : Restore object response

    """
    return s3_obj.s3_client.restore_object(
        Bucket=bucketname,
        Key=object_key,
        RestoreRequest={
            "Days": days,
            "GlacierJobParameters": {"Tier": tier},
        },
    )


def nsfs_simulate_archive_restore(nsfs_obj, object_key, days):
    """
    Simulate completion of an archive restore on an NSFS bucket.

    In a real deployment, the archive target is IBM Deep Archive backed by
    tape storage via noobaa-non-containerized (NSFS). When S3 RestoreObject
    is called, NSFS sets a ``user.noobaa.restore.request`` xattr on the file,
    signaling the tape backend to recall the data. Once the tape backend
    finishes the recall, it removes the request xattr and sets
    ``user.noobaa.restore.expiry`` with an expiration timestamp - indicating
    the object is now available for reads.

    This helper replaces the tape recall step by directly manipulating
    the xattrs on the NSFS PVC via a noobaa-endpoint pod (which mounts
    the PVC at /nsfs/<nss_name>/<bucket_name>), allowing the RestoreWorker
    to detect the restore as complete and copy the data back to the
    standard tier.

    Args:
        nsfs_obj (NSFS): The NSFS object with nss and bucket_name attributes
        object_key (str): The S3 object key (used for logging only)
        days (int): Number of days the restored copy should remain available

    """
    base_path = f"/nsfs/{nsfs_obj.nss.name}/{nsfs_obj.bucket_name}"
    expiry = (datetime.now(timezone.utc) + timedelta(days=days)).strftime(
        "%Y-%m-%dT%H:%M:%S.000Z"
    )
    logger.info(
        f"Simulating archive restore for object '{object_key}' under "
        f"{base_path}, expiry={expiry}"
    )

    # Pick a Running endpoint pod to avoid Terminating or not-yet-Ready pods
    # that may exist while the endpoint deployment is rolling
    endpoint_pod = Pod(
        **get_pods_having_label(
            label=constants.NOOBAA_ENDPOINT_POD_LABEL,
            namespace=config.ENV_DATA["cluster_namespace"],
            statuses=[constants.STATUS_RUNNING],
        )[0]
    )
    with open(constants.NSFS_RESTORE_XATTR_SCRIPT) as f:
        script = Template(f.read()).substitute(base_path=base_path, expiry=expiry)
    result = endpoint_pod.exec_cmd_on_pod(f"python3 -c {shlex.quote(script)}")
    logger.info(f"Simulated restore completion on NSFS file: {result}")


def nsfs_list_archive_files(nsfs_obj):
    """
    List the data files stored on an NSFS archive target.

    NooBaa stores the data of archived objects under noobaa_storage/ on the NSFS
    bucket that backs the archive NamespaceStore. The files are listed through a
    noobaa-endpoint pod, which mounts the PVC at /nsfs/<nss_name>/<bucket_name>.

    The listing fails if the NSFS bucket directory is not mounted or a directory
    cannot be scanned, so that an unreachable archive target is never mistaken for
    a reclaimed one. A missing noobaa_storage/ directory under an existing NSFS
    bucket directory is treated as an empty listing.

    Args:
        nsfs_obj (NSFS): The NSFS object with nss and bucket_name attributes

    Returns:
        list: The paths of the data files under noobaa_storage/

    """
    bucket_path = f"/nsfs/{nsfs_obj.nss.name}/{nsfs_obj.bucket_name}"
    base_path = f"{bucket_path}/noobaa_storage"
    script = (
        "import os\n"
        f"assert os.path.isdir({bucket_path!r}), 'NSFS bucket dir is not available'\n"
        "def fail(err):\n"
        "    raise err\n"
        f"if os.path.isdir({base_path!r}):\n"
        f"    for root, _, files in os.walk({base_path!r}, onerror=fail):\n"
        "        for name in files:\n"
        "            print(os.path.join(root, name))\n"
    )
    # Pick a Running endpoint pod to avoid Terminating or not-yet-Ready pods
    endpoint_pod = Pod(
        **get_pods_having_label(
            label=constants.NOOBAA_ENDPOINT_POD_LABEL,
            namespace=config.ENV_DATA["cluster_namespace"],
            statuses=[constants.STATUS_RUNNING],
        )[0]
    )
    output = endpoint_pod.exec_cmd_on_pod(
        f"python3 -c {shlex.quote(script)}", out_yaml_format=False
    )
    return output.split()


def wait_for_nsfs_archive_file_count(nsfs_obj, expected_count, timeout=300, sleep=10):
    """
    Wait for the number of data files on an NSFS archive target to reach a value.
    Used to wait for the reclaim of archived data, which is done by background workers.

    Args:
        nsfs_obj (NSFS): The NSFS object with nss and bucket_name attributes
        expected_count (int): The expected number of data files
        timeout (int): The maximum time in seconds to wait
        sleep (int): The time in seconds to wait between checks

    Returns:
        list: The paths of the data files once the expected count is reached

    Raises:
        UnexpectedBehaviour: If the expected count was not reached in time

    """
    sampler = TimeoutSampler(timeout, sleep, nsfs_list_archive_files, nsfs_obj)
    try:
        for files in sampler:
            logger.info(
                f"Archive data files on {nsfs_obj.bucket_name}: "
                f"{len(files)}, expected {expected_count}"
            )
            if len(files) == expected_count:
                return files
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"Expected {expected_count} archive data files on {nsfs_obj.bucket_name} "
            f"after {timeout} seconds, last result: {sampler.last_result}, "
            f"last listing error: {type(sampler.last_exception).__name__}"
        )


def s3_put_object_tagging(s3_obj, bucketname, object_key, tags):
    """
    Boto3 client based object tagging

    Args:
        s3_obj (MCG): MCG object
        bucketname (str): Name of the bucket
        object_key (str): Key of the object
        tags (List): List of key value pair of tags

    Returns:
        dict: response from put_object_tagging

    """

    return s3_obj.s3_client.put_object_tagging(
        Bucket=bucketname, Key=object_key, Tagging={"TagSet": tags}
    )


def s3_put_bucket_website(s3_obj, bucketname, website_config):
    """
    Boto3 client based Put bucket website function

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        website_config (dict): Website configuration info

    Returns:
        dict : PutBucketWebsite response
    """
    return s3_obj.s3_client.put_bucket_website(
        Bucket=bucketname, WebsiteConfiguration=website_config
    )


def s3_get_bucket_website(s3_obj, bucketname):
    """
    Boto3 client based Get bucket website function

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : GetBucketWebsite response
    """
    return s3_obj.s3_client.get_bucket_website(Bucket=bucketname)


def s3_delete_bucket_website(s3_obj, bucketname):
    """
    Boto3 client based Delete bucket website function

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict : DeleteBucketWebsite response
    """
    return s3_obj.s3_client.delete_bucket_website(Bucket=bucketname)


def s3_put_bucket_versioning(s3_obj, bucketname, status="Enabled", s3_client=None):
    """
    Boto3 client based Put Bucket Versioning function

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        status (str): 'Enabled' or 'Suspended'. Default 'Enabled'
        s3_client : Any s3 client resource

    Returns:
        dict : PutBucketVersioning response
    """
    if s3_client:
        return s3_client.put_bucket_versioning(
            Bucket=bucketname, VersioningConfiguration={"Status": status}
        )
    else:
        return s3_obj.s3_client.put_bucket_versioning(
            Bucket=bucketname, VersioningConfiguration={"Status": status}
        )


def s3_get_bucket_versioning(s3_obj, bucketname, s3_client=None):
    """
    Boto3 client based Get Bucket Versioning function

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        s3_client: Any s3 client resource

    Returns:
        dict : GetBucketVersioning response
    """
    if s3_client:
        return s3_client.get_bucket_versioning(Bucket=bucketname)
    else:
        return s3_obj.s3_client.get_bucket_versioning(Bucket=bucketname)


def s3_list_object_versions(s3_obj, bucketname, prefix=""):
    """
    Boto3 client based list object Versionfunction

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        prefix (str): Object key prefix

    Returns:
        dict : List object version response
    """
    return s3_obj.s3_client.list_object_versions(Bucket=bucketname, Prefix=prefix)


def s3_get_object_version_ids(s3_obj, bucketname, object_key):
    """
    Get the IDs of all the versions of an exact object key (as opposed to
    s3_list_object_versions, which matches by prefix)

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key

    Returns:
        list: Version IDs of the object, newest first

    """
    response = s3_list_object_versions(s3_obj, bucketname, prefix=object_key)
    return [
        version["VersionId"]
        for version in response.get("Versions", [])
        if version["Key"] == object_key
    ]


def s3_put_object_lock_configuration(
    s3_obj, bucketname, mode="GOVERNANCE", days=None, years=None
):
    """
    Enable Object Lock on a bucket with default retention.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        mode (str): 'GOVERNANCE' or 'COMPLIANCE'
        days (int, optional): Default retention days
        years (int, optional): Default retention years

    Returns:
        dict: PutObjectLockConfiguration response

    Example:
        s3_put_object_lock_configuration(mcg_obj, "my-bucket", mode="GOVERNANCE", days=30)

    """
    config = {"ObjectLockEnabled": "Enabled"}

    if days or years:
        config["Rule"] = {"DefaultRetention": {"Mode": mode}}
        if days:
            config["Rule"]["DefaultRetention"]["Days"] = days
        if years:
            config["Rule"]["DefaultRetention"]["Years"] = years

    return s3_obj.s3_client.put_object_lock_configuration(
        Bucket=bucketname, ObjectLockConfiguration=config
    )


def s3_get_object_lock_configuration(s3_obj, bucketname):
    """
    Get Object Lock configuration for a bucket.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict: GetObjectLockConfiguration response
    """
    return s3_obj.s3_client.get_object_lock_configuration(Bucket=bucketname)


def s3_put_object_retention(
    s3_obj,
    bucketname,
    object_key,
    mode,
    retain_until_date,
    version_id=None,
    bypass_governance_retention=False,
):
    """
    Set retention on an object.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key
        mode (str): 'GOVERNANCE' or 'COMPLIANCE'
        retain_until_date (datetime): Retention expiration date
        version_id (str, optional): Specific version to set retention on
        bypass_governance_retention (bool): Bypass GOVERNANCE mode retention

    Returns:
        dict: PutObjectRetention response

    Example:
        s3_put_object_retention(mcg_obj, "bucket", "key", "GOVERNANCE", retain_date)

    """
    kwargs = {
        "Bucket": bucketname,
        "Key": object_key,
        "Retention": {"Mode": mode, "RetainUntilDate": retain_until_date},
    }

    if version_id:
        kwargs["VersionId"] = version_id

    if bypass_governance_retention:
        kwargs["BypassGovernanceRetention"] = True

    return s3_obj.s3_client.put_object_retention(**kwargs)


def s3_get_object_retention(s3_obj, bucketname, object_key, version_id=None):
    """
    Get retention configuration for an object.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key
        version_id (str, optional): Specific version

    Returns:
        dict: GetObjectRetention response with 'Retention' key
    """
    kwargs = {"Bucket": bucketname, "Key": object_key}
    if version_id:
        kwargs["VersionId"] = version_id

    return s3_obj.s3_client.get_object_retention(**kwargs)


def s3_put_object_legal_hold(s3_obj, bucketname, object_key, status, version_id=None):
    """
    Set legal hold status on an object.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key
        status (str): 'ON' or 'OFF'
        version_id (str, optional): Specific version

    Returns:
        dict: PutObjectLegalHold response
    """
    kwargs = {
        "Bucket": bucketname,
        "Key": object_key,
        "LegalHold": {"Status": status},
    }

    if version_id:
        kwargs["VersionId"] = version_id

    return s3_obj.s3_client.put_object_legal_hold(**kwargs)


def s3_get_object_legal_hold(s3_obj, bucketname, object_key, version_id=None):
    """
    Get legal hold status for an object.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key
        version_id (str, optional): Specific version

    Returns:
        dict: GetObjectLegalHold response with 'LegalHold' key
    """
    kwargs = {"Bucket": bucketname, "Key": object_key}
    if version_id:
        kwargs["VersionId"] = version_id

    return s3_obj.s3_client.get_object_legal_hold(**kwargs)


def verify_object_lock_protection(
    s3_obj,
    bucketname,
    object_key,
    version_id=None,
    expect_protected=True,
):
    """
    Verify object is protected (or not) from deletion by Object Lock.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Object key
        version_id (str, optional): Specific version. If not provided, fetches latest version.
        expect_protected (bool): True if deletion should be blocked

    Returns:
        bool: True if protection status matches expectation

    Raises:
        AssertionError: If protection status doesn't match expectation
        ValueError: If no versions were found in the bucket for object_key
    """
    logger.info(f"Verifying object lock protection for {object_key} in {bucketname}")

    if not version_id:
        logger.debug(
            f"No version_id provided, fetching latest version for {object_key}"
        )
        versions = s3_list_object_versions(s3_obj, bucketname, object_key)
        if "Versions" in versions and len(versions["Versions"]) > 0:
            version_id = versions["Versions"][0]["VersionId"]
            logger.debug(f"Using version {version_id} for deletion test")
        else:
            raise ValueError(f"No versions found for object {object_key}")

    try:
        s3_obj.s3_client.delete_object(
            Bucket=bucketname, Key=object_key, VersionId=version_id
        )

        if expect_protected:
            raise AssertionError(
                f"Object {object_key} (version {version_id}) should be protected but was deleted successfully"
            )
        logger.info(
            f"Object {object_key} (version {version_id}) deleted successfully (not protected)"
        )
        return True

    except boto3exception.ClientError as e:
        error_code = e.response["Error"]["Code"]

        if expect_protected and error_code == "AccessDenied":
            logger.info(
                f"Object {object_key} (version {version_id}) is protected as expected"
            )
            return True
        else:
            logger.exception(f"Unexpected error: {e}")
            raise


def upload_object_via_multipart(
    mcg_obj,
    awscli_pod,
    bucketname,
    object_key,
    size_mb=10,
    retention_mode=None,
    retain_until_date=None,
):
    """
    Upload an object via multipart upload with optional Object Lock retention.

    Creates a temporary file of the requested size, then orchestrates the
    complete multipart upload flow: initiate upload, split file, upload parts,
    complete upload, and optionally apply retention. The temporary file and
    parts directory are always cleaned up, and the upload is aborted on failure.

    Args:
        mcg_obj: MCG object
        awscli_pod: AWS CLI pod for file creation and part uploads
        bucketname (str): Bucket name
        object_key (str): Object key
        size_mb (int): Size of the file to create and upload, in MB (default: 10)
        retention_mode (str, optional): 'GOVERNANCE' or 'COMPLIANCE' for
            Object Lock retention
        retain_until_date (datetime, optional): Retention expiration date

    Returns:
        tuple: (complete_response, version_id, retention_response)
               retention_response is None if retention not requested

    Example::

        # Without retention
        response, version_id, _ = upload_object_via_multipart(
            mcg_obj, awscli_pod, "bucket", "key", size_mb=10
        )

        # With retention (Object Lock)
        response, version_id, retention = upload_object_via_multipart(
            mcg_obj, awscli_pod, "bucket", "key", size_mb=10,
            retention_mode="GOVERNANCE", retain_until_date=retain_date
        )

    """
    body_path = f"/tmp/multipart-{uuid4().hex}.bin"
    awscli_pod.exec_cmd_on_pod(
        f"dd if=/dev/urandom of={body_path} bs=1M count={size_mb}"
    )

    upload_id = create_multipart_upload(mcg_obj, bucketname, object_key)
    logger.info(f"Created multipart upload with ID: {upload_id}")

    parts_dir = f"{os.path.dirname(body_path)}/parts-{object_key}"
    awscli_pod.exec_cmd_on_pod(f"mkdir -p {parts_dir}")

    upload_completed = False
    retention_response = None

    try:
        logger.info(f"Splitting file {body_path} into 5MB parts")
        awscli_pod.exec_cmd_on_pod(f"split -a 1 -b 5m {body_path} {parts_dir}/part")

        parts = awscli_pod.exec_cmd_on_pod(f"ls -1 {parts_dir}").split()
        logger.info(f"Created {len(parts)} parts: {parts}")

        parts_response = upload_parts(
            mcg_obj, awscli_pod, bucketname, object_key, parts_dir, upload_id, parts
        )
        logger.info(f"Uploaded {len(parts_response)} parts")

        complete_response = complete_multipart_upload(
            mcg_obj, bucketname, object_key, upload_id, parts_response
        )
        upload_completed = True

        version_id = complete_response.get("VersionId")
        logger.info(f"Completed multipart upload, version ID: {version_id}")

        # Apply Object Lock retention if requested
        if retention_mode and retain_until_date:
            retention_response = s3_put_object_retention(
                mcg_obj,
                bucketname,
                object_key,
                retention_mode,
                retain_until_date,
                version_id=version_id,
                bypass_governance_retention=True,
            )
            logger.info(f"Applied {retention_mode} retention until {retain_until_date}")

        return complete_response, version_id, retention_response

    finally:
        # Always clean up the temporary file and parts directory
        try:
            awscli_pod.exec_cmd_on_pod(f"rm -rf {parts_dir} {body_path}")
            logger.debug(f"Cleaned up {parts_dir} and {body_path}")
        except Exception as e:
            logger.warning(f"Failed to clean up temporary multipart files: {e}")

        # If upload wasn't completed, abort it
        if not upload_completed:
            try:
                abort_multipart(mcg_obj, bucketname, object_key, upload_id)
                logger.info(f"Aborted incomplete multipart upload {upload_id}")
            except Exception as e:
                logger.warning(f"Failed to abort multipart upload {upload_id}: {e}")


def verify_retention_date(actual_date, expected_date, tolerance_seconds=86400):
    """
    Verify retention date is within tolerance of expected date.

    Args:
        actual_date (datetime): Actual retention date from API
        expected_date (datetime): Expected retention date
        tolerance_seconds (int): Tolerance in seconds (default 1 day for clock skew)

    Returns:
        bool: True if dates match within tolerance

    Raises:
        AssertionError: If dates differ beyond tolerance
    """
    diff = abs((actual_date - expected_date).total_seconds())

    if diff > tolerance_seconds:
        raise AssertionError(
            f"Retention date mismatch: expected {expected_date}, "
            f"got {actual_date} (diff: {diff}s, tolerance: {tolerance_seconds}s)"
        )

    logger.info(f"Retention date verified: {actual_date} matches {expected_date}")
    return True


def s3_io_create_delete(mcg_obj, awscli_pod, bucket_factory):
    """
    Running IOs on s3 bucket
    Args:
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials
        awscli_pod (pod): A pod running the AWSCLI tools
        bucket_factory: Calling this fixture creates a new bucket(s)
    """
    target_dir = "/aws/" + uuid4().hex + "_original/"
    downloaded_files = retrieve_test_objects_to_pod(awscli_pod, target_dir)
    bucketname = bucket_factory(1)[0].name
    uploaded_objects_paths = get_full_path_object(downloaded_files, bucketname)
    write_individual_s3_objects(
        mcg_obj,
        awscli_pod,
        bucket_factory,
        downloaded_files,
        target_dir,
        bucket_name=bucketname,
    )
    del_objects(uploaded_objects_paths, awscli_pod, mcg_obj)
    awscli_pod.exec_cmd_on_pod(command=f"rm -rf {target_dir}")


def del_objects(uploaded_objects_paths, awscli_pod, mcg_obj):
    """
    Deleting objects from bucket

    Args:
        uploaded_objects_paths (list): List of object paths
        awscli_pod (pod): A pod running the AWSCLI tools
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials

    """
    for uploaded_filename in uploaded_objects_paths:
        logger.info(f"Deleting object {uploaded_filename}")
        awscli_pod.exec_cmd_on_pod(
            command=craft_s3_command(mcg_obj, "rm " + uploaded_filename),
            secrets=[
                mcg_obj.access_key_id,
                mcg_obj.access_key,
                mcg_obj.s3_internal_endpoint,
            ],
        )


def get_full_path_object(downloaded_files, bucket_name):
    """
    Getting full of object in the bucket

    Args:
        downloaded_files (list): List of downloaded files
        bucket_name (str): Name of the bucket

    Returns:
         uploaded_objects_paths (list) : List of full paths of objects
    """
    uploaded_objects_paths = []
    for uploaded_filename in downloaded_files:
        uploaded_objects_paths.append(f"s3://{bucket_name}/{uploaded_filename}")

    return uploaded_objects_paths


def obc_io_create_delete(mcg_obj, awscli_pod, bucket_factory):
    """
    Running IOs on OBC interface
    Args:
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials
        awscli_pod (pod): A pod running the AWSCLI tools
        bucket_factory: Calling this fixture creates a new bucket(s)

    """
    dir = "/aws/" + uuid4().hex + "_original/"
    downloaded_files = retrieve_test_objects_to_pod(awscli_pod, dir)
    bucket_name = bucket_factory(amount=1, interface="OC")[0].name
    mcg_bucket_path = f"s3://{bucket_name}/"
    uploaded_objects_paths = get_full_path_object(downloaded_files, bucket_name)
    sync_object_directory(awscli_pod, dir, mcg_bucket_path, mcg_obj)
    del_objects(uploaded_objects_paths, awscli_pod, mcg_obj)
    awscli_pod.exec_cmd_on_pod(command=f"rm -rf {dir}")


def retrieve_verification_mode():
    if config.DEPLOYMENT.get("disable_s3_ssl_verify"):
        logger.info(
            "S3 boto3 TLS verification disabled (DEPLOYMENT.disable_s3_ssl_verify)"
        )
        return False
    base_domain = config.ENV_DATA.get("base_domain") or ""
    if (
        not config.DEPLOYMENT.get("force_s3_ssl_verify")
        and config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
        and "qe.rh-ocs.com" in base_domain
    ):
        # Router CA (DEFAULT_INGRESS_CRT_LOCAL_PATH) and public CAs often do not
        # validate the NooBaa S3 HTTPS endpoint chain on IBM Cloud QE (self-signed
        # intermediates, or routes not signed by router-ca). Boto3 then fails with
        # SSL: CERTIFICATE_VERIFY_FAILED. AWS CLI in-cluster uses SERVICE_CA mounts;
        # the Jenkins runner only has local PEMs, so we skip verify on this domain.
        logger.info(
            "S3 boto3 TLS verification disabled for IBM Cloud QE base_domain "
            "(non-matching S3 certificate chain). "
            "Set DEPLOYMENT.force_s3_ssl_verify: true to enforce verification."
        )
        return False
    # IBM Cloud managed: do not use verify=True here. Many QE clusters present
    # S3 endpoints with a self-signed chain; MCG.__init__ already writes the
    # cluster router CA to DEFAULT_INGRESS_CRT_LOCAL_PATH for boto3.
    if config.ENV_DATA["platform"] == constants.ROSA_HCP_PLATFORM or (
        config.DEPLOYMENT.get("use_custom_ingress_ssl_cert")
        and config.DEPLOYMENT["custom_ssl_cert_provider"]
        == constants.SSL_CERT_PROVIDER_LETS_ENCRYPT
    ):
        verify = True
    elif (
        config.DEPLOYMENT.get("use_custom_ingress_ssl_cert")
        and config.DEPLOYMENT["custom_ssl_cert_provider"]
        == constants.SSL_CERT_PROVIDER_OCS_QE_CA
    ):
        verify = get_root_ca_cert()
    else:
        verify = constants.DEFAULT_INGRESS_CRT_LOCAL_PATH
    logger.debug(f"verification: '{verify}'")
    return verify


def namespace_bucket_update(mcg_obj, bucket_name, read_resource, write_resource):
    """
    Edits MCG namespace bucket resources

    Args:
        mcg_obj (obj): An MCG object containing the MCG S3 connection credentials
        bucket_name (str): Name of the bucket
        read_resource (list): Resource dicts or names to provide read access
        write_resource (str or dict): Resource dict or name to provide write access

    """
    read_resource = [
        {"resource": resource}
        for resource in read_resource
        if isinstance(resource, str)
    ]
    write_resource = (
        {"resource": write_resource}
        if isinstance(write_resource, str)
        else write_resource
    )

    mcg_obj.send_rpc_query(
        "bucket_api",
        "update_bucket",
        {
            "name": bucket_name,
            "namespace": {
                "read_resources": read_resource,
                "write_resource": write_resource,
            },
        },
    )


def write_random_objects_in_pod(io_pod, file_dir, amount, pattern="ObjKey-", bs="1M"):
    """
    Uses /dev/urandom to create and write random files in a given
    directory in a pod

    Args:
        io_pod (ocs_ci.ocs.ocp.OCP): The pod object in which the files should be
        generated and written

        file_dir (str): A string describing the path in which
        to write the files to

        amount (int): The amount of files to generate

        pattern (str): The file name pattern to use

    Returns:
        list: A list with the names of all written objects
    """
    obj_lst = []
    for i in range(amount):
        object_key = pattern + "{}".format(i)
        obj_lst.append(object_key)
    command = (
        f"for i in $(seq 0 {amount - 1}); "
        f"do dd if=/dev/urandom of={file_dir}/{pattern}$i bs={bs} count=1 status=none; done"
    )
    io_pod.exec_sh_cmd_on_pod(command=command, sh="sh")
    return obj_lst


def start_background_object_upload(
    mcg_obj, awscli_pod, bucket_name, origin_dir, size="1G", max_attempts=20
):
    """
    Create a random object on the awscli pod and start uploading it to the given
    bucket in the background.

    Object creation reuses ``write_random_objects_in_pod``. The upload is run
    directly rather than via ``sync_object_directory`` because this is meant for
    scenarios that need two things that helper does not offer: a configurable
    (here >2 minute) retry window - ``sync_object_directory`` always uses
    ``craft_s3_command``'s default ~1 minute ``max_attempts`` - and a background,
    non-blocking run so the caller can disrupt the cluster (e.g. kill a pod or
    shut down a node) while the upload is in flight. ``aws s3 cp`` auto-switches
    to a multipart upload for a file this size, and AWS_MAX_ATTEMPTS drives the
    retry window (~1 minute per 8 attempts), so the default 20 attempts gives the
    in-flight part uploads over 2 minutes to ride out a disruption.

    The caller owns the returned executor and future: resolve the future with
    ``future.result()`` to surface any upload error, and shut the executor down.

    Args:
        mcg_obj (MCG): MCG object holding the S3 credentials
        awscli_pod (Pod): Pod running the AWS CLI tools
        bucket_name (str): Bucket to upload the object to
        origin_dir (str): Directory on the awscli pod to create the object in
        size (str): Size of the object to create (``dd`` block size, e.g. ``"1G"``)
        max_attempts (int): AWS CLI retry attempts for the upload

    Returns:
        tuple: ``(executor, future, object_key, local_path, s3_path)``

    """
    object_key = write_random_objects_in_pod(awscli_pod, origin_dir, amount=1, bs=size)[
        0
    ]
    local_path = f"{origin_dir}/{object_key}"
    s3_path = f"s3://{bucket_name}/{object_key}"
    secrets = [
        mcg_obj.access_key_id,
        mcg_obj.access_key,
        mcg_obj.s3_internal_endpoint,
    ]
    upload_cmd = craft_s3_command(
        f"cp {local_path} {s3_path}", mcg_obj, max_attempts=max_attempts
    )
    executor = ThreadPoolExecutor(max_workers=1)
    logger.info(f"Starting the background upload of {local_path} to {s3_path}")
    future = executor.submit(
        awscli_pod.exec_cmd_on_pod,
        command=upload_cmd,
        out_yaml_format=False,
        secrets=secrets,
        timeout=900,
    )
    return executor, future, object_key, local_path, s3_path


def setup_base_objects(awscli_pod, original_dir, amount=2):
    """
    Creates a directory and populates it with random objects

     Args:
        awscli_pod (Pod): A pod running the AWS CLI tools
        original_dir (str): original directory name
        amount (Int): Number of test objects to create

    """
    write_random_objects_in_pod(awscli_pod, original_dir, amount)


def check_cached_objects_by_name(mcg_obj, bucket_name, expected_objects_names=None):
    """
    Check if the names of cached objects in a cache bucket are as expected using rpc call

    Args:
        mcg_obj (MCG): An MCG object containing the MCG S3 connection credentials
        bucket_name (str): Name of the cache bucket
        expected_objects_names (list): Expected objects to be cached

    Returns:
        bool: True if all the objects exist in the cache as expected, False otherwise

    """
    res = mcg_obj.send_rpc_query(
        "object_api",
        "list_objects",
        {
            "bucket": bucket_name,
        },
    ).json()
    list_objects_res = [name["key"] for name in res.get("reply").get("objects")]
    if not expected_objects_names:
        expected_objects_names = []

    for obj in expected_objects_names:
        if obj not in list_objects_res:
            logger.warning(
                "Objects did not cache properly, \n"
                f"Expected: [{expected_objects_names}]\n"
                f"Cached: [{list_objects_res}]"
            )
            return False
    logger.info("Files cached as expected")
    return True


def wait_for_cache(mcg_obj, bucket_name, expected_objects_names=None, timeout=60):
    """
    wait for existing cache bucket to cache all required objects

    Args:
        mcg_obj (MCG): An MCG object containing the MCG S3 connection credentials
        bucket_name (str): Name of the cache bucket
        expected_objects_names (list): Expected objects to be cached

    """
    sample = TimeoutSampler(
        timeout=timeout,
        sleep=10,
        func=check_cached_objects_by_name,
        mcg_obj=mcg_obj,
        bucket_name=bucket_name,
        expected_objects_names=expected_objects_names,
    )
    if not sample.wait_for_func_status(result=True):
        logger.error("Objects were not able to cache properly")
        raise UnexpectedBehaviour


def compare_directory(
    awscli_pod, original_dir, result_dir, amount=2, pattern="ObjKey-", result_pod=None
):
    """
    Compares object checksums on original and result directories

     Args:
        awscli_pod (pod): A pod running the AWS CLI tools
        original_dir (str): original directory name
        result_dir (str): result directory name
        amount (int): Number of test objects to create

    """
    comparisons = []
    for i in range(amount):
        file_name = f"{pattern}{i}"
        comparisons.append(
            verify_s3_object_integrity(
                original_object_path=f"{original_dir}/{file_name}",
                result_object_path=f"{result_dir}/{file_name}",
                awscli_pod=awscli_pod,
                result_pod=result_pod,
            ),
        )
    return all(comparisons)


def s3_copy_object(s3_obj, bucketname, source, object_key, **kwargs):
    """
    Boto3 client based copy object

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        source (str): Source object key. eg: '<bucket>/<key>
        object_key (str): Unique object Identifier for copied object
        **kwargs: Additional arguments to pass to boto3's copy_object method
                  (e.g., Metadata, MetadataDirective, ACL, ServerSideEncryption, etc.)

    Returns:
        dict : Copy object response

    """
    return s3_obj.s3_client.copy_object(
        Bucket=bucketname, CopySource=source, Key=object_key, **kwargs
    )


def s3_upload_part_copy(
    s3_obj, bucketname, copy_source, object_key, part_number, upload_id
):
    """
    Boto3 client based upload_part_copy operation

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        copy_source (str):  Name of the source bucket and key name. {bucket}/{key}
        part_number (int): Part number
        upload_id (str): Upload Id
        object_key (str): Unique object Identifier for copied object

    Returns:
        dict : upload_part_copy response

    """
    return s3_obj.s3_client.upload_part_copy(
        Bucket=bucketname,
        CopySource=copy_source,
        Key=object_key,
        PartNumber=part_number,
        UploadId=upload_id,
    )


def s3_get_object_acl(s3_obj, bucketname, object_key):
    """
    Boto3 client based get_object_acl operation

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier for copied object

    Returns:
        dict : get object acl response

    """
    return s3_obj.s3_client.get_object_acl(Bucket=bucketname, Key=object_key)


def s3_head_object(s3_obj, bucketname, object_key, if_match=None, **kwargs):
    """
    Boto3 client based head_object operation to retrieve only metadata

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier for copied object
        if_match (str): Return the object only if its entity tag (ETag)
                        is the same as the one specified,
        **kwargs: Additional boto3 head_object parameters, e.g.
            ChecksumMode="ENABLED" to return the stored checksum

    Returns:
        dict : head object response

    """
    if if_match:
        return s3_obj.s3_client.head_object(
            Bucket=bucketname, Key=object_key, IfMatch=if_match, **kwargs
        )
    else:
        return s3_obj.s3_client.head_object(Bucket=bucketname, Key=object_key, **kwargs)


def s3_get_object_attributes(
    s3_obj, bucketname, object_key, object_attributes, **kwargs
):
    """
    Boto3 client based get_object_attributes operation to retrieve object
    metadata such as checksum, ETag, size and part information.

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_key (str): Unique object Identifier
        object_attributes (list): Attributes to return, e.g.
            ["Checksum", "ObjectParts", "ObjectSize", "ETag", "StorageClass"]
        **kwargs: Additional boto3 get_object_attributes parameters, e.g.
            VersionId, MaxParts, PartNumberMarker

    Returns:
        dict : get object attributes response

    """
    return s3_obj.s3_client.get_object_attributes(
        Bucket=bucketname,
        Key=object_key,
        ObjectAttributes=object_attributes,
        **kwargs,
    )


def s3_head_bucket(s3_obj, bucketname):
    """
    Boto3 client based head_bucket operation to verify
    if bucket exists or if there is permission to access
    the bucket

    Args:
        s3_obj (MCG/OBC): MCG/OBC object
        bucketname (str): Name of the bucket

    Returns:
        dict: head bucket response

    """

    return s3_obj.s3_client.head_bucket(Bucket=bucketname)


def s3_list_objects_v1(
    s3_obj, bucketname, prefix="", delimiter="", max_keys=1000, marker=""
):
    """
    Boto3 client based list object version1

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        prefix (str): Limits the response to keys that begin with the specified prefix.
        delimiter (str): Character used to group keys.
        max_keys (int): Maximum number of keys returned in the response. Default 1,000 keys.
        marker (str): key to start with when listing objects in a bucket.

    Returns:
        dict : list object v1 response

    """
    return s3_obj.s3_client.list_objects(
        Bucket=bucketname,
        Prefix=prefix,
        Delimiter=delimiter,
        MaxKeys=max_keys,
        Marker=marker,
    )


def s3_list_objects_v2(
    s3_obj,
    bucketname,
    prefix="",
    delimiter="",
    max_keys=1000,
    con_token="",
    fetch_owner=False,
    start_after="",
):
    """
    Boto3 client based list object version2

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        prefix (str): Limits the response to keys that begin with the specified prefix.
        delimiter (str): Character used to group keys.
        max_keys (int): Maximum number of keys returned in the response. Default 1,000 keys.
        con_token (str): Token used to continue the list
        fetch_owner (bool): Unique object Identifier
        start_after (str): Name of the object after which you want to list

    Returns:
        dict : list object v2 response

    """
    return s3_obj.s3_client.list_objects_v2(
        Bucket=bucketname,
        Prefix=prefix,
        Delimiter=delimiter,
        MaxKeys=max_keys,
        ContinuationToken=con_token,
        FetchOwner=fetch_owner,
        StartAfter=start_after,
    )


def s3_delete_objects(s3_obj, bucketname, object_keys):
    """
    Boto3 client based delete objects

    Args:
        s3_obj (obj): MCG or OBC object
        bucketname (str): Name of the bucket
        object_keys (list): The objects to delete. Format: {'Key': 'object_key', 'VersionId': ''}

    Returns:
        dict : delete objects response

    """
    return s3_obj.s3_client.delete_objects(
        Bucket=bucketname, Delete={"Objects": object_keys}
    )


def bucket_read_api(mcg_obj, bucket_name):
    """
    Fetches the bucket metadata like size, tiers etc

    Args:
        mcg_obj (obj): MCG object
        bucket_name (str): Name of the bucket

    Returns:
        dict : Bucket policy response

    """
    resp = mcg_obj.send_rpc_query(
        "bucket_api", "read_bucket", params={"name": bucket_name}
    )
    bucket_read_resp = resp.json().get("reply")
    return bucket_read_resp


def get_bucket_available_size(mcg_obj, bucket_name):
    """
    Function to get the bucket available size

    Args:
        mcg_obj (obj): MCG object
        bucket_name (str): Name of the bucket

    Returns:
        int : Available size in the bucket

    """
    resp = bucket_read_api(mcg_obj, bucket_name)
    bucket_size = resp["storage"]["values"]["free"]
    return bucket_size


def compare_bucket_object_list(
    mcg_obj, first_bucket_name, second_bucket_name, timeout=600
):
    """
    Compares the object lists of two given buckets

    Args:
        mcg_obj (MCG): An initialized MCG object
        first_bucket_name (str): The name of the first bucket to compare
        second_bucket_name (str): The name of the second bucket to compare
        timeout (int): The maximum time in seconds to wait for the buckets to be identical

    Returns:
        bool: True if both buckets contain the same object names in all objects,
        False otherwise
    """

    def _comparison_logic():
        first_bucket_object_set = {
            obj.key for obj in mcg_obj.s3_list_all_objects_in_bucket(first_bucket_name)
        }
        second_bucket_object_set = {
            obj.key for obj in mcg_obj.s3_list_all_objects_in_bucket(second_bucket_name)
        }
        if first_bucket_object_set == second_bucket_object_set:
            logger.info(
                f"""Objects in both buckets are identical
                {first_bucket_name} objects:
                {first_bucket_object_set}
                {second_bucket_name} objects:
                {second_bucket_object_set}
                """
            )
            return True
        else:
            logger.warning(
                f"""Buckets {first_bucket_name} and {second_bucket_name} do not contain the same objects.
                    {first_bucket_name} objects:
                    {first_bucket_object_set}
                    {second_bucket_name} objects:
                    {second_bucket_object_set}
                    """
            )
            return False

    try:
        for comparison_result in TimeoutSampler(timeout, 30, _comparison_logic):
            if comparison_result:
                return True
    except TimeoutExpiredError:
        logger.error(
            f"The compared buckets did not contain the same set of objects after {timeout} seconds"
        )
        return False


def wait_for_expected_objects_in_bucket(
    mcg_obj, object_names, bucket_name, timeout=600
):
    """
    Wait for specific objects to appear in a bucket (subset check).

    Unlike compare_bucket_object_list which checks for exact set equality
    between two buckets, this function checks that a given set of object
    names exists in the target bucket. Use this when multiple sources
    replicate to the same target, making exact comparison impossible.

    Args:
        mcg_obj (MCG): An initialized MCG object
        object_names (list): Object names expected to appear in the bucket
        bucket_name (str): Bucket to check
        timeout (int): The maximum time in seconds to wait for the objects
            to appear

    Returns:
        bool: True if all expected objects are found within timeout,
        False otherwise
    """
    expected = set(object_names)
    try:
        for bucket_objects in TimeoutSampler(
            timeout,
            30,
            mcg_obj.s3_list_all_objects_in_bucket,
            bucketname=bucket_name,
        ):
            found = {obj.key for obj in bucket_objects}
            if expected.issubset(found):
                logger.info(
                    f"All {len(expected)} expected objects found in {bucket_name}"
                )
                return True
            logger.debug(
                f"Waiting for objects in {bucket_name}: " f"missing={expected - found}"
            )
    except TimeoutExpiredError:
        logger.error(
            f"Expected objects were not found in {bucket_name} "
            f"after {timeout} seconds"
        )
        return False


def write_random_test_objects_to_bucket(
    io_pod,
    bucket_to_write,
    file_dir,
    amount=1,
    pattern="ObjKey-",
    prefix=None,
    bs="1M",
    mcg_obj=None,
    s3_creds=None,
):
    """
    Write files generated by /dev/urandom to a bucket

    Args:
        io_pod (ocs_ci.ocs.ocp.OCP): The pod which should handle all needed IO operations
        bucket_to_write (str): The bucket name to write the random files to
        file_dir (str): The path to the folder where all random files will be
        generated and copied from
        amount (int, optional): The amount of random objects to write. Defaults to 1.
        pattern (str, optional): The pattern of the random files' names. Defaults to ObjKey.
        bs (str, optional): The size of the random files in bytes. Defaults to 1M.
        mcg_obj (MCG, optional): An MCG class instance
        s3_creds (dict, optional): A dictionary containing S3-compatible credentials
        for writing objects directly to buckets outside of the MCG. Defaults to None.

    Returns:
        list: A list containing the names of the random files that were written
    """
    # Verify that the needed directory exists
    io_pod.exec_cmd_on_pod(f"mkdir -p {file_dir}")
    full_object_path = f"s3://{bucket_to_write}"
    if prefix:
        full_object_path += f"/{prefix}/"
    obj_lst = write_random_objects_in_pod(io_pod, file_dir, amount, pattern, bs)
    sync_object_directory(
        io_pod,
        file_dir,
        full_object_path,
        s3_obj=mcg_obj,
        signed_request_creds=s3_creds,
    )
    return obj_lst


@config.run_with_provider_context_if_available
def patch_replication_policy_to_bucket(
    bucket_name, rule_id, destination_bucket_name, prefix=""
):
    """
    Patches replication policy to a bucket

    Args:
        bucket_name (str): The name of the bucket to patch
        rule_id (str): The ID of the replication rule
        destination_bucket_name (str): The name of the replication destination bucket
    """

    if version.get_semantic_ocs_version_from_config() >= version.VERSION_4_12:
        replication_policy = {
            "rules": [
                {
                    "rule_id": rule_id,
                    "destination_bucket": destination_bucket_name,
                    "filter": {"prefix": prefix},
                }
            ]
        }
    else:
        replication_policy = [
            {
                "rule_id": rule_id,
                "destination_bucket": destination_bucket_name,
                "filter": {"prefix": prefix},
            }
        ]
    replication_policy_patch_dict = {
        "spec": {
            "additionalConfig": {"replicationPolicy": json.dumps(replication_policy)}
        }
    }
    OCP(
        kind="obc",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=bucket_name,
    ).patch(params=json.dumps(replication_policy_patch_dict), format_type="merge")


@config.run_with_provider_context_if_available
def update_replication_policy(bucket_name, replication_policy_dict):
    """
    Updates the replication policy of a bucket

    Args:
        bucket_name (str): The name of the bucket to update
        replication_policy_dict (dict): A dictionary containing the new replication
        policy
    """
    replication_policy_patch_dict = {
        "spec": {
            "additionalConfig": {
                "replicationPolicy": (
                    json.dumps(replication_policy_dict)
                    if replication_policy_dict
                    else ""
                )
            }
        }
    }
    OCP(
        kind="obc",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=bucket_name,
    ).patch(params=json.dumps(replication_policy_patch_dict), format_type="merge")


@config.run_with_provider_context_if_available
def get_replication_policy(bucket_name):
    """
    Get the replication policy on a bucket

    Args:
        bucket_name (str): Name of the bucket

    Returns:
        Dict: replication policy

    """
    return OCP(
        kind="obc",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=bucket_name,
    ).get()["spec"]["additionalConfig"]["replicationPolicy"]


@config.run_with_provider_context_if_available
def patch_replication_policy_to_bucketclass(
    bucketclass_name, rule_id, destination_bucket_name
):
    """
    Patches replication policy to a bucket

    Args:
        bucketclass_name (str): The name of the bucketclass to patch
        rule_id (str): The ID of the replication rule
        destination_bucket_name (str): The name of the replication destination bucket
    """

    replication_policy = {
        "rules": [{"rule_id": rule_id, "destination_bucket": destination_bucket_name}]
    }
    replication_policy_patch_dict = {
        "spec": {"replicationPolicy": json.dumps(replication_policy)}
    }
    OCP(
        kind="bucketclass",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=bucketclass_name,
    ).patch(params=json.dumps(replication_policy_patch_dict), format_type="merge")


def random_object_round_trip_verification(
    io_pod,
    bucket_name,
    upload_dir,
    download_dir,
    amount=1,
    pattern="RandomObject-",
    prefix=None,
    wait_for_replication=False,
    second_bucket_name=None,
    mcg_obj=None,
    s3_creds=None,
    cleanup=False,
    result_pod=None,
    result_pod_path=None,
    **kwargs,
):
    """
    Writes random objects in a pod, uploads them to a bucket,
    downloads them from the bucket and then compares them.

    Args:
        io_pod (ocs_ci.ocs.ocp.OCP): The pod object in which the files should be
        generated and written
        bucket_name (str): The bucket name to perform the round trip verification on
        upload_dir (str): A string containing the path to the directory where the files
        will be generated and uploaded from
        download_dir (str): A string containing the path to the directory where the objects
        will be downloaded to
        amount (int, optional): The amount of objects to use for the verification. Defaults to 1.
        pattern (str, optional): A string defining the object naming pattern. Defaults to "RandomObject-".
        wait_for_replication (bool, optional):
            A boolean defining whether the replication should be waited for. Defaults to False.
        second_bucket_name (str, optional):
            The name of the second bucket in case of waiting for object replication. Defaults to None.
        mcg_obj (MCG, optional): An MCG class instance. Defaults to None.
        s3_creds (dict, optional): A dictionary containing S3-compatible credentials
        for writing objects directly to buckets outside of the MCG. Defaults to None.
        cleanup (bool, optional): A boolean defining whether the files should be cleaned up
        after the verification.
        result_pod (ocs_ci.ocs.ocp.OCP, optional): A second pod contianing files for comparison
        result_pod_path (str, optional):
            A string containing the path to the directory where the files reside in on the result pod

    """
    # Verify that all needed directories exist
    io_pod.exec_cmd_on_pod(f"mkdir -p {upload_dir} {download_dir}")

    write_random_test_objects_to_bucket(
        io_pod=io_pod,
        bucket_to_write=bucket_name,
        file_dir=upload_dir,
        amount=amount,
        pattern=pattern,
        prefix=prefix,
        mcg_obj=mcg_obj,
        s3_creds=s3_creds,
    )
    written_objects = io_pod.exec_cmd_on_pod(f"ls -A1 {upload_dir}").split(" ")
    if wait_for_replication:
        assert compare_bucket_object_list(
            mcg_obj, bucket_name, second_bucket_name, **kwargs
        ), f"Objects in the buckets {bucket_name} and {second_bucket_name} are not same"
        bucket_name = second_bucket_name
    # Download the random objects that were uploaded to the bucket
    sync_object_directory(
        podobj=io_pod,
        src=f"s3://{bucket_name}/{prefix}" if prefix else f"s3://{bucket_name}",
        target=download_dir,
        s3_obj=mcg_obj,
        signed_request_creds=s3_creds,
    )
    downloaded_objects = io_pod.exec_cmd_on_pod(f"ls -A1 {download_dir}").split(" ")
    # Compare the checksums of the uploaded and downloaded objects
    compare_directory(
        awscli_pod=io_pod,
        original_dir=upload_dir,
        result_dir=download_dir,
        amount=amount,
        pattern=pattern,
    )
    if result_pod:
        compare_directory(
            awscli_pod=io_pod,
            original_dir=upload_dir,
            result_dir=result_pod_path,
            amount=amount,
            pattern=pattern,
            result_pod=result_pod,
        )
    if cleanup:
        io_pod.exec_cmd_on_pod(f"rm -rf {upload_dir} {download_dir}")

    return set(written_objects).issubset(set(downloaded_objects))


def compare_object_checksums_between_bucket_and_local(
    io_pod, mcg_obj, bucket_name, local_dir, amount=1, pattern="ObjKey-"
):
    """
    Compares the checksums of the objects in a bucket and a local directory

    Args:
        io_pod (ocs_ci.ocs.ocp.OCP): The pod object in which the check will take place
        mcg_obj (MCG): An MCG class instance
        bucket_name (str): The name of the bucket to compare the objects from
        local_dir (str): A string containing the path to the local directory
        amount (int, optional): The amount of objects to use for the verification. Defaults to 1.
        pattern (str, optional): A string defining the object naming pattern. Defaults to "ObjKey-".

    Returns:
        bool: True if the checksums are the same, False otherwise
    """
    written_objects = io_pod.exec_cmd_on_pod(f"ls -A1 {local_dir}").split(" ")
    # Create target directory for the objects
    target_dir = f"{local_dir}/downloaded"
    io_pod.exec_cmd_on_pod(f"mkdir -p {target_dir}")
    # Download the random objects that were uploaded to the bucket
    sync_object_directory(
        podobj=io_pod,
        src=f"s3://{bucket_name}",
        target=target_dir,
        s3_obj=mcg_obj,
    )
    downloaded_objects = io_pod.exec_cmd_on_pod(f"ls -A1 {local_dir}").split(" ")
    # Compare the checksums of the uploaded and downloaded objects
    compare_directory(
        awscli_pod=io_pod,
        original_dir=local_dir,
        result_dir=target_dir,
        amount=amount,
        pattern=pattern,
    )
    return set(written_objects).issubset(set(downloaded_objects))


def create_aws_bs_using_cli(
    mcg_obj, access_key, secret_key, backingstore_name, uls_name, region
):
    """
    create AWS backingstore through CLI using access_key, secret_key
    Args:
        mcg_obj: MCG object
        access_key: access key
        secret_key: secret key
        backingstore_name: unique name to the backingstore
        uls_name: underlying storage name
        region: region

    Returns:
        None

    """
    mcg_obj.exec_mcg_cmd(
        f"backingstore create aws-s3 {backingstore_name} "
        f"--access-key {access_key} "
        f"--secret-key {secret_key} "
        f"--target-bucket {uls_name} --region {region}",
        use_yes=True,
    )


def upload_bulk_buckets(s3_obj, buckets, amount=1, object_key="obj-key-0", prefix=None):
    """
    Upload given amount of objects with sequential keys to multiple buckets

    Args:
        s3_obj: obc/mcg object
        buckets (list): list of bucket names to upload to
        amount (int, optional): number of objects to upload per bucket
        object_key (str, optional): base object key
        prefix (str, optional): prefix for the upload path

    """
    for bucket in buckets:
        for index in range(amount):
            s3_put_object(
                s3_obj, bucket.name, f"{prefix}/{object_key}-{index}", object_key
            )


def change_versions_creation_date_in_noobaa_db(
    bucket_name, object_key, version_ids, new_creation_time
):
    """
    Change the creation date of versions at the noobaa-db.

    Args:
        bucket_name (str): The name of the bucket where the versions reside
        object_key (str): The object key to change its version creation date
        version_ids (list): A list of version IDs to change their creation date
        new_creation_time (float): The new creation time in unix timestamp in seconds
    """
    # The version ID is at the form nbver-123 while in the DB it is 123
    version_ids = [version_id.split("-")[1] for version_id in version_ids]

    psql_query = (
        "UPDATE objectmds "
        "SET data = jsonb_set(data, '{create_time}', "
        f"to_jsonb(to_timestamp({new_creation_time}))) "
        "WHERE data->>'bucket' IN ( "
        "SELECT _id "
        "FROM buckets "
        f"WHERE data->>'name' = '{bucket_name}')"
        f" AND data->>'key' = '{object_key}'"
        f" AND data->>'version_seq' = ANY(ARRAY{version_ids});"
    )
    exec_nb_db_query(psql_query)


def change_objects_creation_date_in_noobaa_db(
    bucket_name, object_keys=[], new_creation_time=0
):
    """
    Change the creation date of objects at the noobaa-db.

    Args:
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list, optional): A list of object keys to change their creation date
            Note: If object_keys is empty, all objects in the bucket will be changed.
        new_creation_time (float): The new creation time in unix timestamp in seconds

    Example usage:
        # Change the creation date of objects obj1 and obj2 in bucket my-bucket to one minute back
        change_objects_creation_date("my-bucket", ["obj1", "obj2"], time.time() - 60)

    """
    psql_query = (
        "UPDATE objectmds "
        "SET data = jsonb_set(data, '{create_time}', "
        f"to_jsonb(to_timestamp({new_creation_time}))) "
        "WHERE data->>'bucket' IN ( "
        "SELECT _id "
        "FROM buckets "
        f"WHERE data->>'name' = '{bucket_name}')"
    )
    if object_keys:
        escaped_keys = ", ".join("'" + k.replace("'", "''") + "'" for k in object_keys)
        psql_query += f" AND data->>'key' = ANY(ARRAY[{escaped_keys}])"
    psql_query += ";"
    exec_nb_db_query(psql_query)


def remove_object_lock_from_objects_in_bucket(bucket_name, object_keys=[]):
    """
    Remove Object Lock settings from objects in the noobaa-db.

    This function removes the lock_settings field from object metadata,
    effectively disabling Object Lock retention and legal holds.
    The operation is idempotent - it can be safely applied to objects
    that don't have lock_settings without causing errors.

    Args:
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list, optional): A list of object keys to remove lock
            settings from. Note: If object_keys is empty, all objects in the
            bucket will be modified.

    Example usage:
        # Remove Object Lock from all objects in a bucket (teardown cleanup)
        remove_object_lock_from_objects_in_bucket("protected-bucket")

        # Remove Object Lock from specific objects
        remove_object_lock_from_objects_in_bucket("my-bucket", ["obj1", "obj2"])

    Warning:
        This bypasses S3 Object Lock immutability guarantees. Use only for
        test cleanup or emergency situations. COMPLIANCE retention in AWS S3
        cannot be bypassed this way - this is NooBaa-specific behavior.

    """
    psql_query = (
        "UPDATE objectmds "
        "SET data = data - 'lock_settings' "
        "WHERE data->>'bucket' IN ( "
        "SELECT _id "
        "FROM buckets "
        f"WHERE data->>'name' = '{bucket_name}')"
    )
    if object_keys:
        escaped_keys = ", ".join("'" + k.replace("'", "''") + "'" for k in object_keys)
        psql_query += f" AND data->>'key' = ANY(ARRAY[{escaped_keys}])"
    psql_query += ";"
    exec_nb_db_query(psql_query)


def expire_objects_in_bucket(bucket_name, object_keys=[], prefix=""):
    """
    Expire objects in a bucket by changing their creation date to one year back.

    Note that this is a workaround for the fact that the shortest expiration
    time that expiraiton policies allows is 1 day, which is too long for the tests to wait.

    Args:
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list): A list of object keys to expire
            Note:
                If object_keys is empty, all objects in the bucket will be expired.
        prefix (str): The prefix of the objects to expire

    """
    logger.info(
        f"Expiring objects in bucket {bucket_name} by changing their creation date"
    )

    # Esnure prefix ends with a slash
    if prefix and prefix[:-1] != "/":
        prefix += "/"

    object_keys = [prefix + key for key in object_keys]
    SECONDS_IN_YEAR = 60 * 60 * 24 * 365
    change_objects_creation_date_in_noobaa_db(
        bucket_name, object_keys, time.time() - SECONDS_IN_YEAR
    )


def expire_multipart_upload_in_noobaa_db(upload_id):
    """
    Expire a multipart upload and its parts by changing their creation date to one year back.

    Args:
        upload_id (str): The ID of the multipart upload to expire (unique across all buckets)
    """
    one_year_ago = time.time() - 60 * 60 * 24 * 365

    # In the DB the creation time is the same as the ID
    # and that ID's first 8 characters are the initial timestamp
    # in hex

    # The first two characters in the python hex representation are "0x"
    one_year_ago_hex_str = hex(int(one_year_ago))[2:]

    # Concatenate the new timestamp with the rest of the ID
    new_upload_started = one_year_ago_hex_str + upload_id[8:]

    psql_query = (
        "UPDATE objectmds "
        "SET data = jsonb_set(data, '{upload_started}', "
        f"'\\\"{new_upload_started}\\\"') "
        f"WHERE _id = '{upload_id}'"
    )
    psql_query += ";"
    exec_nb_db_query(psql_query)

    # Expire the parts as well
    psql_query = (
        "UPDATE objectmultiparts "
        "SET data = jsonb_set(data, '{create_time}', "
        f"to_jsonb(to_timestamp({one_year_ago}))) "
        f"WHERE data->>'obj' = '{upload_id}';"
    )
    exec_nb_db_query(psql_query)


def check_if_objects_expired(mcg_obj, bucket_name, prefix=""):
    """
    Checks if objects in the bucket is expired

    Args:
        mcg_obj(MCG): MCG object
        bucket_name(str): Name of the bucket
        prefix(str): Objects prefix

    Returns:
        Bool: True if objects are expired, else False

    """

    response = s3_list_objects_v2(
        mcg_obj, bucketname=bucket_name, prefix=prefix, delimiter="/"
    )
    logger.info(
        f'Current objects count for bucket {bucket_name}: {response["KeyCount"]}'
    )
    if response["KeyCount"] != 0:
        return False
    return True


def sample_if_objects_expired(mcg_obj, bucket_name, prefix="", timeout=600, sleep=30):
    """
    Sample if the objects in a bucket expired using
    TimeoutSampler

    """
    message = (
        f"Objects in bucket with prefix {prefix} "
        if prefix != ""
        else "Objects in the bucket "
    )
    sampler = TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=check_if_objects_expired,
        mcg_obj=mcg_obj,
        bucket_name=bucket_name,
        prefix=prefix,
    )

    assert sampler.wait_for_func_status(result=True), f"{message} are not expired"
    logger.info(f"{message} are expired")


def delete_all_noobaa_buckets(mcg_obj, request):
    """
    Deletes all the buckets in noobaa and restores the first.bucket after the current test

    Args:
        mcg_obj: MCG object
        request: pytest request object
    """

    logger.info("Listing all buckets in the cluster")
    buckets = mcg_obj.s3_client.list_buckets()

    logger.info("Deleting all buckets and its objects")
    for bucket in buckets["Buckets"]:
        logger.info(f"Deleting {bucket} and its objects")
        s3_bucket = mcg_obj.s3_resource.Bucket(bucket["Name"])
        delete_all_objects_in_batches(
            s3_resource=mcg_obj.s3_resource, bucket_name=s3_bucket.name
        )
        s3_bucket.delete()

    def finalizer():
        if "first.bucket" not in mcg_obj.s3_client.list_buckets()["Buckets"]:
            logger.info("Creating the default bucket: first.bucket")
            mcg_obj.s3_client.create_bucket(Bucket="first.bucket")
        else:
            logger.info("Skipping creation of first.bucket as it already exists")

    request.addfinalizer(finalizer)


def get_nb_bucket_stores(mcg_obj, bucket_name):
    """
    Query the noobaa-db for the backingstores/namespacestores
    that a given bucket is using for its data placement

    Args:
        mcg_obj: MCG object
        bucket_name: name of the bucket

    Returns:
        list: list of backingstores/namespacestores names

    """
    stores = set()
    bucket_data = bucket_read_api(mcg_obj, bucket_name)

    # Namespacestore bucket
    if "namespace" in bucket_data:
        read_srcs_list = [
            d["resource"] for d in bucket_data["namespace"]["read_resources"]
        ]
        write_src = bucket_data["namespace"]["write_resource"]["resource"]
        stores.update(read_srcs_list + [write_src])

    # Data bucket
    else:
        tiers = [d["tier"] for d in bucket_data["tiering"]["tiers"]]
        for tier in tiers:
            # Retry to get the tier data as it might not be available immediately
            retry_send_rpc_query = retry(CommandFailed, tries=5, delay=5, backoff=1)(
                mcg_obj.send_rpc_query
            )
            tier_data = retry_send_rpc_query(
                "tier_api", "read_tier", {"name": tier}
            ).json()

            stores.update(tier_data["reply"]["attached_pools"])

    return list(stores)


def get_object_count_in_bucket(io_pod, bucket_name, prefix="", s3_obj=None):
    """
    Get the total number of objects in a bucket

    Args:
        io_pod (pod): The pod which should handle all needed IO operations
        bucket_name (str): The name of the bucket to count the objects in
        prefix (str): The prefix to start the count from
        s3_obj (MCG or OBJ): An MCG or OBC class instance

    Returns:
        int: The total number of objects in the bucket

    """

    # Ensure prefix ends with a slash
    if prefix and prefix[-1] != "/":
        prefix += "/"

    output = io_pod.exec_cmd_on_pod(
        craft_s3_command(
            cmd=f"ls s3://{bucket_name}/{prefix} --recursive", mcg_obj=s3_obj
        ),
        out_yaml_format=False,
    )
    return len(output.splitlines())


def wait_for_bucket_count_stability(
    mcg_obj, expected_count=None, max_retries=10, retry_interval=5, stability_count=3
):
    """
    Poll CLI until bucket count is stable or expected count is reached.

    Args:
        mcg_obj: MCG object instance with cli_list_all_buckets method
        expected_count (int, optional): Expected number of buckets
        max_retries (int): Maximum number of retry attempts
        retry_interval (int): Seconds between retries
        stability_count (int): Number of consecutive identical counts to consider stable

    Returns:
        tuple: (final_count, is_expected_reached)
    """
    previous_counts = []
    for attempt in range(max_retries):
        cli_buckets = mcg_obj.cli_list_all_buckets()
        current_count = len(cli_buckets)

        logger.info(
            f"Bucket count from CLI (attempt {attempt + 1}/{max_retries}): {current_count}"
        )

        previous_counts.append(current_count)

        is_stable = False
        if len(previous_counts) >= stability_count:
            is_stable = len(set(previous_counts[-stability_count:])) == 1

        meets_expected = expected_count is None or current_count >= expected_count

        if is_stable and meets_expected:
            logger.info(
                f"Bucket count stabilized at {current_count} for {stability_count} consecutive checks"
            )
            return current_count, True

        time.sleep(retry_interval)

    return previous_counts[-1] if previous_counts else 0, False


def wait_for_object_count_in_bucket(
    io_pod,
    expected_count,
    bucket_name,
    prefix="",
    s3_obj=None,
    timeout=60,
    sleep=3,
):
    """
    Wait for the total number of objects in a bucket to reach the expected count

    Args:
        io_pod (pod): The pod which should handle all needed IO operations
        expected_count (int): The expected number of objects in the bucket
        bucket_name (str): The name of the bucket to count the objects in
        prefix (str): The prefix to start the count from
        s3_obj (MCG or OBJ): An MCG or OBC class instance
        timeout (int): The maximum time in seconds to wait for the expected count
        sleep (int): The time in seconds to wait between each count check

    Returns:
        bool: True if the expected count was reached, False otherwise

    """
    try:
        for sample in TimeoutSampler(
            timeout=timeout,
            sleep=sleep,
            func=get_object_count_in_bucket,
            io_pod=io_pod,
            bucket_name=bucket_name,
            prefix=prefix,
            s3_obj=s3_obj,
        ):
            if int(sample) == expected_count:
                return True
    except TimeoutExpiredError:
        logger.error(
            f"The expected object count in bucket {bucket_name} was not reached after {timeout} seconds"
        )
    return False


def tag_objects(
    io_pod,
    mcg_obj,
    bucket,
    object_keys,
    tags,
    prefix="",
):
    """
    Apply tags to objects in a bucket via the AWS CLI

    Args:
        io_pod (pod): The pod that will execute the AWS CLI commands
        mcg_obj (MCG): An MCG class instance
        bucket (str): The name of the bucket to tag the objects in
        object_keys (list): A list of object keys to tag
        tags (dict or list of dicts):
            - A dictionary of key-value pairs
            - or a list of tag dicts in the form of key-value pairs (closer to the AWS CLI format)

            I.E: - {"key1": "value1", "key2": "value2"}
                 - {"key:  "value1"}
                 - [{"key:  "value1"}, {"key2": "value2"}]

        prefix (str): The prefix of the objects to tag

    """
    if not tags:
        logger.warning("No tags were given to apply to the objects")
        return

    if isinstance(tags, dict):
        tags_list = []
        for key, val in tags.items():
            tags_list.append({key: val})
        tags = tags_list

    # Convert the tags to the expected aws-cli format
    tags_str = "'TagSet=["
    for tag_dict in tags:
        for key, value in tag_dict.items():
            # Use double curly braces {{ and }} to include literal curly braces in the output
            tags_str += f"{{Key={key}, Value={value}}}, "
    tags_str += "]'"

    # If there prefix ends with a slash, remove it
    prefix = prefix[:-1] if prefix.endswith("/") else prefix

    logger.info(f"Tagging objects in bucket {bucket} with tags {tags}")
    for object_key in object_keys:
        object_key = f"{prefix}/{object_key}" if prefix else object_key
        io_pod.exec_cmd_on_pod(
            craft_s3_command(
                f"put-object-tagging --bucket  {bucket} --key {object_key} --tagging {tags_str}",
                mcg_obj=mcg_obj,
                api=True,
            ),
            out_yaml_format=False,
        )


def get_object_to_tags_dict(
    io_pod,
    mcg_obj,
    bucket,
    object_keys,
):
    """
    Get tags of objects in a bucket via the AWS CLI

    Args:
        io_pod (pod): The pod that will execute the AWS CLI commands
        mcg_obj (MCG): An MCG class instance
        bucket (str): The name of the bucket to get the tags from
        object_keys (list): A list of object keys to get the tags from

    Returns:
        dict: A dictionary from object keys to their list of tag dicts
            For example:
                {"objA": [{"key1": "value1"}, {"key2": "value2"}],
                "objB": [{"key3": "value3"}, {"key4": "value4"}]}

    """

    obj_to_tag_dict = {obj: [] for obj in object_keys}
    logger.info(f"Getting tags of objects in bucket {bucket}")
    for object_key in object_keys:
        json_str_output = io_pod.exec_cmd_on_pod(
            craft_s3_command(
                f"get-object-tagging --bucket  {bucket} --key {object_key}",
                mcg_obj=mcg_obj,
                api=True,
            ),
            out_yaml_format=False,
        )
        list_of_awscli_tag_dicts = json.loads(json_str_output)["TagSet"]
        # Convert the tags to the expected format
        obj_to_tag_dict[object_key] = [
            {awscli_tag_dict["Key"]: awscli_tag_dict["Value"]}
            for awscli_tag_dict in list_of_awscli_tag_dicts
        ]
    return obj_to_tag_dict


def delete_object_tags(
    io_pod,
    mcg_obj,
    bucket,
    object_keys,
    prefix="",
):
    """
    Delete tags of objects in a bucket via the AWS CLI

    Args:
        io_pod (pod): The pod that will execute the AWS CLI commands
        mcg_obj (MCG): An MCG class instance
        bucket (str): The name of the bucket to delete the tags from
        object_keys (list): A list of object keys to delete the tags from
        prefix (str): The prefix of the objects to delete the tags from

    """
    logger.info(f"Deleting tags of objects in bucket {bucket}")
    for object_key in object_keys:
        object_key = f"{prefix}/{object_key}" if prefix else object_key
        io_pod.exec_cmd_on_pod(
            craft_s3_command(
                f"delete-object-tagging --bucket {bucket} --key {object_key}",
                mcg_obj=mcg_obj,
                api=True,
            ),
            out_yaml_format=False,
        )


def bulk_s3_put_bucket_lifecycle_config(mcg_obj, buckets, lifecycle_config):
    """
    This method applies a lifecycle configuration to multiple buckets

     Args:
        mcg_obj: An MCG object containing the MCG S3 connection credentials
        buckets (list): list of bucket names to apply the lifecycle rule to
        lifecycle_config (dict): a dict following the expected AWS json structure of a config file

    """
    for bucket in buckets:
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket.name, LifecycleConfiguration=lifecycle_config
        )
    logger.info("Applied lifecyle rule on all the buckets")


def upload_random_objects_to_source_and_wait_for_replication(
    mcg_obj,
    source_bucket,
    target_bucket,
    mockup_logger,
    file_dir,
    pattern="ObjKey-",
    amount=1,
    num_versions=1,
    prefix=None,
    timeout=600,
):
    """
    Upload randomly generated objects to the source bucket and wait until the
    replication happens

    Args:
        mcg_obj (MCG): MCG object
        source_bucket (OBC): OBC object
        target_bucket (OBC): OBC object
        mockup_logger (MockupLogger): MockupLogger object
        file_dir (str): File directory where to generate objects
        pattern (str): Prefix for object name
        amount (int): Number of objects
        num_verions (int): Number of versions of each object
        prefix (str): Prefix under bucket where objects need to be uploaded
        timeout (int): Timeout to wait until the replication

    """

    logger.info(f"Randomly generating {amount} object/s")
    for _ in range(num_versions):
        obj_list = write_random_objects_in_pod(
            io_pod=mockup_logger.awscli_pod,
            file_dir=file_dir,
            amount=amount,
            pattern=pattern,
        )

        mockup_logger.upload_random_objects_and_log(
            source_bucket.name, file_dir=file_dir, obj_list=obj_list, prefix=prefix
        )
    assert compare_bucket_object_list(
        mcg_obj,
        source_bucket.name,
        target_bucket.name,
        timeout=timeout,
    ), f"Standard replication failed to complete in {timeout} seconds"


def upload_test_objects_to_source_and_wait_for_replication(
    mcg_obj, source_bucket, target_bucket, mockup_logger, timeout
):
    """
    Upload a set of objects to the source bucket, logs the operations and wait for the replication to complete.

    """
    logger.info("Uploading test objects and waiting for replication to complete")
    mockup_logger.upload_test_objs_and_log(source_bucket.name)

    assert compare_bucket_object_list(
        mcg_obj,
        source_bucket.name,
        target_bucket.name,
        timeout=timeout,
    ), f"Standard replication failed to complete in {timeout} seconds"


def delete_objects_from_source_and_wait_for_deletion_sync(
    mcg_obj, source_bucket, target_bucket, mockup_logger, timeout
):
    """
    Delete all objects from the source bucket,logs the operations and wait for the deletion sync to complete.

    """
    logger.info("Deleting source objects and waiting for deletion sync with target")
    mockup_logger.delete_all_objects_and_log(source_bucket.name)

    assert compare_bucket_object_list(
        mcg_obj,
        source_bucket.name,
        target_bucket.name,
        timeout=timeout,
    ), f"Deletion sync failed to complete in {timeout} seconds"


def list_objects_in_batches(
    mcg_obj, bucket_name, batch_size=1000, yield_individual=True
):
    """
    This method lists objects in a bucket either in batch of mentioned batch_size
    or individually. This method is helpful when dealing with millions of objects
    which maybe expensive in terms of typical list operations.

    Args:
        mcg_obj (MCG): MCG object
        bucket_name (str): Name of the bucket
        batch_size (int): Number of objects to list at a time, by default 1000
        yield_individual (bool): If True, it will yield indviudal objects until all the
        objects are listed. If False, batch of objects are yielded.

    Returns:
        yield: indvidual object key or list containing batch of objects

    """

    marker = ""

    while True:
        response = s3_list_objects_v2(
            mcg_obj, bucket_name, max_keys=batch_size, start_after=marker
        )
        if yield_individual:
            for obj in response.get("Contents", []):
                yield obj["Key"]
        else:
            yield [{"Key": obj["Key"]} for obj in response.get("Contents", [])]

        if not response.get("IsTruncated", False):
            break

        marker = response.get("Contents", [])[-1]["Key"]
        del response


def map_objects_to_owners(mcg_obj, bucket_name, prefix=""):
    """
    This method returns a mapping of object key to owner data

    Args:
        mcg_obj (MCG): MCG object
        bucket_name (str): Name of the bucket
        prefix (str): Prefix to list objects

    Returns:
        dict: a mapping of object key to owner data

    """
    response = s3_list_objects_v2(mcg_obj, bucket_name, prefix=prefix, fetch_owner=True)
    return {item["Key"]: item["Owner"] for item in response.get("Contents", [])}


def sts_assume_role(
    pod_obj,
    role_name,
    access_key_id_assumed_user,
    role_session_name=None,
    mcg_obj=None,
    signed_request_creds=None,
):
    """
    Aws s3 assume role of an User

    Args:
        role_name (str): Role name of a role attached to the assumed user
        access_key_id_assumed_user (str): Access key id of the assumed user
        mcg_obj (MCG): MCG object
        signed_request_creds (dict): a dictionary containing AWS S3 creds for a signed request

    Returns:
        Dict: Representing the output of the command which on successful execution
        consists of new credentials

    """
    if not role_session_name:
        role_session_name = f"role-session-{uuid4().hex}"
    cmd = (
        f"assume-role --role-arn arn:aws:sts::{access_key_id_assumed_user}:role/{role_name} "
        f"--role-session-name {role_session_name}"
    )
    cmd = craft_sts_command(
        cmd, mcg_obj=mcg_obj, signed_request_creds=signed_request_creds
    )
    return pod_obj.exec_cmd_on_pod(command=cmd)


def s3_create_bucket(s3_obj, bucket_name, s3_client=None):
    """
    AWS s3 create bucket

    Args:
        s3_obj (MCG): MCG object
        bucket_name (str): Name of the bucket
        s3_client (S3.Client): Any S3 client resource

    """
    if s3_client:
        s3_client.create_bucket(Bucket=bucket_name)
    else:
        s3_obj.s3_resource.create_bucket(Bucket=bucket_name)


def s3_delete_bucket(s3_obj, bucket_name, s3_client=None):
    """
    AWS s3 delete bucket

    Args:
        s3_obj (MCG): MCG object
        bucket_name (str): Name of the bucket
        s3_client (S3.Client): Any s3 client resource

    """
    if s3_client:
        s3_client.delete_bucket(Bucket=bucket_name)
    else:
        s3_obj.s3_client.delete_bucket(Bucket=bucket_name)


def s3_list_buckets(s3_obj, s3_client=None):
    """
    AWS S3 list buckets

    Args:
        s3_obj (MCG): MCG object
        s3_client (S3.Client): Any s3 client resource

    Returns:
        List: List of buckets

    """

    if s3_client:
        response = s3_client.list_buckets()
    else:
        response = s3_obj.s3_client.list_buckets()

    return [bucket["Name"] for bucket in response["Buckets"]]


def create_s3client_from_assume_role_creds(mcg_obj, assume_role_creds):
    """
    Create s3client from the creds passed and endpoint fetched from MCG object

    Args:
        mcg_obj (MCG): MCG object
        creds (Dict): Dictionary representing the credentials

    Returns:
        Boto3 s3 client object

    """

    assumed_access_key_id = assume_role_creds.get("Credentials").get("AccessKeyId")
    assumed_access_key = assume_role_creds.get("Credentials").get("SecretAccessKey")
    assumed_session_token = assume_role_creds.get("Credentials").get("SessionToken")

    assumed_s3_resource = boto3.resource(
        "s3",
        verify=retrieve_verification_mode(),
        endpoint_url=mcg_obj.s3_endpoint,
        aws_access_key_id=assumed_access_key_id,
        aws_secret_access_key=assumed_access_key,
        aws_session_token=assumed_session_token,
    )
    return assumed_s3_resource.meta.client


def run_s3_ops_in_parallel(operations, max_workers=None):
    """
    Run S3 operations concurrently and collect the outcome of each of them,
    including the ones that raised an exception. Useful for race-condition
    testing, where some of the operations are expected to fail.

    Args:
        operations (list): Zero-argument callables to run concurrently,
            e.g. functools.partial(s3_put_object, s3_obj, bucket, key, data)
        max_workers (int): Max number of threads. Defaults to the number
            of operations, so that all of them start at about the same time

    Returns:
        list: A (result, exception) tuple per operation, in the same order
            as the operations. result is None if the operation raised
            and exception is None if it succeeded

    """
    if not operations:
        return []

    outcomes = [None] * len(operations)
    with ThreadPoolExecutor(max_workers=max_workers or len(operations)) as executor:
        future_to_index = {
            executor.submit(operation): index
            for index, operation in enumerate(operations)
        }
        for future in as_completed(future_to_index):
            index = future_to_index[future]
            try:
                outcomes[index] = (future.result(), None)
            except Exception as e:
                logger.debug(f"Parallel operation {index} raised: {e}")
                outcomes[index] = (None, e)
    return outcomes


def put_bucket_versioning_via_awscli(
    mcg_obj, awscli_pod, bucket_name, status="Enabled"
):
    """
    Put bucket versioning using AWS CLI

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        bucket_name (str): Name of the bucket
        status (str): Status of the versioning

    """
    awscli_pod.exec_cmd_on_pod(
        command=craft_s3_command(
            f"put-bucket-versioning --bucket {bucket_name} --versioning-configuration Status={status}",
            mcg_obj=mcg_obj,
            api=True,
        )
    )


def upload_obj_versions(mcg_obj, awscli_pod, bucket_name, obj_key, amount=1, size="1M"):
    """
    Upload multiple random data versions to a given object key and return their ETag values

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        bucket_name (str): Name of the bucket
        obj_key (str): S3 path to the object in the bucket
        amount (int): Number of versions to create
        size (str): Size of the object. I.E 1M

    """
    prefix = os.path.dirname(obj_key)  # Might be empty
    file_dir = os.path.join("/tmp", bucket_name, prefix, str(uuid4()))
    awscli_pod.exec_cmd_on_pod(f"mkdir -p {file_dir}")

    logger.info(f"Uploading {amount} versions to {bucket_name}")

    for i in range(amount):
        obj_name_without_prefix = os.path.basename(obj_key)
        file_path = os.path.join(file_dir, f"{obj_name_without_prefix}_{i}")
        awscli_pod.exec_cmd_on_pod(
            command=f"dd if=/dev/urandom of={file_path} bs={size} count=1"
        )
        awscli_pod.exec_cmd_on_pod(
            command=craft_s3_command(
                f"cp {file_path} s3://{bucket_name}/{obj_key}",
                mcg_obj=mcg_obj,
            ),
            out_yaml_format=False,
        )


def get_obj_versions(mcg_obj, awscli_pod, bucket_name, obj_key):
    """
    Get object versions using AWS CLI

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        bucket_name (str): Name of the bucket
        obj_key (str): S3 path to the object in the bucket

    Returns:
        list: List of dictionaries containing the versions data
    """
    resp = awscli_pod.exec_cmd_on_pod(
        command=craft_s3_command(
            f"list-object-versions --bucket {bucket_name} --prefix {obj_key}",
            mcg_obj=mcg_obj,
            api=True,
        ),
        out_yaml_format=False,
    )

    versions_dicts = []
    if resp and "Versions" in resp:
        versions_dicts = json.loads(resp).get("Versions")

        # Remove quotes from the ETag values for easier usage
        for d in versions_dicts:
            d["ETag"] = d["ETag"].strip('"')
    return versions_dicts


def compare_object_versions(mcg_obj, awscli_pod, first_bucket, second_bucket, obj_key):
    """
    Compare the versions of an object in two different buckets

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        first_bucket (str): Name of the first bucket
        second_bucket (str): Name of the second bucket
        obj_key (str): S3 path to the object in the bucket

    Returns:
        bool: True if the versions match, False otherwise
    """
    logger.info(
        f"Comparing the versions of {obj_key} in {first_bucket} and {second_bucket}"
    )

    source_versions = get_obj_versions(mcg_obj, awscli_pod, first_bucket, obj_key)
    source_etags = [v["ETag"] for v in source_versions]
    target_versions = get_obj_versions(mcg_obj, awscli_pod, second_bucket, obj_key)
    target_etags = [v["ETag"] for v in target_versions]
    if source_etags != target_etags:
        logger.warning(
            (
                f"The versions of {obj_key} in {first_bucket} and {second_bucket} do not match:"
                f"{source_etags} != {target_etags}"
            )
        )
        return False
    logger.info(
        f"The versions of {obj_key} in {first_bucket} and {second_bucket} match"
    )
    return True


def wait_for_object_versions_match(
    mcg_obj, awscli_pod, first_bucket, second_bucket, obj_key, timeout=600
):
    """
    Verify that the versions of an object in two different buckets match within a timeout

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        first_bucket (str): Name of the first bucket
        second_bucket (str): Name of the second bucket
        obj_key (str): Full S3 path to the object
        timeout (int): The maximum time in seconds to wait for the versions to match

    Raises:
        TimeoutExpiredError: If the versions do not match within the timeout
    """
    try:
        for versions_are_same in TimeoutSampler(
            timeout=timeout,
            sleep=30,
            func=compare_object_versions,
            mcg_obj=mcg_obj,
            awscli_pod=awscli_pod,
            first_bucket=first_bucket,
            second_bucket=second_bucket,
            obj_key=obj_key,
        ):
            if versions_are_same:
                break
    except TimeoutExpiredError as e:
        err_msg = (
            f"The versions of {obj_key} in {first_bucket} and {second_bucket} "
            f"did not match within {timeout} seconds"
        )
        logger.error(err_msg)
        raise TimeoutExpiredError(f"{str(e)}\n\n{err_msg}")


def gen_empty_file_and_upload(
    mcg_obj,
    aws_pod,
    dir,
    amount,
    bucket,
    pattern="File",
    prefix=None,
    threads=1,
    timeout=600,
):
    """
    Generate empty files with unique identifiers

    Args:
        mcg_obj (MCG): MCG object
        aws_pod (Pod): Pod object for aws-cli pod
        dir (str): directory where the files need to generated
        amount (int): number of files to be generated
        bucket (str): Name of the bucket
        pattern (str): pattern to use as prefix for the filename
        prefix (str): prefix directory under which files needs to be
                      uploaded.
        threads (int): Number of threads to use for generate and upload
                       process. Allows multithreading hence faster uploads.
        timeout (int): Timeout to wait for the command completion

    """

    def _run_file_creation_and_upload(index, begin=1, end=amount):
        aws_pod.exec_sh_cmd_on_pod(
            command=f"mkdir -p {dir}/{index} && for i in $(seq {begin} {end});do touch {dir}/{index}/{pattern}-$i;done",
            timeout=timeout,
        )
        logger.info(f"Uploading batch of {end - begin} objects to the bucket {bucket}")
        sync_object_directory(
            aws_pod,
            f"{dir}/{index}",
            f"s3://{bucket}/{prefix}" if prefix else f"s3://{bucket}",
            mcg_obj,
            timeout=timeout,
        )

    with ThreadPoolExecutor(max_workers=threads) as executor:
        begin = 0
        futures = []
        for i in range(threads):
            futures.append(
                executor.submit(
                    _run_file_creation_and_upload,
                    index=i,
                    begin=begin + 1,
                    end=begin + (amount // threads),
                )
            )
            begin = begin + (amount // threads)
        logger.info("Waiting for the upload objects to complete")
        for f_obj in as_completed(futures):
            f_obj.result()

    logger.info(f"Generated {amount} empty files successfully")


def verify_objs_deleted_from_objmds(bucket_name, timeout=600, sleep=30):
    """
    Verify that all the objects are marked deletion time by checking
    the objmds table in nbcore db.

    Args:
        bucket_name (str): Name of the bucket
        timeout (int): Timeout until all the objects are expired

    """

    def _check_objs_deletion():
        bucket_id = exec_nb_db_query(
            f"select data->>'_id' as ID from buckets where data->>'name'='{bucket_name}'"
        )[0].strip()

        objs_count = exec_nb_db_query(
            f"select count(*) from objectmds where data->>'bucket'='{bucket_id}'"
        )[0].strip()
        objs_deleted_count = exec_nb_db_query(
            f"select count(*) from objectmds where data->>'bucket'='{bucket_id}' AND data ? 'deleted'"
        )[0].strip()

        logger.info(f"Objects count: {objs_count}")
        logger.info(f"Objects deleted count: {objs_deleted_count}")

        return int(objs_count) == int(objs_deleted_count)

    sampler = TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=_check_objs_deletion,
    )

    assert sampler.wait_for_func_status(
        result=True
    ), "Not all the objects are marked deleted"
    logger.info("All the objects are marked expired")


def delete_all_objects_in_batches(
    s3_resource,
    bucket_name,
    parallelize=False,
):
    """
    Delete all objects from an S3 bucket in batches.

    Note that use_parallel should only be used buckets with hundreds of thousands
    of objects. For smaller buckets, it is recommended to use the simpler sequential
    deletion method to avoid overwhelming the S3 API and the system's resources.

    Args:
        s3_resource (S3.Resource): Boto3 S3 resource object
        bucket_name (str): Name of the S3 bucket
        parallelize (bool): If True, delete objects in parallel using threads
    """
    batch_deleter = S3BatchDeleter(
        s3_resource=s3_resource,
        bucket_name=bucket_name,
    )

    # Delete objects in parallel or sequentially based on the use_parallel flag
    if parallelize:
        batch_deleter.delete_in_parallel()
    else:
        batch_deleter.delete_sequentially()


def verify_soft_deletion(mcg_obj, awscli_pod, bucket_name, object_key):
    """
    Verify if deletion marker exists and IsLatest for the given object key

    Args:
        mcg_obj (MCG): MCG object
        awscli_pod (Pod): Pod object where AWS CLI is installed
        bucket_name (str): Name of the bucket
        object_key (str): Object key

    Returns:
        True if DeletionMarkers exists else False

    """
    resp = awscli_pod.exec_cmd_on_pod(
        command=craft_s3_command(
            f"list-object-versions --bucket {bucket_name} --prefix {object_key}",
            mcg_obj=mcg_obj,
            api=True,
        ),
        out_yaml_format=False,
    )

    if resp and "DeleteMarkers" in resp:
        delete_markers = json.loads(resp).get("DeleteMarkers")[0]
        logger.info(f"{bucket_name}:\n{delete_markers}")
        if delete_markers.get("IsLatest"):
            return True
    return False


def get_noobaa_bucket_replication_metrics_in_prometheus(
    metric_name, bucket_name, threading_lock
):
    """
    Query Prometheus for a specific metric and verify its value.

    Args:
        metric_name (str): The name of the Prometheus metric to query
        bucket_name (str): The bucket name to filter the metric by
        threading_lock: Threading lock for PrometheusAPI

    Returns:
        int: The actual metric value retrieved from Prometheus
    """
    query = f"{metric_name} {{bucket_name='{bucket_name}'}}"
    api = PrometheusAPI(threading_lock=threading_lock)
    logger.info(f"Prometheus query: {query}")

    def _query_metric():
        """
        Query Prometheus API and extract metric results.

        Returns:
            list: The result list from Prometheus response (may be empty)

        Raises:
            Exception: If the Prometheus query fails (non-200 response)
        """
        resp = api.get("query", payload={"query": query}, timeout=1200)
        if not resp.ok:
            raise Exception(
                f"Failed to query Prometheus for metric {metric_name}: {resp.text}"
            )
        logger.info(f"Prometheus response: {resp.text}")
        return json.loads(resp.text)["data"]["result"]

    # Prometheus returns an empty result until it scrapes the bucket's series
    try:
        for result in TimeoutSampler(timeout=300, sleep=15, func=_query_metric):
            if result:
                break
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"Prometheus returned no data for metric {metric_name} "
            f"of bucket {bucket_name}"
        )

    got_metrics_value = int(result[0]["value"][1])
    logger.info(f"Metrics {metric_name} : {got_metrics_value}")
    return got_metrics_value


def get_bucket_mode(mcg_obj, bucket_name):
    """
    Get the current mode of a bucket from NooBaa.

    Args:
        mcg_obj (MCG): MCG object
        bucket_name (str): Name of the bucket

    Returns:
        str: The bucket mode (e.g. "OPTIMAL", "EXCEEDING_QUOTA")
    """
    bucket_info = mcg_obj.get_bucket_info(bucket_name)
    if bucket_info:
        logger.debug(f"Bucket info for {bucket_name}: {bucket_info}")
        return bucket_info.get("mode", "UNKNOWN")
    logger.warning(f"Bucket {bucket_name} not found in NooBaa system")
    return "UNKNOWN"


def wait_for_bucket_mode(mcg_obj, bucket_name, expected_mode, timeout=600, sleep=15):
    """
    Poll NooBaa until the bucket enters the expected mode or timeout.

    Args:
        mcg_obj (MCG): MCG object
        bucket_name (str): Name of the bucket
        expected_mode (str): Expected bucket mode (e.g. "EXCEEDING_QUOTA")
            or "!OPTIMAL" to wait for any non-OPTIMAL mode
            (UNKNOWN is excluded to avoid false positives on lookup failures)
        timeout (int): Timeout in seconds (default: 600)
        sleep (int): Poll interval in seconds (default: 15)

    Returns:
        str: The actual bucket mode once matched

    Raises:
        AssertionError: If the bucket does not reach the expected mode
            within the timeout
    """
    check_not_optimal = expected_mode == "!OPTIMAL"
    last_mode = "UNKNOWN"

    try:
        for mode in TimeoutSampler(
            timeout=timeout,
            sleep=sleep,
            func=get_bucket_mode,
            mcg_obj=mcg_obj,
            bucket_name=bucket_name,
        ):
            last_mode = mode
            if check_not_optimal and mode not in ("OPTIMAL", "UNKNOWN"):
                logger.info(f"Bucket {bucket_name} entered non-OPTIMAL mode: {mode}")
                return mode
            elif not check_not_optimal and mode == expected_mode:
                logger.info(f"Bucket {bucket_name} entered expected mode: {mode}")
                return mode
    except TimeoutExpiredError:
        if check_not_optimal:
            assert False, (
                f"Bucket {bucket_name} is still OPTIMAL after "
                f"{timeout}s (last mode: {last_mode})"
            )
        else:
            assert False, (
                f"Expected bucket mode {expected_mode} for {bucket_name}, "
                f"got {last_mode} after {timeout}s"
            )


def get_bucket_status_value(mcg_obj, bucket_name, key):
    """
    Helper function returning specific bucket status value by key
    Args:
        mcg_obj (obj): An object representing the current state of the MCG in the cluster
        bucket_name (str): Name of the bucket on which ls should be run
        key (str): Key to bucket status value to be returned
    Returns:
        str: value of the status property
    """
    bucket_status = mcg_obj.exec_mcg_cmd(
        cmd=f"bucket status {bucket_name}",
        namespace=config.ENV_DATA["cluster_namespace"],
        use_yes=True,
    ).stdout
    logger.info(f"Status = {bucket_status}")
    op = bucket_status.split("\n")
    value = next(item.split(":")[1].strip() for item in op if key in item)
    return value


def assert_store_phase_and_mode(
    store_name, store_kind, expected_phase, expected_mode, mcg_obj, timeout=180
):
    """
    Assert both the K8s CR PHASE and NooBaa mode of a store.

    For backingstores, the mode is read from the "pools" section
    of the NooBaa system info.
    For namespacestores, the mode is read from the
    "namespace_resources" section (resource name = store name).

    Args:
        store_name (str): Store resource name
        store_kind (str): K8s kind - constants.BACKINGSTORE or
            constants.NAMESPACESTORE
        expected_phase (str): Expected K8s PHASE (e.g. "Ready", "Rejected")
        expected_mode (str): Expected NooBaa mode (e.g. "OPTIMAL",
            "AUTH_FAILED", "STORAGE_NOT_EXIST")
        mcg_obj: MCG object for RPC calls
        timeout (int): Timeout in seconds for each check

    Raises:
        TimeoutExpiredError: If the PHASE or mode does not reach
            the expected value within the timeout

    """
    store_ocp = OCP(
        kind=store_kind,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    assert store_ocp.wait_for_resource(
        condition=expected_phase,
        resource_name=store_name,
        column="PHASE",
        timeout=timeout,
    ), f"{store_kind} {store_name} did not reach PHASE {expected_phase}"

    rpc_name = store_name
    rpc_collection = (
        "pools" if store_kind == constants.BACKINGSTORE else "namespace_resources"
    )

    def _check_mode():
        sysinfo = mcg_obj.read_system()
        for item in sysinfo.get(rpc_collection, []):
            if item.get("name") == rpc_name:
                current_mode = item.get("mode")
                logger.info(
                    f"Current mode of {store_kind} {store_name}: {current_mode}"
                )
                return current_mode == expected_mode
        logger.debug(f"{rpc_name} not found in {rpc_collection}")
        return False

    try:
        for reached in TimeoutSampler(timeout, 10, _check_mode):
            if reached:
                logger.info(f"{store_kind} {store_name} reached mode {expected_mode}")
                return
    except TimeoutExpiredError:
        logger.error(
            f"{store_kind} {store_name} did not reach mode "
            f"{expected_mode} within {timeout}s"
        )
        raise


def restore_archived_object(
    s3_obj,
    nsfs_obj,
    bucketname,
    object_key,
    days=1,
    restore_timeout=300,
    ongoing_timeout=120,
    completion_timeout=600,
):
    """
    Restore an archived (DEEP_ARCHIVE/GLACIER) object and wait until it is readable.

    Initiates RestoreObject - retrying while the object's archive or transition
    source data is still pending reclaim, which briefly blocks a restore - then
    waits for the restore to be reported as ongoing, simulates the NSFS tape recall
    via nsfs_simulate_archive_restore, and waits for the restore to complete.

    Args:
        s3_obj (obj): MCG or OBC object
        nsfs_obj (NSFS): The NSFS object backing the archive target
        bucketname (str): Name of the bucket
        object_key (str): The object key to restore
        days (int): Number of days the restored copy should remain available
        restore_timeout (int): Timeout in seconds for RestoreObject to be accepted
        ongoing_timeout (int): Timeout in seconds for the restore to become ongoing
        completion_timeout (int): Timeout in seconds for the restore to complete

    Returns:
        str: The completed Restore response header
            (contains ongoing-request="false" and an expiry-date)

    """
    logger.info(f"Restoring archived object '{object_key}' for {days} day(s)")

    def _initiate_restore():
        """
        Call RestoreObject, treating an already-ongoing restore as accepted.

        For a deep-archive object NooBaa raises RestoreAlreadyInProgress (HTTP
        409) while a restore is ongoing, which means the restore is already
        running, so proceed to polling. Other errors (for example the archive or
        transition source data still pending reclaim, which briefly blocks a
        restore) propagate so the TimeoutSampler retries.
        """
        try:
            resp = s3_restore_object(s3_obj, bucketname, object_key, days=days)
        except boto3exception.ClientError as ex:
            if ex.response["Error"]["Code"] == "RestoreAlreadyInProgress":
                return True
            raise
        # 202: restore initiated; 200: object already restored (active copy).
        return resp["ResponseMetadata"]["HTTPStatusCode"] in (200, 202)

    for accepted in TimeoutSampler(restore_timeout, 15, _initiate_restore):
        if accepted:
            break

    # Wait for the restore to be reported as ongoing before simulating the tape
    # recall (the NSFS restore-request xattr must exist for the simulation to run).
    # If the restore already completed (fast path), return without simulating.
    for head_resp in TimeoutSampler(
        ongoing_timeout,
        5,
        s3_head_object,
        s3_obj=s3_obj,
        bucketname=bucketname,
        object_key=object_key,
    ):
        restore_header = head_resp.get("Restore", "")
        if 'ongoing-request="false"' in restore_header:
            logger.info(
                f"Restore of '{object_key}' already complete: {restore_header!r}"
            )
            return restore_header
        if 'ongoing-request="true"' in restore_header:
            break

    nsfs_simulate_archive_restore(nsfs_obj, object_key, days)

    for head_resp in TimeoutSampler(
        completion_timeout,
        20,
        s3_head_object,
        s3_obj=s3_obj,
        bucketname=bucketname,
        object_key=object_key,
    ):
        restore_header = head_resp.get("Restore", "")
        if 'ongoing-request="false"' in restore_header:
            logger.info(f"Restore of '{object_key}' completed: {restore_header!r}")
            return restore_header


def wait_for_mcg_namespacestore_not_in_use(
    mcg_obj, namespacestore_name, timeout=600, interval=10
):
    """
    Wait until a NamespaceStore is no longer reported as IN_USE by NooBaa.

    read_namespace_resource reports ``undeletable='IN_USE'`` while any bucket
    still references the store. A deep-archive bucket keeps referencing its
    archive store until the bucket is fully removed, which only happens once the
    asynchronous deep-archive backend copies are reclaimed (using the archive
    account's credentials). Once reclaim completes and the bucket is gone,
    ``undeletable`` clears, which is the authoritative signal that the store is
    safe to delete.

    Args:
        mcg_obj (MCG): An MCG object with management API (RPC) access
        namespacestore_name (str): Name of the NamespaceStore to wait on
        timeout (int): Maximum time to wait, in seconds
        interval (int): Polling interval, in seconds

    Raises:
        TimeoutExpiredError: If the store is still IN_USE within timeout

    """

    def _is_in_use():
        resp = mcg_obj.send_rpc_query(
            "pool_api",
            "read_namespace_resource",
            params={"name": namespacestore_name},
        )
        return resp.json()["reply"].get("undeletable") == "IN_USE"

    logger.info(
        f"Waiting for namespacestore '{namespacestore_name}' to no longer be IN_USE"
    )
    for in_use in TimeoutSampler(timeout, interval, _is_in_use):
        if not in_use:
            logger.info(f"Namespacestore '{namespacestore_name}' is no longer IN_USE")
            return


def trigger_storage_class_transition(bucket_name, object_keys=[], prefix="", days=1):
    """
    Trigger a storage class transition of objects in a bucket by backdating their
    creation date in the noobaa-db, making them immediately eligible for the
    bucket's transition rule.

    Note that this is a workaround for the fact that the shortest lifecycle
    transition span is 1 day, which is too long for the tests to wait. The
    lifecycle worker rounds an object's creation time up to the next UTC midnight
    before adding the rule's Days, so the creation date is set days + 2 in the
    past to guarantee eligibility across the midnight boundary.

    Args:
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list): A list of object keys to transition
            Note: If object_keys is empty, all objects in the bucket will be transitioned.
        prefix (str): The prefix of the objects to transition
        days (int): The number of days set in the bucket's transition rule

    """
    logger.info(
        f"Triggering storage class transition of objects in bucket {bucket_name} "
        f"by changing their creation date"
    )

    # Ensure prefix ends with a slash
    if prefix and not prefix.endswith("/"):
        prefix += "/"

    if prefix and not object_keys:
        raise ValueError("object_keys is required when prefix is set")

    object_keys = [prefix + key for key in object_keys]
    seconds_to_backdate = (days + 2) * 24 * 60 * 60
    change_objects_creation_date_in_noobaa_db(
        bucket_name, object_keys, time.time() - seconds_to_backdate
    )


def wait_for_storage_class_transition(
    s3_obj,
    bucket_name,
    object_keys,
    target_storage_class,
    prefix="",
    timeout=600,
    sleep=30,
):
    """
    Wait for objects in a bucket to transition to the target storage class.

    Args:
        s3_obj (obj): MCG or OBC object
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list): A list of object keys to wait on
        target_storage_class (str): The storage class the objects are expected to
            transition to, e.g. "DEEP_ARCHIVE"
        prefix (str): The prefix of the objects to wait on
        timeout (int): Timeout in seconds
        sleep (int): Sleep interval in seconds between checks

    Raises:
        AssertionError: If not all objects transitioned within the timeout

    """
    # Ensure prefix ends with a slash
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    full_object_keys = [prefix + key for key in object_keys]

    logger.info(
        f"Waiting for objects {full_object_keys} in bucket {bucket_name} to "
        f"transition to {target_storage_class} (timeout: {timeout}s)"
    )

    def _check_all_objects_transitioned():
        for object_key in full_object_keys:
            storage_class = s3_head_object(s3_obj, bucket_name, object_key).get(
                "StorageClass"
            )
            logger.debug(
                f"Object {object_key} storage class is {storage_class!r}, "
                f"waiting for {target_storage_class!r}"
            )
            if storage_class != target_storage_class:
                return False
        return True

    sampler = TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=_check_all_objects_transitioned,
    )
    assert sampler.wait_for_func_status(result=True), (
        f"Objects {full_object_keys} in bucket {bucket_name} did not transition "
        f"to {target_storage_class} within {timeout} seconds"
    )
    logger.info(
        f"Objects {full_object_keys} in bucket {bucket_name} transitioned to "
        f"{target_storage_class}"
    )


def expire_objects_restore(bucket_name, object_keys=[]):
    """
    Expire the restore window of restored archive objects by backdating their
    restore_status.expiry_time in the noobaa-db.

    Note that this is a workaround for the fact that the shortest restore window
    is 1 day, which is too long for the tests to wait. Backdating the expiry makes
    the objects eligible for the ObjectsReclaimer, which purges the temporary
    STANDARD restore copy and reverts them to archive-only.

    Args:
        bucket_name (str): The name of the bucket where the objects reside
        object_keys (list): A list of object keys whose restore window to expire
            Note:
                If object_keys is empty, all restored objects in the bucket will
                be affected.

    """
    logger.info(
        f"Expiring the restore window of objects in bucket {bucket_name} "
        f"by backdating their restore expiry"
    )
    past_expiry = "2000-01-01T00:00:00.000Z"
    psql_query = (
        "UPDATE objectmds "
        "SET data = jsonb_set(data, '{restore_status,expiry_time}', "
        f"to_jsonb('{past_expiry}'::text)) "
        "WHERE data->>'bucket' IN ( "
        "SELECT _id "
        "FROM buckets "
        f"WHERE data->>'name' = '{bucket_name}') "
        "AND data ? 'restore_status'"
    )
    if object_keys:
        escaped_keys = ", ".join("'" + k.replace("'", "''") + "'" for k in object_keys)
        psql_query += f" AND data->>'key' = ANY(ARRAY[{escaped_keys}])"
    psql_query += ";"
    exec_nb_db_query(psql_query)
