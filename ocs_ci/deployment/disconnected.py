"""
This module contains functionality required for disconnected installation.
"""

import glob
import logging
import os
from pathlib import Path
import shutil
import tempfile

import yaml

from ocs_ci.framework import config
from ocs_ci.helpers.disconnected import get_oc_mirror_tool, get_opm_tool
from ocs_ci.deployment.helpers.idms_parser import convert_idms_to_registries_conf
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed, NotFoundError
from ocs_ci.ocs.resources.catalog_source import CatalogSource, disable_default_sources
from ocs_ci.utility.deployment import (
    get_and_apply_idms_from_catalog,
)
from ocs_ci.utility import templating
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import (
    create_directory_path,
    exec_cmd,
    get_latest_ds_olm_tag,
    get_ocp_release_mirror_path,
    get_ocp_version,
    login_to_mirror_registry,
    prepare_customized_pull_secret,
    wait_for_machineconfigpool_status,
)
from ocs_ci.utility.version import (
    get_semantic_ocp_running_version,
    get_semantic_ocs_version_from_config,
    VERSION_4_10,
)

logger = logging.getLogger(__name__)


def mirror_fdf_catalog_via_oc_mirror(
    catalog_image,
    mirror_registry=None,
    configure_registries=False,
):
    """
    Mirror FDF catalog and related images using oc-mirror tool.

    This is a convenience wrapper around mirror_index_image_via_oc_mirror()
    specifically for FDF catalogs with FDF-specific defaults.

    Args:
        catalog_image (str): FDF catalog image URL
            Example: cp.stg.icr.io/cp/df/isf-data-foundation-catalog:v4.20
        mirror_registry (str): Target mirror registry. If None, uses config.DEPLOYMENT['mirror_registry'].
        configure_registries (bool): Whether to configure /etc/containers/registries.conf for internal images

    Returns:
        str: mirrored catalog image URL

    Note:
        Mirror registry credentials (mirror_registry_user, mirror_registry_password) should be set in
        config.DEPLOYMENT before calling this function, or they will be read from the pull secret.

    """
    logger.info(f"Mirroring FDF catalog: {catalog_image}")

    # Call the generic function with FDF-specific parameters
    # mirror_registry is passed directly - no need to modify global config
    return mirror_index_image_via_oc_mirror(
        index_image=catalog_image,
        packages=None,  # Mirror entire FDF catalog (no package filtering)
        idms=None,
        idms_name_prefix="fdf",  # Use 'fdf' prefix for IDMS naming
        configure_registries=configure_registries,  # FDF-specific feature
        mirror_registry=mirror_registry,
        registries_template=constants.FDF_REGISTRIES_CONF_TEMPLATE,
    )


def tag_fdf_catalog_adjacent_versions(
    catalog_image,
    mirror_registry=None,
):
    """
    Create adjacent (N-1, N, N+1) major.minor version tag aliases on the mirror registry
    for the mirrored FDF catalog image.

    This ensures that regardless of whether Fusion requests the current OCP version tag,
    a previous version tag, or a next version tag, the image can be pulled from the mirror registry.

    Args:
        catalog_image (str): Source FDF catalog image URL
        (e.g., cp.stg.icr.io/cp/df/isf-data-foundation-catalog:v4.20.3-2)
        mirror_registry (str): Target mirror registry. If None, uses config.DEPLOYMENT['mirror_registry'].

    """
    if not mirror_registry:
        mirror_registry = config.DEPLOYMENT.get("mirror_registry")

    if not mirror_registry:
        logger.warning("Mirror registry not specified, skipping adjacent tag creation.")
        return

    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")

    # Extract source tag
    tag = ""
    if ":" in catalog_image:
        tag = catalog_image.split(":")[-1]
    elif config.DEPLOYMENT.get("fdf_image_tag"):
        tag = config.DEPLOYMENT.get("fdf_image_tag")
    elif config.ENV_DATA.get("fdf_version"):
        tag = config.ENV_DATA.get("fdf_version")

    if not tag:
        logger.warning(
            "Could not determine catalog image tag, skipping adjacent tag creation."
        )
        return

    # Derive version subpath matching the mirroring destination (e.g., v4.20.3-2 -> 4-20-3-2)
    version_subpath = tag.lstrip("v").replace(".", "-")
    clean_mirror_registry = mirror_registry.rstrip("/")
    # If the user-provided mirror_registry already contains the version subpath, avoid duplicating it
    if clean_mirror_registry.endswith(version_subpath):
        target_mirror_url = clean_mirror_registry
    else:
        target_mirror_url = f"{clean_mirror_registry}/{version_subpath}"

    catalog_repo = f"{target_mirror_url}/cpopen/isf-data-foundation-catalog"
    source_image = f"{catalog_repo}:{tag}"

    # Compute adjacent tags (N-1, N, N+1)
    clean_tag = tag.lstrip("v")
    parts = clean_tag.split(".")
    adjacent_tags = set()
    try:
        major = int(parts[0])
        minor = int(parts[1].split("-")[0])
        for m in [minor - 1, minor, minor + 1]:
            if m >= 0:
                ver_str = f"{major}.{m}"
                adjacent_tags.add(f"v{ver_str}")
                adjacent_tags.add(ver_str)
    except (ValueError, IndexError):
        adjacent_tags.add(tag)
        adjacent_tags.add(f"v{clean_tag}")
        adjacent_tags.add(clean_tag)

    logger.info(
        f"Creating adjacent version tags for FDF catalog on mirror registry: {adjacent_tags}"
    )

    for extra_tag in adjacent_tags:
        if extra_tag == tag:
            continue
        dest_image = f"{catalog_repo}:{extra_tag}"
        logger.info(f"Tagging {source_image} -> {dest_image}")
        cmd = (
            f"skopeo copy --all --authfile {pull_secret_path} "
            f"--dest-tls-verify=false --src-tls-verify=false "
            f"docker://{source_image} docker://{dest_image}"
        )
        try:
            exec_cmd(cmd)
        except Exception as e:
            logger.warning(f"Failed to create tag {dest_image}: {e}")


def delete_stale_fdf_itms(keep):
    """
    Delete the FDF catalog ImageTagMirrorSets left by previous mirroring runs.

    Older runs named the ImageTagMirrorSet after the mirrored version, so each
    run added a new one for the same source. CRI-O merges the mirrors of all
    of them and pulls from the first one that has the requested tag, which can
    resolve a tag to a previously mirrored build.

    Args:
        keep (str): Name of the ImageTagMirrorSet that must not be deleted.

    """
    resources = (
        exec_cmd("oc get imagetagmirrorset -o name", silent=True)
        .stdout.decode()
        .split()
    )
    for resource in resources:
        name = resource.split("/")[-1]
        if name != keep and name.startswith("isf-fdf-itms"):
            logger.info(
                "Deleting ImageTagMirrorSet '%s' from a previous mirroring run", name
            )
            exec_cmd(f"oc delete imagetagmirrorset {name}")


def get_csv_from_image(bundle_image):
    """
    Extract clusterserviceversion.yaml file from operator bundle image.

    Args:
        bundle_image (str): OCS operator bundle image

    Returns:
        dict: loaded yaml from CSV file

    """
    manifests_dir = os.path.join(
        config.ENV_DATA["cluster_path"], constants.MANIFESTS_DIR
    )
    ocs_operator_csv_yaml = os.path.join(manifests_dir, constants.OCS_OPERATOR_CSV_YAML)
    create_directory_path(manifests_dir)

    with prepare_customized_pull_secret(bundle_image) as authfile_fo:
        exec_cmd(
            f"oc image extract --registry-config {authfile_fo.name} "
            f"{bundle_image} --confirm "
            f"--path /manifests/ocs-operator.clusterserviceversion.yaml:{manifests_dir}"
        )

    try:
        with open(ocs_operator_csv_yaml) as f:
            return yaml.safe_load(f)
    except FileNotFoundError as err:
        logger.error(f"File {ocs_operator_csv_yaml} does not exists ({err})")
        raise


def mirror_images_from_mapping_file(mapping_file, idms=None, ignore_image=None):
    """
    Mirror images based on mapping.txt file.

    Args:
        mapping_file (str): path to mapping.txt file
        idms (dict): ImageDigestMirrorSet used for mirroring (workaround for
            stage images, which are pointing to different registry than they
            really are)
        ignore_image: image which should be ignored when applying idms
            (mirrored index image)

    """
    if idms:
        # update mapping.txt file with urls updated based on provided
        # ImageDigestMirrorSet
        with open(mapping_file) as mf:
            mapping_file_content = []
            for line in mf:
                # exclude ignore_image
                if ignore_image and ignore_image in line:
                    continue
                # apply any matching policy to all lines from mapping file
                for policy in idms["spec"]["imageDigestMirrors"]:
                    # we use only first defined mirror for particular source,
                    # because we don't use any IDMS with more mirrors for one
                    # source and it will make the logic very complex and
                    # confusing
                    line = line.replace(policy["source"], policy["mirrors"][0])
                mapping_file_content.append(line)
        # write mapping file to disk
        mapping_file = "_updated".join(os.path.splitext(mapping_file))
        with open(mapping_file, "w") as f:
            f.writelines(mapping_file_content)

    # mirror images based on the updated mapping file
    # ignore errors, because some of the images might be already mirrored
    # via the `oc adm catalog mirror ...` command and not available on the
    # mirror
    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
    exec_cmd(
        f"oc image mirror --filter-by-os='.*' -f {mapping_file} "
        f"--insecure --registry-config={pull_secret_path} "
        "--max-per-registry=2 --continue-on-error=true --skip-missing=true",
        timeout=18000,
        ignore_error=True,
    )


def prune_and_mirror_index_image(
    index_image,
    mirrored_index_image,
    packages,
    idms=None,
):
    """
    Prune given index image and push it to mirror registry, mirror all related
    images to mirror registry and create relevant imageContentSourcePolicy
    This uses `opm index prune` command, which supports only sqlite-based
    catalogs (<= OCP 4.10), for >= OCP 4.11 use `oc-mirror` tool implemented in
    mirror_index_image_via_oc_mirror(...) function.

    Args:
        index_image (str): index image which will be pruned and mirrored
        mirrored_index_image (str): mirrored index image which will be pushed to
            mirror registry
        packages (list): list of packages to keep
        idms (dict): ImageDigestMirrorSet used for mirroring (workaround for
            stage images, which are pointing to different registry than they
            really are)

    Returns:
        str: path to generated catalogSource.yaml file

    """
    get_opm_tool()
    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")

    # prune an index image
    logger.info(
        f"Prune index image {index_image} -> {mirrored_index_image} "
        f"(packages: {', '.join(packages)})"
    )
    cmd = (
        f"opm index prune -f {index_image} "
        f"-p {','.join(packages)} "
        f"-t {mirrored_index_image}"
    )
    if config.DEPLOYMENT.get("opm_index_prune_binary_image"):
        cmd += (
            f" --binary-image {config.DEPLOYMENT.get('opm_index_prune_binary_image')}"
        )
    # opm tool doesn't have --authfile parameter, we have to supply auth
    # file through env variable
    os.environ["REGISTRY_AUTH_FILE"] = pull_secret_path
    exec_cmd(cmd)

    # login to mirror registry
    login_to_mirror_registry(pull_secret_path)

    # push pruned index image to mirror registry
    logger.info(f"Push pruned index image to mirror registry: {mirrored_index_image}")
    cmd = f"podman push --authfile {pull_secret_path} --tls-verify=false {mirrored_index_image}"
    exec_cmd(cmd)

    # mirror related images (this might take very long time)
    logger.info(f"Mirror images related to index image: {mirrored_index_image}")
    cmd = (
        f"oc adm catalog mirror {mirrored_index_image} -a {pull_secret_path} --insecure "
        f"{config.DEPLOYMENT['mirror_registry']} --index-filter-by-os='.*' --max-per-registry=2"
    )
    oc_acm_result = exec_cmd(cmd, timeout=7200)

    for line in oc_acm_result.stdout.decode("utf-8").splitlines():
        if "wrote mirroring manifests to" in line:
            break
    else:
        raise NotFoundError(
            "Manifests directory not printed to stdout of 'oc adm catalog mirror ...' command."
        )
    mirroring_manifests_dir = line.replace("wrote mirroring manifests to ", "")
    logger.debug(f"Mirrored manifests directory: {mirroring_manifests_dir}")

    if idms:
        # update mapping.txt file with urls updated based on provided
        # imageDigestMirrorSet
        mapping_file = os.path.join(
            f"{mirroring_manifests_dir}",
            "mapping.txt",
        )
        mirror_images_from_mapping_file(
            mapping_file, ignore_image=mirrored_index_image, idms=idms
        )

    # create imageDigestMirrorSet
    idms_file = os.path.join(
        f"{mirroring_manifests_dir}",
        "imageDigestMirrorSet.yaml",
    )
    # make idms name unique - append run_id
    with open(idms_file) as f:
        idms_content = yaml.safe_load(f)
    idms_content["metadata"]["name"] += f"-{config.RUN['run_id']}"
    with open(idms_file, "w") as f:
        yaml.dump(idms_content, f)
    exec_cmd(f"oc apply -f {idms_file}")
    wait_for_machineconfigpool_status("all")

    cs_file = os.path.join(
        f"{mirroring_manifests_dir}",
        "catalogSource.yaml",
    )
    return cs_file


@retry((CommandFailed, NotFoundError), tries=3, delay=10, backoff=2)
def mirror_index_image_via_oc_mirror(
    index_image,
    packages=None,
    idms=None,
    idms_name_prefix="odf",
    configure_registries=False,
    mirror_registry=None,
    registries_template=None,
):
    """
    Mirror all images required for ODF deployment and testing to mirror
    registry via `oc-mirror` tool and create relevant
    imageContentSourcePolicy/imageDigestMirrorSet.
    https://github.com/openshift/oc-mirror

    Args:
        index_image (str): index image which will be pruned and mirrored
        packages (list): list of packages to keep. If None or empty, mirrors entire catalog
        idms (dict): ImageDigestMirrorSet used for mirroring (workaround for
            stage images, which are pointing to different registry than they
            really are)
        idms_name_prefix (str): Prefix for IDMS name (default: "odf")
        configure_registries (bool): Whether to configure /etc/containers/registries.conf
        mirror_registry (str): Target mirror registry. If None, uses config.DEPLOYMENT['mirror_registry']

    Returns:
        str: mirrored index image

    """
    get_oc_mirror_tool()
    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")

    # Use provided mirror_registry or fall back to config
    if not mirror_registry:
        mirror_registry = config.DEPLOYMENT.get("mirror_registry")

    # login to mirror registry
    login_to_mirror_registry(pull_secret_path)

    # oc mirror tool doesn't have --authfile or similar parameter, we have to
    # make the auth file available in the ~/.docker/config.json location
    docker_config_file = "~/.docker/config.json"
    if not os.path.exists(os.path.expanduser(docker_config_file)):
        os.makedirs(os.path.expanduser("~/.docker/"), exist_ok=True)
        os.symlink(pull_secret_path, os.path.expanduser(docker_config_file))

    # Track generated registries.conf file for cleanup
    generated_registries_conf_file = None

    # Configure registries.conf for mirror redirects
    # This can be from a static template (FDF) or dynamically generated from IDMS (ODF unreleased)
    registries_content = None
    conf_file_name = None

    if (
        configure_registries
        and registries_template
        and os.path.exists(registries_template)
    ):
        # Use static template for FDF internal images
        logger.info(
            "Configuring registry mirrors from template using registries.conf.d/"
        )
        with open(registries_template, "r") as f:
            registries_content = f.read()
        conf_file_name = "ocs-ci-fdf-mirrors.conf"
    elif idms:
        # Convert IDMS to registries.conf format for unreleased images
        logger.info("Configuring registry mirrors from IDMS using registries.conf.d/")
        registries_content = convert_idms_to_registries_conf(idms)
        # Use run_id to make filename unique for parallel runs
        conf_file_name = f"ocs-ci-idms-{config.RUN['run_id']}.conf"

    if registries_content:
        # Use registries.conf.d/ directory
        registries_dir = Path.home() / ".config" / "containers" / "registries.conf.d"
        registries_dir.mkdir(parents=True, exist_ok=True)

        ocs_ci_conf_file = registries_dir / conf_file_name
        generated_registries_conf_file = ocs_ci_conf_file

        # Write registry configuration directly
        # Don't catch exceptions - fail fast if this critical setup fails
        with open(ocs_ci_conf_file, "w") as f:
            f.write(registries_content)
        os.chmod(ocs_ci_conf_file, 0o644)

        logger.info(f"Successfully configured registry mirrors at {ocs_ci_conf_file}")

    # prepare imageset-config.yaml file
    imageset_config_data = templating.load_yaml(constants.OC_MIRROR_IMAGESET_CONFIG_V2)

    # Build catalog entry - only add packages if specified
    catalog_entry = {"catalog": index_image}
    if packages:
        _packages = [{"name": package} for package in packages]
        catalog_entry["packages"] = _packages

    imageset_config_data["mirror"]["operators"].append(catalog_entry)
    imageset_config_file = os.path.join(
        config.ENV_DATA["cluster_path"],
        f"imageset-config-{config.RUN['run_id']}.yaml",
    )
    templating.dump_data_to_temp_yaml(imageset_config_data, imageset_config_file)

    # Determine target mirror path for oc mirror
    target_mirror_url = mirror_registry.rstrip("/")
    version_subpath = None
    if idms_name_prefix == "fdf":
        # Extract tag from index_image or config (e.g. v4.20.3-2 -> 4-20-3-2)
        tag = ""
        if ":" in index_image:
            tag = index_image.split(":")[-1]
        elif config.DEPLOYMENT.get("fdf_image_tag"):
            tag = config.DEPLOYMENT.get("fdf_image_tag")
        elif config.ENV_DATA.get("fdf_version"):
            tag = config.ENV_DATA.get("fdf_version")

        if tag:
            # Format tag to sanitized version subpath (e.g., v4.20.3-2 -> 4-20-3-2)
            version_subpath = tag.lstrip("v").replace(".", "-")
            if not target_mirror_url.endswith(version_subpath):
                target_mirror_url = f"{target_mirror_url}/{version_subpath}"
            logger.info(
                f"Using versioned target subpath for FDF mirroring: {target_mirror_url}"
            )

    # mirror required images
    logger.info(f"Mirror required images to mirror registry {target_mirror_url}")

    # Mirror required images
    # With registries.conf configured, oc mirror will apply IDMS rules automatically
    # during the mirroring process, eliminating the need for a second dry-run pass
    try:
        cmd = (
            f"oc mirror --config {imageset_config_file} "
            f"docker://{target_mirror_url} "
            "--workspace file://oc-mirror-workspace/results-files --v2 "
            "--dest-tls-verify=false --image-timeout 30m "
        )
        exec_cmd(cmd, timeout=18000)

        # look for manifests directory with Image mapping, CatalogSource and IDMS
        # manifests
        mirroring_manifests_dir = glob.glob("oc-mirror-workspace/results-*")
        if not mirroring_manifests_dir:
            raise NotFoundError(
                "Manifests directory created by 'oc mirror ...' command not found."
            )
        mirroring_manifests_dir.sort(reverse=True)
        mirroring_manifests_dir = mirroring_manifests_dir[0]
        logger.debug(f"Mirrored manifests directory: {mirroring_manifests_dir}")

        # create ImageDigestMirrorSet
        idms_file = os.path.join(
            f"{mirroring_manifests_dir}",
            "working-dir/cluster-resources/idms-oc-mirror.yaml",
        )

        # make idms name unique - append run_id with configurable prefix
        with open(idms_file) as f:
            idms_content = yaml.safe_load(f)
        idms_content["metadata"]["name"] = f"{idms_name_prefix}-{config.RUN['run_id']}"
        with open(idms_file, "w") as f:
            yaml.dump(idms_content, f)
        exec_cmd(f"oc apply -f {idms_file}")

        # create and apply ITMS for FDF catalog image tag resolution
        if idms_name_prefix == "fdf":
            itms_file = os.path.join(
                f"{mirroring_manifests_dir}",
                "working-dir/cluster-resources/itms-oc-mirror.yaml",
            )
            # A single ImageTagMirrorSet for the FDF catalog, replaced on every
            # mirroring run. Keeping one per version would leave CRI-O with
            # several mirrors for the same source: it merges them and pulls from
            # the first one holding the requested tag, which - thanks to the
            # adjacent version tags - can be an older build.
            itms_name = "isf-fdf-itms"
            itms_content = {
                "apiVersion": "config.openshift.io/v1",
                "kind": "ImageTagMirrorSet",
                "metadata": {
                    "name": itms_name,
                },
                "spec": {
                    "imageTagMirrors": [
                        {
                            "mirrors": [
                                f"{target_mirror_url}/cpopen/isf-data-foundation-catalog"
                            ],
                            "source": "icr.io/cpopen/isf-data-foundation-catalog",
                            "mirrorSourcePolicy": "AllowContactingSource",
                        }
                    ]
                },
            }
            with open(itms_file, "w") as f:
                yaml.dump(itms_content, f)
            logger.info(f"ImageTagMirrorSet written to {itms_file}")
            exec_cmd(f"oc apply -f {itms_file}")
            # Drop the rules of the previous runs once the new one is in place, so
            # that the nodes are never left without a mirror for the catalog. Both
            # changes are rendered by the MCO before the rollout waited for below.
            delete_stale_fdf_itms(keep=itms_name)

        wait_for_machineconfigpool_status("all")

        # get mirrored index image url from prepared catalogSource file
        cs_file = glob.glob(
            os.path.join(
                f"{mirroring_manifests_dir}",
                "working-dir/cluster-resources/cs*.yaml",
            )
        )
        if not cs_file:
            raise NotFoundError(
                f"CatalogSource file not found in the '{mirroring_manifests_dir}'."
            )

        with open(cs_file[0]) as f:
            cs_content = yaml.safe_load(f)

        return cs_content["spec"]["image"]
    finally:
        # Archive generated registries.conf file to logs directory for debugging/reference
        if generated_registries_conf_file and os.path.exists(
            generated_registries_conf_file
        ):
            try:
                log_dir = config.RUN["log_dir"]
                log_file = os.path.join(
                    log_dir, os.path.basename(generated_registries_conf_file)
                )
                shutil.move(str(generated_registries_conf_file), log_file)
                logger.info(f"Archived registries.conf to logs: {log_file}")
            except Exception as e:
                logger.warning(f"Failed to archive registries.conf file: {e}")


def prepare_disconnected_ocs_deployment(upgrade=False):
    """
    Prepare disconnected ocs deployment:
    - mirror required images from redhat-operators
    - get related images from OCS operator bundle csv
    - mirror related images to mirror registry
    - create imageContentSourcePolicy for the mirrored images
    - disable the default OperatorSources

    Args:
        upgrade (bool): is this fresh installation or upgrade process
            (default: False)

    Returns:
        str: mirrored OCS registry image prepared for disconnected installation
            or None (for live deployment)

    """
    ocs_version = get_semantic_ocs_version_from_config()
    if config.DEPLOYMENT.get("stage_rh_osbs"):
        raise NotImplementedError(
            "Disconnected installation from stage is not implemented!"
        )

    logger.info(
        f"Prepare for disconnected OCS {'upgrade' if upgrade else 'installation'}"
    )
    # Disable the default sources
    disable_default_sources()

    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")

    # login to mirror registry
    login_to_mirror_registry(pull_secret_path)

    # prepare main index image (redhat-operators-index for live deployment or
    # ocs-registry image for unreleased version)
    if (not upgrade and config.DEPLOYMENT.get("live_deployment")) or (
        upgrade
        and config.DEPLOYMENT.get("live_deployment")
        and config.UPGRADE.get("upgrade_in_current_source", False)
    ):
        index_image = (
            f"{config.DEPLOYMENT['cs_redhat_operators_image']}:v{get_ocp_version()}"
        )
        mirrored_index_image = (
            f"{config.DEPLOYMENT['mirror_registry']}/{constants.MIRRORED_INDEX_IMAGE_NAMESPACE}/"
            f"{constants.MIRRORED_INDEX_IMAGE_NAME}:v{get_ocp_version()}"
        )
    else:
        if upgrade:
            index_image = config.UPGRADE.get("upgrade_ocs_registry_image", "")
        else:
            index_image = config.DEPLOYMENT.get("ocs_registry_image", "")

        ocs_registry_image_and_tag = index_image.rsplit(":", 1)
        image_tag = (
            ocs_registry_image_and_tag[1]
            if len(ocs_registry_image_and_tag) == 2
            else None
        )
        if not image_tag:
            image_tag = get_latest_ds_olm_tag(
                upgrade=False if upgrade else config.UPGRADE.get("upgrade", False),
                latest_tag=config.DEPLOYMENT.get("default_latest_tag", "latest"),
            )
            index_image = f"{config.DEPLOYMENT['default_ocs_registry_image'].split(':')[0]}:{image_tag}"
        mirrored_index_image = f"{config.DEPLOYMENT['mirror_registry']}{index_image[index_image.index('/'):]}"
    logger.debug(f"index_image: {index_image}")

    if get_semantic_ocp_running_version() <= VERSION_4_10:
        # For OCP 4.10 and older, we have to use `opm index prune ...` and
        # `oc adm catalog mirror ...` approach
        prune_and_mirror_index_image(
            index_image,
            mirrored_index_image,
            constants.DISCON_CL_REQUIRED_PACKAGES,
        )
    else:
        # For OCP 4.11 and higher, we have to use new tool `oc-mirror`, because
        # the `opm index prune ...` doesn't support file-based catalog image
        # The `oc-mirror` tool is a technical preview in OCP 4.10, so we might
        # try to use it also there.
        # https://cloud.redhat.com/blog/how-oc-mirror-will-help-you-reduce-container-management-complexity

        idms_file = get_and_apply_idms_from_catalog(image=index_image, apply=False)
        idms = {}
        if idms_file:
            with open(idms_file) as f:
                idms = yaml.safe_load(f)

        mirrored_index_image = mirror_index_image_via_oc_mirror(
            index_image,
            constants.DISCON_CL_REQUIRED_PACKAGES_PER_ODF_VERSION[f"{ocs_version}"],
            idms=idms,
        )
    logger.debug(f"mirrored_index_image: {mirrored_index_image}")

    # in case of live deployment, we have to create the mirrored
    # redhat-operators catalogsource
    if config.DEPLOYMENT.get("live_deployment"):
        # create redhat-operators CatalogSource
        catalog_source_data = templating.load_yaml(constants.CATALOG_SOURCE_YAML)

        # workaround for https://github.com/red-hat-storage/ocs-ci/issues/15085
        # Remove extractContent for disconnected deployments to avoid init container issues
        # in air-gapped environments while keeping memoryTarget to prevent OOM
        if "grpcPodConfig" in catalog_source_data.get("spec", {}):
            catalog_source_data["spec"]["grpcPodConfig"].pop("extractContent", None)

        catalog_source_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="catalog_source_manifest", delete=False
        )
        catalog_source_data["spec"]["image"] = f"{mirrored_index_image}"
        catalog_source_data["metadata"]["name"] = constants.OPERATOR_CATALOG_SOURCE_NAME
        catalog_source_data["spec"]["displayName"] = "Red Hat Operators - Mirrored"
        # remove ocs-operator-internal label
        catalog_source_data["metadata"]["labels"].pop("ocs-operator-internal", None)

        templating.dump_data_to_temp_yaml(
            catalog_source_data, catalog_source_manifest.name
        )
        exec_cmd(
            f"oc {'replace' if upgrade else 'apply'} -f {catalog_source_manifest.name}"
        )
        catalog_source = CatalogSource(
            resource_name=constants.OPERATOR_CATALOG_SOURCE_NAME,
            namespace=constants.MARKETPLACE_NAMESPACE,
        )
        # Wait for catalog source is ready
        catalog_source.wait_for_state("READY")

    if (not upgrade and config.DEPLOYMENT.get("live_deployment")) or (
        upgrade
        and config.DEPLOYMENT.get("live_deployment")
        and config.UPGRADE.get("upgrade_in_current_source", False)
    ):
        return None
    else:
        return mirrored_index_image


@retry((CommandFailed,), tries=3, delay=10, backoff=2)
def mirror_ocp_release_images(ocp_image_path, ocp_version):
    """
    Mirror OCP release images to mirror registry.

    Args:
        ocp_image_path (str): OCP release image path
        ocp_version (str): OCP release image version or checksum (starting with sha256:)

    Returns:
        tuple (str, str, str, str): tuple with four strings:
            - mirrored image path,
            - tag or checksum
            - imageContentSources (for install-config.yaml)
            - ImageDigestMirrorSet (for running cluster)
    """
    if ocp_version.startswith("sha256"):
        mirror_path = (
            constants.OCP_RELEASE_IMAGE_MIRROR_PATH_V5
            if "release-5" in ocp_image_path
            else constants.OCP_RELEASE_IMAGE_MIRROR_PATH
        )
    else:
        mirror_path = get_ocp_release_mirror_path(ocp_version)
    dest_image_repo = f"{config.DEPLOYMENT['mirror_registry']}/{mirror_path}"
    if ocp_version.startswith("sha256"):
        ocp_image = f"{ocp_image_path}@{ocp_version}"
        dest_ocp_image = f"{dest_image_repo}@{ocp_version}"
    else:
        ocp_image = f"{ocp_image_path}:{ocp_version}"
        dest_ocp_image = f"{dest_image_repo}:{ocp_version}"
    pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
    # login to mirror registry
    login_to_mirror_registry(pull_secret_path)

    # mirror OCP release images (this might take very long time)
    logger.info(f"Mirror images related to OCP release image: {ocp_image}")
    cmd = (
        f"oc adm release mirror -a {pull_secret_path} --insecure "
        f"--max-per-registry=2 --from={ocp_image} "
        f"--to={dest_image_repo} "
        f"--to-release-image={dest_ocp_image} "
        f"--print-mirror-instructions=idms "
        # following two arguments leads to failure of this command, we have to
        # investigate it more to see, if they are required or not
        # f"--release-image-signature-to-dir {config.ENV_DATA['cluster_path']} "
        # "--apply-release-image-signature"
        # f"--print-mirror-instructions=idms", this parameter is added to print
        # instructions of ImageDigestMirrorSet for using images from mirror registries
    )
    result = exec_cmd(cmd, timeout=7200)
    # parse imageContentSources and ImageContentSourcePolicy from oc adm release mirror command output
    stdout_lines = result.stdout.decode().splitlines()
    ics_index = (
        stdout_lines.index(
            "To use the new mirrored repository to install, add the following section to the install-config.yaml:"
        )
        + 2
    )
    idms_index = (
        stdout_lines.index(
            "To use the new mirrored repository for upgrades, use the following to create an ImageDigestMirrorSet:"
        )
        + 2
    )
    ics = "\n".join(stdout_lines[ics_index : stdout_lines.index("", ics_index)])
    idms = "\n".join(stdout_lines[idms_index:])

    # parse haproxy-router image from the oc adm release mirror command output
    haproxy_router_line = [
        line
        for line in stdout_lines
        if "haproxy-router" in line and config.DEPLOYMENT["mirror_registry"] in line
    ][0]
    config.DEPLOYMENT["haproxy_router_image"] = haproxy_router_line.split()[1]

    return (
        f"{config.DEPLOYMENT['mirror_registry']}/{mirror_path}",
        ocp_version,
        ics,
        idms,
    )


def apply_idms(idms_content, name_suffix):
    """
    Apply ImageDigestMirrorSet from the provided YAML content.

    Args:
        idms_content (str): ImageDigestMirrorSet YAML content, e.g. as
            returned by mirror_ocp_release_images()
        name_suffix (str): suffix used to build a unique and descriptive
            name for the applied ImageDigestMirrorSet (e.g. OCP major.minor
            version, with dots replaced by dashes)

    """
    idms_data = yaml.safe_load(idms_content)
    # the name generated by `oc adm release mirror` is a generic placeholder,
    # replace it with something unique and descriptive
    idms_data["metadata"]["name"] = f"ocp-release-mirror-{name_suffix}"
    idms_file = tempfile.NamedTemporaryFile(
        mode="w", prefix="idms-ocp-release-", suffix=".yaml", delete=False
    )
    templating.dump_data_to_temp_yaml(idms_data, idms_file.name)
    logger.info(f"Applying ImageDigestMirrorSet from {idms_file.name}")
    exec_cmd(f"oc apply -f {idms_file.name}")
    wait_for_machineconfigpool_status("all")
