# Unreleased ACM / MCE from the ART FBC catalog (OCP 5.1+)

## Summary

Starting with OCP 5.1, unreleased ACM and MCE are installed from the ART file-based
catalog `quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc` instead of the
`quay.io:443/acm-d/{acm,mce}-dev-catalog` images used by earlier versions.
Lower OCP versions keep the previous behavior.

The new flow applies only to **unreleased** ACM/MCE:

- ACM: `acm_hub_unreleased: true`
  (set automatically for OCP versions not listed in `ocp_to_acm_unreleased_mapping`,
  see [acm-submariner-versioning.md](acm-submariner-versioning.md))
- MCE: `unreleased_mce: true`

Released ACM/MCE are installed from the default catalog and are not affected.

---

## What changes for OCP >= 5.1

| Item | OCP < 5.1 | OCP >= 5.1 |
|---|---|---|
| Catalog image | `quay.io:443/acm-d/<acm\|mce>-dev-catalog:<DOWNSTREAM tag>` | `quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc@<digest>` |
| Lookup of the image | `skopeo inspect` (`get_acm_mce_build_tag()`) | `oc image info` (`get_art_fbc_digest()`) |
| IDMS | `acm-idms` (`acm_brew_idms.yaml`) | `acm-art-mirror` (`acm_art_fbc_idms.yaml`), existing `acm-idms` is deleted |
| CatalogSource names | `acm-dev-catalog`, `mce-dev-catalog` | unchanged |

The gate is `is_acm_mce_art_fbc_flow()` in `ocs_ci/utility/utils.py`: OCP version >= 5.1.
In a multicluster run the OCP version of the active ACM hub cluster is the single authority (the order of the clusters
in the configuration does not matter, passive hubs of a different version do not change the decision), so the hubs and
the managed clusters (for example a cluster where MCE is deployed) all use `acm-art-mirror`, regardless of the cluster
context the code runs in. In a single cluster run the OCP version of that cluster is used.

### Image tag and digest

The tag is built from the ACM/MCE version (`acm_version`, `mce_version`) and the OCP
version (major.minor of `DEPLOYMENT["installer_version"]`):

```
acm-<acm_version>__v<ocp_version>__multiclusterhub-rhel9
mce-<mce_version>__v<ocp_version>__backplane-rhel9-operator
```

For example, for OCP 4.22, ACM 2.16 and MCE 2.11:

```bash
oc image info --filter-by-os linux/amd64 \
  quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc:acm-2.16__v4.22__multiclusterhub-rhel9 -o json
oc image info --filter-by-os linux/amd64 \
  quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc:mce-2.11__v4.22__backplane-rhel9-operator -o json
```

The `digest` field of the output is used. If `data/pull-secret` exists it is passed as
`--registry-config`. The CatalogSource image is then:

```
quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc@sha256:<digest>
```

### ImageDigestMirrorSet

`create_mce_catsrc()` (`ocs_ci/utility/multicluster.py`):

1. applies `ocs_ci/templates/acm-deployment/acm_art_fbc_idms.yaml` (`acm-art-mirror`) and waits for the MachineConfigPools to be updated, skipped if `acm-art-mirror` already exists
2. only then deletes the `acm-idms` IDMS (created by ocs-ci for earlier versions) and waits for the MachineConfigPools again, skipped if `acm-idms` does not exist

An already existing `acm-art-mirror` is not re-applied, so its content is not updated.
Creating/deleting an IDMS is skipped if it is already done, but the MachineConfigPools are always verified
(`wait_for_machineconfigpools_updated()`: Updated, not Updating, not Degraded, all machines updated and ready)
before `acm-idms` is deleted and before returning, so a retry of an interrupted run does not retire `acm-idms`
or continue before the nodes run the new configuration. When the pools are already updated this returns immediately.

`acm-idms` is **kept** (a warning is logged) if a CatalogSource on the cluster still uses the Brew images
(`quay.io:443/acm-d/{acm,mce}-dev-catalog` or `brew.registry.redhat.io/rh-osbs/iib`, for example the OADP catalog),
because `acm-art-mirror` does not contain all the Brew routes (for example OADP).

If applying `acm-art-mirror` fails, the error is raised, `acm-idms` is kept and the CatalogSource is not created.
This applies to ACM and MCE installation and to MCE upgrade, which share `create_mce_catsrc()`.

Other IDMS/ICSP on the cluster are not touched.

### ACM clusters and clusters imported to ACM

If the active ACM hub is unreleased (`acm_hub_unreleased: true`) and the art-fbc flow is on, the same steps
(`apply_acm_art_fbc_idms()`) are also run on all ACM clusters (active and passive) and on every cluster
imported to the hub, before the import
(`import_clusters_with_acm()` and `import_recovery_clusters_with_acm()` in `ocs_ci/ocs/acm/acm.py`).
The recovery cluster import applies it only on the recovery cluster (`include_acm_hubs=False`), so a failure on another
ACM hub can not block the recovery after the old primary cluster is detached; the hubs were handled by the initial import.
They then get `acm-art-mirror` and no `acm-idms`, even if no ACM/MCE is deployed on them.
Clusters that already have `acm-art-mirror` are skipped, disconnected clusters are not touched.
The tests that applied `acm-idms` to all clusters before the import (`test_acm_import`, `test_deploy_rdr`)
skip it when the art-fbc flow is used.

In a multicluster run with ACM cluster(s) the OCP version of the active ACM cluster decides if the art-fbc flow is used.
If there is no ACM cluster in the run (for example MCE only), the OCP version of the current cluster is used.

---

## Overriding the image

Set `acm_unreleased_image` and/or `mce_unreleased_image` in `ENV_DATA`. Each accepts:

| Value | Result | `oc image info` |
|---|---|---|
| `sha256:...` | `art-fbc@sha256:...` | not run |
| a tag, e.g. `mce-5.1__v4.22__backplane-rhel9-operator` | resolved to a digest, `art-fbc@<digest>` | run |
| a full image reference (contains `/`) | used as is | not run |
| not set | tag is built from versions (see above) and resolved | run |

ACM and MCE are independent, so the forms can be mixed:

```yaml
# conf/ocsci/acm_mce_image_override.yaml
---
ENV_DATA:
  acm_unreleased_image: "sha256:92cae8a8a76996ce48329e18e2f7dd96fc140a5c704e852920884bc4c2f77160"
  mce_unreleased_image: "mce-5.1__v4.22__backplane-rhel9-operator"
```

```bash
run-ci ... --ocsci-conf conf/ocsci/acm_mce_image_override.yaml
```

During an MCE upgrade, `UPGRADE["upgrade_mce_registry_image"]` (full image reference)
still takes precedence when patching the `mce-dev-catalog` CatalogSource.

---

## Code reference

| Function | File |
|---|---|
| `is_acm_mce_art_fbc_flow()`, `get_art_fbc_digest()`, `get_art_fbc_catsrc_image()` | `ocs_ci/utility/utils.py` |
| `create_mce_catsrc()` | `ocs_ci/utility/multicluster.py` |
| `Deployment.deploy_acm_hub_unreleased_konflux()` | `ocs_ci/deployment/deployment.py` |
| `MCEInstaller._get_desired_mce_catalog_image()` | `ocs_ci/deployment/mce.py` |
| `ART_FBC_IMAGE`, `ACM_ART_FBC_BUNDLE`, `MCE_ART_FBC_BUNDLE`, `ACM_ART_FBC_IDMS_YAML` | `ocs_ci/ocs/constants.py` |
