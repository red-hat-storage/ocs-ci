from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants


def _node(name, worker=True, master=False, control_plane=False, tainted=False):
    labels = {}
    if worker:
        labels[constants.WORKER_LABEL] = ""
    if master:
        labels[constants.MASTER_LABEL] = ""
    if control_plane:
        labels["node-role.kubernetes.io/control-plane"] = ""
    spec = {}
    if tainted:
        spec["taints"] = [
            {
                "key": constants.TOLERATION_KEY,
                "value": "true",
                "effect": "NoSchedule",
            }
        ]
    return {"metadata": {"name": name, "labels": labels}, "spec": spec}


def test_all_dedicated_workers_tainted():
    nodes = [
        _node("w1", tainted=True),
        _node("w2", tainted=True),
        _node("m1", master=True, control_plane=True, tainted=False),
    ]
    assert helpers.all_schedulable_workers_have_ocs_storage_taint(nodes) is True


def test_untainted_dedicated_worker_does_not_require_toleration():
    nodes = [
        _node("w1", tainted=True),
        _node("w2", tainted=False),
    ]
    assert helpers.all_schedulable_workers_have_ocs_storage_taint(nodes) is False


def test_compact_cluster_uses_control_plane_workers():
    nodes = [
        _node(f"m{index}", master=True, control_plane=True, tainted=True)
        for index in range(3)
    ]
    assert helpers.all_schedulable_workers_have_ocs_storage_taint(nodes) is True


def test_empty_or_non_worker_nodes():
    assert helpers.all_schedulable_workers_have_ocs_storage_taint([]) is False
    assert (
        helpers.all_schedulable_workers_have_ocs_storage_taint(
            [_node("cp", worker=False, control_plane=True, tainted=True)]
        )
        is False
    )


def test_ensure_ocs_storage_toleration_is_idempotent():
    pod_spec = {"containers": []}
    assert helpers.ensure_ocs_storage_toleration(pod_spec) is True
    assert pod_spec["tolerations"] == [
        {
            "key": constants.TOLERATION_KEY,
            "operator": "Equal",
            "value": "true",
            "effect": "NoSchedule",
        }
    ]
    assert helpers.ensure_ocs_storage_toleration(pod_spec) is False
    assert len(pod_spec["tolerations"]) == 1


def test_apply_toleration_on_pod_and_deployment(monkeypatch):
    monkeypatch.setattr(
        helpers, "cluster_requires_ocs_storage_toleration", lambda: True
    )
    pod_data = {"spec": {"containers": []}}
    assert helpers.apply_ocs_storage_toleration_if_needed(pod_data) is True
    assert pod_data["spec"]["tolerations"][0]["key"] == constants.TOLERATION_KEY

    deployment = {"spec": {"template": {"spec": {"containers": []}}}}
    assert (
        helpers.apply_ocs_storage_toleration_if_needed(deployment, deployment=True)
        is True
    )
    assert (
        deployment["spec"]["template"]["spec"]["tolerations"][0]["key"]
        == constants.TOLERATION_KEY
    )


def test_apply_toleration_skipped_when_workers_are_schedulable(monkeypatch):
    monkeypatch.setattr(
        helpers, "cluster_requires_ocs_storage_toleration", lambda: False
    )
    pod_data = {"spec": {"containers": []}}
    assert helpers.apply_ocs_storage_toleration_if_needed(pod_data) is False
    assert "tolerations" not in pod_data["spec"]
