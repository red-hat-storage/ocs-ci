from unittest.mock import Mock, patch

import pytest

from ocs_ci.framework import config
from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants, fill_pool_job
from ocs_ci.utility import utils


@pytest.mark.parametrize("disconnected", [True, False])
def test_fill_pool_job_image(monkeypatch, disconnected):
    monkeypatch.setitem(config.DEPLOYMENT, "disconnected", disconnected)
    mirrored = "mirror.example.com/ocsci/fedora:fio"
    mirror = Mock(return_value=mirrored)
    monkeypatch.setattr(utils, "mirror_image", mirror)
    monkeypatch.setattr(
        helpers, "create_project", Mock(return_value=Mock(namespace="test"))
    )
    create = Mock(return_value=Mock(data={}))
    monkeypatch.setattr(helpers, "create_resource", create)
    monkeypatch.setattr(fill_pool_job, "PVC", Mock())
    monkeypatch.setattr(fill_pool_job, "get_pods_having_label", Mock(return_value=[]))

    fill_pool_job.FillPoolJob().create(name="fill", pvc_name="data")

    job = create.call_args.kwargs
    container = job["spec"]["template"]["spec"]["containers"][0]
    if disconnected:
        mirror.assert_called_once_with(constants.FEDORA_FIO_IMAGE)
        assert container["image"] == mirrored
    else:
        mirror.assert_not_called()
        assert container["image"] == constants.FEDORA_FIO_IMAGE


@pytest.mark.parametrize("disconnected", [True, False])
def test_pull_images_on_workers(monkeypatch, disconnected):
    monkeypatch.setitem(config.DEPLOYMENT, "disconnected", disconnected)
    workers = [Mock(), Mock()]
    for index, worker in enumerate(workers):
        worker.name = f"worker-{index}"
    monkeypatch.setattr(helpers.node, "get_worker_nodes", Mock(return_value=[]))
    monkeypatch.setattr(helpers.node, "get_node_objs", Mock(return_value=workers))
    mirrored = "mirror.example.com/ocsci/nginx:fio"
    with patch.object(helpers, "mirror_image", return_value=mirrored) as mirror:
        helpers.pull_images(constants.NGINX_FIO_IMAGE)

    if disconnected:
        mirror.assert_called_once_with(constants.NGINX_FIO_IMAGE)
        command = f"podman pull --authfile /var/lib/kubelet/config.json {mirrored}"
    else:
        mirror.assert_not_called()
        command = f"podman pull {constants.NGINX_FIO_IMAGE}"
    for worker in workers:
        worker.ocp.exec_oc_debug_cmd.assert_called_once_with(
            worker.name, cmd_list=[command]
        )
