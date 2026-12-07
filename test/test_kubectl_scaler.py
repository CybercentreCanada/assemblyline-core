import pytest

from time import sleep
from unittest.mock import patch

from assemblyline_core.scaler.scaler_server import ScalerServer
from assemblyline.odm.models.service import Service
from assemblyline.odm.models.config import ServiceNodeSelection, Toleration
from assemblyline.common.version import FRAMEWORK_VERSION, SYSTEM_VERSION
from assemblyline.common.uid import get_random_id
from assemblyline.common import forge

from kubernetes import client as kube_client, config as kube_config
from kubernetes.client import (
    V1ObjectMeta,
    V1Node,
    V1NodeStatus,
    V1Namespace,
    V1Deployment,
    V1DeploymentSpec,
    V1PodTemplateSpec,
    V1PodSpec,
    V1Container,
    V1LabelSelector,
    V1LabelSelectorRequirement,
    V1NodeSpec,
    V1Taint,
    V1PriorityClass,
    V1Toleration
)


class TestKubectlData:
    def __init__(self, uid: str):

        self.uid = uid.lower()

        self.namespace = f"al-{self.uid}"
        self.service_priority = f"sp-{self.uid}"
        self.core_priority = f"cp-{self.uid}"
        self.core_node = f"core-{self.uid}"
        self.node_1 = f"node1-{self.uid}"
        self.node_2 = f"node2-{self.uid}"
        self.node_3 = f"node3-{self.uid}"
        self.default_node_taints = [V1Taint(effect="NoSchedule", key=self.uid)]
        self.default_service_tolerations = [Toleration(
            {"effect": "NoSchedule", "key": self.uid, "operator": "Exists"})]


@pytest.fixture(scope="function")
def new_config():
    config = forge.get_config()
    config.logging.log_level = "INFO"
    config.logging.log_as_json = False
    config.core.metrics.apm_server.server_url = None
    config.core.metrics.export_interval = 1
    config.datastore.archive.enabled = True
    config.core.scaler.service_node_selection = []
    return config

@pytest.fixture(scope='function')
def kubectl_api(new_config):
    kube_config.load_kube_config()
    core_api = kube_client.CoreV1Api()
    app_api = kube_client.AppsV1Api()
    schedule_api = kube_client.SchedulingV1Api()

    test_data = TestKubectlData(get_random_id())

    pod_allocation = {
        "cpu": 32,
        "memory": "512Gi",
        "pods": 1
    }

    try:
        # create a core node for the scaler to be deployed on
        sc_taint_key = f"scaler-{test_data.uid}"
        core = V1Node(metadata=V1ObjectMeta(name=test_data.core_node),
                      status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
                      spec=V1NodeSpec(taints=[V1Taint(effect="NoSchedule", key=sc_taint_key)]))
        core_api.create_node(core)

        # create namespace for each test deployment
        ns = V1Namespace(metadata=V1ObjectMeta(name=test_data.namespace))
        core_api.create_namespace(ns)

        # create priority class
        service_priority_class = V1PriorityClass(
            metadata=V1ObjectMeta(name=test_data.service_priority, namespace=test_data.namespace),
            value=5000, global_default=False)
        schedule_api.create_priority_class(service_priority_class)
        core_priority_class = V1PriorityClass(
            metadata=V1ObjectMeta(name=test_data.core_priority, namespace=test_data.namespace),
            value=10000, global_default=False)
        schedule_api.create_priority_class(core_priority_class)

        # deploying a fake scaler deployment is required to instantiate kubernetes controller.\
        metadata = V1ObjectMeta(name="scaler", labels={"app": "assemblyline", "section": "core", "component": "scaler"})
        container = V1Container(name="scaler", image="test/test-scaler:test")
        toleration = [V1Toleration(key=sc_taint_key, operator="Exists", effect="NoSchedule")]
        pod = V1PodSpec(containers=[container], automount_service_account_token=False, tolerations=toleration)
        template = V1PodTemplateSpec(metadata=metadata, spec=pod)
        selector = V1LabelSelector(match_expressions=[
            V1LabelSelectorRequirement(key="app", values=["assemblyline"], operator="In"),
            V1LabelSelectorRequirement(key="component", values=["scaler"], operator="In"),
            V1LabelSelectorRequirement(key="section", values=["core"], operator="In")])
        spec = V1DeploymentSpec(replicas=int(1), template=template, selector=selector)
        deployment = V1Deployment(kind="Deployment", metadata=metadata, spec=spec)

        app_api.create_namespaced_deployment(body=deployment, namespace=test_data.namespace)

        # create more nodes for testing with taint specific to the current test's deployment
        node1 = V1Node(metadata=V1ObjectMeta(name=test_data.node_1),
                       status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
                       spec=V1NodeSpec(taints=test_data.default_node_taints))
        core_api.create_node(node1)

        node2 = V1Node(metadata=V1ObjectMeta(name=test_data.node_2),
                       status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
                       spec=V1NodeSpec(taints=test_data.default_node_taints))
        core_api.create_node(node2)

        node3 = V1Node(metadata=V1ObjectMeta(name=test_data.node_3),
                       status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
                       spec=V1NodeSpec(taints=test_data.default_node_taints))
        core_api.create_node(node3)
        # add default service taint so other test instance cannot run on the same nodes
        new_config.core.scaler.service_defaults.tolerations = test_data.default_service_tolerations

        yield test_data, core_api, app_api
    finally:
        schedule_api.delete_priority_class(name=test_data.service_priority)
        schedule_api.delete_priority_class(name=test_data.core_priority)

        core_api.delete_namespace(name=test_data.namespace, grace_period_seconds=0)
        core_api.delete_node(test_data.core_node)
        core_api.delete_node(test_data.node_1)
        core_api.delete_node(test_data.node_2)
        core_api.delete_node(test_data.node_3)


@patch("assemblyline_core.scaler.scaler_server.KUBERNETES_AL_CONFIG", "true")
def test_create_service_with_node_selector_no_taint(new_config, datastore_connection, redis_connection, kubectl_api):

    test_data, core_api, _ = kubectl_api

    namespace = test_data.namespace
    # Test Kubernetes nodes labels and taints are setup as such
    # Labels:
    # node1 -> no test label
    # node2 -> label1: test1
    # node3 -> label1: test1
    # Taints:
    # node1 -> no test taint
    # node2 -> no test taint
    # node3 -> key1:value1 (NoSchedule)

    # patch nodes with labels to test selector and tolerations
    node2 = V1Node(metadata=V1ObjectMeta(name=test_data.node_2, labels={"label1": "test1"}))
    core_api.patch_node(body=node2, name=test_data.node_2)

    # applying taint to nodes and also retaining the default taint for this entire environment
    node_taints = test_data.default_node_taints
    node_taints.append(V1Taint(effect="NoSchedule", key="taint1", value="value1"))
    node3 = V1Node(metadata=V1ObjectMeta(name=test_data.node_3, labels={"label1": "test1"}),
                   spec=V1NodeSpec(taints=node_taints))
    core_api.patch_node(body=node3, name=test_data.node_3)

    # service-1: selector label1:test1 => can only be scheduled on node2 (no toleration)
    # service-2: selector label1:test1, toleration for key1:value1 => can be scheduled on node2, node3
    # service-3: no selector => can be scheduled on node1, node2

    service_priority1 = ServiceNodeSelection({
        "service_name": "service-1",
        "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]}})

    new_config.core.scaler.service_node_selection = [service_priority1]

    scaler = None
    with patch("assemblyline_core.scaler.scaler_server.NAMESPACE", namespace):
        scaler = ScalerServer(config=new_config, datastore=datastore_connection, redis=redis_connection,
                              redis_persist=redis_connection,
                              service_priority=test_data.service_priority, core_priority=test_data.core_priority)

    assert scaler is not None
    assert scaler.service_node_affinity_map.get("service-1") is not None
    assert scaler.service_node_tolerations_map.get("service-1") is None

    # Scenario: service 1 can only be scheduled on node2 and each of the 3 nodes only have capacity of 1 pod.
    # Expected: service 1 has 1 running pod on node2 and have 2 pods on pending.
    test_service = Service(
        {
            "name": "service-1",
            "version": f'{FRAMEWORK_VERSION}.{SYSTEM_VERSION}.-1',
            "enabled": True,
            "docker_config": {"image": "somefakedockerimage:latest"},
            "min_instances": 3
        })
    scaler._sync_service(test_service)

    service_pods = None
    pod_running = []
    pod_pending = []

    # retry getting service pods to give kubernetes a few seconds to create pods
    for _i in range(5):
        service_pods = core_api.list_namespaced_pod(namespace=namespace,
                                                    label_selector=f'component={test_service.name}')

        pod_running = list(filter(lambda p: p.status.phase == "Running", service_pods.items))
        pod_pending = list(filter(lambda p: p.status.phase == "Pending", service_pods.items))
        if len(service_pods.items) >= test_service.min_instances and len(pod_running) == 1:
            break
        sleep(1)

    assert service_pods is not None
    assert len(service_pods.items) == test_service.min_instances

    assert len(pod_running) == 1
    assert len(pod_running) + len(pod_pending) == test_service.min_instances

    # make sure the running pod is actually scheduled on node2
    assert pod_running[0].spec.node_name == test_data.node_2


@patch("assemblyline_core.scaler.scaler_server.KUBERNETES_AL_CONFIG", "true")
def test_create_service_with_node_selector_with_taint(new_config, datastore_connection, redis_connection, kubectl_api):

    test_data, core_api, _ = kubectl_api

    namespace = test_data.namespace
    # Test Kubernetes nodes labels and taints are setup as such
    # Labels:
    # node1 -> no test label
    # node2 -> label1: test1
    # node3 -> label1: test1
    # Taints:
    # node1 -> no test taint
    # node2 -> no test taint
    # node3 -> key1:value1 (NoSchedule)

    # patch nodes with labels to test selector and tolerations
    node2 = V1Node(metadata=V1ObjectMeta(name=test_data.node_2, labels={"label1": "test1"}))
    core_api.patch_node(body=node2, name=test_data.node_2)

    # applying taint to nodes and also retaining the default taint for this entire environment
    node_taints = test_data.default_node_taints
    node_taints.append(V1Taint(effect="NoSchedule", key="taint1", value="value1"))
    node3 = V1Node(metadata=V1ObjectMeta(name=test_data.node_3, labels={"label1": "test1"}),
                   spec=V1NodeSpec(taints=node_taints))
    core_api.patch_node(body=node3, name=test_data.node_3)

    # service-1: selector label1:test1 => can only be scheduled on node2 (no toleration)
    # service-2: selector label1:test1, toleration for key1:value1 => can be scheduled on node2, node3
    # service-3: no selector => can be scheduled on node1, node2

    service_priority1 = ServiceNodeSelection({
        "service_name": "service-1",
        "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]},
        "tolerations": [{"key": "taint1", "operator": "Exists", "effect": "NoSchedule"}]})

    new_config.core.scaler.service_node_selection = [service_priority1]
    scaler = None
    with patch("assemblyline_core.scaler.scaler_server.NAMESPACE", namespace):
        scaler = ScalerServer(config=new_config, datastore=datastore_connection, redis=redis_connection,
                              redis_persist=redis_connection,
                              service_priority=test_data.service_priority, core_priority=test_data.core_priority)

    assert scaler is not None
    assert scaler.service_node_affinity_map.get("service-1") is not None
    assert scaler.service_node_tolerations_map.get("service-1") is not None

    # Scenario: service 1 can only be scheduled on node2 and node3
    # Expected: service 1 has 2 running pods and 1 pending pod
    test_service = Service(
        {
            "name": "service-1",
            "version": f'{FRAMEWORK_VERSION}.{SYSTEM_VERSION}.-1',
            "enabled": True,
            "docker_config": {"image": "somefakedockerimage:latest"},
            "min_instances": 3
        })
    scaler._sync_service(test_service)

    service_pods = None
    pod_running = []
    pod_pending = []
    # retry getting service pods to give kubernetes a few seconds to create pods
    for _i in range(5):
        service_pods = core_api.list_namespaced_pod(
            namespace=namespace, label_selector=f"component={test_service.name}"
        )

        pod_running = list(filter(lambda p: p.status.phase == "Running", service_pods.items))
        pod_pending = list(filter(lambda p: p.status.phase == "Pending", service_pods.items))

        if len(service_pods.items) >= test_service.min_instances and len(pod_running) == 2:
            break

        sleep(1)

    assert service_pods is not None
    assert len(service_pods.items) == test_service.min_instances

    assert len(pod_running) == 2
    assert len(pod_running) + len(pod_pending) == test_service.min_instances

    # make sure the running pod is actually scheduled on node2 and node3
    running_node_list = set([p.spec.node_name for p in pod_running])

    assert test_data.node_2 in running_node_list
    assert test_data.node_3 in running_node_list


@patch("assemblyline_core.scaler.scaler_server.KUBERNETES_AL_CONFIG", "true")
def test_create_service_with_no_selector(new_config, datastore_connection, redis_connection, kubectl_api):

    test_data, core_api, _ = kubectl_api

    namespace = test_data.namespace
    # Test Kubernetes nodes labels and taints are setup as such
    # Labels:
    # node1 -> no test label
    # node2 -> label1: test1
    # node3 -> label1: test1
    # Taints:
    # node1 -> no test taint
    # node2 -> no test taint
    # node3 -> key1:value1 (NoSchedule)

    # patch nodes with labels to test selector and tolerations
    node2 = V1Node(metadata=V1ObjectMeta(name=test_data.node_2, labels={"label1": "test1"}))
    core_api.patch_node(body=node2, name=test_data.node_2)

    # applying taint to nodes and also retaining the default taint for this entire environment
    node_taints = test_data.default_node_taints
    node_taints.append(V1Taint(effect="NoSchedule", key="taint1", value="value1"))
    node3 = V1Node(metadata=V1ObjectMeta(name=test_data.node_3, labels={"label1": "test1"}),
                   spec=V1NodeSpec(taints=node_taints))
    core_api.patch_node(body=node3, name=test_data.node_3)

    # service-1: selector label1:test1 => can only be scheduled on node2 (no toleration)
    # service-2: selector label1:test1, toleration for key1:value1 => can be scheduled on node2, node3
    # service-3: no selector => can be scheduled on node1, node2

    scaler = None
    with patch("assemblyline_core.scaler.scaler_server.NAMESPACE", namespace):
        scaler = ScalerServer(config=new_config, datastore=datastore_connection, redis=redis_connection,
                              redis_persist=redis_connection,
                              service_priority=test_data.service_priority, core_priority=test_data.core_priority)

    assert scaler is not None
    assert scaler.service_node_affinity_map.get("service-1") is None
    assert scaler.service_node_tolerations_map.get("service-1") is None

    # Scenario: service 1 can only be scheduled on node1 and node2
    # Expected: service 1 has 2 running pods and 1 pending pod
    test_service = Service(
        {
            "name": "service-1",
            "version": f'{FRAMEWORK_VERSION}.{SYSTEM_VERSION}.-1',
            "enabled": True,
            "docker_config": {"image": "somefakedockerimage:latest"},
            "min_instances": 3
        })
    scaler._sync_service(test_service)

    service_pods = None
    pod_running = []
    pod_pending = []

    # retry getting service pods to give kubernetes a few seconds to create pods
    for _i in range(5):
        service_pods = core_api.list_namespaced_pod(
            namespace=namespace, label_selector=f"component={test_service.name}"
        )

        pod_running = list(filter(lambda p: p.status.phase == "Running", service_pods.items))
        pod_pending = list(filter(lambda p: p.status.phase == "Pending", service_pods.items))

        if len(service_pods.items) >= test_service.min_instances and len(pod_running) == 2:
            break
        sleep(1)

    assert service_pods is not None
    assert len(service_pods.items) == test_service.min_instances
    pod_running = list(filter(lambda p: p.status.phase == "Running", service_pods.items))
    pod_pending = list(filter(lambda p: p.status.phase == "Pending", service_pods.items))

    assert len(pod_running) == 2
    assert len(pod_running) + len(pod_pending) == test_service.min_instances

    # make sure the running pod is actually scheduled on node1 and node2
    running_node_list = set([p.spec.node_name for p in pod_running])

    assert test_data.node_1 in running_node_list
    assert test_data.node_2 in running_node_list
