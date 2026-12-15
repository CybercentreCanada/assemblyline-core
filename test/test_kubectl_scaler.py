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
    V1Toleration,
)

TEST_VERSION = f"{FRAMEWORK_VERSION}.{SYSTEM_VERSION}.-1"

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
        self.default_service_tolerations = [Toleration({"effect": "NoSchedule", "key": self.uid, "operator": "Exists"})]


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


@pytest.fixture(scope="function")
def kubectl_api(new_config):
    kube_config.load_kube_config()
    core_api = kube_client.CoreV1Api()
    app_api = kube_client.AppsV1Api()
    schedule_api = kube_client.SchedulingV1Api()

    test_data = TestKubectlData(get_random_id())

    pod_allocation = {"cpu": 32, "memory": "512Gi", "pods": 1}

    try:
        # create a core node for the scaler to be deployed on
        sc_taint_key = f"scaler-{test_data.uid}"
        core = V1Node(
            metadata=V1ObjectMeta(name=test_data.core_node),
            status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
            spec=V1NodeSpec(taints=[V1Taint(effect="NoSchedule", key=sc_taint_key)]),
        )
        core_api.create_node(core)

        # create namespace for each test deployment
        ns = V1Namespace(metadata=V1ObjectMeta(name=test_data.namespace))
        core_api.create_namespace(ns)

        # create priority class
        service_priority_class = V1PriorityClass(
            metadata=V1ObjectMeta(name=test_data.service_priority, namespace=test_data.namespace),
            value=5000,
            global_default=False,
        )
        schedule_api.create_priority_class(service_priority_class)
        core_priority_class = V1PriorityClass(
            metadata=V1ObjectMeta(name=test_data.core_priority, namespace=test_data.namespace),
            value=10000,
            global_default=False,
        )
        schedule_api.create_priority_class(core_priority_class)

        # deploying a fake scaler deployment is required to instantiate kubernetes controller.\
        metadata = V1ObjectMeta(name="scaler", labels={"app": "assemblyline", "section": "core", "component": "scaler"})
        container = V1Container(name="scaler", image="test/test-scaler:test")
        toleration = [V1Toleration(key=sc_taint_key, operator="Exists", effect="NoSchedule")]
        pod = V1PodSpec(containers=[container], automount_service_account_token=False, tolerations=toleration)
        template = V1PodTemplateSpec(metadata=metadata, spec=pod)
        selector = V1LabelSelector(
            match_expressions=[
                V1LabelSelectorRequirement(key="app", values=["assemblyline"], operator="In"),
                V1LabelSelectorRequirement(key="component", values=["scaler"], operator="In"),
                V1LabelSelectorRequirement(key="section", values=["core"], operator="In"),
            ]
        )
        spec = V1DeploymentSpec(replicas=int(1), template=template, selector=selector)
        deployment = V1Deployment(kind="Deployment", metadata=metadata, spec=spec)

        app_api.create_namespaced_deployment(body=deployment, namespace=test_data.namespace)

        # create more nodes for testing with taint specific to the current test's deployment
        nodes = range(1, 4)
        for node_num in nodes:
            # create node with default taints
            core_api.create_node(
                V1Node(
                    metadata=V1ObjectMeta(name=getattr(test_data, f"node_{node_num}")),
                    status=V1NodeStatus(allocatable=pod_allocation, capacity=pod_allocation),
                    spec=V1NodeSpec(taints=test_data.default_node_taints),
                )
            )

        # Test Node label and taint
        # Taint:
        # node1 None
        # node2 None
        # node3 taint1:value1(NoSchedule)
        # Label:
        # node1 None
        # node2 label1:test1
        # node3 label1:test1

        # add label to node2
        node2 = V1Node(metadata=V1ObjectMeta(name=test_data.node_2, labels={"label1": "test1"}))
        core_api.patch_node(body=node2, name=test_data.node_2)

        # add the same label to node3 along with additional taints
        node3 = V1Node(
            metadata=V1ObjectMeta(name=test_data.node_3, labels={"label1": "test1"}),
            spec=V1NodeSpec(
                taints=[
                    *test_data.default_node_taints,
                    V1Taint(effect="NoSchedule", key="taint1", value="value1"),
                ]
            ),
        )
        core_api.patch_node(body=node3, name=test_data.node_3)

        # add default service taint so other test instance cannot run on the same nodes
        new_config.core.scaler.service_defaults.tolerations = test_data.default_service_tolerations

        yield test_data, core_api, app_api
    finally:
        schedule_api.delete_priority_class(name=test_data.service_priority)
        schedule_api.delete_priority_class(name=test_data.core_priority)

        core_api.delete_namespace(name=test_data.namespace, grace_period_seconds=0)
        core_api.delete_node(test_data.core_node)
        for node_num in nodes:
            core_api.delete_node(getattr(test_data, f"node_{node_num}"))


@pytest.fixture(scope="function")
def scaler(request, new_config, datastore_connection, redis_connection, kubectl_api):
    test_data, _, _ = kubectl_api

    # set service node selection based on test param
    service_node_selection = [ServiceNodeSelection(selection) for selection in getattr(request, "param", [])]
    new_config.core.scaler.service_node_selection = service_node_selection

    # patch the scaler server config for the test
    with (
        patch("assemblyline_core.scaler.scaler_server.KUBERNETES_AL_CONFIG", "true"),
        patch("assemblyline_core.scaler.scaler_server.NAMESPACE", test_data.namespace),
    ):
        scaler = ScalerServer(
            config=new_config,
            datastore=datastore_connection,
            redis=redis_connection,
            redis_persist=redis_connection,
            service_priority=test_data.service_priority,
            core_priority=test_data.core_priority,
        )
        yield scaler

        scaler.controller.stop()


@pytest.mark.parametrize(
    "scaler, expected_affinity, expected_tolerations, expected_nodes",
    [
        # Scenario: service 1 can only be scheduled on node2 and each of the 3 nodes only have capacity of 1 pod.
        # Expected: service 1 has 1 running pod on node2 and have 2 pods on pending.
        pytest.param(
            [
                {
                    "service_name": "service-1",
                    "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]},
                }
            ],
            True,
            False,
            {2},
            id="node-selector-without-toleration",
        ),
        # Scenario: service 1 can only be scheduled on node2 and node3
        # Expected: service 1 has 2 running pods and 1 pending pod
        pytest.param(
            [
                {
                    "service_name": "service-1",
                    "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]},
                    "tolerations": [{"key": "taint1", "operator": "Exists", "effect": "NoSchedule"}],
                }
            ],
            True,
            True,
            {2, 3},
            id="node-selector-with-toleration",
        ),
        # Scenario: service 1 can only be scheduled on node1 and node2
        # Expected: service 1 has 2 running pods and 1 pending pod
        pytest.param([], False, False, {1, 2}, id="no-node-selector"),
    ],
    indirect=["scaler"],
)
def test_create_service_with_node_selection(
    scaler, expected_affinity, expected_tolerations, expected_nodes, kubectl_api
):
    # check service node selection maps
    test_data, core_api, _ = kubectl_api
    assert (scaler.service_node_affinity_map.get("service-1") is not None) is expected_affinity
    assert (scaler.service_node_tolerations_map.get("service-1") is not None) is expected_tolerations

    # create test service to assess node selection and sync with controller
    test_service = Service(
        {
            "name": "service-1",
            "version": TEST_VERSION,
            "enabled": True,
            "docker_config": {"image": "somefakedockerimage:latest"},
            "min_instances": 3,
        }
    )
    scaler._sync_service(test_service)

    # wait for pods to be scheduled
    service_pods = None
    pod_running = []
    pod_pending = []
    for _ in range(5):
        service_pods = core_api.list_namespaced_pod(
            namespace=test_data.namespace, label_selector=f"component={test_service.name}"
        )
        pod_running = [pod for pod in service_pods.items if pod.status.phase == "Running"]
        pod_pending = [pod for pod in service_pods.items if pod.status.phase == "Pending"]
        if len(service_pods.items) >= test_service.min_instances and len(pod_running) == len(expected_nodes):
            break
        sleep(1)

    # check final pod placement
    assert service_pods is not None  # pods should exist
    assert len(service_pods.items) == test_service.min_instances  # correct number of pods
    assert len(pod_running) == len(expected_nodes)  # pods running on expected nodes

    # all pods accounted for (whether running or pending)
    assert len(pod_running) + len(pod_pending) == test_service.min_instances

    # make sure pods are on expected nodes (and not scheduled elsewhere)
    assert {pod.spec.node_name for pod in pod_running} == {
        getattr(test_data, f"node_{node_num}") for node_num in expected_nodes
    }


@pytest.mark.parametrize(
    "scaler, services, service_names",
    [
        # Scenario: service-1 have affinity label1:test1  toleration taint1
        #           service-2 have affinity label2:test2  toleration taint2
        pytest.param(
            [
                {
                    "service_name": "service-1",
                    "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]},
                    "tolerations": [{"key": "taint1", "operator": "Exists", "effect": "NoSchedule"}],
                },
                {
                    "service_name": "service-2",
                    "affinity": {"label": [{"key": "label2", "operator": "In", "values": ["test2"]}]},
                    "tolerations": [{"key": "taint2", "operator": "Exists", "effect": "NoSchedule"}],
                },
            ],
            [
                {
                    "name": "service-1",
                    "version": TEST_VERSION,
                    "enabled": True,
                    "docker_config": {"image": "somefakedockerimage:latest"},
                    "min_instances": 3,
                },
                {
                    "name": "service-2",
                    "version": TEST_VERSION,
                    "enabled": True,
                    "docker_config": {"image": "somefakedockerimage:latest"},
                    "min_instances": 3,
                },
            ],
            ["service-1", "service-2"],
            id="two-different-services",
        ),
        # Scenario: service-1 have affinity label1:test1  toleration taint1
        #           service-1's dependency container `update` have affinity label2:test2  toleration taint2
        pytest.param(
            [
                {
                    "service_name": "service-1",
                    "affinity": {"label": [{"key": "label1", "operator": "In", "values": ["test1"]}]},
                    "tolerations": [{"key": "taint1", "operator": "Exists", "effect": "NoSchedule"}],
                },
                {
                    "service_name": "service-1-update",
                    "affinity": {"label": [{"key": "label2", "operator": "In", "values": ["test2"]}]},
                    "tolerations": [{"key": "taint2", "operator": "Exists", "effect": "NoSchedule"}],
                },
            ],
            [
                {
                    "name": "service-1",
                    "version": TEST_VERSION,
                    "enabled": True,
                    "docker_config": {"image": "somefakedockerimage:latest"},
                    "dependencies": {"update": {"container": {"image": "fakedependencyimage:latest"}}},
                    "min_instances": 3,
                }
            ],
            ["service-1", "service-1-update"],
            id="service-and-service-dependency",
        ),
    ],
    indirect=["scaler"],
)
def test_create_services_node_selection_in_deployment(scaler, services, service_names, kubectl_api):
    test_data, _, app_api = kubectl_api

    namespace = test_data.namespace

    service_1_name = service_names[0]
    service_2_name = service_names[1]

    assert scaler.service_node_affinity_map.get(service_1_name) is not None
    assert scaler.service_node_tolerations_map.get(service_1_name) is not None
    assert scaler.service_node_affinity_map.get(service_2_name) is not None
    assert scaler.service_node_tolerations_map.get(service_2_name) is not None

    for service in services:
        scaler._sync_service(Service(service))

    # check deployment to see if the tolerations and affinity is being applied properly
    s1_deployment = None
    s2_deployment = None

    for _i in range(5):

        deployments = app_api.list_namespaced_deployment(namespace=namespace)

        deployment1_list = list(filter(lambda d: d.metadata.name == f"alsvc-{service_1_name}", deployments.items))
        deployment2_list = list(filter(lambda d: d.metadata.name == f"alsvc-{service_2_name}", deployments.items))

        if len(deployment1_list) == 1 and len(deployment2_list) == 1:
            s1_deployment = deployment1_list[0]
            s2_deployment = deployment2_list[0]
            break

        sleep(1)

    assert s1_deployment is not None
    assert s2_deployment is not None

    # Service 1 and service 2 have separate and different label applied
    # check that service 1 has the correct label selector and toleration
    s1_affinity = s1_deployment.spec.template.spec.affinity.node_affinity
    s1_selector_terms = s1_affinity.required_during_scheduling_ignored_during_execution.node_selector_terms
    assert len(s1_selector_terms) == 1
    assert len(list(filter(lambda x: x.key == "label1", s1_selector_terms[0].match_expressions)))

    service1_tolerations = s1_deployment.spec.template.spec.tolerations
    assert len(list(filter(lambda x: x.key == "taint1", service1_tolerations))) == 1
    assert len(list(filter(lambda x: x.key == "taint2", service1_tolerations))) == 0

    # check that service 2 has the correct label selector and toleration
    s2_affinity = s2_deployment.spec.template.spec.affinity.node_affinity
    s2_selector_terms = s2_affinity.required_during_scheduling_ignored_during_execution.node_selector_terms
    assert len(s2_selector_terms) == 1
    assert len(list(filter(lambda x: x.key == "label2", s2_selector_terms[0].match_expressions)))

    service2_tolerations = s2_deployment.spec.template.spec.tolerations
    assert len(list(filter(lambda x: x.key == "taint1", service2_tolerations))) == 0
    assert len(list(filter(lambda x: x.key == "taint2", service2_tolerations))) == 1
