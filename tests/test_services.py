"""0.3.0: the one "run a service" interface (liminal-libs 1.93.0's ContainerHost) on Kubernetes: k3s inside
Liminal-Ubuntu first, a kind cluster on this machine (no balancer: a NodePort), a cluster elsewhere (never). Each service
part is a bare Pod (restartPolicy Never: a crashed one stays down), and a cluster's namespace, storage class and claim
sizes are the user's to set first (the user, 2026-11-25). The plugin is attached to a real apps.App beside the library's
stand-in firewall, a stand-in WSL plugin that holds the distribution, and stand-in service plugins, so the asker's gates
are the real ones. The plugin's own reads go to the stand-in kubectl of test_plugin; every service command goes through
its service runner to FakeKube (kubefake.py): nothing runs, nothing is pulled, no port is opened, no distribution is
booted."""
from __future__ import annotations

import copy
import json

import pytest

from kubefake import FakeKube, kind_node, tar_of
from liminal_libs.apps import App, asking
from liminal_libs.apps.asking import AskRefused
from liminal_libs.instances import Refusal, Store
from liminal_libs.machines import standins
from liminal_libs.machines.containers import ServiceSpec
from liminal_libs.machines.standins import ServiceOwner, StandInNetworkHost, StandInWsl
from liminal_libs.machines.wsl import Wsl
from plugin_platform_kubernetes import KubernetesPlugin
from plugin_platform_kubernetes import Refusal as KubeRefusal
from plugin_platform_kubernetes import services as S
from test_plugin import FakeCluster, FakeWsl, Kubectl, Ubuntu, booted

DIG = "sha256:" + "a" * 64
NEWER = "sha256:" + "b" * 64
SECRET = "canary-Qz71-never-shown"
NS = "ci-services"
PREFIX = ["wsl", "-d", "Liminal-Ubuntu", "--exec", "kubectl", "--context=default"]
NEVER = ("hostPath", "hostNetwork", "hostPID", "hostIPC", "privileged", "hostPort", "capabilities",
         "serviceAccountName", "Deployment", "\"Always\"", "OnFailure")
CTRL = "liminal-jenkins-ci-controller"
HOME = "liminal-jenkins-ci-home"


class Frame(App):
    NAME = "frame"

    def __init__(self, login):
        super().__init__(log=lambda m: None, login=login)
        self.off: set[str] = set()

    def disabled(self):
        return set(self.off)

    def known_plugins(self):
        return list(self._plugins.values())


def spec(owner="jenkins", name="ci", host=8080, lan=True, secrets=(), seeds=()):
    return {"owner": owner, "name": name, "title": owner.capitalize(), "system": "linux", "parts": [{
        "name": "controller",
        "image": {"ref": "docker.io/jenkins/jenkins:2.528.2-lts-jdk21", "digest": DIG, "system": "linux",
                  "platforms": ["linux/amd64"], "size": 300_000_000, "licence": "MIT"},
        "ports": [{"name": "web", "container": 8080, "host": host, "lan": lan}],
        "volumes": [{"name": "home", "path": "/var/jenkins_home", "holds": "its jobs and history", "owner": 1000}],
        "env": {"JAVA_OPTS": "-Dhudson.model.UsageStatistics.disabled=true"}, "secrets": list(secrets),
        "seeds": list(seeds),
        "readable": [{"name": "unlock", "volume": "home", "path": "secrets/initialAdminPassword"}],
        "memory": 2 << 30, "health": {"port": "web", "path": "/login", "ready_s": 30}}]}


def newer(s=None):
    out = copy.deepcopy(s or spec())
    for p in out["parts"]:
        p["image"]["digest"] = NEWER
    return out


class World:
    """k3s inside Liminal-Ubuntu (its kubectl there, context default), or this machine's kubectl (`local`). The
    machine is Windows whatever system runs the tests (0.3.3), unless `system` says another (sys.platform's word) and
    `firewall` the stack its firewall owns."""

    def __init__(self, tmp_path, state="Running", holds=True, nodes=None, local=None, health=True, system="win32",
                 firewall="windows"):
        self.fake = FakeKube(nodes)
        self.inside = Kubectl(config="config-k3s.json", default=FakeCluster(server="127.0.0.1:6443"))
        self.wsl_cmd = FakeWsl(state=state, kubectl=self.inside)
        ubuntu = Ubuntu(wsl=Wsl(runner=self.wsl_cmd))
        self.login = standins.login({"JENKINS_ADMIN_PASSWORD": SECRET})
        self.t = [1000.0]
        self.healthy = [health]
        out = standins.Outside(clock=lambda: self.t[0], sleep=self._sleep,
                               health=lambda h, p, path: self.healthy[0], platform="windows::TEST",
                               holders=lambda port: [], folder=tmp_path)
        self.k8s = KubernetesPlugin(machines=[] if local else [ubuntu], runner=local,
                                    which=(lambda n: "C:/bin/kubectl.exe") if local else (lambda n: None),
                                    service_runner=self.fake, outside=out, system=system)
        self.app = Frame(self.login)
        self.firewall = StandInNetworkHost(own=firewall)
        self.holder = StandInWsl()
        object.__setattr__(self.holder, "name", "wsl-ubuntu")  # the WSL plugin that offers the cluster holds it
        self.jenkins = ServiceOwner("jenkins", host="kubernetes")
        for p in (self.k8s, self.firewall, *([self.holder] if holds else []), self.jenkins):
            self.app.attach(p)
        self.target = "kind-liminal" if local else "default"

    def _sleep(self, s):
        self.t[0] += s

    def page(self, plugin, hook, *args):
        with asking.asking(asking.PAGE):
            return self.app.ask(plugin, hook, *args)

    def configure(self, namespace=NS, storage_class="local-path", size="20Gi", create=False):
        """What the user sets on the page for the cluster first (0.3.1: liminal-libs 1.95.0's set_target_setting)."""
        self.set("namespace", namespace, confirm=create)
        self.set("storage_class", storage_class)
        if size:
            self.set("size", size, "jenkins/ci")

    def set(self, setting, value, service="", confirm=False, target=None):
        return self.page("kubernetes", "set_target_setting", target or self.target, setting, value, service, confirm)

    def grant(self, plugin="jenkins", configure=True):
        if configure:
            self.configure()
        self.page("kubernetes", "grant_service", plugin, self.target)
        if "kubernetes" not in self.firewall.network_grants():
            self.page("standin-firewall", "grant_network", "kubernetes")

    def wait(self, work, who=None):
        w = self.k8s._svc.works.get(work)
        w.thread.join(20)
        assert not w.thread.is_alive()
        return (who or self.jenkins).call("service_work", work, 0)

    def carry(self, action, spec_=None, options=None, target="", who=None):
        who = who or self.jenkins
        plan = who.call("service_plan", action, "jenkins/ci", spec_, target, options or {})
        for a in plan["approve"]:
            words = self.page(a["plugin"], "plan_words", a["plan"])
            needed = {x["name"] for x in words["accepts"]}
            order = words.get("approve_args") or standins._ACCEPT_ORDER[a["plugin"] == "kubernetes"]  # its own after
            self.page(a["plugin"], "approve_plan", a["plan"], *[k in needed for k in order])
        return plan, self.wait(who.call("apply_plan", plan["plan"])["work"], who=who)

    def applied(self) -> list[dict]:
        """Every object applied, as its manifest crossed on standard input, in order."""
        return [i for c in self.fake.calls if c["verb"] == "apply" for i in json.loads(c["stdin"])["items"]]


@pytest.fixture
def world(tmp_path):
    return World(tmp_path)


def test_k3s_inside_liminal_ubuntu_is_its_target(world):
    world.configure()
    got = world.jenkins.call("hosting", "jenkins", {"linux": spec()})
    t = got["targets"][0]
    assert got["runtime"] == "kubernetes" and t["id"] == "default" and t["state"] == "ready"
    assert (t["wsl"], t["wsl_plugin"], t["stack"], t["firewall"]) == ("Liminal-Ubuntu", "wsl-ubuntu", "wsl", "windows")
    assert (t["path"], t["reach"], t["mechanism"]) == ("cluster-lb", "172.27.150.12", "kubernetes")
    assert "Liminal-Ubuntu's virtual disk" in t["where_data"] and "local-path" in t["where_data"]
    fit = t["fit"]
    assert fit["takes"] == "" and fit["parts"]["ports"]["fit"] == "exact"
    assert {k for k, a in fit["parts"].items() if a["fit"] == "differs"} == {"pull", "network"}
    assert "restartPolicy Never" in fit["parts"]["lifecycle"]["words"]  # decision 6: nothing restarts it
    assert "20Gi" in fit["parts"]["volumes"]["words"] and "local-path" in fit["parts"]["volumes"]["words"]


def test_until_you_set_the_clusters_namespace_every_plan_is_refused(world):
    world.grant(configure=False)
    t = world.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"][0]
    assert "set this cluster's namespace on its page first" in t["fit"]["takes"]
    assert t["unset"] == ["Namespace", "Storage class"]  # 0.3.1: the base's words for what is not set
    assert [s["name"] for s in t["settings"]] == ["namespace", "storage_class", "size"]
    with pytest.raises(Refusal, match="set Namespace, Storage class, Claim size for default \\(jenkins/ci\\) on "
                                      "Kubernetes's page first: Liminal picks none of them for you"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert world.fake.changes() == []


def test_until_you_set_its_claim_size_a_service_with_data_is_refused(world):
    world.configure(size="")
    world.grant(configure=False)
    fit = world.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"][0]["fit"]  # its fit says so too
    assert fit["parts"]["volumes"]["fit"] == "cannot" and "set the claim size of jenkins/ci" in fit["takes"]
    with pytest.raises(Refusal, match="set Claim size for default \\(jenkins/ci\\) on Kubernetes's page first"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    with pytest.raises(Refusal, match="whole number of Mi, Gi or Ti"):
        world.set("size", "lots", "jenkins/ci")
    with pytest.raises(Refusal, match="whole number of Mi, Gi or Ti"):  # its own, stricter than the library's
        world.set("size", "1234567Gi", "jenkins/ci")


def test_a_namespace_you_name_that_is_not_there_is_made_when_you_set_it_on_a_second_confirmation(world):
    """The user, 2026-11-25: "When you set it": made by the page's set_target_setting, never by a plan."""
    with pytest.raises(Refusal, match="has no namespace liminal-ci: it is made now") as e:
        world.set("namespace", "liminal-ci")
    assert e.value.accept == "confirm" and world.fake.changes() == []
    assert world.k8s.settings_of("default").namespace == ""
    said = world.set("namespace", "liminal-ci", confirm=True)
    assert [c["args"] for c in world.fake.calls if c["verb"] == "create"] == [["create", "namespace", "liminal-ci"]]
    assert any("liminal-ci" in line for line in said["lines"])  # its own lines
    assert world.k8s.settings_of("default").namespace == "liminal-ci"
    assert {"KUBERNETES_CLUSTERS", "KUBERNETES_TARGET_SETTINGS"} <= {k for k, _ in world.k8s.KEEPS}
    assert world.k8s.MORE_ACCEPTS == ()  # no plan makes one
    world.set("storage_class", "local-path")
    world.set("size", "20Gi", "jenkins/ci")
    world.grant(configure=False)
    plan, end = world.carry("install", spec(), target="default")
    assert end["ok"], end and "accept_namespace" not in [a["name"] for a in plan["accepts"]]
    assert [c["args"] for c in world.fake.calls if c["verb"] == "create"] == [["create", "namespace", "liminal-ci"]]
    assert not any(c["verb"] in ("label", "annotate") or "namespace" in c["args"][1:2] and c["verb"] == "delete"
                   for c in world.fake.calls)  # never labelled or deleted


def test_a_namespace_holding_anothers_objects_is_refused_never_shared(world):
    world.fake.objects[("Service", "default", "kubernetes")] = {"kind": "Service", "metadata": {
        "name": "kubernetes", "namespace": "default"}, "spec": {}}
    with pytest.raises(Refusal, match="holds what is not Liminal's \\(service/kubernetes\\)"):
        world.set("namespace", "default", confirm=True)
    assert world.k8s.settings_of("default").namespace == "" and world.fake.changes() == []


def test_a_plan_reads_the_namespace_again_and_refuses_it_gone_or_shared(world):
    world.grant()
    world.fake.objects[("Deployment", NS, "theirs")] = {"kind": "Deployment", "metadata": {"name": "theirs",
                                                                                          "namespace": NS}}
    with pytest.raises(Refusal, match=r"holds what is not Liminal's \(deployment/theirs\)"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    del world.fake.objects[("Deployment", NS, "theirs")]
    del world.fake.objects[("Namespace", None, NS)]
    with pytest.raises(Refusal, match=f"the namespace {NS} is not there: set this cluster's namespace on its page again"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert world.fake.changes() == []  # no plan makes it


def test_a_storage_class_that_is_not_there_is_refused(world):
    with pytest.raises(Refusal, match="no storage class fast-nvme"):
        world.set("storage_class", "fast-nvme")
    with pytest.raises(Refusal, match="not a storage class's name"):
        world.set("storage_class", "Not_A_Name")
    with pytest.raises(Refusal, match="not a namespace's name"):
        world.set("namespace", "Not_A_Name", confirm=True)


def test_another_namespace_is_refused_while_services_are_in_the_one_set(world):
    world.grant()
    world.carry("install", spec(), target="default")
    with pytest.raises(Refusal, match="holds Liminal's services"):
        world.set("namespace", "liminal-ci", confirm=True)
    with pytest.raises(Refusal, match="before it is cleared"):  # 0.3.1: nor cleared while they are there
        world.set("namespace", "")
    with pytest.raises(Refusal, match="before it is cleared"):
        world.set("storage_class", "")
    assert world.k8s.settings_of("default").namespace == NS and "create" not in world.fake.verbs()


def test_an_install_applies_its_manifests_on_standard_input(world):
    world.grant()
    plan, end = world.carry("install", spec(secrets=[{"variable": "JENKINS_ADMIN_PASSWORD", "env": "ADMIN_PASSWORD"}]),
                            target="default")
    assert end["ok"], end
    assert all(c["argv"][:6] == PREFIX for c in world.fake.calls)  # through wsl, its context named every time
    assert not any(SECRET in " ".join(map(str, c["argv"])) for c in world.fake.calls)
    carriers = [c for c in world.fake.calls if c["stdin"] and SECRET.encode() in c["stdin"]]
    assert [c["verb"] for c in carriers] == ["apply"]  # the Secret, on standard input alone
    objects = world.applied()
    assert not any(word in json.dumps(objects) for word in NEVER)
    assert all(o["metadata"]["namespace"] == NS for o in objects)  # the one you set; never a namespace applied
    kinds = [o["kind"] for o in objects]
    assert {"PersistentVolumeClaim", "NetworkPolicy", "Secret", "Service", "ConfigMap", "Pod"} == set(kinds)
    secret = next(o for o in objects if o["kind"] == "Secret")
    assert secret["stringData"] == {"ADMIN_PASSWORD": SECRET}
    pod = world.fake.pod(CTRL)
    assert pod["spec"]["restartPolicy"] == "Never" and pod["metadata"]["name"] == CTRL
    c = pod["spec"]["containers"][0]
    assert c["image"] == "docker.io/jenkins/jenkins:2.528.2-lts-jdk21@" + DIG and c["imagePullPolicy"] == "IfNotPresent"
    assert c["resources"] == {"limits": {"memory": str(2 << 30)}}
    assert {"name": "ADMIN_PASSWORD", "valueFrom": {"secretKeyRef": {"name": CTRL, "key": "ADMIN_PASSWORD"}}} in c["env"]
    assert c["readinessProbe"]["httpGet"] == {"path": "/login", "port": 8080}
    assert pod["spec"]["securityContext"] == {"fsGroup": 1000} and pod["spec"]["automountServiceAccountToken"] is False
    assert pod["spec"]["nodeSelector"] == {"kubernetes.io/os": "linux"} and pod["spec"]["terminationGracePeriodSeconds"] == 30
    ann = pod["metadata"]["annotations"]
    assert ann["liminal.service"] == "jenkins/ci" and ann["liminal.platform"] == "windows::TEST" and SECRET not in ann["liminal.spec"]
    assert pod["metadata"]["labels"]["liminal/service"] == "jenkins-ci"  # a label's value holds no /
    kept = world.fake.part(CTRL)
    assert json.loads(kept["data"]["pod"])["spec"] == pod["spec"]  # what Start makes it from while it is stopped
    svc = next(o for o in objects if o["kind"] == "Service")
    assert svc["spec"]["type"] == "LoadBalancer" and svc["spec"]["ports"] == [
        {"name": "web", "port": 8080, "targetPort": 8080, "protocol": "TCP"}]
    claim = next(o for o in objects if o["kind"] == "PersistentVolumeClaim")
    assert claim["metadata"]["name"] == HOME and claim["spec"] == {
        "accessModes": ["ReadWriteOnce"], "storageClassName": "local-path", "resources": {"requests": {"storage": "20Gi"}}}
    policies = {o["metadata"]["name"]: o for o in objects if o["kind"] == "NetworkPolicy"}
    assert set(policies) == {"liminal-jenkins-ci", CTRL}  # the service's, and its ports'
    assert policies["liminal-jenkins-ci"]["spec"]["ingress"] == [
        {"from": [{"podSelector": {"matchLabels": {"liminal/service": "jenkins-ci"}}}]}]
    assert world.fake.find("PersistentVolume", None, "pvc-" + HOME)["spec"]["persistentVolumeReclaimPolicy"] == "Retain"
    assert world.jenkins.call("hosted", "jenkins/ci")["state"] == "running"
    assert world.holder.asked == [("hold", "Liminal-Ubuntu")]
    assert end["answer"]["here"] == {"web": "http://172.27.150.12:8080"}  # ServiceLB: the node's address in WSL
    said = json.dumps([plan, end, world.page("kubernetes", "status")])
    assert SECRET not in said


def test_a_crashed_service_stays_down_and_says_why(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.pod(CTRL)["status"] = {"phase": "Failed", "containerStatuses": [{"state": {"terminated": {
        "exitCode": 137}}}]}  # it crashed: nothing makes it again
    before = len(world.fake.changes())
    world.k8s.forget_targets()
    row = world.jenkins.call("hosted", "jenkins/ci")
    assert row["state"] == "stopped" and row["why"] == "controller exited with 137"
    assert world.jenkins.call("hosted_logs", "jenkins/ci")["lines"][0].endswith("SEVERE: out of memory: ending")
    assert len(world.fake.changes()) == before  # reading it changed nothing, restarted nothing
    _, end = world.carry("start")
    assert end["ok"] and world.fake.pod(CTRL)["status"]["phase"] == "Running"
    deleted = next(i for i, c in enumerate(world.fake.calls) if c["verb"] == "delete" and CTRL in c["args"])
    made = max(i for i, c in enumerate(world.fake.calls) if c["verb"] == "apply" and b'"Pod"' in c["stdin"])
    assert deleted < made  # the ended Pod deleted before the new one: never two


def test_its_secret_words_name_the_clusters_datastore(world):
    world.grant()
    plan = world.jenkins.call("service_plan", "install", "jenkins/ci", spec(secrets=[
        {"variable": "JENKINS_ADMIN_PASSWORD", "env": "ADMIN_PASSWORD"}]), "default", {})
    kept = next(a for a in plan["accepts"] if a["name"] == "accept_kept_secret")
    assert "cluster's datastore" in kept["words"] and "not encrypted" in kept["words"] and NS in kept["words"]
    assert world.fake.changes() == []  # a plan changes nothing


def test_a_stopped_distribution_runs_no_command_at_all(tmp_path):
    w = World(tmp_path, state="Stopped")
    w.page("standin-firewall", "grant_network", "kubernetes")
    assert w.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"] == []
    with pytest.raises(Refusal, match="no target"):
        w.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert w.fake.calls == [] and booted(w.wsl_cmd.calls) == []


def test_a_distribution_stopped_since_it_was_read_is_never_started(world):
    world.grant()
    world.jenkins.call("hosting", "jenkins", {"linux": spec()})
    world.wsl_cmd.state = "Stopped"
    asked, wsl_asked = len(world.fake.calls), len(booted(world.wsl_cmd.calls))
    with pytest.raises(KubeRefusal, match="nothing here starts it"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert len(world.fake.calls) == asked and len(booted(world.wsl_cmd.calls)) == wsl_asked


def test_without_a_balancer_a_port_is_a_node_port_said_as_differs(tmp_path):
    local = Kubectl(**{"kind-liminal": FakeCluster(), "docker-desktop": FakeCluster(answering=False)})
    w = World(tmp_path, nodes=[kind_node()], local=local)
    w.grant()
    t = w.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"]
    kind = next(x for x in t if x["id"] == "kind-liminal")
    assert (kind["path"], kind["stack"], kind["wsl"], kind["fit"]["parts"]["ports"]["fit"]) == (
        "node-port", "windows", "", "differs")
    assert "decision 12 a" in kind["fit"]["parts"]["ports"]["words"]
    assert next(x for x in t if x["id"] == "docker-desktop")["state"] == "not answering"
    plan, end = w.carry("install", spec(), target="kind-liminal")
    assert "accept_differs" in [a["name"] for a in plan["accepts"]] and end["ok"], end
    svc = w.fake.find("Service", NS, CTRL)
    assert svc["spec"]["type"] == "NodePort" and svc["spec"]["ports"][0]["nodePort"] == 30001
    row = w.jenkins.call("hosted", "jenkins/ci")
    assert row["ports"][0]["here"] == "http://172.18.0.2:30001" and row["ports"][0]["path"] == "node-port"
    assert all(c["argv"][:2] == ["C:/bin/kubectl.exe", "--context=kind-liminal"] for c in w.fake.calls)


def test_on_a_linux_machine_its_own_kubectl_names_the_linux_stack_and_inside_wsl_the_wsl_one(tmp_path, monkeypatch):
    """0.3.3: the system is the plugin's to be told (a test's), so both are tested on every system the tests run on."""
    def kind(folder, firewall):
        local = Kubectl(**{"kind-liminal": FakeCluster(), "docker-desktop": FakeCluster(answering=False)})
        w = World(tmp_path / folder, nodes=[kind_node()], local=local, system="linux", firewall=firewall)
        w.grant()
        t = w.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"]
        return w, next(x for x in t if x["id"] == "kind-liminal")

    w, t = kind("linux", "linux")
    assert (t["stack"], t["firewall"], t["wsl"], t["wsl_plugin"], t["path"]) == ("linux", "linux", "", "", "node-port")
    plan, end = w.carry("install", spec(), target="kind-liminal")
    assert end["ok"], end
    with pytest.raises(Refusal, match="no firewall plugin routes and names linux segments now"):
        kind("windows-firewall", "windows")[0].carry("install", spec(), target="kind-liminal")  # CI's failure, said
    monkeypatch.setenv("WSL_DISTRO_NAME", "Ubuntu")  # the platform itself inside a WSL distribution
    w, t = kind("wsl", "windows")
    assert (t["stack"], t["firewall"], t["wsl"]) == ("wsl", "windows", "")


def test_a_cluster_on_another_machine_never_hosts_a_service(tmp_path):
    class Elsewhere(Kubectl):
        def __call__(self, argv, timeout):
            if argv[1:] == ["config", "view", "-o", "json"]:
                self.calls.append(list(argv))
                return 0, json.dumps({"clusters": [{"name": "vps", "cluster": {"server": "https://203.0.113.9:6443"}}],
                                      "contexts": [{"name": "vps", "context": {"cluster": "vps"}}],
                                      "current-context": "vps"}), ""
            return super().__call__(argv, timeout)
    w = World(tmp_path, local=Elsewhere(vps=FakeCluster(server="203.0.113.9:6443")))
    w.target = "vps"
    t = w.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"][0]
    assert (t["here"], t["state"]) == (False, "not here") and "stays on this machine" in t["why"]
    assert t["fit"]["takes"]
    with pytest.raises(Refusal, match="on another machine"):
        w.set("namespace", NS, confirm=True)
    with pytest.raises(Refusal):
        w.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "vps", {})
    assert w.fake.calls == []  # its nodes are not even read


def test_its_own_changes_are_its_pages_alone(world):
    for hook, args in (("choose_context", ("default",)), ("choose_namespace", ("liminal",)),
                       ("scale", ("default", "liminal/web", 2)), ("restart", ("default", "liminal/web")),
                       ("delete_pod", ("default", "liminal/web-1")),
                       ("set_target_setting", ("default", "namespace", NS, "", True)),
                       ("set_target_setting", ("default", "size", "20Gi", "jenkins/ci", False))):
        with pytest.raises(AskRefused):
            world.jenkins.call(hook, *args)
    assert world.k8s.settings_of("default").namespace == ""


def test_its_delete_refuses_a_services_pod(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.inside.clusters["default"].items.append(copy.deepcopy(world.fake.pod(CTRL)) | {
        "metadata": {**world.fake.pod(CTRL)["metadata"], "namespace": "liminal"}})  # what its own page reads
    with pytest.raises(KubeRefusal, match="stop it on jenkins's page"):
        world.page("kubernetes", "delete_pod", "default", f"liminal/{CTRL}", True)
    assert world.fake.pod(CTRL) is not None


def test_turning_it_off_stops_its_page_services(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.app.off.add("kubernetes")
    world.app.detach("kubernetes")
    assert world.fake.pod(CTRL) is None and world.fake.part(CTRL) is not None  # stopped, kept to start again
    assert not [c for c in world.fake.calls if c["verb"] == "delete" and "persistentvolumeclaim" in c["args"]]
    assert world.fake.find("PersistentVolumeClaim", NS, HOME) is not None


def test_an_update_keeps_the_previous_part_and_a_rollback_names_it_back(world):
    world.grant()
    secret = spec(secrets=[{"variable": "JENKINS_ADMIN_PASSWORD", "env": "ADMIN_PASSWORD"}])
    world.carry("install", secret, target="default")
    world.fake.files[HOME]["config.xml"] = b"<old/>"
    _, end = world.carry("update", newer(secret))
    assert end["ok"], end
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(NEWER)
    assert json.loads(world.fake.part(CTRL + "-previous")["data"]["pod"])["spec"]["containers"][0]["image"].endswith(DIG)
    row = world.jenkins.call("hosted", "jenkins/ci")
    assert row["previous"]["parts"][0]["digest"] == DIG and row["parts"][0]["digest"] == NEWER
    backup = list((world.k8s.out.folder / "containers" / "backups" / "jenkins-ci").iterdir())[0] / "home.tar"
    assert backup.read_bytes() == tar_of({"config.xml": b"<old/>"})  # through its own image's tar, in a copy pod
    world.fake.files[HOME]["config.xml"] = b"<converted/>"
    _, end = world.carry("rollback", options={"choice": "backup"})
    assert end["ok"], end
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(DIG)
    assert world.fake.part(CTRL + "-previous") is None and world.fake.find("Service", NS, CTRL) is not None
    assert world.fake.find("Secret", NS, CTRL) is not None  # the part's, kept through its rollback
    assert world.fake.files[HOME] == {"config.xml": b"<old/>"}
    assert [p["metadata"]["name"] for p in world.fake.of_kind("Pod")] == [CTRL]  # each copy pod deleted at once


def test_an_unhealthy_update_is_undone(tmp_path):
    w = World(tmp_path)
    w.grant()
    w.carry("install", spec(), target="default")
    w.healthy[0] = False
    _, end = w.carry("update", newer())
    assert end["done"] and not end["ok"]
    assert w.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(DIG)
    assert w.fake.part(CTRL + "-previous") is None and w.fake.find("Service", NS, CTRL) is not None


def test_seeds_go_into_a_new_claim_by_a_pod_of_its_own_image(world):
    world.grant()
    seeded = spec(seeds=[{"volume": "home", "path": "casc/admin.yaml", "text": "hash: x\n", "mode": 0o600}])
    _, end = world.carry("install", seeded, target="default")
    assert end["ok"], end
    assert world.fake.files[HOME] == {"casc/admin.yaml": b"hash: x\n"}
    pod = next(o for o in world.applied() if o["kind"] == "Pod" and o["metadata"]["name"].endswith("-seed"))
    assert pod["spec"]["securityContext"] == {"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000}
    assert pod["spec"]["containers"][0]["image"].endswith(DIG)
    assert [p["metadata"]["name"] for p in world.fake.of_kind("Pod")] == [CTRL]
    assert not world.fake.find("ConfigMap", NS, CTRL + "-seeds")  # both deleted after


def test_a_seed_needs_a_shell_in_its_image(world):
    world.grant()
    seeded = spec(seeds=[{"volume": "home", "path": "a.txt", "text": "x"}])
    seeded["parts"][0]["image"]["tar"] = False
    with pytest.raises(Refusal, match="seeds"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", seeded, "default", {})


def test_the_page_lists_services_plans_plugins_kept_data_and_yours_to_define(world):
    s = world.page("kubernetes", "status")
    assert [t["title"] for t in s["tables"]][-5:] == ["Liminal's services", "Waiting for your answer", "Service plugins",
                                                      "Kept data", "Yours to define"]
    assert {"approve", "decline", "grant", "revoke", "forget", "setting"} <= {f["id"] for f in s["forms"]}
    rows = s["tables"][-1]["rows"]
    assert [(r[0], r[1]["text"], r[2]) for r in rows] == [("default", "Namespace", "not set"),
                                                          ("default", "Storage class", "not set"),
                                                          ("default", "Claim size", "not set")]
    setting = next(f for f in s["forms"] if f["id"] == "setting")
    assert "confirm" in [x.get("name") for x in setting["fields"]]  # the second confirmation a namespace's making asks


def test_the_conformance_sequence_runs_on_k3s_in_wsl(world):
    world.grant()
    done = standins.conformance(world.jenkins, world.page, spec(), "default", world.wait)
    assert done[-1] == "conformance"
    left = sorted((k, n) for k, _, n in world.fake.objects)
    assert left == [("ConfigMap", "kube-root-ca.crt"), ("ConfigMap", "kube-root-ca.crt"), ("Namespace", NS),
                    ("Namespace", "default"), ("StorageClass", "local-path")]  # the namespace is yours: it stays
    assert world.fake.files == {}
    deleting = [c["verb"] for c in world.fake.calls if c["verb"] in ("patch", "delete")
                and ("persistentvolume" in c["args"] or "persistentvolumeclaim" in c["args"])]
    assert deleting[-2:] == ["patch", "delete"]  # its volume set to Delete, then its claim deleted
    assert world.holder.asked[0] == ("hold", "Liminal-Ubuntu")


def test_remove_keeps_its_claims_and_install_finds_them(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.files[HOME]["config.xml"] = b"<kept/>"
    _, end = world.carry("remove")
    assert end["ok"] and world.fake.pod(CTRL) is None and world.fake.part(CTRL) is None
    assert world.fake.find("PersistentVolumeClaim", NS, HOME) is not None
    assert not [c for c in world.fake.calls if "persistentvolumeclaim" in c["args"] and c["verb"] == "delete"]
    plan, end = world.carry("install", spec(), target="default")
    assert end["ok"] and "from before" in plan["words"]
    assert world.fake.files[HOME] == {"config.xml": b"<kept/>"}


@pytest.mark.parametrize("kind,name", [("PersistentVolumeClaim", HOME), ("NetworkPolicy", "liminal-jenkins-ci"),
                                       ("ConfigMap", CTRL)])
def test_nothing_is_made_over_an_object_that_is_not_the_services(world, kind, name):
    world.grant()
    # another of Liminal's services' (labelled so: the namespace check lets it be), under the same name
    theirs = {"apiVersion": "v1", "kind": kind, "metadata": {"name": name, "namespace": NS, "annotations": {
        "liminal.service": "someone/else"}, "labels": {"app.kubernetes.io/managed-by": "liminal",
                                                     "liminal/kind": "other"}}, "data": {}}
    if kind == "PersistentVolumeClaim":  # bound, as a claim is: only the check of whose it is stops its use
        theirs.update(spec={"accessModes": ["ReadWriteOnce"], "volumeName": "pvc-theirs"}, status={"phase": "Bound"})
        world.fake.objects[("PersistentVolume", None, "pvc-theirs")] = {
            "kind": "PersistentVolume", "metadata": {"name": "pvc-theirs"},
            "spec": {"persistentVolumeReclaimPolicy": "Retain"}, "status": {"phase": "Bound"}}
        world.fake.files[name] = {"theirs.txt": b"theirs"}
    world.fake.objects[(kind, NS, name)] = copy.deepcopy(theirs)
    try:
        _, end = world.carry("install", spec(), target="default")
    except Refusal:
        end = {"ok": False}
    assert end["ok"] is False
    assert world.fake.objects[(kind, NS, name)] == theirs


def test_on_a_linux_machine_servicelb_cannot_hold_a_port_to_it_alone():
    ok = S.Settings(NS, "local-path", {"jenkins/ci": "20Gi"})
    empty = lambda *a, **k: (0, '{"items": []}', "")  # noqa: E731 - a namespace of nothing but its own

    def call(*a, **k):
        return (0, '{"metadata": {"name": "x"}}', "") if "namespace" in a else empty()
    rt = S.KubeRuntime(call, "default", S.Cluster(balancer="servicelb", reach="192.168.1.5"), ok)
    assert rt.fit(ServiceSpec.of(spec(lan=False))).parts["ports"].fit == "differs"
    assert rt.fit(ServiceSpec.of(spec(lan=True))).parts["ports"].fit == "exact"
    inside = S.KubeRuntime(call, "default", S.Cluster(balancer="servicelb"), ok, wsl="Liminal-Ubuntu")
    assert inside.fit(ServiceSpec.of(spec(lan=False))).parts["ports"].fit == "exact"  # WSL's NAT keeps it on this PC
    with pytest.raises(Refusal, match="set this cluster's storage class"):
        S.KubeRuntime(call, "default", S.Cluster(), S.Settings(NS))


def service_flow(tmp_path) -> FakeKube:
    """Every service command the plugin runs (for its API card's test): the cluster set (its namespace made), the
    conformance sequence and more, a log read, a readable file running and stopped, a seed, a backup put back."""
    w = World(tmp_path)
    w.configure(namespace="liminal-ci", create=True)
    w.grant(configure=False)
    w.carry("install", spec(seeds=[{"volume": "home", "path": "a.txt", "text": "x"}]), target="default")
    w.fake.files[HOME]["secrets/initialAdminPassword"] = b"x"
    w.jenkins.call("hosted_file", "jenkins/ci", "controller", "unlock")
    w.jenkins.call("hosted_logs", "jenkins/ci")
    w.carry("stop")
    w.jenkins.call("hosted_file", "jenkins/ci", "controller", "unlock")
    w.carry("start")
    w.carry("update", newer())
    w.carry("rollback", options={"choice": "backup"})
    w.carry("remove")
    w.carry("delete_data", options={"backups": "delete"})
    w.jenkins.call("segments")
    w.set("namespace", NS)
    w.set("storage_class", "local-path")
    return w.fake


def node_port_flow(tmp_path) -> FakeKube:
    """A kind cluster's install and remove (no balancer: a NodePort, read back from its Service)."""
    local = Kubectl(**{"kind-liminal": FakeCluster(), "docker-desktop": FakeCluster(answering=False)})
    w = World(tmp_path, nodes=[kind_node()], local=local)
    w.grant()
    w.carry("install", spec(), target="kind-liminal")
    w.jenkins.call("hosted", "jenkins/ci")
    w.carry("remove")
    return w.fake


def test_a_readable_file_running_and_stopped(tmp_path):
    w = World(tmp_path)
    w.grant()
    w.carry("install", spec(), target="default")
    w.fake.files[HOME]["secrets/initialAdminPassword"] = b"unlock-me"
    got = w.jenkins.call("hosted_file", "jenkins/ci", "controller", "unlock")
    assert got["text"] == "unlock-me"
    w.carry("stop")
    assert w.fake.pod(CTRL) is None
    assert w.jenkins.call("hosted_file", "jenkins/ci", "controller", "unlock")["text"] == "unlock-me"  # a copy pod's
    assert w.jenkins.call("hosted_logs", "jenkins/ci")["lines"][0].startswith("no pod of")


def test_its_segments_are_the_clusters_pods(world):
    world.grant()
    world.carry("install", spec(), target="default")
    [seg] = world.jenkins.call("segments", "jenkins/ci")["segments"]
    assert (seg["kind"], seg["subnets"], seg["assigns"]) == ("k8s-pods", ["10.42.0.0/24"], "k3s")
    assert seg["members"][0]["ipv4"].startswith("10.42.0.") and seg["held"]  # the firewall's subnet, held for its names


def test_a_plain_stand_in_runner_never_runs_a_service_command_for_real(tmp_path):
    w = World(tmp_path)
    w.k8s._service_runner = None
    w.k8s._runner = lambda argv, timeout: (0, "", "")
    with pytest.raises(KubeRefusal, match="takes no standard input"):
        w.k8s._service_command(["kubectl", "apply"], 5, stdin=b"{}")
    with pytest.raises(KubeRefusal, match="takes no standard input"):
        w.k8s._service_command(["wsl", "-d", "Liminal-Ubuntu", "--exec", "kubectl", "get"], 5)


# -- 0.3.1: liminal-libs 1.95.0's hooks ------------------------------------------------------------------------------------
OLD = {"v": 1, "contexts": {"default": {"namespace": NS, "storage_class": "local-path", "sizes": {"jenkins/ci": "20Gi"}}}}


def test_what_0_3_0_kept_is_read_and_moved_whole_when_a_setting_is_set_again(world):
    Store("KUBERNETES_CLUSTERS", lambda: world.k8s.login).put(json.dumps(OLD))
    assert world.k8s.settings_of("default") == S.Settings(NS, "local-path", {"jenkins/ci": "20Gi"})
    row = world.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"][0]
    assert row["unset"] == [] and {s["name"]: s["value"] for s in row["settings"]} == {
        "namespace": NS, "storage_class": "local-path", "size": ""}
    world.grant(configure=False)
    _, end = world.carry("install", spec(), target="default")  # planned on what 0.3.0 kept
    assert end["ok"], end
    world.set("size", "5Gi", "gocd/ci")
    kept = json.loads(Store("KUBERNETES_TARGET_SETTINGS", lambda: world.k8s.login).text())
    assert kept["targets"]["default"] == {"namespace": NS, "storage_class": "local-path",
                                          "size": {"jenkins/ci": "20Gi", "gocd/ci": "5Gi"}}
    assert json.loads(Store("KUBERNETES_CLUSTERS", lambda: world.k8s.login).text()) == OLD  # left as it was
    world.set("size", "", "jenkins/ci")  # moved: what you clear stays cleared
    assert world.k8s.settings_of("default").sizes == {"gocd/ci": "5Gi"}


def test_its_network_is_the_pods_range_reserved_as_it_is_and_shared(world):
    world.grant()
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    assert rt.network_want(None, "jenkins/ci") == {"found": "10.42.0.0/24", "assigns": "kubernetes", "shared": True,
                                                   "route": False}
    assert S.KubeRuntime(rt._call, "default", S.Cluster(), rt.settings).network_want(None, "jenkins/ci") == {}
    plan, end = world.carry("install", spec(), target="default")
    assert end["ok"], end
    a = next(x for x in world.firewall._book.all() if x.sid == "jenkins/ci")
    assert (a.prefix, a.found, a.shared, a.assigns, a.addresses) == ("10.42.0.0/24", True, True, "kubernetes", {})
    assert not any(s["kind"] == "route" for steps in world.firewall.ran for s in steps)
    world.set("size", "20Gi", "jenkins/two")
    two = spec(host=8090)
    two["name"] = "two"
    plan = world.jenkins.call("service_plan", "install", "jenkins/two", two, "default", {})
    assert plan.get("plan") and not plan.get("refused"), plan  # the one range, reserved for both
    world.carry("remove")
    assert world.fake.find("NetworkPolicy", NS, "liminal-jenkins-ci") is None  # its own policy, with its last part


def test_a_pull_is_the_kubelets_said_so(world):
    world.grant()
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    from liminal_libs.machines import containers

    assert rt.pull(ServiceSpec.of(spec()).parts[0].image, lambda line: None, lambda: False) == containers.PULLED_BY_ENGINE
    _, end = world.carry("install", spec(), target="default")
    assert any("pulled by its engine by its digest when it is made" in line for line in end["lines"])
    assert not any("the digest checked" in line for line in end["lines"])


def test_a_seed_asks_the_images_shell(world):
    world.grant()
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    seeded = spec(seeds=[{"volume": "home", "path": "a.txt", "text": "x"}])
    seeded["parts"][0]["image"]["shell"] = False  # tar, and no shell: a seed's pod cannot run
    assert rt.fit(ServiceSpec.of(seeded)).parts["seeds"].fit == "cannot"
    seeded["parts"][0]["image"].update(shell=True, tar=False)  # a shell said, its tar not: a seed's pod runs
    assert "seeds" not in rt.fit(ServiceSpec.of(seeded)).parts


def test_a_volume_that_needs_more_than_the_claim_size_you_set_is_refused(world):
    world.grant()
    big = spec()
    big["parts"][0]["volumes"][0]["least"] = 30 << 30
    with pytest.raises(Refusal, match="Claim size on default is 20Gi, and jenkins/ci's home needs 30,720 MiB at least"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", big, "default", {})
    world.set("size", "40Gi", "jenkins/ci")
    assert world.jenkins.call("service_plan", "install", "jenkins/ci", big, "default", {})["plan"]
