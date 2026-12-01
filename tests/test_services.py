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
import io
import json
import re
import tarfile

import pytest

from kubefake import FakeKube, kind_node, tar_of
from liminal_libs.apps import App, asking
from liminal_libs.apps.asking import AskRefused
from liminal_libs.instances import Refusal, Store
from liminal_libs.machines import containers as C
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
# liminal-libs 1.111.0: a Roll back… puts the backup back before its swap, and starts again what it stopped where the
# restore says it changed nothing (containers.Unchanged); a runtime that keeps no …-before says so in its fit ("undo")
RESTORES_FIRST = hasattr(C, "Unchanged")
# liminal-libs 1.111.0 (the user, 2026-11-30: "Label with its backup"): a part names the backup its update made, and a
# Roll back… puts back that one (it took the newest whole backup until then)
LABELLED = hasattr(C, "BACKUP_LABEL")
# liminal-libs 1.111.1 (the user, 2026-11-30: "Keep it until answered"): the older …-previous stays until the update's
# new part has answered, where the runtime keeps the one it sets aside under …-before (0.3.5 does)
KEPT_UNTIL_ANSWERED = hasattr(C, "PREVIOUS_KEPT_UNTIL_ANSWERED")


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
    # 0.3.5: a part set aside is kept as …-before (keeps_before), so no library says "undo: differs" here any more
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


def _image_of(cm) -> str:
    return json.loads(cm["data"]["pod"])["spec"]["containers"][0]["image"]


def _kept(world) -> list[str]:
    """The controller's ConfigMaps there are: its own, its …-before, its …-previous."""
    return [n for n in (CTRL, CTRL + "-before", CTRL + "-previous") if world.fake.part(n) is not None]


def _third():
    s = newer()
    s["parts"][0]["image"]["digest"] = THIRD
    return s


def test_a_part_set_aside_as_before_is_read_as_previous_named_on_or_back_and_holds_its_service(world):
    """0.3.5 (liminal-libs 1.111.1; the user, 2026-11-30: "Keep it until answered"): the cluster keeps the part an
    update sets aside under …-before (keeps_before). It is read as a previous part and never started; it is named on
    to …-previous, or back, never from …-previous to …-before; and the part's Service, Secret and policy stay while
    any of its three ConfigMaps is there (an update has them all at once: its new part, …-before, …-previous)."""
    world.grant()
    world.carry("install", spec(), target="default")
    _, end = world.carry("update", newer())
    assert end["ok"], end
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    assert rt.keeps_before() is True
    rt.stop(CTRL, 5)
    rt.rename(CTRL, CTRL + "-before")  # as an update sets the current part aside
    assert _kept(world) == [CTRL + "-before", CTRL + "-previous"] and world.fake.pod(CTRL) is None
    assert rt.state(CTRL + "-before")["role"] == "previous"
    row = world.jenkins.call("hosted", "jenkins/ci")
    assert sorted(p["container"] for p in row["previous"]["parts"]) == [CTRL + "-before", CTRL + "-previous"]
    with pytest.raises(Refusal, match="is kept for a rollback"):
        rt.start(CTRL + "-before")
    with pytest.raises(Refusal, match="on from …-before to …-previous"):
        rt.rename(CTRL + "-previous", CTRL + "-before")
    rt.remove(CTRL + "-previous")  # the older one, as an update removes it once its new part has answered
    assert world.fake.find("Service", NS, CTRL) is not None  # the part's own: its …-before is still there
    rt.rename(CTRL + "-before", CTRL + "-previous")  # named on
    assert _kept(world) == [CTRL + "-previous"] and _image_of(world.fake.part(CTRL + "-previous")).endswith(NEWER)
    rt.rename(CTRL + "-previous", CTRL)  # and back
    assert _kept(world) == [CTRL] and world.fake.find("Service", NS, CTRL) is not None


@pytest.mark.skipif(not KEPT_UNTIL_ANSWERED, reason="liminal-libs before 1.111.1 deletes the older …-previous first")
def test_an_update_keeps_the_older_previous_part_until_its_new_one_has_answered(world):
    world.grant()
    world.carry("install", spec(), target="default")
    _, end = world.carry("update", newer())
    assert end["ok"], end
    seen: list = []

    def health(host, port, path):  # asked while the new part is waited for
        seen.append(_kept(world))
        return True
    world.k8s.out.health = health
    _, end = world.carry("update", _third())
    assert end["ok"], end
    assert seen and all(k == [CTRL, CTRL + "-before", CTRL + "-previous"] for k in seen)  # all three meanwhile
    assert _kept(world) == [CTRL, CTRL + "-previous"]
    assert _image_of(world.fake.part(CTRL + "-previous")).endswith(NEWER)  # the one before; the older one deleted
    assert world.fake.find("Service", NS, CTRL) is not None


@pytest.mark.skipif(not KEPT_UNTIL_ANSWERED, reason="liminal-libs before 1.111.1 deletes the older …-previous first")
def test_an_update_whose_new_part_never_answers_keeps_the_older_previous_to_go_back_to(world):
    """The order the user answered (2026-11-30: "Keep it until answered"), on a cluster: the update's new part never
    answered, and its undo named the one before back. The older …-previous was deleted before the swap, so a Roll back…
    had nothing to go back to; it is kept now, and the Roll back… goes back to it."""
    world.grant()
    world.carry("install", spec(), target="default")
    _, end = world.carry("update", newer())
    assert end["ok"], end
    world.healthy[0] = False
    _, end = world.carry("update", _third())
    assert end["done"] and not end["ok"]
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(NEWER)  # named back, and started
    assert _kept(world) == [CTRL, CTRL + "-previous"]
    assert _image_of(world.fake.part(CTRL + "-previous")).endswith(DIG)  # the older one, kept to go back to
    world.healthy[0] = True
    _, end = world.carry("rollback")
    assert end["ok"], end
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(DIG) and _kept(world) == [CTRL]
    assert world.fake.find("Service", NS, CTRL) is not None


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


# -- 0.3.4: a backup and a restore are streams, kept and put back only whole (the review of 2026-11-26, F5 and F6) -------
FILES = {"a.xml": b"<a/>" * 200, "config.xml": b"<old/>"}  # a.xml: 800 bytes, so a header and two blocks in the tar
A_ENDS = 1536  # where a.xml's entry ends in the backup's tar, and config.xml's begins
SINCE = {"config.xml": b"<converted/>", "since.xml": b"<s/>"}  # what the volume holds after the update


def updated(world, files=FILES):
    """A service installed, holding `files`, then updated: its backup's tar."""
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.files[HOME] = dict(files)
    _, end = world.carry("update", newer())
    assert end["ok"], end
    [stamp] = (world.k8s.out.folder / "containers" / "backups" / "jenkins-ci").iterdir()
    return stamp / "home.tar"


def execs(world, since=0):
    return [c for c in world.fake.calls[since:] if c["verb"] == "exec"]


def request_timeouts(call):
    return [a for a in call["argv"] if a.startswith("--request-timeout=")]


def test_a_backup_and_a_restore_are_streams_under_their_own_timeout(world):
    """F6: the backup's `kubectl exec` carried a read's --request-timeout=15s, the restore's a change's 60s, each beside
    a process timeout of an hour. F5: the restore read the whole tar into this process and handed it over as bytes."""
    backup = updated(world)
    [saved] = execs(world)
    assert request_timeouts(saved) == ["--request-timeout=0"] and S.STREAM == "--request-timeout=0"
    assert saved["timeout"] == S.BACKUP_S == 3600.0 and saved["out"] == str(backup) and saved["stdin"] is None
    assert saved["args"][1:] == [HOME + "-copy", "--", "tar", "-C", "/v", "-cf", "-", "."]
    pods = [i for c in world.fake.calls if c["verb"] == "apply" for i in json.loads(c["stdin"])["items"]
            if i["kind"] == "Pod" and i["metadata"]["name"] == HOME + "-copy"]
    assert pods and all(p["spec"]["containers"][0]["command"] == ["sleep", str(S.COPY_S)] for p in pods)
    assert S.COPY_S > S.BACKUP_S + S.WAIT_S  # the copy pod outlives the step it serves
    world.fake.files[HOME] = dict(SINCE)
    asked = len(world.fake.calls)
    _, end = world.carry("rollback", options={"choice": "backup"})
    assert end["ok"], end
    [room, put] = execs(world, asked)  # answer D: the room on the claim's disk read first, in the same copy pod
    assert room["args"][1:] == [HOME + "-copy", "--", "df", "-Pk", "/v"]
    assert request_timeouts(room) == ["--request-timeout=15s"]  # a read's
    assert request_timeouts(put) == ["--request-timeout=0"] and put["timeout"] == S.BACKUP_S
    assert put["stdin"] is None and put["source"] == str(backup)  # read from its file by kubectl itself
    assert put["args"][1:] == ["-i", HOME + "-copy", "--", "sh", "-c", S.RESTORE, "sh", "./config.xml"]
    assert world.fake.files[HOME] == FILES and world.fake.pod(HOME + "-copy") is None  # what it held since is gone
    assert any(f"put back from {backup.parent.name} ({backup.stat().st_size:,} bytes)" in line for line in end["lines"])


@pytest.mark.parametrize("cut, why", ((700, "(700 bytes): it was cut short"),
                                      (A_ENDS, ": it ends after an entry, without the end of an archive (cut short)"),
                                      (A_ENDS + 512, "(unexpected end of data): it was cut short, or is no tar")))
def test_a_backup_cut_short_is_not_kept_and_the_update_stops_before_anything_is_touched(world, cut, why):
    """F6: a stream that ended early while kubectl ended well left a cut tar, kept as the backup the next rollback would
    put back. Cut inside an entry, between two entries, or after an entry's header: none is kept."""
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.files[HOME] = dict(FILES)
    world.fake.cut_backup = cut
    _, end = world.carry("update", newer())
    assert end["ok"] is False and end["answer"]["said"] == "home.tar is not a whole tar" + (" " if why[0] == "(" else "") + why
    folder = world.k8s.out.folder / "containers" / "backups" / "jenkins-ci"
    assert [f.name for d in folder.iterdir() for f in d.iterdir()] == []  # nothing of it is kept
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(DIG)  # the service as it was: not updated
    assert world.fake.part(CTRL + "-previous") is None and world.fake.files[HOME] == FILES
    assert world.fake.pod(HOME + "-copy") is None


def test_a_backup_that_is_not_whole_on_this_machine_is_never_put_back(world):
    backup = updated(world)
    backup.write_bytes(backup.read_bytes()[:A_ENDS])  # cut between its two entries since it was made
    world.fake.files[HOME] = dict(SINCE)
    asked = len(world.fake.calls)
    if RESTORES_FIRST:  # the library looks at the backup itself, whole or not, as the Roll back… is planned
        with pytest.raises(Refusal, match=(f"the backup {backup.parent.name} that jenkins/ci's last update made is not "
                                           "whole for every one of its volumes") if LABELLED else
                           "jenkins/ci has no backup that is whole for every one of its volumes"):
            world.carry("rollback", options={"choice": "backup"})
    else:
        _, end = world.carry("rollback", options={"choice": "backup"})
        assert end["ok"] is False and end["answer"]["said"] == (
            "home.tar is not a whole tar: it ends after an entry, without the end of an archive (cut short)")
    assert world.fake.files[HOME] == SINCE
    # refused before the cluster is asked anything for it: no copy pod, no exec
    assert execs(world, asked) == [] and not any((HOME + "-copy").encode() in (c["stdin"] or b"")
                                                 for c in world.fake.calls[asked:])


THIRD = "sha256:" + "c" * 64


@pytest.mark.skipif(not LABELLED, reason="liminal-libs before 1.111.0 puts back the newest whole backup")
def test_a_rollback_after_updates_that_failed_puts_back_the_backup_of_the_update_it_undoes(world, monkeypatch):
    """The order the user asked about, on a cluster: the update a Roll back… undoes made a backup (FILES), and the
    version it put in wrote SINCE. Two later updates each made another whole backup (SINCE) and then replaced nothing:
    the step after their backups failed. The part's ConfigMap names its own update's backup (its annotation, read back
    as its row's "backup", kept through the rename to …-previous and back); pruning keeps that one besides the two
    newest, and the Roll back… puts it back, never a newer whole one."""
    backup = updated(world)
    first, folder = backup.parent.name, backup.parent.parent
    assert S.annotations(world.fake.part(CTRL))["liminal.backup"] == first
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    assert rt.state(CTRL)["backup"] == first and rt.state(CTRL + "-previous")["backup"] == ""  # an install: none
    world.fake.files[HOME] = dict(SINCE)
    third = newer()
    third["parts"][0]["image"]["digest"] = THIRD

    def fails(self, pin, line, cancelled):  # the step after the backup, by its order
        raise S.KubeFailed("the cluster did not answer")
    monkeypatch.setattr(S.KubeRuntime, "pull", fails)
    for _ in range(2):
        _, end = world.carry("update", third)
        assert end["ok"] is False and "the cluster did not answer" in end["answer"]["said"]
    monkeypatch.undo()
    later = sorted(d.name for d in folder.iterdir() if d.name != first)
    assert len(later) == 2 and all(C.looks_whole(folder / n / "home.tar") for n in later) and first < later[0]
    assert (folder / first).is_dir() and rt.state(CTRL)["backup"] == first
    plan, end = world.carry("rollback", options={"choice": "backup"})
    assert first in plan["words"] and not any(n in plan["words"] for n in later)
    assert end["ok"], end
    assert world.fake.files[HOME] == FILES  # the data from before the update it undid, not SINCE
    assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(DIG)


NO_ROOM = ("tar: ./config.xml: Cannot write: No space left on device; the backup could not be unpacked beside what "
           "the volume holds (it was cut on its way, or there is no room for both): the volume was left as it was")


@pytest.mark.parametrize("cut, room, df, said", (
    (A_ENDS + 512, None, True, "tar: Unexpected EOF in archive; the backup could not be unpacked beside what the volume "
                               "holds (it was cut on its way, or there is no room for both): the volume was left as it was"),
    (A_ENDS, None, True, "the backup did not arrive whole (its last entry is missing): the volume was left as it was"),
    # answer D: the room read first, and refused with both numbers before anything is unpacked
    (None, 500, True, f"there is no room for {HOME}'s backup beside what it holds: its data needs 806 bytes and 0 are "
                      f"free on the disk that holds it (806 more are needed): nothing of {HOME} is changed. Make room "
                      "there, then ask again"),
    (None, 500, False, NO_ROOM)))  # an image without df: not known, said; the unpack tried, and no room there ends it
def test_a_restore_that_does_not_arrive_whole_or_finds_no_room_leaves_the_volume_as_it_was(world, cut, room, df, said):
    """F5: the volume was emptied first, so a stream cut on its way (inside an entry: tar fails; between two: tar ends
    well on half a backup) or a volume without room left it empty or half filled. The backup on this machine is whole
    in each case: what fails is its way there. The user, 2026-11-27, of a restore with no room for both copies:
    "refused, nothing changed"; and of a Roll back…: "Restore first, swap after": on liminal-libs 1.111.0 the restore
    comes before the swap, says it changed nothing (containers.Unchanged), and the service is started again as it was."""
    backup = updated(world)
    world.fake.files[HOME] = dict(SINCE)
    world.fake.cut, world.fake.room, world.fake.df = cut, room, df
    asked = len(world.fake.calls)
    _, end = world.carry("rollback", options={"choice": "backup"})
    assert end["ok"] is False and end["answer"]["said"] == said
    assert world.fake.files[HOME] == SINCE and world.fake.pod(HOME + "-copy") is None
    assert S.whole_tar(backup)[1] == "./config.xml"  # the backup itself is whole, and still there
    unpacked = [c for c in execs(world, asked) if "-i" in c["args"]]
    assert len(unpacked) == (0 if said.startswith("there is no room") else 1)  # refused for room: nothing sent
    assert any("could not be read (its image's df did not say): not known" in w for w in end["lines"]) is (not df)
    if RESTORES_FIRST:  # as it was: its controller started again on the version it ran, its previous kept
        assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(NEWER)
        assert world.fake.part(CTRL + "-previous") is not None
        assert any(w.startswith(f"{CTRL} started again: nothing of jenkins/ci was changed") for w in end["lines"])


def test_a_restore_whose_copy_pod_never_comes_changes_nothing(world):
    """Answer D: a copy pod that never became ready touched nothing of the claim: said so."""
    updated(world)
    world.fake.files[HOME] = dict(SINCE)
    world.fake.fail["wait"] = f"error: timed out waiting for the condition on pods/{HOME}-copy"  # the rollback's first
    _, end = world.carry("rollback", options={"choice": "backup"})
    said = end["answer"]["said"]
    assert end["ok"] is False and said.endswith(f": nothing of {HOME} is changed") and "timed out" in said
    assert world.fake.files[HOME] == SINCE and world.fake.pod(HOME + "-copy") is None
    if RESTORES_FIRST:
        assert world.fake.pod(CTRL)["spec"]["containers"][0]["image"].endswith(NEWER)


def test_a_restore_of_a_tar_that_is_not_whole_asks_the_cluster_nothing(world, tmp_path):
    """Its own look comes before the cluster is asked anything (a backup cut since the Roll back… looked): it changed
    nothing, and says so."""
    world.grant()
    world.carry("install", spec(), target="default")
    rt = world.k8s.runtime_of(world.k8s.target("default"))
    cut = tmp_path / "home.tar"
    cut.write_bytes(tar_of(FILES)[:A_ENDS])
    asked = len(world.fake.calls)
    with pytest.raises(Exception, match="home.tar is not a whole tar") as refused:
        rt.restore(HOME, "docker.io/jenkins/jenkins@" + DIG, cut, lambda w: None, lambda: False)
    assert isinstance(refused.value, getattr(C, "Unchanged", S.KubeFailed)) and world.fake.calls[asked:] == []


def test_the_room_is_read_from_df_in_kib():
    """Answer D: `df -Pk`'s Available column, in KiB; None for what is no such answer."""
    df = ("Filesystem     1024-blocks  Used Available Capacity Mounted on\n"
          "/dev/sdb          20971520    16      1024       1% /v\n")
    assert S.room_in(df) == 1024 * 1024
    assert S.room_in("") is None and S.room_in("df: /v: No such file or directory\n") is None
    assert S.room_in("Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/sdb a b c 1% /v\n") is None


def test_a_backup_that_took_an_earlier_restores_leftovers_along_is_put_back_without_them(world):
    """What a restore that was cut left in a claim (.liminal-old.N, .liminal-restore) is in the next backup, and can be
    its last entry (tar writes a folder in its own order): the script looks for the last entry first and drops the
    leftovers after. Dropped first, a whole backup was refused for its last entry."""
    backup = updated(world)
    with tarfile.open(backup, "w") as tar:  # written here in the order a folder gave them, a leftover last
        for path, raw in (("./config.xml", b"<old/>"), ("./.liminal-restore/half.xml", b"<h/>"),
                          ("./.liminal-old.0/was.xml", b"<w/>")):
            info = tarfile.TarInfo(path)
            info.size, info.mtime = len(raw), 0
            tar.addfile(info, io.BytesIO(raw))
    world.fake.files[HOME] = dict(SINCE)
    asked = len(world.fake.calls)
    _, end = world.carry("rollback", options={"choice": "backup"})
    assert end["ok"], end
    [_, put] = execs(world, asked)  # the room, then the restore
    assert put["args"][-1] == "./.liminal-old.0/was.xml"  # the last entry named to the script: one of the leftovers
    assert world.fake.files[HOME] == {"config.xml": b"<old/>"}


def test_the_restore_script_touches_nothing_of_the_volume_before_the_backup_is_whole_beside_it():
    """The script as it was seen to run, once, by hand (a real sh and dash, GNU tar and find, over scratch folders: no
    test starts a process): its text, and the order that makes it safe."""
    lines = S.RESTORE.splitlines()
    assert lines == [
        "s=/v/.liminal-restore",
        'n=0; while [ -e "/v/.liminal-old.$n" ] || [ -L "/v/.liminal-old.$n" ]; do n=$((n+1)); done',
        "o=/v/.liminal-old.$n",
        'fail() { rm -rf "$s"; echo "$1: the volume was left as it was" >&2; exit 3; }',
        'rm -rf "$s" && mkdir "$s" || fail "its staging folder could not be made"',
        'tar -C "$s" -xf - || fail "the backup could not be unpacked beside what the volume holds (it was cut on its way, '
        'or there is no room for both)"',
        '[ -e "$s/$1" ] || [ -L "$s/$1" ] || fail "the backup did not arrive whole (its last entry is missing)"',
        'rm -rf "$s/.liminal-restore" "$s"/.liminal-old.*',
        'chmod u+rwx "$s" && mkdir "$o" || fail "its folders could not be made ready for the swap"',
        'back() { find "$o" -mindepth 1 -maxdepth 1 -exec mv {} /v/ \\; ; rmdir "$o" || { echo "$1, and not all of it '
        'could be put back: what was not is in $o, and the backup is whole in $s" >&2; exit 1; }; fail "$1"; }',
        'find /v -mindepth 1 -maxdepth 1 ! -name .liminal-restore ! -name ".liminal-old.$n" -exec mv {} "$o"/ \\;',
        '[ -z "$(find /v -mindepth 1 -maxdepth 1 ! -name .liminal-restore ! -name ".liminal-old.$n" | head -n 1)" ] || '
        'back "what the volume holds could not be set aside"',
        'find "$s" -mindepth 1 -maxdepth 1 -exec mv {} /v/ \\;',
        'rmdir "$s" || { echo "the backup is whole in $s and what the volume held is in $o, but not all of the backup '
        'could be moved up" >&2; exit 1; }',
        'rm -rf "$o" || echo "the backup is back; what the volume held before could not all be deleted: it is in $o" >&2']
    at = [next(i for i, line in enumerate(lines) if line.startswith(start)) for start in (
        'tar -C "$s" -xf -', '[ -e "$s/$1" ]', "find /v ", 'find "$s" ', 'rm -rf "$o"')]
    assert at == sorted(at) and len(set(at)) == 5  # unpacked, found whole, the old set aside, the new moved up, the old deleted
    # what a backup took along of an earlier restore's leftovers is dropped right after the look for its last entry,
    # which may be one of them, never before
    assert lines.index('rm -rf "$s/.liminal-restore" "$s"/.liminal-old.*') == at[1] + 1
    for line in lines[:at[2]]:  # before the swap, nothing is removed or moved but its own staging folder
        if not line.startswith("back()"):
            assert " mv " not in line and all(x.startswith('"$s') for x in line.split("rm -rf ")[1:]), line
    assert all("the volume was left as it was" not in line for line in lines[at[2] + 2:])  # never said once the swap began
    # 0.3.4, answer D: exit 3 (AS_IT_WAS) is fail()'s alone, and set aside, said so only once all of it is back
    assert S.AS_IT_WAS == 3 and [line for line in lines if "exit 3" in line] == [lines[3]]
    back = next(line for line in lines if line.startswith("back()"))
    assert back.index('rmdir "$o" || {') < back.index("exit 1") < back.index('fail "$1"')


class Counting:
    """A file that counts what is read of it."""

    def __init__(self, path, mode):
        self.f, self.read_bytes = open(path, mode), 0

    def read(self, n=-1):
        got = self.f.read(n)
        self.read_bytes += len(got)
        return got

    def __getattr__(self, name):
        return getattr(self.f, name)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.f.close()


def test_a_tar_is_found_whole_from_its_headers_alone(tmp_path, monkeypatch):
    big = {"a/first.bin": b"\0" * (3 << 20), "b/second.bin": b"x" * (1 << 20), "c.txt": b"last"}
    raw = tar_of(big)
    whole = tmp_path / "whole.tar"
    whole.write_bytes(raw)
    opened = []

    def opener(path, mode):
        opened.append(Counting(path, mode))
        return opened[-1]
    assert S.whole_tar(whole, opener) == (len(raw), "./c.txt") == S.whole_tar(whole)
    assert S.whole_tar(whole).holds == sum(map(len, big.values()))  # answer D: what its files need unpacked
    assert opened[0].read_bytes < 8192 < (4 << 20) < len(raw)  # three headers and the archive's end: never an entry's bytes
    walked, real = [], tarfile.open
    monkeypatch.setattr(tarfile, "open", lambda *a, **k: walked.append(real(*a, **k)) or walked[-1])
    S.whole_tar(whole)
    monkeypatch.undo()
    assert walked[0].members == []  # no entry kept as it walks: a claim of a million files costs no more than one
    ends = []
    with tarfile.open(whole, "r:") as tar:
        while tar.next() is not None:
            ends.append(tar.offset)
    for name, cut, why in (("inside", ends[0] - 4096, "unexpected end of data"), ("between", ends[1], "ends after an entry"),
                           ("header", ends[1] + 512, "unexpected end of data"), ("odd", ends[2] + 100, "bytes): it was cut short"),
                           ("one-block", ends[2] + 512, "ends after an entry"), ("empty", 0, "(0 bytes): it was cut short")):
        part = tmp_path / f"{name}.tar"
        part.write_bytes(raw[:cut])
        with pytest.raises(S.KubeFailed, match=re.escape(f"{name}.tar is not a whole tar")) as refused:
            S.whole_tar(part)
        assert why in str(refused.value), (name, str(refused.value))
    (tmp_path / "exact.tar").write_bytes(raw[:ends[2] + 1024])  # its last entry and the two empty blocks: whole
    assert S.whole_tar(tmp_path / "exact.tar") == (ends[2] + 1024, "./c.txt")
    (tmp_path / "noise.tar").write_bytes(b"\x07not a tar at all" * 256)
    with pytest.raises(S.KubeFailed, match="noise.tar is not a whole tar"):
        S.whole_tar(tmp_path / "noise.tar")
    with pytest.raises(S.KubeFailed, match="gone.tar is not there"):
        S.whole_tar(tmp_path / "gone.tar")
    (tmp_path / "none.tar").write_bytes(tar_of({}))  # an empty volume's: no entry, and whole
    assert S.whole_tar(tmp_path / "none.tar") == (10240, "")
    (tmp_path / "odd-name.tar").write_bytes(tar_of({"a.txt": b"a", "z\nlast": b"z"}))
    assert S.whole_tar(tmp_path / "odd-name.tar")[1] == "./a.txt"  # a name no command line carries: the entry before it
