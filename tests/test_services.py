"""0.3.0: the one "run a service" interface (liminal-libs 1.93.0's ContainerHost) on Kubernetes: k3s inside
Liminal-Ubuntu first, a kind cluster on this machine (no balancer: a NodePort), a cluster elsewhere (never). The plugin is
attached to a real apps.App beside the library's stand-in firewall, a stand-in WSL plugin that holds the distribution,
and stand-in service plugins, so the asker's gates are the real ones. The plugin's own reads go to the stand-in kubectl
of test_plugin; every service command goes through its service runner to FakeKube (kubefake.py): nothing runs, nothing
is pulled, no port is opened, no distribution is booted."""
from __future__ import annotations

import copy
import json

import pytest

from kubefake import FakeKube, kind_node, tar_of
from liminal_libs.apps import App, asking
from liminal_libs.apps.asking import AskRefused
from liminal_libs.instances import Refusal
from liminal_libs.machines import standins
from liminal_libs.machines.standins import ServiceOwner, StandInNetworkHost, StandInWsl
from liminal_libs.machines.wsl import Wsl
from plugin_platform_kubernetes import KubernetesPlugin
from plugin_platform_kubernetes import Refusal as KubeRefusal
from plugin_platform_kubernetes import services as S
from test_plugin import FakeCluster, FakeWsl, Kubectl, Ubuntu, booted

DIG = "sha256:" + "a" * 64
NEWER = "sha256:" + "b" * 64
SECRET = "canary-Qz71-never-shown"
PREFIX = ["wsl", "-d", "Liminal-Ubuntu", "--exec", "kubectl", "--context=default"]
NEVER = ("hostPath", "hostNetwork", "hostPID", "hostIPC", "privileged", "hostPort", "capabilities",
         "serviceAccountName")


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
    """k3s inside Liminal-Ubuntu (its kubectl there, context default), or this machine's kubectl (`local`)."""

    def __init__(self, tmp_path, state="Running", holds=True, nodes=None, local=None, health=True):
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
                                    service_runner=self.fake, outside=out)
        self.app = Frame(self.login)
        self.firewall = StandInNetworkHost()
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

    def grant(self, plugin="jenkins"):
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
            order = standins._ACCEPT_ORDER[a["plugin"] == "kubernetes"]
            self.page(a["plugin"], "approve_plan", a["plan"], *[k in needed for k in order])
        return plan, self.wait(who.call("apply_plan", plan["plan"])["work"], who=who)

    def applied(self) -> list[dict]:
        """Every object applied, as its manifest crossed on standard input, in order."""
        return [i for c in self.fake.calls if c["verb"] == "apply" for i in json.loads(c["stdin"])["items"]]


@pytest.fixture
def world(tmp_path):
    return World(tmp_path)


def test_k3s_inside_liminal_ubuntu_is_its_target(world):
    got = world.jenkins.call("hosting", "jenkins", {"linux": spec()})
    t = got["targets"][0]
    assert got["runtime"] == "kubernetes" and t["id"] == "default" and t["state"] == "ready"
    assert (t["wsl"], t["wsl_plugin"], t["stack"], t["firewall"]) == ("Liminal-Ubuntu", "wsl-ubuntu", "wsl", "windows")
    assert (t["path"], t["reach"], t["mechanism"]) == ("cluster-lb", "172.27.150.12", "kubernetes")
    assert "Liminal-Ubuntu's virtual disk" in t["where_data"] and "local-path" in t["where_data"]
    fit = t["fit"]
    assert fit["takes"] == "" and fit["parts"]["ports"]["fit"] == "exact"
    assert {k for k, a in fit["parts"].items() if a["fit"] == "differs"} == {"pull", "lifecycle", "network"}
    assert "10.42.0.0/24" in fit["parts"]["network"]["words"]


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
    kinds = [o["kind"] for o in objects]
    assert {"Namespace", "PersistentVolumeClaim", "NetworkPolicy", "Secret", "Service", "Deployment"} <= set(kinds)
    secret = next(o for o in objects if o["kind"] == "Secret")
    assert secret["stringData"] == {"ADMIN_PASSWORD": SECRET} and secret["metadata"]["namespace"] == "liminal"
    d = next(o for o in objects if o["kind"] == "Deployment")
    assert d["metadata"]["name"] == "liminal-jenkins-ci-controller" and d["spec"]["replicas"] == 0
    assert d["spec"]["strategy"] == {"type": "Recreate"}
    pod = d["spec"]["template"]["spec"]
    c = pod["containers"][0]
    assert c["image"] == "docker.io/jenkins/jenkins:2.528.2-lts-jdk21@" + DIG and c["imagePullPolicy"] == "IfNotPresent"
    assert c["resources"] == {"limits": {"memory": str(2 << 30)}}
    assert {"name": "ADMIN_PASSWORD", "valueFrom": {"secretKeyRef": {"name": "liminal-jenkins-ci-controller",
                                                                     "key": "ADMIN_PASSWORD"}}} in c["env"]
    assert c["readinessProbe"]["httpGet"] == {"path": "/login", "port": 8080}
    assert pod["securityContext"] == {"fsGroup": 1000} and pod["automountServiceAccountToken"] is False
    assert pod["nodeSelector"] == {"kubernetes.io/os": "linux"} and pod["terminationGracePeriodSeconds"] == 30
    ann = d["spec"]["template"]["metadata"]["annotations"]
    assert ann["liminal.service"] == "jenkins/ci" and ann["liminal.platform"] == "windows::TEST" and SECRET not in ann["liminal.spec"]
    assert d["metadata"]["labels"]["app.kubernetes.io/managed-by"] == "liminal"
    assert d["metadata"]["labels"]["liminal/service"] == "jenkins-ci"  # a label's value holds no /
    svc = next(o for o in objects if o["kind"] == "Service")
    assert svc["spec"]["type"] == "LoadBalancer" and svc["spec"]["ports"] == [
        {"name": "web", "port": 8080, "targetPort": 8080, "protocol": "TCP"}]
    claim = next(o for o in objects if o["kind"] == "PersistentVolumeClaim")
    assert claim["metadata"]["name"] == "liminal-jenkins-ci-home" and claim["spec"]["accessModes"] == ["ReadWriteOnce"]
    policies = {o["metadata"]["name"]: o for o in objects if o["kind"] == "NetworkPolicy"}
    assert set(policies) == {"liminal-jenkins-ci", "liminal-jenkins-ci-controller"}  # the service's, and its ports'
    assert policies["liminal-jenkins-ci"]["spec"]["ingress"] == [
        {"from": [{"podSelector": {"matchLabels": {"liminal/service": "jenkins-ci"}}}]}]
    assert world.fake.find("PersistentVolume", None, "pvc-liminal-jenkins-ci-home")["spec"][
        "persistentVolumeReclaimPolicy"] == "Retain"  # set once bound
    assert world.fake.deployment("liminal-jenkins-ci-controller")["spec"]["replicas"] == 1
    assert world.jenkins.call("hosted", "jenkins/ci")["state"] == "running"
    assert world.holder.asked == [("hold", "Liminal-Ubuntu")]
    assert end["answer"]["here"] == {"web": "http://172.27.150.12:8080"}  # ServiceLB: the node's address in WSL
    assert booted(world.wsl_cmd.calls) and all(c[:5] == ["wsl", "-d", "Liminal-Ubuntu", "--exec", "kubectl"]
                                               for c in booted(world.wsl_cmd.calls))
    said = json.dumps([plan, end, world.page("kubernetes", "status")])
    assert SECRET not in said


def test_its_secret_words_name_the_clusters_datastore(world):
    world.grant()
    plan = world.jenkins.call("service_plan", "install", "jenkins/ci", spec(secrets=[
        {"variable": "JENKINS_ADMIN_PASSWORD", "env": "ADMIN_PASSWORD"}]), "default", {})
    kept = next(a for a in plan["accepts"] if a["name"] == "accept_kept_secret")
    assert "cluster's datastore" in kept["words"] and "not encrypted" in kept["words"]
    assert world.fake.changes() == []  # a plan changes nothing


def test_a_stopped_distribution_runs_no_command_at_all(tmp_path):
    w = World(tmp_path, state="Stopped")
    w.page("standin-firewall", "grant_network", "kubernetes")
    assert w.jenkins.call("hosting", "jenkins", {"linux": spec()})["targets"] == []
    with pytest.raises(Refusal, match="no target"):
        w.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert w.fake.calls == [] and booted(w.wsl_cmd.calls) == []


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
    svc = w.fake.find("Service", "liminal", "liminal-jenkins-ci-controller")
    assert svc["spec"]["type"] == "NodePort" and svc["spec"]["ports"][0]["nodePort"] == 30001
    row = w.jenkins.call("hosted", "jenkins/ci")
    assert row["ports"][0]["here"] == "http://172.18.0.2:30001" and row["ports"][0]["path"] == "node-port"
    assert all(c["argv"][:2] == ["C:/bin/kubectl.exe", "--context=kind-liminal"] for c in w.fake.calls)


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
    with pytest.raises(Refusal):
        w.page("kubernetes", "grant_service", "jenkins", "vps")
        w.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "vps", {})
    assert w.fake.calls == []  # its nodes are not even read


def test_a_distribution_stopped_since_it_was_read_is_never_started(world):
    world.grant()
    world.jenkins.call("hosting", "jenkins", {"linux": spec()})
    world.wsl_cmd.state = "Stopped"
    asked, wsl_asked = len(world.fake.calls), len(booted(world.wsl_cmd.calls))
    with pytest.raises(KubeRefusal, match="nothing here starts it"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", spec(), "default", {})
    assert len(world.fake.calls) == asked and len(booted(world.wsl_cmd.calls)) == wsl_asked


def test_remove_keeps_its_claims_and_install_finds_them(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.files["liminal-jenkins-ci-home"]["config.xml"] = b"<kept/>"
    _, end = world.carry("remove")
    assert end["ok"] and world.fake.deployment("liminal-jenkins-ci-controller") is None
    assert world.fake.find("PersistentVolumeClaim", "liminal", "liminal-jenkins-ci-home") is not None
    assert not [c for c in world.fake.calls if "persistentvolumeclaim" in c["args"] and c["verb"] == "delete"]
    plan, end = world.carry("install", spec(), target="default")
    assert end["ok"] and "from before" in plan["words"]
    assert world.fake.files["liminal-jenkins-ci-home"] == {"config.xml": b"<kept/>"}


@pytest.mark.parametrize("kind,name", [("PersistentVolumeClaim", "liminal-jenkins-ci-home"),
                                       ("NetworkPolicy", "liminal-jenkins-ci"),
                                       ("Deployment", "liminal-jenkins-ci-controller")])
def test_nothing_is_made_over_an_object_that_is_not_the_services(world, kind, name):
    theirs = {"apiVersion": "v1", "kind": kind, "metadata": {"name": name, "namespace": "liminal", "annotations": {
        "liminal.service": "someone/else"}}, "spec": {"replicas": 0, "template": {"metadata": {}, "spec": {}}}}
    if kind == "PersistentVolumeClaim":  # bound, as a claim is: only the check of whose it is stops its use
        theirs.update(spec={"accessModes": ["ReadWriteOnce"], "volumeName": "pvc-theirs"}, status={"phase": "Bound"})
        world.fake.objects[("PersistentVolume", None, "pvc-theirs")] = {
            "kind": "PersistentVolume", "metadata": {"name": "pvc-theirs"},
            "spec": {"persistentVolumeReclaimPolicy": "Retain"}, "status": {"phase": "Bound"}}
        world.fake.files[name] = {"theirs.txt": b"theirs"}
    world.fake.objects[(kind, "liminal", name)] = copy.deepcopy(theirs)
    world.grant()
    try:
        _, end = world.carry("install", spec(), target="default")
    except Refusal:
        end = {"ok": False}
    assert end["ok"] is False
    assert world.fake.objects[(kind, "liminal", name)] == theirs


def test_on_a_linux_machine_servicelb_cannot_hold_a_port_to_it_alone():
    rt = S.KubeRuntime(lambda *a, **k: (0, "", ""), "default", S.Cluster(balancer="servicelb", reach="192.168.1.5"))
    from liminal_libs.machines.containers import ServiceSpec

    assert rt.fit(ServiceSpec.of(spec(lan=False))).parts["ports"].fit == "differs"
    assert rt.fit(ServiceSpec.of(spec(lan=True))).parts["ports"].fit == "exact"
    inside = S.KubeRuntime(lambda *a, **k: (0, "", ""), "default", S.Cluster(balancer="servicelb"), wsl="Liminal-Ubuntu")
    assert inside.fit(ServiceSpec.of(spec(lan=False))).parts["ports"].fit == "exact"  # WSL's NAT keeps it on this PC


def test_its_own_changes_are_its_pages_alone(world):
    for hook, args in (("choose_context", ("default",)), ("choose_namespace", ("liminal",)),
                       ("scale", ("default", "liminal/web", 2)), ("restart", ("default", "liminal/web")),
                       ("delete_pod", ("default", "liminal/web-1"))):
        with pytest.raises(AskRefused):
            world.jenkins.call(hook, *args)


def test_a_services_deployment_is_never_scaled_past_one(world):
    world.grant()
    world.carry("install", spec(), target="default")
    d = copy.deepcopy(world.fake.deployment("liminal-jenkins-ci-controller"))
    world.inside.clusters["default"].items.append(d)  # what the plugin's own page reads
    with pytest.raises(KubeRefusal, match="runs one pod or none"):
        world.page("kubernetes", "scale", "default", "liminal/liminal-jenkins-ci-controller", 3)
    assert world.fake.deployment("liminal-jenkins-ci-controller")["spec"]["replicas"] == 1


def test_turning_it_off_scales_its_page_services_to_zero(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.app.off.add("kubernetes")
    world.app.detach("kubernetes")
    assert world.fake.deployment("liminal-jenkins-ci-controller")["spec"]["replicas"] == 0
    assert not [c for c in world.fake.calls if c["verb"] == "delete" and "persistentvolumeclaim" in c["args"]]
    assert world.fake.find("PersistentVolumeClaim", "liminal", "liminal-jenkins-ci-home") is not None


def test_an_update_keeps_its_revision_and_a_rollback_is_rollout_undo(world):
    world.grant()
    world.carry("install", spec(), target="default")
    world.fake.files["liminal-jenkins-ci-home"]["config.xml"] = b"<old/>"
    _, end = world.carry("update", newer())
    assert end["ok"], end
    d = world.fake.deployment("liminal-jenkins-ci-controller")
    assert d["spec"]["template"]["spec"]["containers"][0]["image"].endswith(NEWER) and d["spec"]["replicas"] == 1
    assert d["metadata"]["annotations"][S.PREVIOUS] == "1" and S.VACANT not in d["metadata"]["annotations"]
    row = world.jenkins.call("hosted", "jenkins/ci")
    assert row["previous"]["parts"][0]["digest"] == DIG and row["parts"][0]["digest"] == NEWER
    backup = list((world.k8s.out.folder / "containers" / "backups" / "jenkins-ci").iterdir())[0] / "home.tar"
    assert backup.read_bytes() == tar_of({"config.xml": b"<old/>"})  # through its own image's tar, in a copy pod
    world.fake.files["liminal-jenkins-ci-home"]["config.xml"] = b"<converted/>"
    _, end = world.carry("rollback", options={"choice": "backup"})
    assert end["ok"], end
    assert [c["args"][:3] for c in world.fake.calls if c["verb"] == "rollout undo"] == [
        ["rollout", "undo", "deployment/liminal-jenkins-ci-controller"]]
    d = world.fake.deployment("liminal-jenkins-ci-controller")
    assert d["spec"]["template"]["spec"]["containers"][0]["image"].endswith(DIG) and d["spec"]["replicas"] == 1
    assert S.PREVIOUS not in d["metadata"]["annotations"]
    assert world.fake.files["liminal-jenkins-ci-home"] == {"config.xml": b"<old/>"}
    assert not world.fake.of_kind("Pod")  # each copy pod deleted at once


def test_an_unhealthy_update_is_undone_by_rollout_undo(tmp_path):
    w = World(tmp_path)
    w.grant()
    w.carry("install", spec(), target="default")
    w.healthy[0] = False
    _, end = w.carry("update", newer())
    assert end["done"] and not end["ok"]
    d = w.fake.deployment("liminal-jenkins-ci-controller")
    assert d["spec"]["template"]["spec"]["containers"][0]["image"].endswith(DIG) and d["spec"]["replicas"] == 1
    assert "rollout undo" in w.fake.verbs() and S.PREVIOUS not in d["metadata"]["annotations"]


def test_seeds_go_into_a_new_claim_by_a_pod_of_its_own_image(world):
    world.grant()
    seeded = spec(seeds=[{"volume": "home", "path": "casc/admin.yaml", "text": "hash: x\n", "mode": 0o600}])
    _, end = world.carry("install", seeded, target="default")
    assert end["ok"], end
    assert world.fake.files["liminal-jenkins-ci-home"] == {"casc/admin.yaml": b"hash: x\n"}
    pod = next(o for o in world.applied() if o["kind"] == "Pod")
    assert pod["spec"]["securityContext"] == {"runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000}
    assert pod["spec"]["containers"][0]["image"].endswith(DIG)
    assert not world.fake.of_kind("Pod") and not world.fake.of_kind("ConfigMap")  # both deleted after


def test_a_seed_needs_a_shell_in_its_image(world):
    world.grant()
    seeded = spec(seeds=[{"volume": "home", "path": "a.txt", "text": "x"}])
    seeded["parts"][0]["image"]["tar"] = False
    with pytest.raises(Refusal, match="seeds"):
        world.jenkins.call("service_plan", "install", "jenkins/ci", seeded, "default", {})


def test_the_page_lists_services_plans_plugins_and_kept_data(world):
    s = world.page("kubernetes", "status")
    assert [t["title"] for t in s["tables"]][-4:] == ["Liminal's services", "Waiting for your answer", "Service plugins",
                                                      "Kept data"]
    assert {"approve", "decline", "grant", "revoke", "forget"} <= {f["id"] for f in s["forms"]}


def test_the_conformance_sequence_runs_on_k3s_in_wsl(world):
    world.grant()
    done = standins.conformance(world.jenkins, world.page, spec(), "default", world.wait)
    assert done[-1] == "conformance"
    left = {k for k, _, _ in world.fake.objects}
    assert left == {"Namespace"}  # the namespace stays; every claim, volume, policy, Service and Secret is gone
    assert world.fake.files == {}
    deleting = [c["verb"] for c in world.fake.calls if c["verb"] in ("patch", "delete")
                and ("persistentvolume" in c["args"] or "persistentvolumeclaim" in c["args"])]
    assert deleting[-2:] == ["patch", "delete"]  # its volume set to Delete, then its claim deleted
    assert world.holder.asked[0] == ("hold", "Liminal-Ubuntu")


def service_flow(tmp_path) -> FakeKube:
    """Every service command the plugin runs (for its API card's test): the conformance sequence and more, a log read,
    a readable file running and stopped, a seed, a backup put back."""
    w = World(tmp_path)
    w.grant()
    w.carry("install", spec(seeds=[{"volume": "home", "path": "a.txt", "text": "x"}]), target="default")
    w.fake.files["liminal-jenkins-ci-home"]["secrets/initialAdminPassword"] = b"x"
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
    w.fake.files["liminal-jenkins-ci-home"]["secrets/initialAdminPassword"] = b"unlock-me"
    got = w.jenkins.call("hosted_file", "jenkins/ci", "controller", "unlock")
    assert got["text"] == "unlock-me"
    w.carry("stop")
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
