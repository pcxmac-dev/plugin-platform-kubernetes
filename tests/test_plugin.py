"""Kubernetes: kubectl found on this machine or inside Liminal-Ubuntu (only while it runs), the kubeconfig's contexts and
whether each cluster answers, the shown context's nodes, namespaces, pods, deployments and services as the page draws
them, the context and the namespace chosen, the changes once confirmed and the refusals before them, the command line.
Every command is a stand-in's, answering with what kubectl gives (tests/data): nothing runs here, and a stopped
distribution is never asked (no `wsl -d` at all)."""
from __future__ import annotations

import copy
import inspect
import json
import os
import subprocess
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest

import plugin_platform_kubernetes as kp
import plugin_platform_kubernetes.__main__ as cli
from liminal_libs.machines.wsl import Wsl, WslDistribution
from plugin_platform_kubernetes import ALL, KubernetesPlugin, Refusal
from plugin_platform_kubernetes import kubectl as kc

DATA = Path(__file__).parent / "data"
UTC = timezone.utc
NOW = datetime(2026, 11, 8, 9, 40, tzinfo=UTC).timestamp()
KIND = {"nodes": "Node", "namespaces": "Namespace", "pods": "Pod", "deployments": "Deployment", "services": "Service",
        "deployment": "Deployment", "pod": "Pod"}
ITEMS = json.loads((DATA / "cluster.json").read_text(encoding="utf-8"))["items"]


def recorded(name: str) -> str:
    return (DATA / name).read_text(encoding="utf-8")


class FakeCluster:
    """One cluster as a stand-in: its objects as kubectl gives them (tests/data/cluster.json), answering or not, the kinds
    its user may not list refused; changed by the commands it is given, each one's arguments kept."""

    def __init__(self, answering=True, server="127.0.0.1:41867", forbidden=()):
        self.answering, self.server, self.forbidden = answering, server, set(forbidden)
        self.items = copy.deepcopy(ITEMS)
        self.asked: list[list[str]] = []
        self.log: str | None = None  # a pod's log when not the recorded one

    def find(self, kind, ns, name):
        return next((i for i in self.items if i["kind"] == kind and i["metadata"]["name"] == name
                     and i["metadata"].get("namespace") in (ns, None)), None)

    def answer(self, args):
        self.asked.append(args)
        if not self.answering:
            return 1, "", f"The connection to the server {self.server} was refused - did you specify the right host or port?"
        if args == ["get", "--raw", "/version"]:
            return 0, recorded("version-server.json"), ""
        ns = None
        if "-n" in args:
            i = args.index("-n")
            ns, args = args[i + 1], args[:i] + args[i + 2:]
        everywhere = "-A" in args
        args = [a for a in args if a != "-A"]
        if args[0] == "get" and len(args) > 2 and args[2] != "-o":  # one object: get deployment web -o json
            item = self.find(KIND[args[1]], ns, args[2])
            if item is None:
                return 1, "", f'Error from server (NotFound): {args[1]}s "{args[2]}" not found'
            return 0, json.dumps(item), ""
        if args[0] == "get":
            kinds = {KIND[k] for k in args[1].split(",")}
            if kinds & self.forbidden:
                k = sorted(kinds & self.forbidden)[0].lower() + "s"
                return 1, "", f'Error from server (Forbidden): {k} is forbidden: User "viewer" cannot list resource "{k}" in API group "" at the cluster scope'
            items = [i for i in self.items if i["kind"] in kinds
                     and (i["kind"] in ("Node", "Namespace") or everywhere or i["metadata"].get("namespace") == (ns or "default"))]
            return 0, json.dumps({"apiVersion": "v1", "items": items, "kind": "List", "metadata": {"resourceVersion": ""}}), ""
        if args[0] == "scale":
            name, n, was = args[1].split("/", 1)[1], int(args[2].split("=")[1]), int(args[3].split("=")[1])
            d = self.find("Deployment", ns, name)
            if d["spec"]["replicas"] != was:
                return 1, "", f"error: Expected replicas to be {was}, was {d['spec']['replicas']}"
            d["spec"]["replicas"] = n
            return 0, f"deployment.apps/{name} scaled\n", ""
        if args[:2] == ["rollout", "restart"]:
            return 0, f"deployment.apps/{args[2].split('/', 1)[1]} restarted\n", ""
        if args[:2] == ["delete", "pod"]:
            self.items.remove(self.find("Pod", ns, args[2]))
            return 0, f'pod "{args[2]}" deleted\n', ""
        if args[0] == "logs":
            said = 'Defaulted container "worker" out of: worker, sidecar\n'
            return 0, recorded("pod-logs.txt") if self.log is None else self.log, said
        return 1, "", f"unknown command: kubectl {' '.join(args)}"


class Kubectl:
    """kubectl as a stand-in (argv[0] its path): its own version, the kubeconfig (tests/data), and each context's command
    to that context's cluster; every argv kept."""

    def __init__(self, config="config.json", **clusters):
        self.config, self.clusters = config, clusters
        self.calls: list[list[str]] = []

    def __call__(self, argv, timeout):
        self.calls.append(list(argv))
        args = list(argv[1:])
        if args == ["version", "--client", "-o", "json"]:
            return 0, recorded("version-client.json"), ""
        if args == ["config", "view", "-o", "json"]:
            return 0, recorded(self.config), ""
        context = args[0].split("=", 1)[1]
        return self.clusters[context].answer([a for a in args[1:] if not a.startswith("--request-timeout=")])


def u16(text: str) -> bytes:
    return text.encode("utf-16-le")


class FakeWsl:
    """The wsl command as a stand-in: the user's own Ubuntu running, Liminal-Ubuntu in `state`, a kubectl inside it (a
    Kubectl stand-in, or none). Every command kept."""

    def __init__(self, state="Stopped", kubectl=None, name="Liminal-Ubuntu"):
        self.state, self.kubectl, self.name = state, kubectl, name
        self.calls: list[list[str]] = []

    def __call__(self, args, timeout):
        self.calls.append(list(args))
        if args[1:3] == ["--list", "--verbose"]:
            return 0, u16(f"  NAME              STATE           VERSION\r\n* Ubuntu            Running         2\r\n"
                          f"  {self.name}    {self.state}         2\r\n"), b""
        if args[1] == "-d":
            command = args[args.index("--exec") + 1:]
            if command[0] == "kubectl":
                if self.kubectl is None:
                    return 1, b"", b"<3>WSL (2451 - Relay) ERROR: CreateProcessParseCommon:863: execvpe(kubectl) failed: No such file or directory\n"
                code, out, err = self.kubectl(command, timeout)
                return code, out.encode(), err.encode()
        return 1, b"", b"not answered here"


class Ubuntu(WslDistribution):
    """A WSL plugin as wsl-ubuntu is (the library's WslDistribution)."""

    name = "wsl-ubuntu"
    title = "WSL Ubuntu"
    about = "a stand-in"
    api = "2.1"
    distribution = "Liminal-Ubuntu"
    family = "apt"


def booted(calls) -> list:
    """The commands that would start a distribution: every `wsl -d NAME ...`."""
    return [c for c in calls if c[:1] == ["wsl"] and "-d" in c]


def here(kubectl=None, wsl_state="Stopped", inside=None, distribution="Liminal-Ubuntu", clock=None):
    """The plugin with this machine's kubectl (a stand-in, or none on PATH) and Liminal-Ubuntu's WSL plugin."""
    wsl = FakeWsl(state=wsl_state, kubectl=inside, name=distribution)
    ubuntu = type("Distro", (Ubuntu,), {"distribution": distribution})(wsl=Wsl(runner=wsl))
    p = KubernetesPlugin(machines=[ubuntu], runner=kubectl, which=lambda name: "C:/bin/kubectl.exe" if kubectl and name == "kubectl" else None,
                         wall=lambda: NOW, **({"clock": clock} if clock else {}))
    return p, wsl


def two_clusters():
    return Kubectl(**{"kind-liminal": FakeCluster(), "docker-desktop": FakeCluster(answering=False, server="kubernetes.docker.internal:6443")})


# the base's; and since 0.3.1 its settings as the base draws them (Yours to define, Set…), in place of its own
SERVICE_TABLES = ["Liminal's services", "Waiting for your answer", "Service plugins", "Kept data", "Yours to define"]
SERVICE_FORMS = ("approve", "decline", "grant", "revoke", "forget", "setting")


def own_forms(s: dict) -> list[dict]:
    """The forms of its own (0.3.0: the services' come after them)."""
    return [f for f in s["forms"] if f["id"] not in SERVICE_FORMS]


def made(value):
    t = kc.moment(value)
    return {"text": kc.age(value, NOW), "sub": kc.local_time(t)}


def test_no_kubectl_says_how_a_local_cluster_is_made():
    p, wsl = here(wsl_state="Stopped")
    s = p.status()
    assert (s["present"], s["valid"], s["summary"]) == (False, False, "no kubectl here")
    assert s["why"] == (kp.NO_KUBECTL + ". Liminal-Ubuntu is stopped: a kubectl in it is looked for once it runs (a look never starts it)")
    assert kp.NO_KUBECTL.startswith("no kubectl: a local cluster can be made with k3s or kind inside Liminal-Ubuntu")
    assert booted(wsl.calls) == [] and not p.present()  # only `wsl --list --verbose`: nothing booted
    assert s["tables"][0]["rows"] == [] and s["tables"][0]["empty"].startswith("No kubectl: a local cluster") and own_forms(s) == []
    bare = KubernetesPlugin(machines=[], which=lambda name: None)
    assert bare.status()["why"] == kp.NO_KUBECTL
    mine, wsl = here(wsl_state="Running", inside=two_clusters(), distribution="Ubuntu")  # a WSL plugin pointed at the user's own
    assert mine.status()["why"] == kp.NO_KUBECTL and booted(wsl.calls) == [] and wsl.calls == []  # not even listed: not Liminal's
    json.dumps(s)


def test_this_machines_kubectl_its_contexts_and_the_shown_contexts_objects():
    k = two_clusters()
    p, wsl = here(k)
    s = p.status()
    assert s["valid"] is True and s["why"] == "" and s["present"] is True and "problem" not in s
    assert s["summary"] == "kind-liminal: Kubernetes v1.34.0 · 2 nodes (1 ready) · 4 of 5 pods running"
    assert k.calls[:2] == [["C:/bin/kubectl.exe", "version", "--client", "-o", "json"], ["C:/bin/kubectl.exe", "config", "view", "-o", "json"]]
    assert ["C:/bin/kubectl.exe", "--context=kind-liminal", "--request-timeout=5s", "get", "--raw", "/version"] in k.calls
    assert ["C:/bin/kubectl.exe", "--context=docker-desktop", "--request-timeout=5s", "get", "--raw", "/version"] in k.calls
    assert ["C:/bin/kubectl.exe", "--context=kind-liminal", "--request-timeout=15s", "get", "nodes,namespaces,pods,deployments,services",
            "-A", "-o", "json"] in k.calls
    assert not any("--context=docker-desktop" in c and "get" in c and "nodes,namespaces,pods,deployments,services" in c for c in k.calls)
    assert s["kubectl"] == "this machine (v1.34.2)" and s["notLookedIn"].startswith("Liminal-Ubuntu is stopped")
    assert s["contexts"] == ("kind-liminal: answers (v1.34.0); docker-desktop: its server kubernetes.docker.internal:6443 refuses "
                             "connections (is the cluster running?)")
    assert (s["shown"], s["server"], s["namespace"]) == ("kind-liminal (cluster kind-liminal at https://127.0.0.1:41867)", "v1.34.0", "every namespace")
    assert (s["nodes"], s["pods"], s["deployments"], s["services"]) == ("2 (1 ready)", "4 running of 5", "3 (2 with every replica ready)", "4")
    assert [t["title"] for t in s["tables"]] == ["Kubernetes contexts", "Nodes", "Namespaces", "Pods", "Deployments", "Services",
                                                 *SERVICE_TABLES]
    contexts, nodes, namespaces, pods, deployments, services = s["tables"][:6]
    assert contexts["rows"] == [[{"text": "kind-liminal", "sub": "current"}, {"text": "kind-liminal", "sub": "https://127.0.0.1:41867"}, "default",
                                 {"text": "this machine", "sub": "v1.34.2"}, {"text": "answers", "sub": "v1.34.0"}],
                                ["docker-desktop", {"text": "docker-desktop", "sub": "https://kubernetes.docker.internal:6443"}, "liminal",
                                 {"text": "this machine", "sub": "v1.34.2"},
                                 {"text": "does not answer", "sub": "its server kubernetes.docker.internal:6443 refuses connections (is the cluster running?)"}]]
    [group] = contexts["options"]
    assert group["hook"] == "choose_context" and group["value"] == "kind-liminal" and [c["value"] for c in group["choices"]] == ["kind-liminal", "docker-desktop"]
    assert nodes["rows"] == [[{"text": "kind-liminal-control-plane", "sub": "control-plane"}, "Ready", "v1.34.0", "172.18.0.2",
                              {"text": "Debian GNU/Linux 12 (bookworm)", "sub": "amd64 · containerd://2.1.3"}, made("2026-11-01T08:00:00Z")],
                             ["kind-liminal-worker", {"text": "NotReady,SchedulingDisabled",
                                                      "sub": "container runtime network not ready: NetworkReady=false reason:NetworkPluginNotReady"},
                              "v1.34.0", "172.18.0.3", {"text": "Debian GNU/Linux 12 (bookworm)", "sub": "amd64 · containerd://2.1.3"},
                              made("2026-11-01T08:00:30Z")]]
    assert [r[:3] for r in namespaces["rows"]] == [["default", "Active", "1"], ["kube-system", "Active", "2"], ["liminal", "Active", "2"],
                                                   ["local-path-storage", "Active", "0"]]
    [group] = namespaces["options"]
    assert group["hook"] == "choose_namespace" and group["value"] == ALL
    assert group["choices"][:2] == [{"value": ALL, "title": "Every namespace"}, {"value": "default", "title": "default", "note": "1 pod"}]
    assert [c["title"] for c in pods["columns"]] == ["Namespace", "Pod", "Phase", "Ready", "Restarts", "Node", "Age", "Log", "Delete"]
    debug, dns1, dns2, web, worker = pods["rows"]
    assert debug[:7] == ["default", "debug", {"text": "Succeeded", "sub": "Completed"}, "0/1", "0", "kind-liminal-control-plane",
                         made("2026-11-07T22:00:00Z")] and debug[6]["text"] == "11h"
    assert worker[:5] == ["liminal", "worker-5f6d7c8b9-x2k4q", {"text": "Running", "sub": "CrashLoopBackOff"}, "1/2", "7"]
    assert worker[7] == {"form": "logs", "title": "Logs", "values": {"pod": "liminal/worker-5f6d7c8b9-x2k4q", "container": "worker"},
                         "label": "Read the last lines of liminal/worker-5f6d7c8b9-x2k4q's log"}
    assert worker[8] == {"form": "delete", "title": "Delete…", "values": {"pod": "liminal/worker-5f6d7c8b9-x2k4q"},
                         "label": "Delete liminal/worker-5f6d7c8b9-x2k4q"}
    assert web[2] == "Running" and dns2[4] == "1" and pods["note"] == "in kind-liminal (https://127.0.0.1:41867), every namespace"
    assert [r[:5] for r in deployments["rows"]] == [
        ["kube-system", {"text": "coredns", "sub": "registry.k8s.io/coredns/coredns:v1.12.1"}, "2/2", "2", "2"],
        ["liminal", {"text": "web", "sub": "nginx:1.27"}, "1/1", "1", "1"],
        ["liminal", {"text": "worker", "sub": "ghcr.io/pcxmac-dev/liminal-worker:0.1, busybox:1.37"}, "0/1", "1", "0"]]
    assert deployments["rows"][1][6] == {"form": "scale", "title": "Scale…", "values": {"deployment": "liminal/web", "replicas": 1}, "label": "Scale liminal/web"}
    assert [r[:6] for r in services["rows"]] == [["default", "kubernetes", "ClusterIP", "10.96.0.1", "443/TCP", "–"],
                                                 ["kube-system", "kube-dns", "ClusterIP", "10.96.0.10", "53/UDP, 53/TCP, 9153/TCP", "–"],
                                                 ["liminal", "api", "LoadBalancer", "10.96.44.2", "443:31443/TCP", "<pending>"],
                                                 ["liminal", "web", "NodePort", "10.96.120.7", "80:30080/TCP", "–"]]
    assert services["rows"][2][6]["text"] == "45h"  # as kubectl says an age under two days
    forms = {f["id"]: f for f in own_forms(s)}
    assert list(forms) == ["scale", "restart", "delete", "logs"]
    for f in own_forms(s):  # the fields are the hook's arguments, in order; the context shown fixed in each
        assert [x["name"] for x in f["fields"]] == list(inspect.signature(getattr(p, f["hook"])).parameters)
        assert f["fields"][0] == {"name": "context", "label": "Context", "type": "fixed", "value": "kind-liminal"}
    assert forms["delete"]["confirm"]["danger"] is True and forms["delete"]["fields"][2]["type"] == "accept"
    assert forms["scale"]["fields"][2]["max"] == kp.MAX_REPLICAS and forms["logs"]["confirm"] is False
    assert booted(wsl.calls) == []
    json.dumps(s)


def test_a_context_and_a_namespace_chosen_on_the_page():
    k = two_clusters()
    p, _ = here(k)
    assert p.ask("choose_namespace", "liminal")["said"] == "showing namespace liminal's pods, deployments and services"
    s = p.status()
    assert ["C:/bin/kubectl.exe", "--context=kind-liminal", "--request-timeout=15s", "get", "nodes,namespaces,pods,deployments,services",
            "-n", "liminal", "-o", "json"] in k.calls
    assert s["summary"].endswith("· 2 of 2 pods running in liminal") and s["namespace"] == "namespace liminal"
    contexts, nodes, namespaces, pods, deployments, services = s["tables"][:6]
    assert {r[0] for r in pods["rows"]} == {"liminal"} and len(nodes["rows"]) == 2  # the nodes are the cluster's
    assert [r[2] for r in namespaces["rows"]] == ["–", "–", "2", "–"] and namespaces["options"][0]["value"] == "liminal"
    assert [r[1]["text"] for r in deployments["rows"]] == ["web", "worker"] and [r[1] for r in services["rows"]] == ["api", "web"]
    with pytest.raises(ValueError, match="no namespace nope in kind-liminal: default, kube-system, liminal, local-path-storage"):
        p.ask("choose_namespace", "nope")
    with pytest.raises(ValueError, match="not a namespace's name"):
        p.ask("choose_namespace", "Not_A_Name")
    assert p.ask("choose_namespace", None)["said"] == "showing every namespace's pods, deployments and services"
    chosen = p.ask("choose_context", "docker-desktop")
    assert chosen["said"] == "showing docker-desktop's nodes, namespaces, pods, deployments and services"
    s = p.status()
    assert s["valid"] is True and s["problem"].startswith("docker-desktop does not answer: its server kubernetes.docker.internal:6443")
    assert [t["title"] for t in s["tables"]] == ["Kubernetes contexts", "Nodes", *SERVICE_TABLES] and own_forms(s) == []
    assert s["tables"][1]["empty"].startswith("docker-desktop does not answer: ")
    with pytest.raises(ValueError, match="no context 'nope' here: kind-liminal, docker-desktop"):
        p.ask("choose_context", "nope")
    p.detach()
    assert p.status()["shown"].startswith("docker-desktop")  # kept until the platform restarts


def test_a_deployment_scaled_and_restarted_a_pod_deleted_and_its_log_read_once_confirmed():
    k = two_clusters()
    p, _ = here(k)
    cluster = k.clusters["kind-liminal"]
    a = p.ask("scale", "kind-liminal", "liminal/web", 3)
    assert a == {"said": "liminal/web scaled from 1 to 3 replicas in kind-liminal", "lines": ["deployment.apps/web scaled"], "ok": True}
    assert ["-n", "liminal", "scale", "deployment/web", "--replicas=3", "--current-replicas=1"] in cluster.asked
    assert p.status()["tables"][4]["rows"][1][2] == "1/3"  # what was read went with the change: 1 ready of the 3 wanted
    assert p.ask("scale", "kind-liminal", "liminal/web", "3")["said"] == "liminal/web wants 3 replicas already in kind-liminal"
    for wrong, why in ((101, "0 to 100 replicas"), (-1, "0 to 100 replicas"), ("many", "a whole number")):
        with pytest.raises(ValueError, match=why):
            p.ask("scale", "kind-liminal", "liminal/web", wrong)
    with pytest.raises(ValueError, match="a deployment is named namespace/name"):
        p.ask("scale", "kind-liminal", "web", 2)
    with pytest.raises(ValueError, match="no deployment liminal/ghost in kind-liminal"):
        p.ask("scale", "kind-liminal", "liminal/ghost", 2)
    assert p.ask("restart", "kind-liminal", "liminal/worker")["said"] == "liminal/worker's rollout restarted in kind-liminal"
    assert ["-n", "liminal", "rollout", "restart", "deployment/worker"] in cluster.asked
    gone = p.ask("delete_pod", "kind-liminal", "liminal/web-7d4b9c6f5-abcde", None)
    assert gone["lines"] == ['pod "web-7d4b9c6f5-abcde" deleted', "its controller makes a new one"]
    assert ["-n", "liminal", "delete", "pod", "web-7d4b9c6f5-abcde", "--wait=false"] in cluster.asked
    with pytest.raises(Refusal) as refused:  # no controller: the page asks again (its accept field), else nothing is done
        p.ask("delete_pod", "kind-liminal", "default/debug", False)
    assert refused.value.accept == "gone" and str(refused.value) == "default/debug has no controller: deleted, nothing makes it again"
    assert not any(a[:2] == ["delete", "pod"] and "debug" in a for a in cluster.asked)
    assert p.ask("delete_pod", "kind-liminal", "default/debug", True)["lines"][-1] == "nothing makes it again"
    log = p.ask("logs", "kind-liminal", "liminal/worker-5f6d7c8b9-x2k4q", "worker", 50, "yes")
    assert ["-n", "liminal", "logs", "worker-5f6d7c8b9-x2k4q", "-c", "worker", "--tail", "50", "--timestamps", "--previous"] in cluster.asked
    t = kc.local_time(datetime(2026, 11, 8, 9, 30, 1, tzinfo=UTC), "%H:%M:%S")
    # 0.3.6: the logs' form, local time with microseconds and its offset (liminal-libs 1.115.0; nanoseconds cut)
    stamp, _, rest = log["lines"][0].partition(" ")
    assert rest == "worker: starting" and len(log["lines"]) == 3 and f"T{t}.123456" in stamp
    assert datetime.fromisoformat(stamp) == datetime(2026, 11, 8, 9, 30, 1, 123456, tzinfo=UTC)
    assert log["said"] == ("the last 3 lines of liminal/worker-5f6d7c8b9-x2k4q's log (worker), the run before in kind-liminal "
                           f"({kc.local_time(datetime(2026, 11, 8, 9, 30, tzinfo=UTC))})")
    assert p.ask("logs", "kind-liminal", "liminal/worker-5f6d7c8b9-x2k4q", None, 2, None)["lines"] == log["lines"][-2:]
    for args, why in ((("Worker!", 10, None), "not a container's name"), ((None, 0, None), "1 to 2,000 lines"),
                      ((None, "lots", None), "a whole number")):
        with pytest.raises(ValueError, match=why):
            p.ask("logs", "kind-liminal", "liminal/worker-5f6d7c8b9-x2k4q", *args)
    with pytest.raises(ValueError, match="no context 'elsewhere' here"):
        p.ask("restart", "elsewhere", "liminal/web")


def test_kubectl_inside_liminal_ubuntu_is_asked_only_while_it_runs():
    inside = Kubectl(config="config-k3s.json", **{"default": FakeCluster(server="127.0.0.1:6443")})  # k3s names its context default
    p, wsl = here(wsl_state="Running", inside=inside)
    s = p.status()
    assert s["valid"] is True and s["kubectl"] == "Liminal-Ubuntu under WSL 2 (v1.34.2)"
    assert all(c[:5] == ["wsl", "-d", "Liminal-Ubuntu", "--exec", "kubectl"] for c in booted(wsl.calls))  # through the WSL plugin's wsl
    assert s["tables"][0]["rows"][0][3] == {"text": "Liminal-Ubuntu under WSL 2", "sub": "v1.34.2"}
    wsl.state = "Stopped"  # the distribution ended meanwhile
    asked = len(booted(wsl.calls))
    with pytest.raises(ValueError, match="default is not asked now: Liminal-Ubuntu is stopped, and a change does not start it"):
        p.ask("scale", "default", "liminal/web", 2)
    assert p.ask("refresh")["lines"] == [kp.NO_KUBECTL + ". Liminal-Ubuntu is stopped: a kubectl in it is looked for once it runs (a look never starts it)"]
    assert p.status()["valid"] is False and len(booted(wsl.calls)) == asked  # not asked again, nothing booted
    none_inside, wsl = here(wsl_state="Running", inside=None)
    assert none_inside.status()["why"] == kp.NO_KUBECTL + ". Liminal-Ubuntu has no kubectl"


def test_a_kubeconfig_without_a_context_and_a_cluster_that_refuses_some_kinds():
    p, _ = here(Kubectl(config="config-empty.json"))
    s = p.status()
    assert s["present"] is True and s["valid"] is False and s["summary"] == "kubectl knows no cluster"
    assert s["why"].startswith("kubectl (this machine) knows no cluster: its kubeconfig has no context. A local cluster can be made with k3s")
    assert s["tables"][0]["empty"] == "kubectl knows no cluster: its kubeconfig has no context."
    k = Kubectl(**{"kind-liminal": FakeCluster(forbidden={"Node"}), "docker-desktop": FakeCluster(answering=False)})
    q, _ = here(k)
    s = q.status()
    assert s["valid"] is True and s["problem"].startswith('kind-liminal\'s nodes could not be read: forbidden: Error from server (Forbidden): nodes is forbidden')
    assert s["tables"][1]["empty"].startswith("Not read: forbidden:") and s["tables"][1]["rows"] == []
    assert len(s["tables"][3]["rows"]) == 5  # each kind alone: the pods still read
    assert ["C:/bin/kubectl.exe", "--context=kind-liminal", "--request-timeout=15s", "get", "pods", "-A", "-o", "json"] in k.calls


def test_what_was_read_is_kept_nothing_runs_on_its_own_and_detached_it_is_forgotten():
    t = [5000.0]
    k = two_clusters()
    p, _ = here(k, clock=lambda: t[0])

    class App:
        NAME = "platform"
    before = threading.active_count()
    interface = p.attach(App(), None)
    assert threading.active_count() == before and k.calls == []  # attached: nothing asked yet, no thread of its own
    assert set(interface["hooks"]) == {"present", "status", "choose_context", "choose_namespace", "refresh", "scale", "restart",
                                       "delete_pod", "logs",
                                       # 0.3.0: the one "run a service" interface (liminal-libs 1.93.0's ContainerHost)
                                       "hosting", "hosted", "hosted_logs", "exposures", "plan_words", "service_work",
                                       "service_plan", "approve_plan", "decline_plan", "apply_plan", "service_cancel",
                                       "hosted_file", "release_owned", "grant_service", "revoke_service", "forget_volume",
                                       "segments", "set_target_setting"}  # 0.3.1: liminal-libs 1.95.0's settings
    p.status()
    n = len(k.calls)
    t[0] += 29
    p.status()
    assert len(k.calls) == n and threading.active_count() == before and p.present()  # kept READ_S
    t[0] += 2
    p.status()
    assert len(k.calls) == 2 * n
    assert p.ask("refresh")["said"] == "read 2 contexts now: 1 answering" and len(k.calls) == 3 * n
    p.detach()
    assert p._rt.reading is None and p.app is None and threading.active_count() == before


def test_this_machines_kubectl_runs_windowless_its_output_read_whatever_the_code_page(monkeypatch):
    seen = {}

    def recording(args, **kw):
        seen.update(args=args, **kw)
        return subprocess.CompletedProcess(args, 1, b"", "caf\u00e9 \u2014 refused".encode())
    monkeypatch.setattr(subprocess, "run", recording)
    assert kc.run(["kubectl", "version"], 9) == (1, "", "caf\u00e9 \u2014 refused")
    assert seen["stdin"] is subprocess.DEVNULL and seen["capture_output"] and seen["timeout"] == 9 and seen["env"]["WSL_UTF8"] == "1"
    if os.name == "nt":
        assert seen["creationflags"] == 0x08000000  # CREATE_NO_WINDOW: no Windows Terminal window for a console child
    else:
        assert "creationflags" not in seen
    with pytest.raises(kc.KubeError, match="refused"):
        kc.Kubectl("local", "this machine", path="kubectl").run("version")  # no runner given: the windowless one

    def slow(args, **kw):
        raise subprocess.TimeoutExpired(args, kw["timeout"])
    monkeypatch.setattr(subprocess, "run", slow)
    with pytest.raises(kc.KubeError, match="kubectl get pods took more than 3 s"):
        kc.run(["C:/bin/kubectl.exe", "get", "pods"], 3)


def test_kubectls_words_and_what_its_objects_say():
    assert kc.words(kc.KubeError("The connection to the server 127.0.0.1:6443 was refused - did you specify the right host or port?")) \
        == "its server 127.0.0.1:6443 refuses connections (is the cluster running?)"
    assert kc.words(kc.KubeError('Unable to connect to the server: dial tcp 192.168.49.2:8443: i/o timeout')).startswith("its server does not answer")
    assert kc.words(kc.KubeError("Unable to connect to the server: dial tcp: lookup gke.example: no such host")) == "its server's name is not known here"
    assert kc.words(kc.KubeError("error: You must be logged in to the server (Unauthorized)")) == "its credentials are refused (Unauthorized)"
    assert kc.words(kc.KubeError("error: error loading config file \"/etc/rancher/k3s/k3s.yaml\": open /etc/rancher/k3s/k3s.yaml: permission denied")) \
        .startswith("its kubeconfig cannot be read (k3s's is root's")
    assert kc.absent(kc.KubeError("execvpe(kubectl) failed: No such file or directory")) and not kc.absent(kc.KubeError("refused"))
    assert kc.contexts_of(json.loads(recorded("config-empty.json"))) == []
    assert kc.contexts_of({"contexts": [{"name": "a", "context": {"cluster": "x"}}], "current-context": "a"}) == [
        {"name": "a", "cluster": "x", "server": "", "user": "", "namespace": "", "current": True}]
    assert kc.version_of(json.loads(recorded("version-client.json")), "clientVersion") == "v1.34.2"
    assert kc.age("2026-11-08T09:39:15Z", NOW) == "45s" and kc.age("2026-11-08T08:00:00Z", NOW) == "100m"
    assert kc.age("2020-11-08T09:40:00Z", NOW) == "6y" and kc.age(None, NOW) == "–" and kc.age("2026-11-09T00:00:00Z", NOW) == "0s"
    ending = {"metadata": {"name": "p", "namespace": "n", "deletionTimestamp": "2026-11-08T09:39:00Z"}, "spec": {"containers": [{"name": "c"}]},
              "status": {"phase": "Running", "containerStatuses": [{"name": "c", "ready": True, "restartCount": 2}]}}
    assert kc.pod_view(ending)["reason"] == "Terminating" and kc.pod_view(ending)["restarts"] == 2 and not kc.pod_view(ending)["owned"]
    assert kc.service_view({"metadata": {"name": "s"}, "spec": {"type": "LoadBalancer", "ports": [{"port": 80}]},
                            "status": {"loadBalancer": {"ingress": [{"hostname": "lb.example"}]}}})["external"] == "lb.example"
    assert kc.deployment_view({"metadata": {"name": "d"}, "spec": {}, "status": {}})["wanted"] == 1  # none said: one
    assert kc.log_lines("plain line\n\n") == ["plain line"] and kc.span("") == ""
    assert kc.text(u16("The")) == "The" and kc.text(b"\xff") == "\ufffd"


def test_the_command_line(monkeypatch, capsys):
    p, wsl = here(two_clusters())
    monkeypatch.setattr(cli, "MACHINE", p)
    assert cli.main(["status"]) == 0 and json.loads(capsys.readouterr().out)["valid"] is True
    assert cli.main(["contexts"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "kind-liminal (current)  kind-liminal (https://127.0.0.1:41867)  default  this machine (v1.34.2)  answers (v1.34.0)"
    assert cli.main(["pods", "kind-liminal", "liminal"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "Pods in kind-liminal (https://127.0.0.1:41867), namespace liminal" and len(out) == 3
    assert out[2].startswith("  liminal  worker-5f6d7c8b9-x2k4q  Running (CrashLoopBackOff)  1/2  7")
    assert cli.main(["nodes"]) == 0 and "kind-liminal-worker" in capsys.readouterr().out
    assert cli.main(["logs", "kind-liminal", "liminal/worker-5f6d7c8b9-x2k4q", "1", "--container", "worker", "--previous"]) == 0
    assert capsys.readouterr().out.startswith("the last 1 line of liminal/worker-5f6d7c8b9-x2k4q's log (worker), the run before")
    assert cli.main(["scale", "kind-liminal", "liminal/web", "2"]) == 0 and "scaled from 1 to 2 replicas" in capsys.readouterr().out
    assert cli.main(["restart", "kind-liminal", "liminal/web"]) == 0 and "rollout restarted" in capsys.readouterr().out
    assert cli.main(["delete", "kind-liminal", "default/debug"]) == 1 and capsys.readouterr().err.strip().endswith("(--gone does it anyway)")
    assert cli.main(["delete", "kind-liminal", "default/debug", "--gone"]) == 0 and "deleted" in capsys.readouterr().out
    assert cli.main(["scale", "kind-liminal", "liminal/web", "500"]) == 1 and "refused: a deployment is scaled to 0 to 100" in capsys.readouterr().err
    assert cli.main(["dance"]) == 2 and cli.main(["scale", "kind-liminal"]) == 2 and cli.main(["logs", "x", "y", "--container"]) == 1
    assert capsys.readouterr().err.count("python -m plugin_platform_kubernetes status | contexts") == 2
    q, wsl = here(None, wsl_state="Stopped")
    monkeypatch.setattr(cli, "MACHINE", q)
    assert cli.main(["status"]) == 1 and cli.main(["contexts"]) == 1 and cli.main(["pods"]) == 1
    assert booted(wsl.calls) == []


# -- 0.3.4: a pod's log is read from the page alone (the review of 2026-11-26, F2) ---------------------------------------
UNLOCK = "5f0a1c9e7b3d4e2f8a6b0c1d2e3f4a5b"


def test_a_pods_log_is_read_only_from_the_page():
    """Jenkins prints its unlock password into its pod's log, and a log is read with the kubeconfig's rights, of any pod
    in any namespace of any context. As a read (until 0.3.3), any plugin and any program on this machine, through the
    platform, had those lines. Another plugin's ask and an ask that names no one are refused before kubectl is asked
    anything; the page's own ask reads them as before. Asked through the library's own App, whose ask names who asks as
    the platform's does."""
    asking = pytest.importorskip("liminal_libs.apps.asking", reason="no hook is asked only from its page before liminal-libs 1.66.0")
    from liminal_libs import internal
    from liminal_libs.apps import App
    from liminal_libs.machines.plugin import MachinePlugin

    class Neighbour(MachinePlugin):
        name, title = "neighbour", "Neighbour"

        def wants(self, hook, *args):
            """Not a hook: one of Kubernetes' asked through the app."""
            return self.app.ask("kubernetes", hook, *args)

    class Platform(App):
        NAME, TITLE, ICON = "platform", "Platform", "chip"

        def from_page(self, hook, *args):
            with asking.asking(asking.PAGE):
                return self.ask("kubernetes", hook, *args)

    k = two_clusters()
    cluster = k.clusters["kind-liminal"]
    cluster.log = ("2026-11-08T09:30:01.000000000Z Please use the following password to proceed to installation:\n"
                   f"2026-11-08T09:30:01.100000000Z {UNLOCK}\n")
    p, _ = here(k)
    assert "logs" in internal.page_only(p) and "logs" not in internal.declared(p, "READ_HOOKS")
    audience = getattr(internal, "audience", None)  # liminal-libs 1.107.0: what the platform asks its login for
    assert audience is None or audience(p, "logs") == "page"
    assert asking.refusal(p, "logs", asking.PAGE) == ""
    assert asking.refusal(p, "logs", "neighbour") == ("kubernetes's logs is asked only from its page, never by another "
                                                      "plugin: neighbour asked it.")
    assert asking.refusal(p, "logs", None) == ("kubernetes's logs is asked only from its page. This ask names no asker: "
                                               "neither the page nor a plugin.")
    app, neighbour = Platform(log=lambda m: None, login=None), Neighbour()
    app.attach(p)
    app.attach(neighbour)
    try:
        args = ("kind-liminal", "ci-services/liminal-jenkins-ci-controller", "controller", 200)
        for ask in (lambda: neighbour.wants("logs", *args), lambda: app.ask("kubernetes", "logs", *args)):
            with pytest.raises(asking.AskRefused, match="kubernetes's logs is asked only from its page") as refused:
                ask()
            assert refused.value.status == 403 and refused.value.hook == "logs" and UNLOCK not in str(refused.value)
        assert k.calls == [] and cluster.asked == []  # refused before kubectl is asked anything
        got = app.from_page("logs", *args)
        assert got["ok"] and any(line.endswith(UNLOCK) for line in got["lines"])
        assert ["-n", "ci-services", "logs", "liminal-jenkins-ci-controller", "-c", "controller", "--tail", "200",
                "--timestamps"] in cluster.asked
        assert neighbour.wants("refresh")["ok"]  # a read, as before
    finally:
        app.detach(neighbour.name)
        app.detach(p.name)


def test_no_hook_is_left_undeclared():
    """Closed by default (liminal-libs 1.107.0): every hook it adds says who may ask it, so none is left to the default
    and the library's conformance has no warning. Its own are read from its words, so that part holds on an older
    library, whose bases may say less."""
    from liminal_libs import internal
    from liminal_libs.machines.containerhost import ContainerHost
    from liminal_libs.sources import conformance

    p, _ = here(two_clusters())
    said = {h for word in ("READ_HOOKS", "SERVICE_HOOKS", "PLUGIN_ONLY_HOOKS", "PAGE_ONLY_HOOKS")
            for h in internal.declared(p, word)} | {t.as_dict()["hook"] for t in getattr(p, "TABS", ())}
    own = [h for h in KubernetesPlugin.HOOKS if h not in ContainerHost.HOOKS]
    assert set(own) >= {"choose_context", "choose_namespace", "refresh", "scale", "restart", "delete_pod", "logs"}
    assert [h for h in own if h not in said] == []
    assert set(internal.declared(p, "READ_HOOKS")) & set(own) == {"refresh"}  # its one read anyone here may ask
    warnings = getattr(conformance, "warnings", None)  # liminal-libs 1.107.0
    assert warnings is None or warnings(p) == []


# -- 0.3.4: a service's command reads a file as its standard input itself (the review of 2026-11-26, F5) ----------------
def test_a_service_command_reads_its_source_file_itself(monkeypatch, tmp_path):
    """A backup put back is never read into this process: its file is opened and handed to kubectl as its standard
    input (the command reads it), closed once the command ended; bytes and a file together are refused."""
    seen = {}

    def recording(args, **kw):
        seen.update(args=args, **kw)
        seen["fed"] = kw["stdin"].read(5) if hasattr(kw.get("stdin"), "read") else None  # the command reads it, not we
        return subprocess.CompletedProcess(args, 0, b"", b"")
    monkeypatch.setattr(subprocess, "run", recording)
    backup = tmp_path / "home.tar"
    backup.write_bytes(b"tar's bytes, as large as a claim")
    assert kc.service_run(["kubectl", "exec", "-i", "pod"], 3600, source=str(backup)) == (0, "", "")
    assert "input" not in seen and seen["fed"] == b"tar's" and seen["timeout"] == 3600
    assert Path(seen["stdin"].name) == backup and seen["stdin"].mode == "rb" and seen["stdin"].closed
    assert kc.service_run(["kubectl", "apply"], 5, stdin=b"{}") == (0, "", "") and seen["input"] == b"{}"
    assert kc.service_run(["kubectl", "get"], 5) == (0, "", "") and seen["stdin"] is subprocess.DEVNULL
    with pytest.raises(kc.KubeError, match="from bytes or from a file, not both"):
        kc.service_run(["kubectl", "exec"], 5, stdin=b"x", source=str(backup))
    with pytest.raises(kc.KubeError, match="gone.tar could not be read"):
        kc.service_run(["kubectl", "exec"], 5, source=str(tmp_path / "gone.tar"))
    # through the plugin: its own runner hands the file on by name; a test's plain stand-in takes none
    given = {}
    p = KubernetesPlugin(machines=[], which=lambda n: None,
                         service_runner=lambda argv, timeout, **kw: given.update(kw) or (0, "", ""))
    assert p._service_command(["kubectl"], 5, source=str(backup)) == (0, "", "") and given["source"] == str(backup)
    given.clear()
    p._service_command(["kubectl"], 5)
    assert "source" not in given  # named only when a command has one: a runner written before 0.3.4 is asked as before
    plain = KubernetesPlugin(machines=[], which=lambda n: None, runner=lambda argv, timeout: (0, "", ""))
    with pytest.raises(Refusal, match="takes no standard input, bytes, file or wsl"):
        plain._service_command(["kubectl"], 5, source=str(backup))



def test_an_odd_or_early_stamp_never_loses_the_logs_read():
    """The log-timestamps review (L4): a stamp before 1970 (Windows' Python 3.12 raises there) or of year 1 is shown,
    never raised, so the rest of the log is still read."""
    from plugin_platform_kubernetes.kubectl import log_stamp

    for seconds, fraction in (("1960-06-01T12:00:00", "5"), ("0001-01-01T00:00:00", None), ("2026-11-08T09:30:01", "123456789")):
        assert isinstance(log_stamp(seconds, fraction), str) and log_stamp(seconds, fraction)
