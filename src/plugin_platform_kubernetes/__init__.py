"""Kubernetes for Liminal (the user, 2026-11-08: "and then i need a kubernetes and docker plugin for platform"; earlier:
"basically the platform is the interface for the software/hardware which facilitates the liminal framework"): the
clusters kubectl knows, through kubectl itself (`kubectl --context=X ... -o json`): this machine's (on PATH), or one
inside a WSL distribution of Liminal's own, reached as its WSL plugin reaches it (`wsl -d Liminal-Ubuntu --exec kubectl`).
The contexts are read from the kubeconfig (`kubectl config view -o json`, read-only: kubectl leaves the secrets out), each
asked whether its cluster answers; for the context chosen on the platform's page, its nodes, namespaces, pods,
deployments and services (in the namespace chosen, or every one); and what the page changes once confirmed: a
deployment scaled or its rollout restarted, a pod deleted, a pod's last log lines read.

Since 0.3.0 it hosts Liminal's services (liminal-libs 1.93.0's ContainerHost, the one "run a service" interface) on the
clusters of this machine (a context whose server is a loopback address or kubernetes.docker.internal, or a kubectl inside
a running Liminal distribution: k3s): a service plugin's plan, in Kubernetes' own words, approved on the page; a grant
once per service plugin and context; the namespace, the storage class and each service's claim size set by you on its
page for each context first (kept through the login: nothing of the cluster's is guessed, no namespace made but on your
second confirmation); objects applied as JSON on standard input (services.py: a bare Pod per part, restartPolicy Never,
by digest, its manifest kept in a ConfigMap while stopped; a LoadBalancer Service, else a NodePort said as "differs";
a Secret for its secrets; claims kept, Retain; a NetworkPolicy per service); its "page" services stopped with the
platform and when it is turned off. A cluster on another machine is "not here".

A kubectl inside WSL is looked for, and asked, only while WSL lists its distribution running (a `wsl -d` boots a stopped
one, and a look never starts it); one in a distribution that is not Liminal's own never. Nothing runs on its own: the
plugin reads when the platform asks (what it read kept READ_S; a change reads again at once), holds no process and no
thread between asks, and forgets what it read when detached.

    python -m plugin_platform_kubernetes status | contexts | nodes|namespaces [CONTEXT]
                                        | pods|deployments|services [CONTEXT [NAMESPACE]]
                                        | logs CONTEXT NAMESPACE/POD [LINES] [--container NAME] [--previous]
                                        | scale CONTEXT NAMESPACE/DEPLOYMENT REPLICAS | restart CONTEXT NAMESPACE/DEPLOYMENT
                                        | delete CONTEXT NAMESPACE/POD [--gone]
"""
from __future__ import annotations

import concurrent.futures
import json
import os
import shutil
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone

from liminal_libs.instances import Refusal as Refused
from liminal_libs.instances import Store
from liminal_libs.machines import containers as C
from liminal_libs.machines.containerhost import ContainerHost, Outside
from liminal_libs.machines.containers import Setting, Target
from liminal_libs.machines.plans import Accept
from liminal_libs.machines.plugin import liminal_scoped
from liminal_libs.machines.wsl import WslDistribution

from . import apis as cards
from .kubectl import (LABEL, SUBDOMAIN, KubeError, Kubectl, absent, age, contexts_of, deployment_view, local_time, log_lines,
                      moment, node_view, pod_view, service_run, service_view, span, version_of, words)
from .services import ANOTHERS, SIZE, Cluster, KubeRuntime, Settings, is_here, others_in

__version__ = "0.3.1"
READ_S = 30.0  # what was read is kept this long: the platform's page asks every few seconds; a change reads again at once
PROBE = "--request-timeout=5s"  # a cluster that does not answer in this long is said not to answer
READ = "--request-timeout=15s"
CHANGE = "--request-timeout=30s"
PROBED = 12  # contexts asked whether their cluster answers, at most
ALL = "*"  # every namespace (no namespace can be named so)
NAMESPACES_OFFERED = 30  # the namespaces offered above the Namespaces table, at most
LOG_LINES = 100
MAX_LOG_LINES = 2000
MAX_REPLICAS = 100  # a deployment scaled to at most this many from the page
ROWS = 200  # a table's rows at most
KINDS = ("nodes", "namespaces", "pods", "deployments", "services")
KIND_OF = {"Node": "nodes", "Namespace": "namespaces", "Pod": "pods", "Deployment": "deployments", "Service": "services"}
CLUSTER_WIDE = ("nodes", "namespaces")
ACCEPT_NAMESPACE = "accept_namespace"  # 0.3.1: the install that makes the namespace you set (MORE_ACCEPTS)
OLD_SETTINGS = "KUBERNETES_CLUSTERS"  # 0.3.0's settings, read until a cluster's are set again (then moved)
NO_KUBECTL = ("no kubectl: a local cluster can be made with k3s or kind inside Liminal-Ubuntu, or with Docker Desktop's "
              "Kubernetes (which brings kubectl)")


class Refusal(ValueError):
    """A change not made, and why: nothing was asked of the cluster. `accept`: the argument that, set, makes it anyway
    (gone: a pod no controller makes again deleted); the platform's page asks it as a second, explicit confirmation."""

    def __init__(self, message: str, accept: str | None = None):
        super().__init__(message)
        self.accept = accept


@dataclass(frozen=True)
class Context:
    """A kubeconfig's context as last read: how the page names it (`key`: its name, or kubectl:name when two kubectls
    know one name), its cluster, server and namespace, whether it is kubectl's current one, and whether its cluster
    answered (its version) or why not."""

    key: str
    name: str
    kubectl: Kubectl
    cluster: str = ""
    server: str = ""
    namespace: str = ""
    current: bool = False
    asked: bool = False
    answering: bool = False
    version: str = ""
    why: str = ""

    @property
    def state(self) -> str:
        return "answers" if self.answering else "does not answer" if self.asked else "not asked"

    def line(self) -> str:
        return f"{self.key}: answers ({self.version})" if self.answering else f"{self.key}: {self.why}"


@dataclass
class Listing:
    """The shown context's objects by kind (None: not read) and why a kind was not read."""

    objects: dict = field(default_factory=dict)
    problems: dict = field(default_factory=dict)

    def of(self, kind: str) -> list:
        return self.objects.get(kind) or []


@dataclass(frozen=True)
class Reading:
    """One read: when (monotonic, for keeping it; the wall's, for the page), the kubectls found and what was not looked
    in, every context, the one shown, the namespace shown, its objects, and the choices it was read for."""

    at: float
    when: float
    kubectls: tuple
    notes: tuple
    contexts: tuple
    shown: str
    namespace: str
    listing: Listing | None
    choice: tuple

    def context(self, key: str) -> Context | None:
        return next((c for c in self.contexts if c.key == key), None)


class _Runtime:
    """What the plugin keeps while it lives, shared by its copies (the registry hands out a shallow one): the last
    reading, the context and the namespace chosen on the page (kept until the platform restarts)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.reading_lock = threading.Lock()
        self.reading: Reading | None = None
        self.context: str | None = None
        self.namespace: str | None = None
        self.clusters: dict = {}  # a context's key -> (when, its Cluster or None, why not): its nodes, read for services
        self.full = False  # whether the targets the base keeps were read with their clusters' nodes
        self.local = threading.local()  # 0.3.1: make_ns, the target whose approved install makes its namespace now


def cell(text, sub=None):
    return {"text": text, "sub": sub} if sub else text


def plural(n: int, word: str) -> str:
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def yes(value) -> bool:
    """An accepting argument: the page's true, the command line's --gone or --previous."""
    return value is True or str(value).strip().lower() in ("true", "yes", "1", "on")


def clock(seconds: float) -> str:
    return local_time(datetime.fromtimestamp(seconds, timezone.utc)) if seconds else "–"


def made(value, now: float):
    """An object's age with when it was made beneath."""
    t = moment(value)
    return cell(age(value, now), local_time(t) if t else None)


def ref(view: dict) -> str:
    return f"{view['namespace']}/{view['name']}"


def namespace_words(ns: str) -> str:
    return "every namespace" if ns == ALL else f"namespace {ns}"


def _each(fn, items) -> list:
    """`fn` over `items` in order, at once (a cluster that does not answer takes its time: the others do not wait on it);
    the threads end with the call."""
    items = list(items)
    if len(items) <= 1:
        return [fn(x) for x in items]
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(items), 8), thread_name_prefix="kube-read") as pool:
        return list(pool.map(fn, items))


class KubernetesPlugin(ContainerHost):
    """Kubernetes for the platform: present when a kubectl is found, valid when one of its contexts' clusters answers;
    and since 0.3.0 the one "run a service" interface (liminal-libs 1.93.0's ContainerHost) on this machine's clusters,
    through its own runtime (services.KubeRuntime)."""

    name = "kubernetes"
    title = "Kubernetes"
    about = ("The clusters kubectl knows (this machine's kubectl, or one inside Liminal's WSL distributions): each context's "
             "nodes, namespaces, pods, deployments and services; a deployment scaled or restarted, a pod deleted, a pod's "
             "log read, once confirmed")
    api = "2.2"
    apis = cards.APIS  # what it attaches to (plugin API 2.2): kubectl and the Kubernetes API it speaks (apis.py)
    order = 706
    ICON = "kubernetes"  # Kubernetes' helm (liminal-libs 1.33.0's icons.js)
    SECTION = "virtualization"  # drawn under the platform's Virtualization plugins (liminal-platform 0.26.0)
    RUNTIME = "kubernetes"
    # 0.3.1: set_cluster and set_claim_size moved onto liminal-libs 1.95.0's set_target_setting (SETTING_HOOKS)
    HOOKS = (*ContainerHost.HOOKS, *ContainerHost.SETTING_HOOKS, "choose_context", "choose_namespace", "refresh", "scale",
             "restart", "delete_pod", "logs")
    READ_HOOKS = ("refresh", "logs")  # its own reads, declared (0.3.0) beside the base's
    # its own changes, from its page alone (0.3.0; the networking design's §8.1, N1 a): no other plugin asks them
    PAGE_ONLY_HOOKS = ("choose_context", "choose_namespace", "scale", "restart", "delete_pod",
                       *ContainerHost.SETTING_HOOKS)
    # 0.3.1: what you define for each cluster before any instance (the user, 2026-11-25: "user has to define these
    # things before creating instances"): liminal-libs 1.95.0's settings, none picked for you
    TARGET_SETTINGS = (
        Setting("namespace", "Namespace", about=("one of Liminal's alone: a namespace holding anything else is refused; "
                                                 "one that is not there is made by the first install, on your accept"),
                example="liminal-ci"),
        Setting("storage_class", "Storage class", about="the storage class its claims ask for (one the cluster has)",
                kind="choice", example="local-path"),
        Setting("size", "Claim size", about="what each claim of that service asks for (Mi, Gi or Ti)", kind="size",
                per_service=True, example="20Gi"))
    # 0.3.1: an install on a namespace that is not there makes it, on this second confirmation of its own
    MORE_ACCEPTS = (ACCEPT_NAMESPACE,)

    def __init__(self, machines=None, runner=None, which=None, clock=None, wall=None, service_runner=None,
                 outside: Outside | None = None):
        self._given = machines  # the machine plugins whose WSL distributions are looked in (a test's); else the platform's
        self._runner = runner  # this machine's kubectl: (args, timeout) -> (code, out, err); kubectl.run (windowless) unless given
        self._which = which  # (name) -> its path: shutil.which unless given
        self._clock = clock or time.monotonic
        self._wall = wall or time.time
        # (argv, timeout, stdin=, binary=, out=) -> (code, out, err): a service's kubectl commands (0.3.0),
        # kubectl.service_run unless given; a test that gives only `runner` has those it cannot take refused, never run
        self._service_runner = service_runner
        self._rt = _Runtime()
        ContainerHost.__init__(self, outside or Outside(clock=self._clock, wall=self._wall, holders=self._port_holders))

    # -- the kubectls and the contexts ------------------------------------------------------------------------
    def _machines(self) -> list:
        """The machine plugins whose WSL distributions count: given (a test's), else the platform's (those it has not
        disabled), else the registry's; never this one."""
        if self._given is not None:
            return [m for m in self._given if getattr(m, "name", "") != self.name]
        app = self.app
        try:
            if app is not None and callable(getattr(app, "machines", None)):
                off = app.disabled() if callable(getattr(app, "disabled", None)) else set()
                return [m for n, m in app.machines().items() if n not in off and n != self.name]
            from liminal_libs.machines import machines

            return [m for n, m in machines().items() if n != self.name]
        except Exception:  # noqa: BLE001 - no registry, no platform: no distribution to look in
            return []

    @staticmethod
    def _running(m) -> tuple[object, bool]:
        """A WSL plugin's distribution as WSL lists it (`wsl --list --verbose` starts nothing), and whether it runs."""
        try:
            d = m.wsl.distribution(m.distribution_name) if m.wsl.here else None
        except Exception:  # noqa: BLE001 - WSL that cannot say: nothing to look in
            d = None
        return d, d is not None and str(d.state).lower() == "running"

    def _kubectls(self) -> tuple[list[Kubectl], list[str]]:
        """The kubectls there are (this machine's on PATH, then one in each running distribution of Liminal's own), and
        what was not looked in, in words."""
        found, notes = [], []
        path = (self._which or shutil.which)("kubectl")
        if path:
            k = Kubectl("local", "this machine", path=path, runner=self._runner)
            try:
                found.append(replace(k, client=version_of(k.json("version", "--client", "-o", "json"), "clientVersion")))
            except KubeError as e:
                notes.append(f"this machine's kubectl ({path}) does not answer: {words(e)}")
        for m in self._machines():
            if not isinstance(m, WslDistribution) or not liminal_scoped(m.distribution_name):
                continue  # the user's own distributions: nothing is asked inside them
            name = m.distribution_name
            d, running = self._running(m)
            if d is None:
                continue
            if not running:
                notes.append(f"{name} is {str(d.state).lower()}: a kubectl in it is looked for once it runs (a look never starts it)")
                continue
            k = Kubectl(m.name, f"{name} under WSL 2", distribution=name, plugin=m)
            try:
                found.append(replace(k, client=version_of(k.json("version", "--client", "-o", "json"), "clientVersion")))
            except KubeError as e:
                notes.append(f"{name} has no kubectl" if absent(e) else f"{name}'s kubectl does not answer: {words(e)}")
        return found, notes

    @staticmethod
    def _contexts(kubectls) -> tuple[list[Context], list[str]]:
        raw, notes = [], []
        for k in kubectls:
            try:
                raw += [(k, c) for c in contexts_of(k.json("config", "view", "-o", "json"))]
            except KubeError as e:
                notes.append(f"{k.where}: its kubeconfig cannot be read: {words(e)}")
        counts = Counter(c["name"] for _, c in raw)
        return [Context(key=c["name"] if counts[c["name"]] == 1 else f"{k.name}:{c['name']}", name=c["name"], kubectl=k,
                        cluster=c["cluster"], server=c["server"], namespace=c["namespace"], current=c["current"]) for k, c in raw], notes

    @staticmethod
    def _probe(c: Context) -> Context:
        try:
            version = version_of(c.kubectl.json(f"--context={c.name}", PROBE, "get", "--raw", "/version", timeout=20))
        except KubeError as e:
            return replace(c, asked=True, answering=False, why=words(e))
        return replace(c, asked=True, answering=True, version=version or "?")

    @staticmethod
    def _list(c: Context, ns: str) -> Listing:
        """The context's nodes, namespaces, pods, deployments and services (those in `ns`, or every namespace's): one
        kubectl get; when it is refused, one kind at a time, so what can be read is shown and why the rest is not."""
        scope = ["-A"] if ns == ALL else ["-n", ns]
        try:
            data = c.kubectl.json(f"--context={c.name}", READ, "get", ",".join(KINDS), *scope, "-o", "json", timeout=60)
        except KubeError:
            out = Listing()
            for kind in KINDS:
                try:
                    data = c.kubectl.json(f"--context={c.name}", READ, "get", kind, *([] if kind in CLUSTER_WIDE else scope), "-o", "json", timeout=60)
                    out.objects[kind] = list(data.get("items") or [])
                except KubeError as e:
                    out.objects[kind], out.problems[kind] = None, words(e)
            return out
        out = Listing({k: [] for k in KINDS})
        for item in data.get("items") or []:
            kind = KIND_OF.get(str((item or {}).get("kind") or ""))
            if kind:
                out.objects[kind].append(item)
        return out

    def _read(self, fresh: bool = False) -> Reading:
        """Every kubectl and context, the shown context's objects, kept READ_S for the choices they were read for."""
        with self._rt.reading_lock:
            with self._rt.lock:
                kept, choice = self._rt.reading, (self._rt.context, self._rt.namespace)
            if kept is not None and not fresh and kept.choice == choice and self._clock() - kept.at < READ_S:
                return kept
            kubectls, notes = self._kubectls()
            contexts, more = self._contexts(kubectls)
            notes += more
            first = sorted(range(len(contexts)), key=lambda i: (contexts[i].key != choice[0], not contexts[i].current, i))[:PROBED]
            asked = sorted(first)
            probed = dict(zip(asked, _each(self._probe, [contexts[i] for i in asked])))
            contexts = tuple(probed.get(i, replace(c, why=f"not asked: only {PROBED} contexts are")) for i, c in enumerate(contexts))
            shown = (next((c for c in contexts if c.key == choice[0]), None) or next((c for c in contexts if c.current and c.answering), None)
                     or next((c for c in contexts if c.answering), None) or (contexts[0] if contexts else None))
            ns = choice[1] or ALL
            listing = self._list(shown, ns) if shown is not None and shown.answering else None
            reading = Reading(self._clock(), self._wall(), tuple(kubectls), tuple(notes), contexts, shown.key if shown else "", ns,
                              listing, choice)
            with self._rt.lock:
                self._rt.reading = reading
            return reading

    def _forget(self) -> None:
        with self._rt.lock:
            self._rt.reading = None
            self._rt.clusters.clear()

    def detach(self) -> None:
        """Detached (the platform ending, the plugin turned off): what it read goes; nothing of its own was running."""
        self._forget()
        super().detach()

    def api_facts(self) -> dict:
        """What it learned of its APIs while it ran (plugin API 2.2), asking nothing: each kubectl and its version, each
        context's cluster and the server version it answered with, when that was read. Nothing read yet: {}."""
        with self._rt.lock:
            r = self._rt.reading
        if r is None:
            return {}
        cli = {"Read": f"{clock(r.when)} (kept {READ_S:g} s)"}
        for k in r.kubectls:
            cli[f"kubectl on {k.where}"] = k.client or "its version not said"
        if r.notes:
            cli["Not looked in"] = "; ".join(r.notes)
        api: dict[str, str] = {}
        for c in r.contexts:
            api[c.key] = (f"Kubernetes {c.version} at {c.server or '?'}" if c.answering
                          else f"{c.why or 'not asked'}" + (f" ({c.server})" if c.server else ""))
        if r.listing is not None and r.shown:
            api["Shown"] = f"{r.shown}, {namespace_words(r.namespace)}"
        return {cards.KUBECTL: cli, **({cards.KUBE_API: api} if api else {})}

    # -- the hooks -----------------------------------------------------------------------------------------------
    def present(self) -> bool:
        """Whether a kubectl is found (on PATH, or in a running distribution of Liminal's own)."""
        with self._rt.lock:
            kept = self._rt.reading
        if kept is not None and self._clock() - kept.at < READ_S:
            return bool(kept.kubectls)
        try:
            return bool(self._kubectls()[0])
        except Exception:  # noqa: BLE001 - one that cannot say is not there
            return False

    def status(self) -> dict:
        r = self._read()
        shown = r.context(r.shown)
        valid = bool(r.kubectls) and any(c.answering for c in r.contexts)
        out: dict = {"present": bool(r.kubectls), "summary": self._summary(r, shown), "valid": valid, "why": "" if valid else self._why(r)}
        out.update(self._facts(r, shown))
        out["tables"] = self._tables(r, shown)
        out["forms"] = self._forms(r, shown) if shown is not None and shown.answering and r.listing else []
        # 0.3.0: Liminal's services, the plans waiting, the service plugins, kept data; 0.3.1: Yours to define (the
        # base's table and Set… form, in place of its own Clusters for services)
        services = self.service_status()
        out["tables"] += services.get("tables") or []
        out["forms"] += services.get("forms") or []
        out["actions"] = [{"hook": "refresh", "args": [], "title": "Read again",
                           "note": f"asks every context's cluster again now (what was read is kept {READ_S:g} s)"}]
        trouble = [f"{shown.key}'s {kind} could not be read: {why}" for kind, why in (r.listing.problems.items() if r.listing else ())]
        if valid and shown is not None and not shown.answering:
            trouble.append(f"{shown.key} does not answer: {shown.why}")
        if trouble:
            out["problem"] = "; ".join(trouble)
        return out

    def _summary(self, r: Reading, shown: Context | None) -> str:
        if not r.kubectls:
            return "no kubectl here"
        if not r.contexts:
            return "kubectl knows no cluster"
        if shown is None or not shown.answering or r.listing is None:
            first = next((c for c in r.contexts if c.answering), None)
            return f"{first.key}: Kubernetes {first.version}" if first else f"no cluster answers: {r.contexts[0].line()}"
        nodes = [node_view(n) for n in r.listing.of("nodes")]
        pods = [pod_view(p) for p in r.listing.of("pods")]
        said = (f"{shown.key}: Kubernetes {shown.version} · {plural(len(nodes), 'node')} ({sum(n['ready'] for n in nodes)} ready) · "
                f"{sum(p['phase'] == 'Running' for p in pods)} of {plural(len(pods), 'pod')} running")
        return said + ("" if r.namespace == ALL else f" in {r.namespace}")

    @staticmethod
    def _why(r: Reading) -> str:
        notes = "".join(f". {n[0].upper()}{n[1:]}" for n in r.notes)
        if not r.kubectls:
            return NO_KUBECTL + notes
        if not r.contexts:
            where = ", ".join(k.where for k in r.kubectls)
            return (f"kubectl ({where}) knows no cluster: its kubeconfig has no context. A local cluster can be made with k3s or "
                    f"kind inside Liminal-Ubuntu, or with Docker Desktop's Kubernetes{notes}")
        return "no cluster answers: " + "; ".join(c.line() for c in r.contexts[:4])

    def _facts(self, r: Reading, shown: Context | None) -> dict:
        out: dict = {"kubectl": "; ".join(f"{k.where} ({k.client or 'its version not said'})" for k in r.kubectls) or "none found"}
        if r.notes:
            out["notLookedIn"] = "; ".join(r.notes)
        out["contexts"] = "; ".join(c.line() for c in r.contexts) or "none"
        if shown is not None:
            out["shown"] = f"{shown.key} (cluster {shown.cluster or '?'} at {shown.server or '?'})"
            if shown.answering:
                out["server"] = shown.version
                out["namespace"] = namespace_words(r.namespace)
            if r.listing is not None:
                nodes = [node_view(n) for n in r.listing.of("nodes")]
                pods = [pod_view(p) for p in r.listing.of("pods")]
                deployments = [deployment_view(d) for d in r.listing.of("deployments")]
                out["nodes"] = f"{len(nodes)} ({sum(n['ready'] for n in nodes)} ready)"
                out["pods"] = f"{sum(p['phase'] == 'Running' for p in pods)} running of {len(pods)}"
                out["deployments"] = f"{len(deployments)} ({sum(d['ready'] >= d['wanted'] for d in deployments)} with every replica ready)"
                out["services"] = str(len(r.listing.of("services")))
        out["readAt"] = f"{clock(r.when)} (kept {READ_S:g} s; Read again asks now)"
        return out

    # -- what the platform's page draws: the tables and the forms -----------------------------------------------------
    @staticmethod
    def _capped(rows: list, note: str) -> tuple[list, str]:
        return (rows[:ROWS], f"{note} · the first {ROWS} of {len(rows):,}") if len(rows) > ROWS else (rows, note)

    def _tables(self, r: Reading, shown: Context | None) -> list[dict]:
        out = [self._contexts_table(r, shown)]
        if shown is None:
            return out
        where = f"in {shown.key}" + (f" ({shown.server})" if shown.server else "")
        if not shown.answering or r.listing is None:
            out.append({"title": "Nodes", "note": where, "columns": [{"title": "Node"}], "rows": [],
                        "empty": f"{shown.key} does not answer: {shown.why}" if shown.asked else f"{shown.key} is {shown.why}"})
            return out
        now = self._wall()
        listing = r.listing
        empty = lambda kind, none: f"Not read: {listing.problems[kind]}" if kind in listing.problems else none  # noqa: E731
        nodes = [node_view(n) for n in listing.of("nodes")]
        rows = [[cell(n["name"], ", ".join(n["roles"]) or None), cell(n["state"], n["why"] or None), n["version"] or "–", n["address"] or "–",
                 cell(n["os"] or "–", " · ".join(x for x in (n["arch"], n["runtime"]) if x) or None), made(n["created"], now)]
                for n in sorted(nodes, key=lambda n: n["name"])]
        rows, note = self._capped(rows, where)
        out.append({"title": "Nodes", "note": note, "rows": rows, "empty": empty("nodes", "No node."),
                    "columns": [{"title": "Node"}, {"title": "Status"}, {"title": "Version"}, {"title": "Address"}, {"title": "System"},
                                {"title": "Age"}]})
        pods = [pod_view(p) for p in listing.of("pods")]
        names = sorted(str((n.get("metadata") or {}).get("name") or "") for n in listing.of("namespaces"))
        counts = Counter(p["namespace"] for p in pods)
        rows = [[ns["metadata"]["name"], str((ns.get("status") or {}).get("phase") or "–"),
                 str(counts.get(ns["metadata"]["name"], 0)) if r.namespace in (ALL, ns["metadata"]["name"]) else "–",
                 made((ns.get("metadata") or {}).get("creationTimestamp"), now)]
                for ns in sorted(listing.of("namespaces"), key=lambda n: str((n.get("metadata") or {}).get("name") or ""))
                if (ns.get("metadata") or {}).get("name")]
        rows, note = self._capped(rows, where)
        table = {"title": "Namespaces", "note": note, "rows": rows, "empty": empty("namespaces", "No namespace."),
                 "columns": [{"title": "Namespace"}, {"title": "Status"}, {"title": "Pods", "num": True}, {"title": "Age"}]}
        offered = names[:NAMESPACES_OFFERED]
        if r.namespace not in (ALL, *offered):
            offered.append(r.namespace)
        table["options"] = [{"title": "Shown below", "hook": "choose_namespace", "value": r.namespace,
                             "choices": [{"value": ALL, "title": "Every namespace"},
                                         *({"value": n, "title": n, "note": plural(counts.get(n, 0), "pod")} if r.namespace == ALL
                                           else {"value": n, "title": n} for n in offered)]}]
        out.append(table)
        scope = f"{where}, {namespace_words(r.namespace)}"
        rows = []
        for p in sorted(pods, key=lambda p: (p["namespace"], p["name"])):
            rows.append([p["namespace"], p["name"], cell(p["phase"], p["reason"] or None), f"{p['ready']}/{p['total']}", str(p["restarts"]),
                         p["node"] or "–", made(p["created"], now),
                         {"form": "logs", "title": "Logs", "values": {"pod": ref(p), "container": (p["containers"] or [""])[0]},
                          "label": f"Read the last lines of {ref(p)}'s log"},
                         {"form": "delete", "title": "Delete…", "values": {"pod": ref(p)}, "label": f"Delete {ref(p)}"}])
        rows, note = self._capped(rows, scope)
        table = {"title": "Pods", "note": note, "rows": rows, "empty": empty("pods", f"No pod in {namespace_words(r.namespace)}."),
                 "columns": [{"title": "Namespace"}, {"title": "Pod"}, {"title": "Phase"}, {"title": "Ready", "num": True},
                             {"title": "Restarts", "num": True}, {"title": "Node"}, {"title": "Age"}, {"title": "Log"}, {"title": "Delete"}]}
        if pods:
            table["actions"] = [{"form": "logs", "title": "Read a log…"}, {"form": "delete", "title": "Delete a pod…"}]
        out.append(table)
        deployments = [deployment_view(d) for d in listing.of("deployments")]
        rows = [[d["namespace"], cell(d["name"], ", ".join(d["images"]) or None), f"{d['ready']}/{d['wanted']}", str(d["updated"]),
                 str(d["available"]), made(d["created"], now),
                 {"form": "scale", "title": "Scale…", "values": {"deployment": ref(d), "replicas": d["wanted"]}, "label": f"Scale {ref(d)}"},
                 {"form": "restart", "title": "Restart…", "values": {"deployment": ref(d)}, "label": f"Restart {ref(d)}"}]
                for d in sorted(deployments, key=lambda d: (d["namespace"], d["name"]))]
        rows, note = self._capped(rows, scope)
        table = {"title": "Deployments", "note": note, "rows": rows,
                 "empty": empty("deployments", f"No deployment in {namespace_words(r.namespace)}."),
                 "columns": [{"title": "Namespace"}, {"title": "Deployment"}, {"title": "Ready", "num": True}, {"title": "Up to date", "num": True},
                             {"title": "Available", "num": True}, {"title": "Age"}, {"title": "Scale"}, {"title": "Restart"}]}
        if deployments:
            table["actions"] = [{"form": "scale", "title": "Scale a deployment…"}, {"form": "restart", "title": "Restart a rollout…"}]
        out.append(table)
        services = [service_view(s) for s in listing.of("services")]
        rows = [[s["namespace"], s["name"], s["type"], s["address"], s["ports"] or "–", s["external"] or "–", made(s["created"], now)]
                for s in sorted(services, key=lambda s: (s["namespace"], s["name"]))]
        rows, note = self._capped(rows, scope)
        out.append({"title": "Services", "note": note, "rows": rows,
                    "empty": empty("services", f"No service in {namespace_words(r.namespace)}."),
                    "columns": [{"title": "Namespace"}, {"title": "Service"}, {"title": "Type"}, {"title": "Cluster IP"},
                                {"title": "Ports"}, {"title": "External"}, {"title": "Age"}]})
        return out

    @staticmethod
    def _contexts_table(r: Reading, shown: Context | None) -> dict:
        rows = [[cell(c.key, "current" if c.current else None), cell(c.cluster or "–", c.server or None), c.namespace or "default",
                 cell(c.kubectl.where, c.kubectl.client or None), cell(c.state, (c.version if c.answering else c.why) or None)]
                for c in r.contexts]
        empty = (NO_KUBECTL[0].upper() + NO_KUBECTL[1:] + "." if not r.kubectls else "kubectl knows no cluster: its kubeconfig has no context.")
        table = {"title": "Kubernetes contexts",
                 "note": ("The contexts of kubectl's kubeconfig (kubectl config view: read only, its secrets left out by kubectl), each "
                          "cluster asked whether it answers (5 s)."),
                 "columns": [{"title": "Context"}, {"title": "Cluster"}, {"title": "Namespace"}, {"title": "kubectl"}, {"title": "Answers"}],
                 "rows": rows, "empty": empty}
        if len(r.contexts) > 1 and shown is not None:
            table["options"] = [{"title": "Shown below", "hook": "choose_context", "value": shown.key,
                                 "choices": [{"value": c.key, "title": c.key, "note": f"{c.state} · {c.kubectl.where}"} for c in r.contexts]}]
        return table

    @staticmethod
    def _forms(r: Reading, shown: Context) -> list[dict]:
        """The forms the platform's page draws (liminal-platform 0.6.0, status.forms): the fields are the hooks' arguments
        in order, the context shown fixed in each; a change is asked once the user has confirmed it, a pod no controller
        makes again asked again as a second, explicit confirmation."""
        context = {"name": "context", "label": "Context", "type": "fixed", "value": shown.key}
        forms = []
        deployments = sorted((deployment_view(d) for d in r.listing.of("deployments")), key=lambda d: (d["namespace"], d["name"]))
        if deployments:
            pick = {"name": "deployment", "label": "Deployment", "type": "choice", "value": ref(deployments[0]),
                    "choices": [{"value": ref(d), "title": ref(d), "note": f"{d['ready']}/{d['wanted']} ready · {', '.join(d['images'])}"}
                                for d in deployments]}
            forms += [
                {"id": "scale", "hook": "scale", "title": "Scale a deployment",
                 "note": f"In {shown.key}. At most {MAX_REPLICAS} replicas from here.",
                 "fields": [context, pick, {"name": "replicas", "label": "Replicas", "type": "number", "required": True,
                                            "value": deployments[0]["wanted"], "min": 0, "max": MAX_REPLICAS,
                                            "note": "0 ends every pod of it and keeps the deployment"}],
                 "submit": "Review",
                 "confirm": {"title": "Scale {deployment} to {replicas}?",
                             "words": ("{deployment} in {context} is set to {replicas} replicas (kubectl scale, only if it still has "
                                       "as many as when it was read): pods are made or ended until it has them."),
                             "yes": "Scale"}},
                {"id": "restart", "hook": "restart", "title": "Restart a deployment's rollout",
                 "note": f"In {shown.key}.", "fields": [context, pick],
                 "confirm": {"title": "Restart {deployment}?",
                             "words": ("Its pods are replaced (kubectl rollout restart) as its rollout strategy says: by default a "
                                       "new one starts before an old one ends."),
                             "yes": "Restart"}}]
        pods = sorted((pod_view(p) for p in r.listing.of("pods")), key=lambda p: (p["namespace"], p["name"]))
        if pods:
            pick = {"name": "pod", "label": "Pod", "type": "choice", "value": ref(pods[0]),
                    "choices": [{"value": ref(p), "title": ref(p),
                                 "note": f"{p['phase']}{' (' + p['reason'] + ')' if p['reason'] else ''} · {p['ready']}/{p['total']} ready"}
                                for p in pods]}
            forms += [
                {"id": "delete", "hook": "delete_pod", "title": "Delete a pod",
                 "note": f"In {shown.key}. Its controller makes a new one.",
                 "fields": [context, pick, {"name": "gone", "type": "accept", "title": "Delete it for good?", "yes": "Delete for good",
                                            "words": "{pod} has no controller: deleted, nothing makes it again."}],
                 "confirm": {"title": "Delete {pod}?",
                             "words": ("The pod {pod} in {context} is deleted (kubectl delete pod, its grace period kept): its "
                                       "controller (a deployment's ReplicaSet, a StatefulSet, a DaemonSet, a Job) makes a new one; "
                                       "what it held outside its volumes goes."),
                             "yes": "Delete", "danger": True}},
                {"id": "logs", "hook": "logs", "title": "Read a pod's log",
                 "note": f"Its last lines (at most {MAX_LOG_LINES:,}); nothing is changed.",
                 "fields": [context, pick,
                            {"name": "container", "label": "Container", "type": "text", "placeholder": "its first",
                             "note": "a pod of several containers: which one", "empty": "its first container"},
                            {"name": "lines", "label": "Lines", "type": "number", "value": LOG_LINES, "min": 1, "max": MAX_LOG_LINES},
                            {"name": "previous", "label": "Which run", "type": "choice", "value": "no", "choices": [
                                {"value": "no", "title": "This run"},
                                {"value": "yes", "title": "The run before",
                                 "note": "a container that restarted (CrashLoopBackOff): what it said before it ended"}]}],
                 "submit": "Read", "confirm": False}]
        return forms

    # -- what the page asks ----------------------------------------------------------------------------------------------
    @staticmethod
    def _find(r: Reading, key) -> Context:
        """A context by its key, or by its name when one context has it."""
        text = str(key if key is not None else "").strip()
        c = r.context(text)
        if c is None:
            same = [x for x in r.contexts if x.name == text]
            c = same[0] if len(same) == 1 else None
        if c is None:
            raise ValueError(f"no context {text!r} here: " + (", ".join(x.key for x in r.contexts) or "kubectl knows none"))
        return c

    def choose_context(self, context) -> dict:
        """The context whose nodes, namespaces, pods, deployments and services the page shows (kept until the platform
        restarts); its namespaces are its own, so every one is shown until one is chosen."""
        c = self._find(self._read(), context)
        with self._rt.lock:
            self._rt.context, self._rt.namespace = c.key, None
        c = self._read().context(c.key) or c
        return {"said": f"showing {c.key}'s nodes, namespaces, pods, deployments and services", "ok": True,
                "lines": [c.line(), "kept until the platform restarts"]}

    def choose_namespace(self, namespace) -> dict:
        """The namespace whose pods, deployments and services the page shows: one of the shown context's, or every one (*)."""
        ns = str(namespace if namespace is not None else "").strip() or ALL
        if ns != ALL:
            if not LABEL.match(ns):
                raise ValueError(f"not a namespace's name: {ns!r}")
            r = self._read()
            names = {str((n.get("metadata") or {}).get("name") or "") for n in (r.listing.of("namespaces") if r.listing else [])}
            if r.listing is not None and "namespaces" not in r.listing.problems and ns not in names:
                raise ValueError(f"no namespace {ns} in {r.shown}: " + ", ".join(sorted(names)))
        with self._rt.lock:
            self._rt.namespace = ns
        return {"said": f"showing {namespace_words(ns)}'s pods, deployments and services", "ok": True,
                "lines": ["kept until the platform restarts, or another context is chosen"]}

    def refresh(self) -> dict:
        """Every kubectl and context read again now (what was read is kept READ_S otherwise)."""
        r = self._read(fresh=True)
        answering = sum(c.answering for c in r.contexts)
        return {"said": f"read {plural(len(r.contexts), 'context')} now: {answering} answering", "ok": True,
                "lines": [c.line() for c in r.contexts] or [self._why(r)]}

    def _target(self, context) -> Context:
        """The context named, to be asked now: refused when it is not known, or its kubectl is in a distribution that has
        stopped since (a change does not start it either)."""
        c = self._find(self._read(), context)
        k = c.kubectl
        if k.distribution:
            d, running = self._running(k.plugin)
            if not running:
                raise ValueError(f"{c.key} is not asked now: {k.distribution} is {str(d.state).lower() if d else 'not installed'}, "
                                 "and a change does not start it")
        return c

    @staticmethod
    def _ref(value, what: str) -> tuple[str, str]:
        """namespace/name, each as Kubernetes names them."""
        text = str(value if value is not None else "").strip()
        ns, _, name = text.partition("/")
        if not (LABEL.match(ns) and SUBDOMAIN.match(name)):
            raise ValueError(f"a {what} is named namespace/name (liminal/web), not {text!r}")
        return ns, name

    @staticmethod
    def _get(c: Context, ns: str, kind: str, name: str) -> dict:
        try:
            return c.kubectl.json(f"--context={c.name}", READ, "-n", ns, "get", kind, name, "-o", "json")
        except KubeError as e:
            if "notfound" in str(e).lower() or "not found" in str(e).lower():
                raise ValueError(f"no {kind} {ns}/{name} in {c.key}") from None
            raise

    def scale(self, context, deployment, replicas) -> dict:
        """A deployment scaled to `replicas` (0 to MAX_REPLICAS), only if it still wants as many as when it was read
        (kubectl scale --current-replicas)."""
        ns, name = self._ref(deployment, "deployment")
        try:
            n = int(replicas)
        except (TypeError, ValueError):
            raise ValueError(f"replicas is a whole number, not {replicas!r}") from None
        if not 0 <= n <= MAX_REPLICAS:
            raise ValueError(f"a deployment is scaled to 0 to {MAX_REPLICAS} replicas from here, not {n}")
        c = self._target(context)
        was = deployment_view(self._get(c, ns, "deployment", name))["wanted"]
        if was == n:
            return {"said": f"{ns}/{name} wants {plural(n, 'replica')} already in {c.key}", "lines": [], "ok": True}
        try:
            out = c.kubectl.run(f"--context={c.name}", CHANGE, "-n", ns, "scale", f"deployment/{name}", f"--replicas={n}",
                                f"--current-replicas={was}")
        finally:
            self._forget()
        return {"said": f"{ns}/{name} scaled from {was} to {plural(n, 'replica')} in {c.key}", "lines": [out.strip()], "ok": True}

    def restart(self, context, deployment) -> dict:
        """A deployment's rollout restarted: its pods replaced as its rollout strategy says."""
        ns, name = self._ref(deployment, "deployment")
        c = self._target(context)
        self._get(c, ns, "deployment", name)
        try:
            out = c.kubectl.run(f"--context={c.name}", CHANGE, "-n", ns, "rollout", "restart", f"deployment/{name}")
        finally:
            self._forget()
        return {"said": f"{ns}/{name}'s rollout restarted in {c.key}", "ok": True,
                "lines": [out.strip(), "its pods are replaced as its rollout strategy says"]}

    def delete_pod(self, context, pod, gone=False) -> dict:
        """A pod deleted (its grace period kept: kubectl does not wait for it); one no controller makes again only once
        accepted (`gone`)."""
        ns, name = self._ref(pod, "pod")
        c = self._target(context)
        raw = self._get(c, ns, "pod", name)
        sid = service_of(raw)
        if sid:  # 0.3.0: a service's Pod is stopped on its owner's page (nothing makes it again: restartPolicy Never)
            raise Refusal(f"{ns}/{name} is the Pod of Liminal's service {sid}: stop it on {sid.split('/', 1)[0]}'s page "
                          "(its Stop… keeps its data and says what stays)")
        p = pod_view(raw)
        if not p["owned"] and not yes(gone):
            raise Refusal(f"{ns}/{name} has no controller: deleted, nothing makes it again", accept="gone")
        try:
            out = c.kubectl.run(f"--context={c.name}", CHANGE, "-n", ns, "delete", "pod", name, "--wait=false")
        finally:
            self._forget()
        return {"said": f"{ns}/{name} deleted in {c.key}", "ok": True,
                "lines": [out.strip(), "its controller makes a new one" if p["owned"] else "nothing makes it again"]}

    def logs(self, context, pod, container=None, lines=None, previous=None) -> dict:
        """A pod's last `lines` lines (LOG_LINES unless given, at most MAX_LOG_LINES), of `container` (its first unless
        named), of the run before when `previous` (a container that restarted). Nothing is changed."""
        ns, name = self._ref(pod, "pod")
        ctr = str(container if container is not None else "").strip()
        if ctr and not LABEL.match(ctr):
            raise ValueError(f"not a container's name: {ctr!r}")
        try:
            count = LOG_LINES if lines in (None, "") else int(lines)
        except (TypeError, ValueError):
            raise ValueError(f"lines is a whole number, not {lines!r}") from None
        if not 1 <= count <= MAX_LOG_LINES:
            raise ValueError(f"a log is read 1 to {MAX_LOG_LINES:,} lines at a time, not {count:,}")
        c = self._target(context)
        before = yes(previous)
        out = c.kubectl.run(f"--context={c.name}", READ, "-n", ns, "logs", name, *(("-c", ctr) if ctr else ()), "--tail", str(count),
                            "--timestamps", *(("--previous",) if before else ()), timeout=60)
        got = log_lines(out)[-count:]
        whose = f"{ns}/{name}'s log" + (f" ({ctr})" if ctr else "") + (", the run before" if before else "")
        if not got:
            return {"said": f"{whose} in {c.key} is empty", "lines": [], "ok": True}
        when = span(out)
        return {"said": f"the last {plural(len(got), 'line')} of {whose} in {c.key}" + (f" ({when})" if when else ""),
                "lines": got, "ok": True}

    # -- the one "run a service" interface (0.3.0, liminal-libs 1.93.0's ContainerHost) ---------------------------------
    def _service_command(self, argv, timeout, stdin=None, binary=False, out=None):
        if self._service_runner is not None:
            return self._service_runner(argv, timeout, stdin=stdin, binary=binary, out=out)
        if self._runner is not None:  # a test's plain stand-in: what it cannot take is refused, never run for real
            if stdin is not None or binary or out or (argv and argv[0] == "wsl"):
                raise Refusal("this stand-in runner takes no standard input, bytes, file or wsl: give a service runner")
            return self._runner(argv, timeout)
        return service_run(argv, timeout, stdin=stdin, binary=binary, out=out)

    def _cluster(self, c: Context) -> tuple[Cluster | None, str]:
        """A context's cluster as its nodes say (kept READ_S): its balancer, where a port is reached, its nodes'
        architecture, its pods' ranges and the images they hold; (None, why) when its nodes cannot be read."""
        now = self._clock()
        with self._rt.lock:
            kept = self._rt.clusters.get(c.key)
        if kept is not None and now - kept[0] < READ_S:
            return kept[1], kept[2]
        k = replace(c.kubectl, service=self._service_command)
        try:
            code, out, err = k.call(f"--context={c.name}", READ, "get", "nodes", "-o", "json", timeout=60)
            if code != 0:
                raise KubeError(err or out or f"kubectl get nodes failed ({code})")
            data = json.loads(out or "{}")
            got: tuple = (Cluster.of(list(data.get("items") or []), c.name, c.server), "")
        except (KubeError, ValueError) as e:
            got = (None, f"its nodes cannot be read: {words(e) if isinstance(e, KubeError) else e}")
        with self._rt.lock:
            self._rt.clusters[c.key] = (now, *got)
        return got

    @staticmethod
    def _lan_words(cluster: Cluster | None, distribution: str) -> str:
        if cluster is None or cluster.balancer == "none":
            return "a NodePort (30000 to 32767) at the node's address, not the port asked for (decision 12 a)"
        if cluster.balancer == "desktop":
            return "Docker Desktop's balancer publishes it on this PC's own addresses"
        if distribution:
            return (f"k3s' ServiceLB publishes it at its node's address inside {distribution} (WSL's NAT): Windows "
                    "reaches it there, your network does not: the Windows firewall's Expose… brings a port proxy for it")
        return "k3s' ServiceLB publishes it on its node's addresses"

    def targets(self, fresh: bool = False) -> list[Target]:
        """The base's targets, read again with their clusters' nodes once its services are wanted (until then they are
        the contexts alone: its page asks nothing more than before 0.3.0)."""
        if not fresh and not self._rt.full and self.service_reads_wanted():
            fresh = True
        return ContainerHost.targets(self, fresh)

    def runtime_targets(self) -> list[Target]:
        """Each context as a target: ready while its cluster answers and its nodes can be read; a server on another
        machine "not here" (a service's data stays on this machine, decision 13). Starts nothing: a kubectl in a stopped
        distribution is not even looked for; its clusters' nodes are read only once its services are wanted."""
        r = self._read()
        out = []
        linux = sys.platform.startswith("linux")
        wanted = self.service_reads_wanted()
        self._rt.full = wanted
        for c in r.contexts:
            k = c.kubectl
            here = is_here(c.server)
            cluster, why = self._cluster(c) if (wanted and c.answering and here) else (None, "")
            state = "ready" if c.answering else "not answering"
            why = why if c.answering else (c.why or "not asked")
            if wanted and c.answering and here and cluster is None:
                state = "no rights"
            if not here:
                state, why = "not here", (f"{c.key}'s server {c.server or '?'} is on another machine: a service's data "
                                          "stays on this machine (decision 13)")
            in_wsl = bool(k.distribution) or (linux and bool(os.environ.get("WSL_DISTRO_NAME")))
            stack = "wsl" if in_wsl else "linux" if linux else "windows"
            dist = k.distribution
            if cluster is not None and cluster.k3s:
                where = "in k3s' local-path folders on its node" + (
                    f", inside {dist}'s virtual disk (unregistering {dist} deletes it)" if dist else "")
            elif cluster is not None and cluster.balancer == "desktop":
                where = "in Docker Desktop's VM disk"
            else:
                where = "where the cluster's default storage class keeps it"
            out.append(Target(id=c.key, plugin=self.name, title=f"Kubernetes {c.version or ''} ({c.key}) through "
                              f"{k.where}".replace("  ", " "), mechanism="kubernetes",
                              system=cluster.system if cluster else "linux", arch=cluster.arch if cluster else "amd64",
                              here=here, state=state, why="" if state == "ready" else why,
                              reach=(cluster.reach if cluster else "") or "127.0.0.1",
                              path=cluster.path if cluster else "node-port", lan_words=self._lan_words(cluster, dist),
                              firewall="linux" if linux and not in_wsl else "windows", wsl=dist,
                              wsl_plugin=k.name if dist else "", stack=stack, platform=self._platform(),
                              where_data=where, version=c.version))
        return out

    def runtime_of(self, target: Target) -> KubeRuntime:
        """That context's KubeRuntime: its kubectl (this machine's, or the distribution's through wsl) given standard
        input through the service runner, and what its nodes said."""
        c = self._read().context(target.id)
        if c is None or not c.answering:
            raise Refusal(f"{target.id} does not answer now: {c.why if c else 'it is not here'}")
        k = c.kubectl
        if k.distribution:
            d, running = self._running(k.plugin)
            if not running:
                raise Refusal(f"{target.id} is not asked now: {k.distribution} is "
                              f"{str(d.state).lower() if d else 'not installed'}, and nothing here starts it")
        cluster, why = self._cluster(c)
        if cluster is None:
            raise Refusal(f"{target.id}: {why}")
        kc = replace(k, service=self._service_command)
        make = getattr(self._rt.local, "make_ns", "") == target.id
        update = getattr(self._rt.local, "update", "") == target.id
        return KubeRuntime(kc.call, c.name, cluster, self.settings_of(target.id), wsl=k.distribution,
                           where_data=target.where_data, make_namespace=make, digest_pull=update)

    def apply_plan(self, plan) -> dict:
        """The base's; and (0.3.1) an approved install whose plan asked accept_namespace hands its runtime the making
        of the namespace you set, before its first change (no other plan makes one); an update's runtime answers its
        pull with the pinned digest (liminal-libs 1.95.0's update takes no PULLED_BY_ENGINE)."""
        try:
            p = self._svc.plans.get(plan)
        except Exception:  # noqa: BLE001 - the base says why
            return ContainerHost.apply_plan(self, plan)
        make = p.approved and p.action == "install" and any(a.name == ACCEPT_NAMESPACE for a in p.accepts)
        self._rt.local.make_ns = p.target if make else ""
        adds = (p.extra.get("options") or {}).get("adds") if isinstance(p.extra, dict) else None
        self._rt.local.update = p.target if p.action == "update" and not adds else ""
        try:
            return ContainerHost.apply_plan(self, plan)
        finally:
            self._rt.local.make_ns = self._rt.local.update = ""

    def more_accepts(self, act, sid, t, rt, spec, facts) -> list:
        """0.3.1 (liminal-libs 1.95.0's MORE_ACCEPTS): an install on a namespace you set that is not there asks to make
        it (accept_namespace); any other plan there is refused."""
        if not isinstance(rt, KubeRuntime) or facts.get("namespace_there", True):
            return []
        if act != "install":
            raise Refused(f"{t.id}: {rt.gone_words()}")
        return [Accept(ACCEPT_NAMESPACE, "Make the namespace?",
                       f"the namespace {rt.namespace} is not on {t.id}: this install makes it first (kubectl create "
                       "namespace), for Liminal's services alone; Liminal never labels or deletes it", "Make it")]

    def service_reads_wanted(self) -> bool:
        """Whether its page reads its clusters' services now: once a service plugin asked, a grant was made, a plan or a
        work is held, or the shown context's deployments include one of Liminal's services; otherwise its page asks
        nothing more than before 0.3.0."""
        if self._svc.plans.waiting() or self._svc.works.all() or self._svc.askers or self.grants() or \
                self._any_settings():
            return True
        r = self._read()
        return r.listing is not None and any(service_of(p) for p in r.listing.of("pods"))

    def _kept_secret_words(self, t: Target, spec) -> str:
        names = ", ".join(f"{s.variable} (as {s.env})" for s in spec.secrets())
        return (f"{names}: kept in a Secret in the namespace {self.settings_of(t.id).namespace or '?'} of {t.id}, "
                "which lives in the cluster's datastore "
                "(k3s' is not encrypted unless it was set up with secrets encryption): anyone who may read Secrets "
                "there can read it; it is handed to the container by environment alone")

    # -- what you set for each cluster (0.3.0; the user, 2026-11-25: "user has to define these things before creating
    # instances"): since 0.3.1 liminal-libs 1.95.0's settings (TARGET_SETTINGS, set_target_setting, kept through the
    # login as KUBERNETES_TARGET_SETTINGS); 0.3.0's KUBERNETES_CLUSTERS read until a cluster's are set again ---------------
    @property
    def KEEPS(self):  # noqa: N802 - read as a declared word
        return (*ContainerHost.KEEPS.fget(self),
                (OLD_SETTINGS, "0.3.0's namespaces, storage classes and claim sizes, read until a cluster's are set again"))

    def _old_settings(self) -> dict:
        try:
            data = json.loads(Store(OLD_SETTINGS, lambda: self.login).text() or "{}")
        except Exception:  # noqa: BLE001 - nothing kept, or not readable: nothing set
            return {}
        if not isinstance(data, dict):
            return {}
        return {str(k): v for k, v in dict(data.get("contexts") or {}).items() if isinstance(v, dict)}

    def _new_targets(self) -> dict:
        try:
            data = json.loads(Store(self._settings_var(), lambda: self.login).text() or "{}")
        except Exception:  # noqa: BLE001 - nothing kept, or not readable: nothing set
            return {}
        return {str(k): v for k, v in dict(data.get("targets") or {}).items() if isinstance(v, dict)} \
            if isinstance(data, dict) else {}

    @staticmethod
    def _from_old(s: dict) -> dict:
        """0.3.0's settings of a cluster as liminal-libs 1.95.0 keeps them."""
        out: dict = {}
        for name in ("namespace", "storage_class"):
            if isinstance(s.get(name), str) and s[name]:
                out[name] = s[name]
        sizes = {str(k): str(v) for k, v in dict(s.get("sizes") or {}).items() if isinstance(v, str) and v}
        if sizes:
            out["size"] = sizes
        return out

    def _any_settings(self) -> bool:
        return bool(self._new_targets() or self._old_settings())

    def setting_values(self, tid: str) -> dict:
        """What you set for a cluster: the base's, or (until one of its settings is set again) what 0.3.0 kept."""
        if str(tid) in self._new_targets():
            return ContainerHost.setting_values(self, tid)
        old = self._old_settings().get(str(tid))
        return self._from_old(old) if old else {}

    def _migrate(self, tid: str) -> str:
        """0.3.0's settings of a cluster moved where liminal-libs 1.95.0 keeps them, once, before one is set again (so
        that setting one keeps the others)."""
        targets = self._new_targets()
        old = self._old_settings().get(str(tid))
        if str(tid) in targets or not old:
            return ""
        targets[str(tid)] = self._from_old(old)
        return Store(self._settings_var(), lambda: self.login).put(json.dumps({"v": 1, "targets": targets},
                                                                               sort_keys=True))

    def settings_of(self, key: str) -> Settings:
        """What you set for a context: nothing of it is guessed."""
        v = self.setting_values(key)
        sizes = v.get("size") if isinstance(v.get("size"), dict) else {}
        return Settings(str(v.get("namespace") or "") if isinstance(v.get("namespace"), str) else "",
                        str(v.get("storage_class") or "") if isinstance(v.get("storage_class"), str) else "",
                        {str(k): str(x) for k, x in sizes.items()})

    def _kube(self, c: Context, *args, timeout: float = 60):
        k = replace(c.kubectl, service=self._service_command)
        code, out, err = k.call(f"--context={c.name}", READ, *args, timeout=timeout)
        return code, str(out or ""), str(err or "")

    def _holds_services(self, t: Target) -> bool:
        """Whether Liminal's services or their claims are in the namespace set for `t` now (none while its settings are
        not all set: no plan could have made one)."""
        if self.settings_of(t.id).missing():
            return False
        now = next((x for x in self.targets(fresh=True) if x.id == t.id), None)
        rt = self.runtime_of(now) if now is not None and now.ready else None
        return bool(rt is not None and (rt.hosted() or rt.volumes()))

    def set_target_setting(self, target, setting, value, service="", confirm=False) -> dict:
        """The base's (page-only, kept through the login), with 0.3.0's settings of that cluster moved first; a namespace
        or a storage class is not cleared while Liminal's services or their data are there."""
        self._need_page(C.SET_SETTING)
        t = self.target(str(target or ""))
        name = str(setting or "")
        v = str(value if value is not None else "").strip()
        if not v and name in ("namespace", "storage_class") and self.setting_value(t.id, name) and \
                self._holds_services(t):
            raise Refused(f"{self.settings_of(t.id).namespace} holds Liminal's services or their data on {t.id}: remove "
                          "them and delete their data before it is cleared")
        moved = self._migrate(t.id)
        out = ContainerHost.set_target_setting(self, target, setting, value, service, confirm)
        if moved:
            out["lines"] = [moved, *(out.get("lines") or [])]
        self.forget_targets()
        return out

    def check_target_setting(self, target, setting, value, sid, confirm) -> list:
        """0.3.0's set_cluster and set_claim_size checks, for liminal-libs 1.95.0's set_target_setting: a cluster of this
        machine alone; a namespace by its name, one that is not there kept only on your second confirmation (`confirm`:
        the first install there makes it, on its own accept), one holding what is not Liminal's refused, another refused
        while services or their claims of Liminal's are in the one set; a storage class the cluster has; a claim's size
        in Mi, Gi or Ti."""
        c = self._target(target.id)
        if not is_here(c.server):
            raise Refused(f"{c.key}'s server {c.server} is on another machine: a service's data stays on this machine")
        if setting.name == "namespace":
            if not LABEL.match(value):
                raise Refused(f"not a namespace's name: {value[:64]!r}")
            was = self.setting_value(target.id, "namespace")
            if was and was != value and self._holds_services(target):
                raise Refused(f"{was} holds Liminal's services or their data on {c.key}: remove them and delete their "
                              "data before naming another namespace")
            code, out, err = self._kube(c, "get", "namespace", value, "-o", "json")
            if code != 0:
                if "notfound" not in err.lower().replace(" ", "") and "not found" not in err.lower():
                    raise Refused(f"{c.key}'s namespaces cannot be read: {words(KubeError(err))}")
                if confirm is not True:
                    raise Refused(f"{c.key} has no namespace {value}: the first install there makes it, for Liminal's "
                                  "services alone (kubectl create namespace), on that plan's own second confirmation; "
                                  "Liminal never deletes it", accept="confirm")
                return [f"{value} is not on {c.key} yet: the first install there makes it, on your accept"]
            code, out, err = self._kube(c, "-n", value, "get", ANOTHERS, "-o", "json")
            if code != 0:
                raise Refused(f"what {value} holds cannot be read: {words(KubeError(err))}")
            others = others_in(list(json.loads(out or "{}").get("items") or []))
            if others:
                raise Refused(f"{value} holds what is not Liminal's ({', '.join(others[:4])}"
                              + (f" and {len(others) - 4} more" if len(others) > 4 else "") + "): a service is never "
                              "put beside another's objects: name one of its own, or a new one")
            return []
        if setting.name == "storage_class":
            if not SUBDOMAIN.match(value):
                raise Refused(f"not a storage class's name: {value[:64]!r}")
            code, _, err = self._kube(c, "get", "storageclass", value, "-o", "json")
            if code != 0:
                raise Refused(f"{c.key} has no storage class {value}: {words(KubeError(err)) if err else 'not found'}")
            return []
        if setting.name == "size" and not SIZE.match(value):
            raise Refused(f"a claim's size is a whole number of Mi, Gi or Ti (20Gi), not {value[:20]!r}")
        return []

    def _port_holders(self, port: int) -> list[str]:
        """Who listens on `port` of this machine, from its socket table (nothing is sent anywhere): each program in
        words; [] when none, or when the table cannot be read."""
        try:
            from liminal_libs import resources
            from liminal_libs.machines.modelserver import held_words, holders

            held = holders(int(port), resources.default_probe())
            return [held_words(int(port), held)] if held else []
        except Exception:  # noqa: BLE001 - a table that cannot be read: no holder known
            return []


def service_of(o: dict) -> str:
    """The Liminal service a Pod is (its liminal.service annotation, on a Pod labelled app.kubernetes.io/managed-by=liminal
    and liminal/kind=service), "" for none."""
    m = (o or {}).get("metadata") or {}
    labels = m.get("labels") or {}
    if labels.get("app.kubernetes.io/managed-by") != "liminal" or labels.get("liminal/kind") != "service":
        return ""
    return str((m.get("annotations") or {}).get("liminal.service") or "")


MACHINE = KubernetesPlugin()
