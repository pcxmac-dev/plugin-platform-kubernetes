"""Kubernetes' mapping of the one "run a service" interface (0.3.0, on liminal-libs 1.93.0's ContainerHost; the design's
§4.3 and SERVICE-INTERFACE §5): `KubeRuntime`, one context's mechanism, and `Cluster`, what its nodes say.

Every object is given with `kubectl apply --server-side --field-manager=liminal --force-conflicts -f -`, its JSON on
standard input (a Secret's value travels there alone, never on a command line), in the namespace `liminal` (made by the
first install, never deleted). For each part of a service, named as the interface names a container
(`liminal-<owner>-<name>-<part>`):
- a Deployment: replicas 0 while stopped and 1 while it runs (Start and Stop scale it), strategy Recreate (never two
  pods on one claim), `<ref>@<digest>` with IfNotPresent, a memory limit, a nodeSelector on kubernetes.io/os,
  terminationGracePeriodSeconds from stop_s, readiness on its health port, fsGroup from its volume's owner, no service
  account token and no service links; the interface's labels as annotations on its pod template (a label's value holds no
  `/`), so that each revision carries its own;
- a Service for its ports: a LoadBalancer where the cluster's balancer binds the node's own addresses (Docker Desktop's,
  k3s' ServiceLB), else a NodePort (a port from 30000 to 32767 at the node's address: "differs", decision 12 a);
- a Secret, when it names secrets; a NetworkPolicy letting its published ports in;
- a PersistentVolumeClaim per volume (ReadWriteOnce, the default storage class, CLAIM asked), its PersistentVolume set
  to Retain once bound, deleted only by delete_data (the claim's volume set to Delete first, so its files go with it).
And one NetworkPolicy per service (`liminal-<owner>-<name>`): its pods take nothing in but from each other and on their
published ports.

The interface's "previous container" is a revision: renaming the current one to …-previous marks the Deployment's
revision as the one kept (annotations) and leaves its current name vacant until the next create applies the new template;
naming it back is `kubectl rollout undo --to-revision`. A seed, a backup, a restore and a stopped service's readable file
go through a throwaway pod of the service's own image (it needs a shell and tar there: an image pinned without tar can
take no seed), run as its volume's owner, deleted at once.

Never a privileged container, a capability, a hostPath, a hostPort, the host's network, PID or IPC namespace, a service
account token, or a restart policy of its own (a Deployment's pods are restarted by the kubelet: the fit says so)."""
from __future__ import annotations

import json
import shlex
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping

from liminal_libs.instances import Refusal
from liminal_libs.machines import containers as C
from liminal_libs.machines.containerhost import Create, Runtime
from liminal_libs.machines.containers import Aspect, Fit, ImagePin, ServiceSpec

from .kubectl import log_lines

NS = "liminal"  # every service's objects; made by the first install, never deleted
MANAGER = "liminal"  # the server-side apply's field manager
CLAIM = "8Gi"  # what a claim asks for (the spec says no size; k3s' local-path does not hold a claim to it)
READ = "--request-timeout=15s"
CHANGE = "--request-timeout=60s"
READ_S, CHANGE_S, WAIT_S, BACKUP_S = 60.0, 300.0, 300, 3600.0
MANAGED = ("app.kubernetes.io/managed-by", "liminal")
KIND, SERVICE, PART = "liminal/kind", "liminal/service", "liminal/part"
PREVIOUS = "liminal.k8s/previous"  # the revision kept for a rollback (the interface's …-previous)
PREVIOUS_IMAGE = "liminal.k8s/previous-image"
VACANT = "liminal.k8s/vacant"  # "true": the current name renamed away, until the next create
SUBNET = "liminal.k8s/held-subnet"  # what the firewall handed out (its pods take the cluster's own addresses)
REVISION = "deployment.kubernetes.io/revision"
LOOPBACK = ("127.0.0.1", "localhost", "::1", "[::1]", "kubernetes.docker.internal")
SUFFIX = "-previous"


class KubeFailed(RuntimeError):
    """A kubectl command that failed, in kubectl's own last words."""


def flat(sid: str) -> str:
    """A sid as a label's value holds it: jenkins/ci as jenkins-ci."""
    owner, name = C.split_sid(sid)
    return f"{owner}-{name}"


def klabels(sid: str, kind: str, part: str = "") -> dict:
    """The labels every object of Liminal's carries: app.kubernetes.io/managed-by=liminal, its kind, its service."""
    out = {MANAGED[0]: MANAGED[1], KIND: kind, SERVICE: flat(sid)}
    if part:
        out[PART] = part
    return out


def selector(**kw) -> str:
    """A label selector: managed-by=liminal and the given labels (kind, service, part)."""
    names = {"kind": KIND, "service": SERVICE, "part": PART}
    return ",".join([f"{MANAGED[0]}={MANAGED[1]}", *(f"{names[k]}={v}" for k, v in kw.items() if v)])


def labelled(labels: Mapping) -> dict:
    """The interface's labels as annotations: the spec without its seeds' texts (written once, at install)."""
    out = {str(k): str(v) for k, v in labels.items()}
    if "liminal.spec" in out:
        try:
            d = json.loads(out["liminal.spec"])
            for p in d.get("parts") or []:
                for s in p.get("seeds") or []:
                    s["text"] = ""
            out["liminal.spec"] = json.dumps(d, sort_keys=True, separators=(",", ":"))
        except ValueError:
            pass
    return out


def split(container: str) -> tuple[str, bool]:
    """A container's name as (its Deployment's name, whether it names the previous revision)."""
    return (container[:-len(SUFFIX)], True) if container.endswith(SUFFIX) else (container, False)


def meta(obj: Mapping) -> dict:
    return dict((obj or {}).get("metadata") or {})


def annotations(obj: Mapping) -> dict:
    return dict(meta(obj).get("annotations") or {})


def template(d: Mapping) -> dict:
    return dict(((d or {}).get("spec") or {}).get("template") or {})


def image_of(d: Mapping) -> str:
    cs = (template(d).get("spec") or {}).get("containers") or [{}]
    return str(cs[0].get("image") or "")


def host_of(server: str) -> str:
    """A kubeconfig server's host: https://127.0.0.1:6443 as 127.0.0.1."""
    rest = str(server or "").split("://", 1)[-1].split("/", 1)[0]
    if rest.startswith("["):
        return rest.split("]", 1)[0] + "]"
    return rest.rsplit(":", 1)[0] if rest.count(":") == 1 else rest


def is_here(server: str) -> bool:
    h = host_of(server).lower()
    return h in LOOPBACK or h.startswith("127.")


# -- what a cluster's nodes say -------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Cluster:
    """A context's cluster as its nodes say: which balancer binds the nodes' addresses (desktop: Docker Desktop's, on
    this PC's own; servicelb: k3s' ServiceLB; none: a NodePort), where this machine reaches a published port, its nodes'
    architecture and system, its pods' ranges, the images its nodes hold."""

    balancer: str = "none"
    reach: str = ""
    arch: str = "amd64"
    system: str = "linux"
    k3s: bool = False
    pod_cidrs: tuple = ()
    images: frozenset = field(default_factory=frozenset)
    nodes: int = 0

    @classmethod
    def of(cls, nodes: list, context: str = "", server: str = "") -> "Cluster":
        ready = [n for n in nodes if any(c.get("type") == "Ready" and c.get("status") == "True"
                                         for c in (n.get("status") or {}).get("conditions") or [])] or list(nodes)
        info = [(n.get("status") or {}).get("nodeInfo") or {} for n in ready]
        k3s = any("+k3s" in str(i.get("kubeletVersion") or "") for i in info)
        desktop = context == "docker-desktop" or host_of(server).lower() == "kubernetes.docker.internal"
        args = " ".join(str(annotations(n).get("k3s.io/node-args") or "") for n in ready)
        off = "servicelb" in args and "--disable" in args
        balancer = "desktop" if desktop else "servicelb" if k3s and not off else "none"
        address = next((str(a.get("address")) for n in ready for a in (n.get("status") or {}).get("addresses") or []
                        if a.get("type") == "InternalIP"), "")
        images = frozenset(str(name) for n in nodes for i in (n.get("status") or {}).get("images") or []
                           for name in i.get("names") or [])
        arch = str((info[0] if info else {}).get("architecture") or "amd64")
        system = str((info[0] if info else {}).get("operatingSystem") or "linux")
        cidrs = tuple(str(c) for n in nodes for c in ((n.get("spec") or {}).get("podCIDRs")
                                                      or [(n.get("spec") or {}).get("podCIDR")]) if c)
        return cls(balancer, "127.0.0.1" if desktop else address, arch, system, k3s, cidrs, images, len(nodes))

    @property
    def path(self) -> str:
        return "node-port" if self.balancer == "none" else "cluster-lb"


# -- the runtime ---------------------------------------------------------------------------------------------------------
class KubeRuntime(Runtime):
    """One context's mechanism. `call(*args, timeout=, stdin=, binary=, out=) -> (code, out, err)` runs kubectl (its
    Kubectl.call); `cluster` what its nodes said; `wsl` whether its node runs inside WSL (the words for your network)."""

    mechanism = "kubernetes"

    def __init__(self, call: Callable, context: str, cluster: Cluster, *, wsl: str = "", where_data: str = "",
                 lan_words: str = ""):
        self._call, self.context, self.cluster = call, context, cluster
        self.wsl, self.where_data, self.lan_words = wsl, where_data, lan_words
        self._services: list | None = None

    # -- kubectl -------------------------------------------------------------------------------------------------------
    def run(self, *args, ns: bool = True, change: bool = False, timeout: float = READ_S, check: bool = True,
            stdin: bytes | None = None, binary: bool = False, out: str | None = None):
        argv = [f"--context={self.context}", CHANGE if change else READ, *(("-n", NS) if ns else ()), *map(str, args)]
        code, stdout, stderr = self._call(*argv, timeout=timeout, stdin=stdin, binary=binary, out=out)
        if check and code != 0:
            words = (stderr if isinstance(stderr, str) else (stderr or b"").decode("utf-8", "replace")).strip()
            raise KubeFailed(words.splitlines()[-1] if words else f"kubectl {args[0] if args else ''} failed ({code})")
        return code, stdout, stderr

    def _json(self, *args, ns: bool = True) -> dict:
        _, out, _ = self.run(*args, "-o", "json", ns=ns)
        try:
            data = json.loads(out or "{}")
        except ValueError as e:
            raise KubeFailed(f"kubectl gave no JSON ({e})") from None
        return data if isinstance(data, dict) else {}

    def _items(self, kinds: str, sel: str, ns: bool = True) -> list[dict]:
        return [i for i in self._json("get", kinds, "-l", sel, ns=ns).get("items") or [] if isinstance(i, dict)]

    def _get(self, kind: str, name: str, ns: bool = True) -> dict | None:
        code, out, err = self.run("get", kind, name, "-o", "json", ns=ns, check=False)
        if code != 0:
            words = str(err or "")
            if "NotFound" in words or "not found" in words.lower():
                return None
            raise KubeFailed(words.strip().splitlines()[-1] if words.strip() else f"kubectl get {kind} failed")
        try:
            return json.loads(out or "{}")
        except ValueError:
            return None

    def apply(self, items: list[dict]) -> None:
        """The objects given, as JSON on standard input: never on a command line."""
        raw = json.dumps({"apiVersion": "v1", "kind": "List", "items": items}, sort_keys=True).encode("utf-8")
        self.run("apply", "--server-side", f"--field-manager={MANAGER}", "--force-conflicts", "-f", "-", ns=False,
                 change=True, timeout=CHANGE_S, stdin=raw)
        self._services = None

    def _annotate(self, name: str, **marks) -> None:
        pairs = [f"{k}-" if v is None else f"{k}={v}" for k, v in marks.items()]
        self.run("annotate", f"deployment/{name}", "--overwrite", *pairs, change=True, timeout=CHANGE_S)

    def _scale(self, name: str, n: int) -> None:
        self.run("scale", f"deployment/{name}", f"--replicas={int(n)}", change=True, timeout=CHANGE_S)

    def _namespace(self) -> dict:
        return {"apiVersion": "v1", "kind": "Namespace",
                "metadata": {"name": NS, "labels": {MANAGED[0]: MANAGED[1]}}}

    # -- what it reads -------------------------------------------------------------------------------------------------
    def fit(self, spec: ServiceSpec | None) -> Fit:
        c = self.cluster
        aspects: dict[str, Aspect] = {}
        if spec is not None:
            for p in spec.parts:
                if p.image.system != "linux" or c.system != "linux":
                    aspects["image"] = Aspect("cannot", "this cluster's nodes run Linux images alone")
                elif not any(x.split("/")[1] == c.arch for x in p.image.platforms):
                    aspects["image"] = Aspect("cannot", f"{p.image.ref} is not published for {c.arch}")
                if p.seeds and not p.image.tar:
                    aspects["seeds"] = Aspect("cannot", f"{p.image.ref} is pinned without tar: a seed is written by a "
                                                        "pod of its own image, which needs a shell")
            aspects.setdefault("image", Aspect("exact"))
            aspects["pull"] = Aspect("differs", "the kubelet pulls each image by its digest as its pod starts: no "
                                                "download ahead, and its lines are the pod's own")
            if spec.ports():
                if c.balancer == "none":
                    aspects["ports"] = Aspect("differs", "no balancer binds this cluster's node addresses: each port is "
                                                         "a NodePort (30000 to 32767) at the node's address, not the "
                                                         "port asked for (decision 12 a)")
                elif c.balancer == "desktop" and any(not p.lan for p in spec.ports()):
                    aspects["ports"] = Aspect("differs", "Docker Desktop's balancer publishes on this PC's addresses: a "
                                                         "port cannot be held to this machine alone")
                elif c.balancer == "servicelb" and not self.wsl and any(not p.lan for p in spec.ports()):
                    aspects["ports"] = Aspect("differs", "k3s' ServiceLB publishes on every address of its node: a port "
                                                         "cannot be held to this machine alone")
                else:
                    aspects["ports"] = Aspect("exact", f"a LoadBalancer Service at {c.reach or 'the node'}")
            aspects["volumes"] = Aspect("exact", f"claims of the default storage class ({CLAIM} asked, ReadWriteOnce), "
                                                 f"kept (Retain), {self.where_data}")
            aspects["lifecycle"] = Aspect("differs", "a Deployment's pod is restarted by the kubelet after a crash, and "
                                                     "one running comes back when its cluster restarts; stopped "
                                                     "(replicas 0) it stays stopped")
            aspects["network"] = Aspect("differs", "its pods take the cluster's own addresses ("
                                                   + (", ".join(c.pod_cidrs) or "its pod range")
                                                   + "), not the subnet the firewall hands out; a NetworkPolicy keeps "
                                                     "other pods out where the cluster's network enforces it")
        return Fit.judged(aspects)

    def _service_items(self) -> tuple[list[dict], list[dict]]:
        items = self._items("deployments,pods", selector(kind="service"))
        return ([i for i in items if i.get("kind") == "Deployment"], [i for i in items if i.get("kind") == "Pod"])

    @staticmethod
    def _pods_of(name: str, d: Mapping, pods: list) -> list[dict]:
        part = meta(d).get("labels", {}).get(PART, "")
        svc = meta(d).get("labels", {}).get(SERVICE, "")
        return [p for p in pods if (meta(p).get("labels") or {}).get(PART) == part
                and (meta(p).get("labels") or {}).get(SERVICE) == svc and not meta(p).get("deletionTimestamp")]

    @staticmethod
    def _row(d: Mapping, pods: list) -> dict:
        """A Deployment's current part as the interface reads a container: stopped (replicas 0) is "exited"; a pod
        running and ready "running" (healthy); waiting, pulling, crashing or restarting "restarting" (the kubelet tries
        again), with its last exit."""
        name = str(meta(d).get("name") or "")
        ann = dict(template(d).get("metadata", {}).get("annotations") or {})
        image = image_of(d)
        want = int(((d.get("spec") or {}).get("replicas")) or 0)
        state, exit_, health, since = "exited", 0, "", ""
        if want > 0:
            state, exit_ = "restarting", None
            pod = sorted(pods, key=lambda p: str(meta(p).get("creationTimestamp") or ""))[-1] if pods else None
            if pod is not None:
                st = pod.get("status") or {}
                since = str(st.get("startTime") or "")
                cs = (st.get("containerStatuses") or [{}])[0]
                now, last = cs.get("state") or {}, cs.get("lastState") or {}
                if st.get("phase") == "Running" and "running" in now:
                    state, health = "running", "healthy" if cs.get("ready") else "starting"
                else:
                    ended = now.get("terminated") or last.get("terminated") or {}
                    waiting = (now.get("waiting") or {}).get("reason")
                    exit_ = ended.get("exitCode", waiting)
        return {"name": ann.get("liminal.part", ""), "container": name, "role": "current", "state": state,
                "exit": exit_, "health": health, "image": image.split("@", 1)[0],
                "digest": image.split("@", 1)[1] if "@" in image else "", "since": since}

    def hosted(self) -> list[dict]:
        by: dict[str, dict] = {}
        deployments, pods = self._service_items()
        for d in deployments:
            dann, tann = annotations(d), dict(template(d).get("metadata", {}).get("annotations") or {})
            sid = tann.get("liminal.service", "")
            if not sid:
                continue
            row = by.setdefault(sid, {"sid": sid, "parts": [], "spec": None, "spec_sha": "", "platform": "",
                                      "lifecycle": "page", "made": ""})
            name = str(meta(d).get("name") or "")
            if dann.get(VACANT) != "true":
                row["parts"].append(self._row(d, self._pods_of(name, d, pods)))
            if PREVIOUS in dann:
                image = dann.get(PREVIOUS_IMAGE, "")
                row["parts"].append({"name": tann.get("liminal.part", ""), "container": name + SUFFIX,
                                     "role": "previous", "state": "exited", "exit": 0, "health": "",
                                     "image": image.split("@", 1)[0],
                                     "digest": image.split("@", 1)[1] if "@" in image else "", "since": ""})
            if row["spec"] is None or dann.get(VACANT) != "true":
                try:
                    row["spec"] = json.loads(tann.get("liminal.spec") or "null")
                except ValueError:
                    row["spec"] = None
                row.update({"spec_sha": tann.get("liminal.spec-sha", ""), "platform": tann.get("liminal.platform", ""),
                            "lifecycle": tann.get("liminal.lifecycle", "page"), "made": tann.get("liminal.made", "")})
        return list(by.values())

    def volumes(self) -> list[dict]:
        claims = self._items("persistentvolumeclaims", selector(kind="volume"))
        users: dict[str, list[str]] = {}
        for d in self._items("deployments", selector(kind="service")):
            for v in (template(d).get("spec") or {}).get("volumes") or []:
                claim = (v.get("persistentVolumeClaim") or {}).get("claimName")
                if claim:
                    users.setdefault(str(claim), []).append(str(meta(d).get("name") or ""))
        out = []
        for c in claims:
            ann, name = annotations(c), str(meta(c).get("name") or "")
            out.append({"name": name, "sid": ann.get("liminal.service", ""), "volume": ann.get("liminal.volume", ""),
                        "made": ann.get("liminal.made", ""), "platform": ann.get("liminal.platform", ""),
                        "used_by": users.get(name, []),
                        "size": str(((c.get("status") or {}).get("capacity") or {}).get("storage") or "")})
        return out

    def facts(self, spec: ServiceSpec | None, sid: str) -> dict:
        images = {p.image.digest: self.has_image(p.image) for p in (spec.parts if spec else ())}
        containers = {}
        for r in self.hosted():
            if r["sid"] == sid:
                for part in r["parts"]:
                    containers[part["container"]] = {"state": part["state"], "role": part["role"],
                                                     "digest": part["digest"]}
        volumes = {v["name"]: {"sid": v["sid"], "used": bool(v["used_by"])} for v in self.volumes() if v["sid"] == sid}
        nets = [s["network"] for s in self.segments() if s.get("sid") == sid]
        return {"images": images, "containers": containers, "volumes": volumes, "networks": sorted(nets)}

    def has_image(self, pin: ImagePin) -> bool:
        return any(n.endswith("@" + pin.digest) for n in self.cluster.images)

    def state(self, container: str) -> dict | None:
        name, previous = split(container)
        d = self._get("deployment", name)
        if d is None:
            return None
        ann = annotations(d)
        if previous:
            if PREVIOUS not in ann:
                return None
            image = ann.get(PREVIOUS_IMAGE, "")
            return {"name": "", "container": container, "role": "previous", "state": "exited", "exit": 0, "health": "",
                    "image": image.split("@", 1)[0], "digest": image.split("@", 1)[1] if "@" in image else "",
                    "since": ""}
        if ann.get(VACANT) == "true":
            return None
        part = (meta(d).get("labels") or {}).get(PART, "")
        svc = (meta(d).get("labels") or {}).get(SERVICE, "")
        pods = self._items("pods", f"{selector()},{SERVICE}={svc},{PART}={part}")
        return self._row(d, [p for p in pods if not meta(p).get("deletionTimestamp")])

    def segments(self) -> list[dict]:
        policies = self._items("networkpolicies", selector(kind="segment"))
        pods = self._items("pods", selector(kind="service"))
        rows = []
        for n in policies:
            ann, name = annotations(n), str(meta(n).get("name") or "")
            sid = ann.get("liminal.service", "")
            members = []
            for p in pods:
                labels = meta(p).get("labels") or {}
                if sid and labels.get(SERVICE) == flat(sid):
                    members.append({"sid": sid, "part": labels.get(PART, ""), "container": str(meta(p).get("name")),
                                    "mac": "", "ipv4": str((p.get("status") or {}).get("podIP") or ""),
                                    "assigned": "k3s" if self.cluster.k3s else "docker"})
            rows.append({"segment": name, "network": name, "kind": "k8s-pods", "bridge": "",
                         "sid": sid, "platform": ann.get("liminal.platform", ""),
                         "subnets": list(self.cluster.pod_cidrs), "gateways": [""] * len(self.cluster.pod_cidrs),
                         "held": ann.get(SUBNET, ""), "trusted": [], "members": members,
                         "assigns": "k3s" if self.cluster.k3s else "docker"})
        return rows

    def _liminal_services(self) -> list[dict]:
        if self._services is None:
            self._services = self._items("services", selector(kind="service"))
        return self._services

    def _published(self, port: int) -> tuple[str, int]:
        """(where this machine reaches a published port, the port there): the balancer's at the port itself; a
        NodePort's at the node's address and the port the cluster gave it."""
        reach = self.cluster.reach or "127.0.0.1"
        if self.cluster.balancer != "none":
            return reach, int(port)
        try:
            found = self._liminal_services()
        except Exception:  # noqa: BLE001 - not read now: the port asked for, said as such
            found = []
        for s in found:
            for p in (s.get("spec") or {}).get("ports") or []:
                if int(p.get("port") or 0) == int(port) and p.get("nodePort"):
                    return reach, int(p["nodePort"])
        return reach, int(port)

    def here(self, port: int) -> str:
        host, number = self._published(port)
        return f"{host}:{number}"

    def lan(self, port: int, protocol: str = "tcp") -> tuple[str, str]:
        c = self.cluster
        if c.balancer == "desktop":
            return "cluster-lb", "Docker Desktop's balancer publishes it on this PC's own addresses"
        if c.balancer == "servicelb":
            words = (f"k3s' ServiceLB publishes it at its node's address {c.reach} inside {self.wsl} (WSL's NAT): Windows "
                     "reaches it there, your network does not: the Windows firewall's Expose… brings a port proxy for it"
                     if self.wsl else f"k3s' ServiceLB publishes it on its node's addresses ({c.reach})")
            return "cluster-lb", words
        host, number = self._published(port)
        return "node-port", (f"a NodePort: reached at {host}:{number}" + ("" if number != port else
                             " once the cluster gives it a port from 30000 to 32767") + f", not at port {port}")

    # -- what it changes, inside an approved plan's work alone ------------------------------------------------------------
    def pull(self, pin: ImagePin, line, cancelled) -> str:
        """No download ahead on Kubernetes: the kubelet pulls `<ref>@<digest>` as the pod starts, which a registry can
        answer with that digest's content alone."""
        line(f"{pin.ref}: the kubelet pulls it by its digest as its pod starts (no download ahead here)")
        return pin.digest

    def make_volume(self, name: str, labels: Mapping) -> bool:
        found = self._get("persistentvolumeclaim", name)
        sid = str(labels.get("liminal.service") or "")
        if found is not None:
            if annotations(found).get("liminal.service") != sid:
                raise Refusal(f"a claim named {name} is there and is not {sid}'s: nothing is made over it")
            return False
        self.apply([self._namespace(), {
            "apiVersion": "v1", "kind": "PersistentVolumeClaim",
            "metadata": {"name": name, "namespace": NS, "labels": klabels(sid, "volume"),
                         "annotations": labelled(labels)},
            "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": CLAIM}}}}])
        return True

    def make_network(self, name: str, grant: Mapping, labels: Mapping) -> bool:
        sid = str(labels.get("liminal.service") or "")
        found = self._get("networkpolicy", name)
        if found is not None:
            if annotations(found).get("liminal.service") != sid:
                raise Refusal(f"a network policy named {name} is there and is not {sid}'s: nothing is made over it")
            return False
        ann = {**labelled(labels), SUBNET: str(grant.get("subnet") or "")}
        own = {"matchLabels": {SERVICE: flat(sid)}}
        self.apply([self._namespace(), {
            "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": {"name": name, "namespace": NS, "labels": klabels(sid, "segment"), "annotations": ann},
            "spec": {"podSelector": own, "policyTypes": ["Ingress"], "ingress": [{"from": [{"podSelector": own}]}]}}])
        return True

    def _deployment(self, c: Create, sid: str) -> dict:
        part = c.part
        ann = labelled(c.labels)
        labels = klabels(sid, "service", part.name)
        env = [{"name": k, "value": str(v)} for k, v in c.env.items()]
        env += [{"name": k, "valueFrom": {"secretKeyRef": {"name": c.name, "key": k}}} for k in c.secret_env]
        limits = {"memory": str(part.memory)}
        if part.cpus:
            limits["cpu"] = f"{part.cpus:g}"
        container = {"name": part.name, "image": c.pinned, "imagePullPolicy": "IfNotPresent",
                     "resources": {"limits": limits}, "env": env,
                     "ports": [{"containerPort": p.container, "protocol": p.protocol.upper()} for p in c.ports],
                     "volumeMounts": [{"name": v.name, "mountPath": v.path} for v in part.volumes]}
        if part.command:
            container["args"] = list(part.command)
        volumes = [{"name": v.name, "persistentVolumeClaim": {"claimName": C.volume_name(sid, v.name)}}
                   for v in part.volumes]
        if part.shm:
            volumes.append({"name": "liminal-shm", "emptyDir": {"medium": "Memory", "sizeLimit": str(part.shm)}})
            container["volumeMounts"].append({"name": "liminal-shm", "mountPath": "/dev/shm"})
        h = part.health
        port = next((x for x in part.ports if h and x.name == h.port), None)
        if port is not None:
            check = ({"httpGet": {"path": h.path, "port": port.container}} if h.path
                     else {"tcpSocket": {"port": port.container}})
            container["readinessProbe"] = {**check, "periodSeconds": 5, "failureThreshold": 3}
        pod = {"automountServiceAccountToken": False, "enableServiceLinks": False,
               "terminationGracePeriodSeconds": int(part.stop_s), "nodeSelector": {"kubernetes.io/os": "linux"},
               "hostname": c.hostname or part.name, "containers": [container], "volumes": volumes}
        owner = next((v.owner for v in part.volumes if v.owner is not None), None)
        if owner is not None:
            pod["securityContext"] = {"fsGroup": int(owner)}
        return {"apiVersion": "apps/v1", "kind": "Deployment",
                "metadata": {"name": c.name, "namespace": NS, "labels": labels,
                             "annotations": {k: ann[k] for k in ("liminal.service", "liminal.platform") if k in ann}},
                "spec": {"replicas": 0, "revisionHistoryLimit": 10, "strategy": {"type": "Recreate"},
                         "selector": {"matchLabels": {SERVICE: flat(sid), PART: part.name}},
                         "template": {"metadata": {"labels": labels, "annotations": ann}, "spec": pod}}}

    def create(self, c: Create) -> None:
        sid = str(c.labels.get("liminal.service") or "")
        was = self._get("deployment", c.name)
        if was is not None and annotations(was).get(VACANT) != "true":
            raise KubeFailed(f'deployments.apps "{c.name}" already exists')
        labels = klabels(sid, "service", c.part.name)
        items = [self._namespace()]
        if c.secret_env:
            items.append({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                          "metadata": {"name": c.name, "namespace": NS, "labels": labels,
                                       "annotations": {"liminal.service": sid}},
                          "stringData": {k: str(v) for k, v in c.secret_env.items()}})
        if c.ports:
            balancer = "NodePort" if self.cluster.balancer == "none" else "LoadBalancer"
            items.append({"apiVersion": "v1", "kind": "Service",
                          "metadata": {"name": c.name, "namespace": NS, "labels": labels,
                                       "annotations": {"liminal.service": sid}},
                          "spec": {"type": balancer, "selector": {SERVICE: flat(sid), PART: c.part.name},
                                   "ports": [{"name": p.name, "port": p.host, "targetPort": p.container,
                                              "protocol": p.protocol.upper()} for p in c.ports]}})
            items.append({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                          "metadata": {"name": c.name, "namespace": NS, "labels": labels,
                                       "annotations": {"liminal.service": sid}},
                          "spec": {"podSelector": {"matchLabels": {SERVICE: flat(sid), PART: c.part.name}},
                                   "policyTypes": ["Ingress"],
                                   "ingress": [{"ports": [{"port": p.container, "protocol": p.protocol.upper()}
                                                          for p in c.ports]}]}})
        items.append(self._deployment(c, sid))
        self.apply(items)
        if was is not None:
            self._annotate(c.name, **{VACANT: None})

    def _template_of(self, name: str) -> dict:
        d = self._get("deployment", name)
        if d is None:
            raise KubeFailed(f'deployments.apps "{name}" not found')
        return d

    def _copy_pod(self, name: str, image: str, mounts: list[tuple[str, str, bool]], owner, command: list[str],
                  kind: str, sid: str, extra_volumes=()) -> dict:
        """A throwaway pod of the service's own image: its claims mounted (claim, path, read only), as the volume's
        owner, no token, no links, no restart; deleted at once after."""
        spec = {"restartPolicy": "Never", "automountServiceAccountToken": False, "enableServiceLinks": False,
                "terminationGracePeriodSeconds": 1, "nodeSelector": {"kubernetes.io/os": "linux"},
                "containers": [{"name": "copy", "image": image, "imagePullPolicy": "IfNotPresent", "command": command,
                                "resources": {"limits": {"memory": str(C.MEMORY_LEAST)}},
                                "volumeMounts": [{"name": f"v{i}", "mountPath": path, "readOnly": ro}
                                                 for i, (_, path, ro) in enumerate(mounts)]
                                + [{"name": n, "mountPath": p, "readOnly": True} for n, p, _ in extra_volumes]}],
                "volumes": [{"name": f"v{i}", "persistentVolumeClaim": {"claimName": claim, "readOnly": ro}}
                            for i, (claim, _, ro) in enumerate(mounts)]
                + [v for _, _, v in extra_volumes]}
        if owner is not None:
            spec["securityContext"] = {"runAsUser": int(owner), "runAsGroup": int(owner), "fsGroup": int(owner)}
        return {"apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "namespace": NS, "labels": klabels(sid, kind) if sid else
                             {MANAGED[0]: MANAGED[1], KIND: kind}},
                "spec": spec}

    def _drop_pod(self, name: str) -> None:
        self.run("delete", "pod", name, "--ignore-not-found", change=True, timeout=CHANGE_S, check=False)

    def seed(self, container: str, seeds, line) -> None:
        """Each (path inside the container, seed, the volume's owner uid or None) written by a pod of the service's own
        image, run as that owner, from a ConfigMap, never over a file already there; both deleted after."""
        d = self._template_of(container)
        pod = template(d).get("spec") or {}
        sid = annotations(d).get("liminal.service") or (template(d).get("metadata", {}).get("annotations") or {}).get(
            "liminal.service", "")
        claims = {v["name"]: v["persistentVolumeClaim"]["claimName"] for v in pod.get("volumes") or []
                  if v.get("persistentVolumeClaim")}
        mounts = [(claims[m["name"]], m["mountPath"], False) for m in (pod.get("containers") or [{}])[0].get(
            "volumeMounts") or [] if m.get("name") in claims]
        data, script = {}, ["set -e"]
        for i, (path, s, _owner) in enumerate(seeds):
            key = f"s{i}"
            data[key] = s.text
            dst = shlex.quote(path)
            folder = shlex.quote(path.rsplit("/", 1)[0] or "/")
            script.append(f"if [ ! -e {dst} ]; then mkdir -p {folder} && cp /liminal-seeds/{key} {dst} && "
                          f"chmod {s.mode:o} {dst}; fi")
        owner = next((o for _, _, o in seeds if o is not None), None)
        name, cm = f"{container}-seed", f"{container}-seeds"
        config = {"apiVersion": "v1", "kind": "ConfigMap",
                  "metadata": {"name": cm, "namespace": NS, "labels": klabels(sid, "seed")}, "data": data}
        volume = {"name": "liminal-seeds", "configMap": {"name": cm}}
        try:
            self.apply([config, self._copy_pod(name, image_of(d), mounts, owner, ["sh", "-c", "\n".join(script)],
                                               "seed", sid, extra_volumes=(("liminal-seeds", "/liminal-seeds",
                                                                            volume),))])
            self.run("wait", "--for=jsonpath={.status.phase}=Succeeded", f"pod/{name}", f"--timeout={WAIT_S}s",
                     change=True, timeout=WAIT_S + 30)
            line(f"{len(seeds)} seed{'s' if len(seeds) != 1 else ''} written by {name}")
        finally:
            self._drop_pod(name)
            self.run("delete", "configmap", cm, "--ignore-not-found", change=True, timeout=CHANGE_S, check=False)

    def _retain(self, claim: str) -> None:
        pvc = self._get("persistentvolumeclaim", claim)
        pv = str(((pvc or {}).get("spec") or {}).get("volumeName") or "")
        if not pv:
            return
        vol = self._get("persistentvolume", pv, ns=False) or {}
        if (vol.get("spec") or {}).get("persistentVolumeReclaimPolicy") != "Retain":
            self.run("patch", "persistentvolume", pv, "--type=merge", "-p",
                     '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}', ns=False, change=True, timeout=CHANGE_S)

    def start(self, container: str) -> None:
        """Scaled to 1; then each of its claims waited for until bound and its volume set to Retain."""
        name, _ = split(container)
        d = self._template_of(name)
        self._scale(name, 1)
        for v in (template(d).get("spec") or {}).get("volumes") or []:
            claim = (v.get("persistentVolumeClaim") or {}).get("claimName")
            if claim:
                self.run("wait", "--for=jsonpath={.status.phase}=Bound", f"pvc/{claim}", f"--timeout={WAIT_S}s",
                         change=True, timeout=WAIT_S + 30)
                self._retain(claim)

    def stop(self, container: str, seconds: int) -> None:
        """Scaled to 0, its pods waited for until gone (each is given its terminationGracePeriodSeconds)."""
        name, previous = split(container)
        if previous:
            return
        d = self._template_of(name)
        self._scale(name, 0)
        labels = meta(d).get("labels") or {}
        pods = self._items("pods", f"{selector()},{SERVICE}={labels.get(SERVICE, '')},{PART}={labels.get(PART, '')}")
        names = [f"pod/{meta(p).get('name')}" for p in pods]
        if names:
            self.run("wait", "--for=delete", *names, f"--timeout={int(seconds) + 30}s", change=True,
                     timeout=float(seconds) + 60)

    def rename(self, container: str, new: str) -> None:
        """The interface's rename, as revisions: the current one kept as …-previous (its revision marked, its name
        vacant), or the previous one named back (`kubectl rollout undo --to-revision`)."""
        a, was_prev = split(container)
        b, to_prev = split(new)
        if a != b or was_prev == to_prev:
            raise Refusal(f"{container} is renamed to its own …-previous or back alone, not to {new}")
        d = self._template_of(a)
        ann = annotations(d)
        if to_prev:
            self._annotate(a, **{PREVIOUS: ann.get(REVISION, "1"), PREVIOUS_IMAGE: image_of(d), VACANT: "true"})
            return
        if PREVIOUS not in ann:
            raise KubeFailed(f"{a} keeps no previous revision")
        if ann.get(REVISION) != ann[PREVIOUS]:
            self.run("rollout", "undo", f"deployment/{a}", f"--to-revision={ann[PREVIOUS]}", change=True,
                     timeout=CHANGE_S)
        self._annotate(a, **{PREVIOUS: None, PREVIOUS_IMAGE: None, VACANT: None})

    def _delete_part(self, name: str) -> None:
        self.run("delete", f"deployment/{name}", f"service/{name}", f"secret/{name}", f"networkpolicy/{name}",
                 "--ignore-not-found", change=True, timeout=CHANGE_S)
        self._services = None

    def remove(self, container: str) -> None:
        """A part's Deployment, Service, Secret and NetworkPolicy; never a claim. While a previous revision is kept, the
        current name is only vacated (scaled to 0), and the previous one forgotten while the current one stays."""
        name, previous = split(container)
        d = self._get("deployment", name)
        if d is None:
            if previous:
                return
            raise KubeFailed(f'deployments.apps "{name}" not found')
        ann = annotations(d)
        kept, vacant = PREVIOUS in ann, ann.get(VACANT) == "true"
        if previous:
            if not kept:
                return
            if vacant:
                self._delete_part(name)
            else:
                self._annotate(name, **{PREVIOUS: None, PREVIOUS_IMAGE: None})
            return
        if kept:
            if not vacant:
                self._scale(name, 0)
                self._annotate(name, **{VACANT: "true"})
            return
        self._delete_part(name)

    def drop_volumes(self, names) -> None:
        """Each claim deleted, its volume set to Delete first, so that its provisioner deletes its files with it."""
        for n in names or ():
            pvc = self._get("persistentvolumeclaim", n)
            pv = str(((pvc or {}).get("spec") or {}).get("volumeName") or "")
            if pv:
                self.run("patch", "persistentvolume", pv, "--type=merge", "-p",
                         '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}', ns=False, change=True,
                         timeout=CHANGE_S)
            self.run("delete", "persistentvolumeclaim", n, "--ignore-not-found", change=True, timeout=CHANGE_S)

    def drop_network(self, name: str) -> None:
        self.run("delete", "networkpolicy", name, "--ignore-not-found", change=True, timeout=CHANGE_S)

    def _owner_of(self, claim: str):
        for r in self.hosted():
            try:
                spec = ServiceSpec.of(r.get("spec") or {})
            except Refusal:
                continue
            for v in spec.volumes():
                if C.volume_name(spec.sid, v.name) == claim:
                    return v.owner
        return None

    def _with_copy(self, claim: str, image: str, ro: bool, then: Callable[[str], object]):
        name = f"{claim}-copy"
        sid = ""
        pvc = self._get("persistentvolumeclaim", claim)
        if pvc is not None:
            sid = annotations(pvc).get("liminal.service", "")
        try:
            self.apply([self._copy_pod(name, image, [(claim, "/v", ro)], self._owner_of(claim), ["sleep", "3600"],
                                       "copy", sid)])
            self.run("wait", "--for=condition=Ready", f"pod/{name}", f"--timeout={WAIT_S}s", change=True,
                     timeout=WAIT_S + 30)
            return then(name)
        finally:
            self._drop_pod(name)

    def backup(self, volume: str, pinned: str, into: Path, line, cancelled) -> int:
        """The claim's files as one tar, through its own image's tar in a throwaway pod (`kubectl exec`), written to
        `into`."""
        self._with_copy(volume, pinned, True, lambda pod: self.run("exec", pod, "--", "tar", "-C", "/v", "-cf", "-",
                                                                   ".", timeout=BACKUP_S, binary=True, out=str(into)))
        try:
            return Path(into).stat().st_size
        except OSError:
            return 0

    def restore(self, volume: str, pinned: str, source: Path, line, cancelled) -> int:
        raw = Path(source).read_bytes()
        self._with_copy(volume, pinned, False, lambda pod: self.run(
            "exec", "-i", pod, "--", "sh", "-c", "find /v -mindepth 1 -delete && tar -C /v -xf -", change=True,
            timeout=BACKUP_S, stdin=raw))
        return len(raw)

    def logs(self, container: str, lines: int) -> list[str]:
        name, _ = split(container)
        d = self._get("deployment", name)
        if d is None:
            return []
        part = (meta(d).get("labels") or {}).get(PART, "")
        code, out, err = self.run("logs", f"deployment/{name}", "-c", part, "--tail", str(int(lines)), "--timestamps",
                                  check=False)
        if code != 0:
            return [f"no pod of {name} runs now: a stopped service's log goes with its pod"]
        return log_lines(str(out or ""))

    def read(self, container: str, path: str, most: int) -> bytes:
        name, _ = split(container)
        d = self._template_of(name)
        st = self.state(container) or {}
        part = (meta(d).get("labels") or {}).get(PART, "")
        if st.get("state") == "running":
            _, out, _ = self.run("exec", f"deployment/{name}", "-c", part, "--", "cat", path, binary=True)
            return bytes(out or b"")[:most]
        pod = template(d).get("spec") or {}
        claims = {v["name"]: v["persistentVolumeClaim"]["claimName"] for v in pod.get("volumes") or []
                  if v.get("persistentVolumeClaim")}
        for m in (pod.get("containers") or [{}])[0].get("volumeMounts") or []:
            root = str(m.get("mountPath") or "").rstrip("/")
            if m.get("name") in claims and path.startswith(root + "/"):
                rel = path[len(root) + 1:]
                got = self._with_copy(claims[m["name"]], image_of(d), True, lambda p: self.run(
                    "exec", p, "--", "cat", f"/v/{rel}", binary=True)[1])
                return bytes(got or b"")[:most]
        raise KubeFailed(f"{path} is in no claim of {name}")

