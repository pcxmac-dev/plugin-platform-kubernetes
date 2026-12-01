"""Kubernetes' mapping of the one "run a service" interface (0.3.0, on liminal-libs 1.93.0's ContainerHost; the design's
§4.3 and SERVICE-INTERFACE §5, with the user's answers of 2026-11-25: "Bare Pods, no restart"; "user has to define these
things before creating instances"): `KubeRuntime`, one context's mechanism, and `Cluster`, what its nodes say.

Nothing of the cluster's is guessed: the namespace, the storage class and each service's claim size are the user's,
set on the plugin's page for each context (since 0.3.1 liminal-libs 1.95.0's settings: kept through the login) before
any plan there. No namespace is ever made, labelled or deleted here: one you name that is not there is made by the
plugin's page alone, on your second confirmation when you set it (the user, 2026-11-25: "When you set it"); one gone
since refuses an install ("set this cluster's namespace on its page again"); one holding objects that are not
Liminal's is refused.

Since 0.3.1 its network is said in the library's words (`network_want`): its pods' range as found, the cluster giving
the addresses, shared by every service, no route; `pull` answers `containers.PULLED_BY_ENGINE` (the kubelet pulls by
digest); a seed asks the image's shell (`ImagePin.has_shell`).

Every object is given with `kubectl apply --server-side --field-manager=liminal --force-conflicts -f -`, its JSON on
standard input (a Secret's value travels there alone, never on a command line), in that namespace. For each part of a
service, named as the interface names a container (`liminal-<owner>-<name>-<part>`):
- a ConfigMap of that name: the part as the interface's container is, kept while it is stopped (its Pod's manifest, its
  Service's and its ports' NetworkPolicy, and the interface's labels as its annotations); renamed to …-previous for a
  rollback, as Docker's container is: since 0.3.5 (liminal-libs 1.111.1; the user, 2026-11-30: "Keep it until
  answered") kept as …-before while its update's new part has not answered, the older …-previous kept beside it until
  then (`KubeRuntime.keeps_before`);
- a bare Pod of that name while it runs, `restartPolicy: Never` (decision 6: nothing restarts it after a crash; a
  crashed Pod stays, its exit code and last lines read for the page), made by Start from the ConfigMap and deleted by
  Stop (given its terminationGracePeriodSeconds), so one Pod at most, the old one always gone before the new one;
  `<ref>@<digest>` with IfNotPresent, a memory limit, a nodeSelector on kubernetes.io/os, readiness on its health port,
  fsGroup from its volume's owner, no service account token and no service links;
- a Service for its ports: a LoadBalancer where the cluster's balancer binds the node's own addresses (Docker Desktop's,
  k3s' ServiceLB), else a NodePort (a port from 30000 to 32767 at the node's address: "differs", decision 12 a);
- a Secret, when it names secrets (a container reads it by `secretKeyRef` alone); a NetworkPolicy letting its ports in.
The Service, the Secret and the ports' NetworkPolicy are the part's, kept while its current or its previous ConfigMap
is. Per volume a PersistentVolumeClaim (ReadWriteOnce, the storage class and the size you set), its PersistentVolume set
to Retain once bound, deleted only by delete_data (the volume set to Delete first, so its files go with it). Per service
a NetworkPolicy (`liminal-<owner>-<name>`): its pods take nothing in but from each other and on their published ports.

A seed, a backup, a restore and a stopped service's readable file go through a throwaway pod of the service's own image
(it needs a shell and tar there: an image pinned without tar can take no seed), run as its volume's owner, deleted at
once. Never a privileged container, a capability, a hostPath, a hostPort, the host's network, PID or IPC namespace, a
service account token, a controller that restarts a pod, or a namespace of its own making.

A backup and a restore are streams (0.3.4; the review of 2026-11-26, F5 and F6): `kubectl exec` with
`--request-timeout=0` (STREAM: no request timeout meant for a read or a change cuts it), its process given BACKUP_S;
the tar written to its file by kubectl itself and read back from its file by kubectl itself (`source`), never held in
this process. A backup is kept only once it is whole (`whole_tar`: every entry's bytes there, the archive's end after
the last), and a restore unpacks the backup beside what the volume holds, checks that it arrived whole, and only then
sets the old aside, moves the new up and deletes the old last (RESTORE).

A restore with no room for both copies is refused, nothing changed (the user's answer D of 2026-11-27, still 0.3.4):
the room on the claim's disk is read in the copy pod (its image's `df -Pk /v`) before anything is unpacked, and a
backup whose data needs more is refused with both numbers; where it cannot be read, that is said ("not known") and the
unpack is tried. A restore that changed nothing of the volume (refused before RESTORE's swap, or before RESTORE ran)
raises liminal-libs 1.111.0's containers.Unchanged, so that a Roll back… starts again what it stopped (the user:
"Restore first, swap after"); a library before it is given KubeFailed, as before."""
from __future__ import annotations

import json
import re
import shlex
import tarfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping

from liminal_libs.instances import Refusal
from liminal_libs.machines import containers as C
from liminal_libs.machines.containerhost import Create, Runtime
from liminal_libs.machines.containers import Aspect, Fit, ImagePin, ServiceSpec

from .kubectl import log_lines

MANAGER = "liminal"  # the server-side apply's field manager
READ = "--request-timeout=15s"
CHANGE = "--request-timeout=60s"
# 0.3.4: a backup's and a restore's `kubectl exec` is one stream that runs as long as the claim is large: no request
# timeout (kubectl: "a value of zero means don't timeout requests"); its process's own timeout, BACKUP_S, bounds it
STREAM = "--request-timeout=0"
READ_S, CHANGE_S, WAIT_S, BACKUP_S = 60.0, 300.0, 300, 3600.0
COPY_S = int(BACKUP_S) + WAIT_S + 60  # a throwaway copy pod lives this long at most: longer than the step it serves
BLOCK = 512  # a tar's block
AS_IT_WAS = 3  # RESTORE's exit code when it refused before its swap: nothing of the volume changed
STAGE = ".liminal-restore"  # where a backup is unpacked inside its volume, beside what the volume holds
ASIDE = ".liminal-old"  # where what the volume held is set aside (renamed) while the backup is moved up
# A restore, inside the throwaway pod, the tar on its standard input, the backup's last entry as $1. Nothing the volume
# holds is touched before the backup is unpacked whole beside it (tar ended well, and its last entry is there: a stream
# cut between two entries ends well too); then the old is set aside by renames, the new moved up, and the old deleted
# last, so that the long delete comes after the data is in place. Every failure before the swap leaves the volume as it
# was and says so (exit AS_IT_WAS); one inside it says where each half is. What a backup took along of an earlier
# restore's leftovers (its staging folder, what it set aside) is dropped from it only after the look for its last entry,
# which may be one of them: tar writes a folder in its own order.
RESTORE = "\n".join((
    f"s=/v/{STAGE}",
    # a name of its own for what is set aside: one left by a restore that was cut is the volume's, set aside with the rest
    f'n=0; while [ -e "/v/{ASIDE}.$n" ] || [ -L "/v/{ASIDE}.$n" ]; do n=$((n+1)); done',
    f"o=/v/{ASIDE}.$n",
    f'fail() {{ rm -rf "$s"; echo "$1: the volume was left as it was" >&2; exit {AS_IT_WAS}; }}',
    'rm -rf "$s" && mkdir "$s" || fail "its staging folder could not be made"',
    'tar -C "$s" -xf - || fail "the backup could not be unpacked beside what the volume holds (it was cut on its way, '
    'or there is no room for both)"',
    '[ -e "$s/$1" ] || [ -L "$s/$1" ] || fail "the backup did not arrive whole (its last entry is missing)"',
    f'rm -rf "$s/{STAGE}" "$s"/{ASIDE}.*',
    'chmod u+rwx "$s" && mkdir "$o" || fail "its folders could not be made ready for the swap"',
    # as it was only once all it set aside is back (0.3.4, answer D: a Roll back… then starts the service on it again)
    'back() { find "$o" -mindepth 1 -maxdepth 1 -exec mv {} /v/ \\; ; rmdir "$o" || { echo "$1, and not all of it could '
    'be put back: what was not is in $o, and the backup is whole in $s" >&2; exit 1; }; fail "$1"; }',
    f'find /v -mindepth 1 -maxdepth 1 ! -name {STAGE} ! -name "{ASIDE}.$n" -exec mv {{}} "$o"/ \\;',
    f'[ -z "$(find /v -mindepth 1 -maxdepth 1 ! -name {STAGE} ! -name "{ASIDE}.$n" | head -n 1)" ] || '
    'back "what the volume holds could not be set aside"',
    'find "$s" -mindepth 1 -maxdepth 1 -exec mv {} /v/ \\;',
    'rmdir "$s" || { echo "the backup is whole in $s and what the volume held is in $o, but not all of the backup '
    'could be moved up" >&2; exit 1; }',
    'rm -rf "$o" || echo "the backup is back; what the volume held before could not all be deleted: it is in $o" >&2',
))
MANAGED = ("app.kubernetes.io/managed-by", "liminal")
KIND, SERVICE, PART = "liminal/kind", "liminal/service", "liminal/part"
SUBNET = "liminal.k8s/held-subnet"  # what the firewall handed out (its pods take the cluster's own addresses)
LOOPBACK = ("127.0.0.1", "localhost", "::1", "[::1]", "kubernetes.docker.internal")
SUFFIX = "-previous"
BEFORE = "-before"  # 0.3.5: the part an update set aside, until its new one has answered (containers.before_name)
KEPT = (SUFFIX, BEFORE)  # the ends of a kept part's name: read as the previous one, never started
SIZE = re.compile(r"^[1-9][0-9]{0,5}(Mi|Gi|Ti)$")  # a claim's size, as you set it
# what every namespace holds of its own: not counted as another's objects
OWN_OF_EVERY_NAMESPACE = {("ConfigMap", "kube-root-ca.crt")}
ANOTHERS = "pods,deployments,statefulsets,daemonsets,jobs,services,configmaps,secrets,persistentvolumeclaims,networkpolicies"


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
    """A container's name as (its part's name, whether it names one kept for a rollback: its …-previous, or since
    0.3.5 its …-before, the one an update set aside until its new one has answered)."""
    for end in KEPT:
        if container.endswith(end):
            return container[:-len(end)], True
    return container, False


def meta(obj: Mapping) -> dict:
    return dict((obj or {}).get("metadata") or {})


def annotations(obj: Mapping) -> dict:
    return dict(meta(obj).get("annotations") or {})


def is_liminal(obj: Mapping) -> bool:
    return (meta(obj).get("labels") or {}).get(MANAGED[0]) == MANAGED[1]


def host_of(server: str) -> str:
    """A kubeconfig server's host: https://127.0.0.1:6443 as 127.0.0.1."""
    rest = str(server or "").split("://", 1)[-1].split("/", 1)[0]
    if rest.startswith("["):
        return rest.split("]", 1)[0] + "]"
    return rest.rsplit(":", 1)[0] if rest.count(":") == 1 else rest


def is_here(server: str) -> bool:
    h = host_of(server).lower()
    return h in LOOPBACK or h.startswith("127.")


class Seen(tuple):
    """What `whole_tar` read of a tar: (its size, its last entry's name), and beside them `holds`, the bytes its files
    hold (what unpacking it needs, before what a filesystem adds; the room a restore looks for)."""

    holds: int = 0


def whole_tar(path, opener=open) -> Seen:
    """A tar file as it sits on this machine, read at its headers alone (never an entry's bytes; one header kept at a
    time, whatever the archive's length): (its size, its last entry's name) once it is whole: every entry's bytes are
    there, and after the last entry come the two empty blocks that end an archive. KubeFailed, in words, for one that
    is cut short, empty or no tar: a backup that is not whole is never kept, and never put back (0.3.4). The name is
    "" when the last entry's cannot be said on a command line as it is (bytes that are no UTF-8, a line break): the
    entry before it then. `opener(path, "rb")`: `open` unless given (a test counts what is read). Its `holds`: the
    bytes its files hold (answer D: the room its restore needs beside what the volume holds)."""
    p = Path(path)
    try:
        size = p.stat().st_size
    except OSError:
        raise KubeFailed(f"{p.name} is not there") from None
    if size < 2 * BLOCK or size % BLOCK:
        raise KubeFailed(f"{p.name} is not a whole tar ({size:,} bytes): it was cut short")
    last, holds = "", 0
    try:
        with opener(p, "rb") as raw:
            with tarfile.open(fileobj=raw, mode="r:") as tar:
                while True:
                    member = tar.next()
                    if member is None:
                        break
                    tar.members.clear()  # nothing kept of what was read
                    if member.isfile():
                        holds += max(0, int(member.size))
                    name = str(member.name)
                    try:
                        name.encode("utf-8")
                        plain = name.isprintable()
                    except UnicodeError:
                        plain = False
                    if plain:
                        last = name
                end = tar.offset
            raw.seek(end)
            tail = raw.read(2 * BLOCK)
    except (tarfile.TarError, EOFError, OSError, ValueError) as e:
        raise KubeFailed(f"{p.name} is not a whole tar ({e}): it was cut short, or is no tar") from None
    if len(tail) < 2 * BLOCK or tail.strip(b"\0"):
        raise KubeFailed(f"{p.name} is not a whole tar: it ends after an entry, without the end of an archive (cut short)")
    seen = Seen((size, last))
    seen.holds = holds
    return seen


def unchanged(words: str) -> Exception:
    """A restore refused, or failed, with nothing of the volume changed: liminal-libs 1.111.0's containers.Unchanged, so
    that a Roll back… starts again what it stopped; KubeFailed on a library before it, as before."""
    kind = getattr(C, "Unchanged", None)
    return kind(words) if kind is not None else KubeFailed(words)


def room_in(df: str) -> int | None:
    """The bytes free on the disk `df -Pk` describes (its last line's fourth column, in KiB); None when it is no such
    answer."""
    rows = [r.split() for r in str(df or "").splitlines() if r.strip()]
    try:
        return int(rows[-1][-3]) * 1024 if len(rows) >= 2 and len(rows[-1]) >= 6 else None
    except (ValueError, IndexError):
        return None


def others_in(items: list) -> list[str]:
    """What of a namespace is not Liminal's (kind/name), leaving out what every namespace holds of its own."""
    out = []
    for o in items:
        kind, name = str(o.get("kind") or ""), str(meta(o).get("name") or "")
        if is_liminal(o) or (kind, name) in OWN_OF_EVERY_NAMESPACE:
            continue
        if kind == "Secret" and o.get("type") == "kubernetes.io/service-account-token":
            continue
        out.append(f"{kind.lower()}/{name}")
    return out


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


@dataclass(frozen=True)
class Settings:
    """What the user set for a context on the plugin's page (kept through the login): the namespace, the storage class,
    each service's claim size ({sid: "20Gi"}). Nothing of these is guessed."""

    namespace: str = ""
    storage_class: str = ""
    sizes: Mapping = field(default_factory=dict)

    def missing(self) -> str:
        """What a plan on this context still waits for, in words ("" when nothing)."""
        if not self.namespace:
            return "set this cluster's namespace on its page first"
        if not self.storage_class:
            return "set this cluster's storage class on its page first"
        return ""


# -- the runtime ---------------------------------------------------------------------------------------------------------
class KubeRuntime(Runtime):
    """One context's mechanism. `call(*args, timeout=, stdin=, binary=, out=) -> (code, out, err)` runs kubectl (its
    Kubectl.call); `cluster` what its nodes said; `settings` what you set for it; `wsl` its distribution (the words for
    your network)."""

    mechanism = "kubernetes"

    def keeps_before(self) -> bool:
        """0.3.5 (liminal-libs 1.111.1; the user, 2026-11-30: "Keep it until answered"): a part's ConfigMap is renamed
        whatever its state (it is the part's record: only the current one has a Pod), and its name is the cluster's own,
        kept through any restart of the platform. So an update sets the current part aside as …-before until its new
        one has answered, and the older …-previous stays beside it until then: an update that fails keeps it to go back
        to. Before it the part was …-previous at once, and the older one was deleted before the swap."""
        return True

    def __init__(self, call: Callable, context: str, cluster: Cluster, settings: Settings, *, wsl: str = "",
                 where_data: str = ""):
        if settings.missing():
            raise Refusal(f"{context}: {settings.missing()}")
        self._call, self.context, self.cluster, self.settings = call, context, cluster, settings
        self.namespace = settings.namespace
        self.wsl, self.where_data = wsl, where_data
        self._services: list | None = None

    # -- kubectl -------------------------------------------------------------------------------------------------------
    def run(self, *args, ns: bool = True, change: bool = False, timeout: float = READ_S, check: bool = True,
            stdin: bytes | None = None, binary: bool = False, out: str | None = None, request: str | None = None,
            source: str | None = None):
        """kubectl with `args` in this context and namespace. Its request timeout is a read's or a change's unless
        `request` says another (STREAM: a backup's or a restore's stream, bounded by `timeout`, its process's, alone).
        `source` (0.3.4): a file whose bytes are its standard input, read by kubectl itself: never held here."""
        argv = [f"--context={self.context}", request or (CHANGE if change else READ),
                *(("-n", self.namespace) if ns else ()), *map(str, args)]
        fed = {"source": source} if source is not None else {}  # named only when given: an older runner takes none
        code, stdout, stderr = self._call(*argv, timeout=timeout, stdin=stdin, binary=binary, out=out, **fed)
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

    def _items(self, kinds: str, sel: str = "", ns: bool = True) -> list[dict]:
        args = ("get", kinds, *(("-l", sel) if sel else ()))
        return [i for i in self._json(*args, ns=ns).get("items") or [] if isinstance(i, dict)]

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

    def _delete(self, *targets: str) -> None:
        if targets:
            self.run("delete", *targets, "--ignore-not-found", change=True, timeout=CHANGE_S)
            self._services = None

    def _meta(self, name: str, sid: str, kind: str, part: str = "", ann: Mapping | None = None) -> dict:
        return {"name": name, "namespace": self.namespace, "labels": klabels(sid, kind, part),
                "annotations": dict(ann or {"liminal.service": sid})}

    # -- the namespace you set: never made by a plan, never another's ---------------------------------------------------
    def namespace_there(self) -> bool:
        """Whether the namespace you set is on the cluster now."""
        return self._get("namespace", self.namespace, ns=False) is not None

    def namespace_words(self) -> str:
        """Why the namespace you set cannot take a service now ("" when it can): it is not there (gone since you set
        it: the page makes it again when you set it again), or it holds objects that are not Liminal's (refused, never
        shared: the stricter of the two paths)."""
        if not self.namespace_there():
            return (f"the namespace {self.namespace} is not there: set this cluster's namespace on its page again (it is "
                    "made there, on your second confirmation)")
        others = others_in(self._items(ANOTHERS))
        if others:
            return (f"the namespace {self.namespace} holds what is not Liminal's ({', '.join(others[:4])}"
                    + (f" and {len(others) - 4} more" if len(others) > 4 else "") + "): a service is never put beside "
                    "another's objects; name one of its own on this cluster's page")
        return ""

    # -- what it reads -------------------------------------------------------------------------------------------------
    def fit(self, spec: ServiceSpec | None) -> Fit:
        c = self.cluster
        aspects: dict[str, Aspect] = {}
        if spec is not None:
            ns = self.namespace_words()
            if ns:
                aspects["namespace"] = Aspect("cannot", ns)
            if spec.volumes() and not SIZE.match(str(self.settings.sizes.get(spec.sid) or "")):
                aspects["volumes"] = Aspect("cannot", f"set the claim size of {spec.sid} for {self.context} on its "
                                                      "page first")
            for p in spec.parts:
                if p.image.system != "linux" or c.system != "linux":
                    aspects["image"] = Aspect("cannot", "this cluster's nodes run Linux images alone")
                elif not any(x.split("/")[1] == c.arch for x in p.image.platforms):
                    aspects["image"] = Aspect("cannot", f"{p.image.ref} is not published for {c.arch}")
                if p.seeds and not p.image.has_shell:  # 0.3.1: its shell, or its tar where that is not said
                    aspects["seeds"] = Aspect("cannot", f"{p.image.ref} is pinned without a shell: a seed is written by "
                                                        "a pod of its own image, which needs one")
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
            aspects.setdefault("volumes", Aspect("exact", f"claims of the storage class {self.settings.storage_class} "
                                                          f"({self.settings.sizes.get(spec.sid)} each, ReadWriteOnce), "
                                                          f"kept (Retain), {self.where_data}"))
            aspects["lifecycle"] = Aspect("exact", "a bare Pod, restartPolicy Never: nothing restarts it after a crash "
                                                   "(it stays down, its exit and last lines on the page)")
            aspects["network"] = Aspect("differs", "its pods take the cluster's own addresses ("
                                                   + (", ".join(c.pod_cidrs) or "its pod range")
                                                   + "), which the firewall reserves as they are (it hands out none, "
                                                     "routes none); a NetworkPolicy keeps other pods out where the "
                                                     "cluster's network enforces it")
        return Fit.judged(aspects)

    def _parts(self) -> tuple[list[dict], dict[str, dict]]:
        """Liminal's parts (their ConfigMaps) and the Pods by name."""
        items = self._items("configmaps,pods", selector(kind="service"))
        return ([i for i in items if i.get("kind") == "ConfigMap"],
                {str(meta(i).get("name")): i for i in items if i.get("kind") == "Pod"})

    @staticmethod
    def _manifest(cm: Mapping, key: str = "pod") -> dict:
        try:
            return json.loads(((cm or {}).get("data") or {}).get(key) or "null") or {}
        except ValueError:
            return {}

    def _image(self, cm: Mapping) -> str:
        cs = (self._manifest(cm).get("spec") or {}).get("containers") or [{}]
        return str(cs[0].get("image") or "")

    def _row(self, cm: Mapping, pod: Mapping | None) -> dict:
        """A part as the interface reads a container: no Pod (stopped) is "exited" 0; a Pod running "running" (healthy
        once ready); waiting or pulling "restarting"; ended (it is never restarted) "exited" with its exit code."""
        name = str(meta(cm).get("name") or "")
        ann = annotations(cm)
        image = self._image(cm)
        state, exit_, health, since = "exited", 0, "", ""
        if pod is not None and not meta(pod).get("deletionTimestamp"):
            st = pod.get("status") or {}
            since = str(st.get("startTime") or "")
            cs = (st.get("containerStatuses") or [{}])[0]
            now = cs.get("state") or {}
            phase = st.get("phase")
            if phase in ("Succeeded", "Failed") or "terminated" in now:
                state, exit_ = "exited", (now.get("terminated") or {}).get("exitCode", 1 if phase == "Failed" else 0)
            elif phase == "Running" and "running" in now:
                state, health, exit_ = "running", "healthy" if cs.get("ready") else "starting", None
            else:
                state, exit_ = "restarting", (now.get("waiting") or {}).get("reason")
        _, previous = split(name)
        return {"name": ann.get("liminal.part", ""), "container": name, "role": "previous" if previous else "current",
                "state": state, "exit": exit_, "health": health, "image": image.split("@", 1)[0],
                "digest": image.split("@", 1)[1] if "@" in image else "", "since": since,
                # liminal-libs 1.111.0 (the user, 2026-11-30: "Label with its backup"): the backup its update made, an
                # annotation as every label (containers.BACKUP_LABEL), carried by rename: what a Roll back… puts back
                "backup": ann.get("liminal.backup", "")}

    def hosted(self) -> list[dict]:
        by: dict[str, dict] = {}
        maps, pods = self._parts()
        for cm in sorted(maps, key=lambda m: str(meta(m).get("name"))):
            ann, name = annotations(cm), str(meta(cm).get("name") or "")
            sid = ann.get("liminal.service", "")
            if not sid:
                continue
            row = by.setdefault(sid, {"sid": sid, "parts": [], "spec": None, "spec_sha": "", "platform": "",
                                      "lifecycle": "page", "made": ""})
            part = self._row(cm, None if split(name)[1] else pods.get(name))
            row["parts"].append(part)
            if part["role"] == "current" or row["spec"] is None:
                try:
                    row["spec"] = json.loads(ann.get("liminal.spec") or "null")
                except ValueError:
                    row["spec"] = None
                row.update({"spec_sha": ann.get("liminal.spec-sha", ""), "platform": ann.get("liminal.platform", ""),
                            "lifecycle": ann.get("liminal.lifecycle", "page"), "made": ann.get("liminal.made", "")})
        return list(by.values())

    def volumes(self) -> list[dict]:
        claims = self._items("persistentvolumeclaims", selector(kind="volume"))
        users: dict[str, list[str]] = {}
        for cm in self._parts()[0]:
            for v in (self._manifest(cm).get("spec") or {}).get("volumes") or []:
                claim = (v.get("persistentVolumeClaim") or {}).get("claimName")
                if claim:
                    users.setdefault(str(claim), []).append(str(meta(cm).get("name") or ""))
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
        return {"images": images, "containers": containers, "volumes": volumes, "networks": sorted(nets),
                "namespace": self.namespace, "storage_class": self.settings.storage_class,
                "size": str(self.settings.sizes.get(sid) or "")}

    def network_want(self, spec: ServiceSpec | None, sid: str) -> dict:
        """0.3.1 (liminal-libs 1.95.0, N27 a): its pods take the cluster's own addresses: the pods' range as found
        (the first IPv4 one its nodes say), the cluster giving the addresses, shared by every service, no route. Nothing
        said while its nodes say no range (the firewall's own way)."""
        found = next((x for x in self.cluster.pod_cidrs if ":" not in str(x)), "")
        if not found:
            return {}
        return {"found": str(found), "assigns": "kubernetes", "shared": True, "route": False}

    def has_image(self, pin: ImagePin) -> bool:
        return any(n.endswith("@" + pin.digest) for n in self.cluster.images)

    def state(self, container: str) -> dict | None:
        cm = self._get("configmap", container)
        if cm is None or not is_liminal(cm):
            return None
        pod = None if split(container)[1] else self._get("pod", container)
        return self._row(cm, pod)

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
            self._services = self._items("services", selector(kind="port"))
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
        answer with that digest's content alone. 0.3.1: said so in the library's word (containers.PULLED_BY_ENGINE),
        never as a digest checked here; 0.3.2: an update's too (liminal-libs 1.97.0 takes it there, P1)."""
        return C.PULLED_BY_ENGINE

    def make_volume(self, name: str, labels: Mapping) -> bool:
        found = self._get("persistentvolumeclaim", name)
        sid = str(labels.get("liminal.service") or "")
        if found is not None:
            if annotations(found).get("liminal.service") != sid:
                raise Refusal(f"a claim named {name} is there and is not {sid}'s: nothing is made over it")
            return False
        size = str(self.settings.sizes.get(sid) or "")
        if not SIZE.match(size):
            raise Refusal(f"set the claim size of {sid} for {self.context} on its page first")
        self.apply([{"apiVersion": "v1", "kind": "PersistentVolumeClaim",
                     "metadata": self._meta(name, sid, "volume", ann=labelled(labels)),
                     "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": self.settings.storage_class,
                              "resources": {"requests": {"storage": size}}}}])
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
        self.apply([{"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                     "metadata": self._meta(name, sid, "segment", ann=ann),
                     "spec": {"podSelector": own, "policyTypes": ["Ingress"],
                              "ingress": [{"from": [{"podSelector": own}]}]}}])
        return True

    def _pod(self, c: Create, sid: str, ann: Mapping) -> dict:
        part = c.part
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
        spec = {"restartPolicy": "Never", "automountServiceAccountToken": False, "enableServiceLinks": False,
                "terminationGracePeriodSeconds": int(part.stop_s), "nodeSelector": {"kubernetes.io/os": "linux"},
                "hostname": c.hostname or part.name, "containers": [container], "volumes": volumes}
        owner = next((v.owner for v in part.volumes if v.owner is not None), None)
        if owner is not None:
            spec["securityContext"] = {"fsGroup": int(owner)}
        return {"apiVersion": "v1", "kind": "Pod", "metadata": self._meta(c.name, sid, "service", part.name, ann),
                "spec": spec}

    def create(self, c: Create) -> None:
        """The part made, not started: its ConfigMap (the Pod's, Service's and ports' policy's manifests), its Secret,
        Service and policy. No Pod yet: Start makes it."""
        sid = str(c.labels.get("liminal.service") or "")
        was = self._get("configmap", c.name)
        if was is not None:
            raise KubeFailed(f'configmaps "{c.name}" already exists')
        ann = labelled(c.labels)
        sel = {SERVICE: flat(sid), PART: c.part.name}
        service = policy = None
        if c.ports:
            service = {"apiVersion": "v1", "kind": "Service", "metadata": self._meta(c.name, sid, "port", c.part.name),
                       "spec": {"type": "NodePort" if self.cluster.balancer == "none" else "LoadBalancer",
                                "selector": sel,
                                "ports": [{"name": p.name, "port": p.host, "targetPort": p.container,
                                           "protocol": p.protocol.upper()} for p in c.ports]}}
            policy = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                      "metadata": self._meta(c.name, sid, "port", c.part.name),
                      "spec": {"podSelector": {"matchLabels": sel}, "policyTypes": ["Ingress"],
                               "ingress": [{"ports": [{"port": p.container, "protocol": p.protocol.upper()}
                                                      for p in c.ports]}]}}
        items = []
        if c.secret_env:
            items.append({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                          "metadata": self._meta(c.name, sid, "port", c.part.name),
                          "stringData": {k: str(v) for k, v in c.secret_env.items()}})
        items += [x for x in (service, policy) if x]
        items.append({"apiVersion": "v1", "kind": "ConfigMap", "metadata": self._meta(c.name, sid, "service",
                                                                                      c.part.name, ann),
                      "data": {"pod": json.dumps(self._pod(c, sid, ann), sort_keys=True),
                               "service": json.dumps(service, sort_keys=True) if service else "",
                               "policy": json.dumps(policy, sort_keys=True) if policy else ""}})
        self.apply(items)

    def _part(self, name: str) -> dict:
        cm = self._get("configmap", name)
        if cm is None or not is_liminal(cm):
            raise KubeFailed(f'configmaps "{name}" not found')
        return cm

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
                "metadata": {"name": name, "namespace": self.namespace,
                             "labels": klabels(sid, kind) if sid else {MANAGED[0]: MANAGED[1], KIND: kind}},
                "spec": spec}

    def _drop_pod(self, name: str) -> None:
        self.run("delete", "pod", name, "--ignore-not-found", change=True, timeout=CHANGE_S, check=False)

    def _mounts(self, cm: Mapping, ro: bool = False) -> list[tuple[str, str, bool]]:
        spec = self._manifest(cm).get("spec") or {}
        claims = {v["name"]: v["persistentVolumeClaim"]["claimName"] for v in spec.get("volumes") or []
                  if v.get("persistentVolumeClaim")}
        return [(claims[m["name"]], m["mountPath"], ro) for m in (spec.get("containers") or [{}])[0].get(
            "volumeMounts") or [] if m.get("name") in claims]

    def seed(self, container: str, seeds, line) -> None:
        """Each (path inside the container, seed, the volume's owner uid or None) written by a pod of the service's own
        image, run as that owner, from a ConfigMap, never over a file already there; both deleted after."""
        cm = self._part(container)
        sid = annotations(cm).get("liminal.service", "")
        data, script = {}, ["set -e"]
        for i, (path, s, _owner) in enumerate(seeds):
            key = f"s{i}"
            data[key] = s.text
            dst = shlex.quote(path)
            folder = shlex.quote(path.rsplit("/", 1)[0] or "/")
            script.append(f"if [ ! -e {dst} ]; then mkdir -p {folder} && cp /liminal-seeds/{key} {dst} && "
                          f"chmod {s.mode:o} {dst}; fi")
        owner = next((o for _, _, o in seeds if o is not None), None)
        name, seeds_map = f"{container}-seed", f"{container}-seeds"
        config = {"apiVersion": "v1", "kind": "ConfigMap",
                  "metadata": {"name": seeds_map, "namespace": self.namespace, "labels": klabels(sid, "seed")},
                  "data": data}
        volume = {"name": "liminal-seeds", "configMap": {"name": seeds_map}}
        try:
            self.apply([config, self._copy_pod(name, self._image(cm), self._mounts(cm), owner,
                                               ["sh", "-c", "\n".join(script)], "seed", sid,
                                               extra_volumes=(("liminal-seeds", "/liminal-seeds", volume),))])
            self.run("wait", "--for=jsonpath={.status.phase}=Succeeded", f"pod/{name}", f"--timeout={WAIT_S}s",
                     change=True, timeout=WAIT_S + 30)
            line(f"{len(seeds)} seed{'s' if len(seeds) != 1 else ''} written by {name}")
        finally:
            self._drop_pod(name)
            self.run("delete", "configmap", seeds_map, "--ignore-not-found", change=True, timeout=CHANGE_S, check=False)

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
        """Its Pod made from its ConfigMap (one that ended before is deleted first: never two), with its Service and
        its ports' policy; then each of its claims waited for until bound and its volume set to Retain."""
        name, previous = split(container)
        if previous:
            raise Refusal(f"{container} is kept for a rollback: it is named back before it starts")
        cm = self._part(name)
        if self._get("pod", name) is not None:
            self._drop_pod(name)
        items = [self._manifest(cm, k) for k in ("service", "policy") if self._manifest(cm, k)]
        self.apply(items + [self._manifest(cm, "pod")])
        for claim, _, _ in self._mounts(cm):
            self.run("wait", "--for=jsonpath={.status.phase}=Bound", f"pvc/{claim}", f"--timeout={WAIT_S}s",
                     change=True, timeout=WAIT_S + 30)
            self._retain(claim)

    def stop(self, container: str, seconds: int) -> None:
        """Its Pod deleted, given `seconds` to end on its own (kubectl waits until it is gone); its ConfigMap stays."""
        name, previous = split(container)
        if previous:
            return
        self.run("delete", "pod", name, f"--grace-period={int(seconds)}", "--ignore-not-found", change=True,
                 timeout=float(seconds) + 60)

    def rename(self, container: str, new: str) -> None:
        """The part kept as …-previous, or named back, as Docker renames a container: its ConfigMap given the new name
        (its Pod's manifest named so), the old one deleted. Its Service, Secret and policy stay the part's. 0.3.5: kept
        as …-before too, and named on from there to …-previous (keeps_before); never from …-previous to …-before."""
        a, was_kept = split(container)
        b, to_kept = split(new)
        on = container.endswith(BEFORE) and new.endswith(SUFFIX)  # 0.3.5: its new one answered
        if a != b or (was_kept == to_kept and not on):
            raise Refusal(f"{container} is renamed to its own …-before or …-previous, on from …-before to …-previous, "
                          f"or back alone, not to {new}")
        cm = self._part(container)
        if self._get("configmap", new) is not None:
            raise KubeFailed(f'configmaps "{new}" already exists')
        pod = self._manifest(cm)
        pod["metadata"]["name"] = b
        moved = {"apiVersion": "v1", "kind": "ConfigMap",
                 "metadata": {"name": new, "namespace": self.namespace, "labels": dict(meta(cm).get("labels") or {}),
                              "annotations": annotations(cm)},
                 "data": {**(cm.get("data") or {}), "pod": json.dumps(pod, sort_keys=True)}}
        self.apply([moved])
        self._delete(f"configmap/{container}")

    def remove(self, container: str) -> None:
        """The part (its Pod and its ConfigMap); never a claim. Its Service, Secret and ports' policy go with the last
        of its current and previous ConfigMaps; and (0.3.1) the service's own NetworkPolicy with its last part: its
        network is said shared (the pods' range), so the base never drops it, and the policy is the service's alone."""
        name, previous = split(container)
        # 0.3.5: the part's other ConfigMaps, …-before among them (an update's three: its new one, …-before, …-previous)
        others = [n for n in (name, name + SUFFIX, name + BEFORE) if n != container]
        cm = self._get("configmap", container)
        sid = annotations(cm).get("liminal.service", "") if cm is not None and is_liminal(cm) else ""
        targets = [f"configmap/{container}"] + ([] if previous else [f"pod/{name}"])
        if all(self._get("configmap", other) is None for other in others):
            targets += [f"service/{name}", f"secret/{name}", f"networkpolicy/{name}"]
        self._delete(*targets)
        if sid and not any(annotations(x).get("liminal.service") == sid
                           for x in self._items("configmaps", selector(kind="service"))):
            self.run("delete", "networkpolicy", C.network_name(sid), "--ignore-not-found", change=True,
                     timeout=CHANGE_S)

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
            self.apply([self._copy_pod(name, image, [(claim, "/v", ro)], self._owner_of(claim), ["sleep", str(COPY_S)],
                                       "copy", sid)])
            self.run("wait", "--for=condition=Ready", f"pod/{name}", f"--timeout={WAIT_S}s", change=True,
                     timeout=WAIT_S + 30)
            return then(name)
        finally:
            self._drop_pod(name)

    def backup(self, volume: str, pinned: str, into: Path, line, cancelled) -> int:
        """The claim's files as one tar, through its own image's tar in a throwaway pod (`kubectl exec`), written to
        `into` by kubectl itself. 0.3.4 (the review of 2026-11-26, F6): its stream carries no request timeout (it ran
        under a read's 15 s) and has BACKUP_S as its process's; and the tar is kept only once it is whole (`whole_tar`:
        a stream cut short that kubectl ended well on was kept as the backup). One that is not is deleted and the
        backup fails, in words, before anything of the service is touched."""
        try:
            self._with_copy(volume, pinned, True, lambda pod: self.run(
                "exec", pod, "--", "tar", "-C", "/v", "-cf", "-", ".", request=STREAM, timeout=BACKUP_S, binary=True,
                out=str(into)))
            size = whole_tar(into)[0]
        except Exception:
            try:
                Path(into).unlink()
            except OSError:
                pass
            raise
        return size

    def restore(self, volume: str, pinned: str, source: Path, line, cancelled) -> int:
        """The claim's files put back from the tar `source`, through its own image's tar in a throwaway pod. 0.3.4 (the
        review of 2026-11-26, F5): the tar is checked whole on this machine before the cluster is asked anything; it is
        read by kubectl itself from its file (it was read whole into this process, and held again by its pipe); its
        stream carries no request timeout and has BACKUP_S as its process's; and the volume is no longer emptied
        first: RESTORE unpacks the backup beside what the volume holds and swaps only once it is whole there. The
        volume's own folder keeps its mode and owner: its entries are what is put back.

        Answer D (the user, 2026-11-27, of a restore with no room for both copies: "refused, nothing changed"): the
        room on the claim's disk is read in the copy pod first (`df -Pk /v`), and a backup whose files need more is
        refused, nothing unpacked, with both numbers and what more is needed; one that cannot be read is said (not
        known) and the unpack tried: no room there ends it as it was. Whatever fails before RESTORE's swap (the copy
        pod, the room, the unpack, the backup not arriving whole) raises `unchanged`."""
        try:
            seen = whole_tar(source)
        except KubeFailed as e:
            raise unchanged(str(e)) from None  # refused before the cluster is asked anything
        size, last = seen
        began: list[bool] = []
        short: list[int] = []  # the room read, where it is less than the backup's data needs

        def put_back(pod: str):
            try:
                code, out, _ = self.run("exec", pod, "--", "df", "-Pk", "/v", timeout=READ_S, check=False)
                room = room_in(out) if code == 0 else None
            except Exception:  # noqa: BLE001 - not read: not known
                room = None
            if room is None:
                line(f"{volume}: the room on the disk that holds it could not be read (its image's df did not say): not "
                     f"known; its backup ({seen.holds:,} bytes of data) is unpacked all the same, and the volume is left "
                     "as it was if there is no room for both")
            elif room < seen.holds:
                short.append(room)
                return None  # refused below, nothing unpacked; its copy pod is deleted first
            began.append(True)
            return self.run("exec", "-i", pod, "--", "sh", "-c", RESTORE, "sh", last, request=STREAM,
                            timeout=BACKUP_S, source=str(source), check=False)

        try:
            got = self._with_copy(volume, pinned, False, put_back)
        except Exception as e:
            if began:
                raise
            raise unchanged(f"{e}: nothing of {volume} is changed") from None  # its copy pod never came to it
        if short:
            raise unchanged(f"there is no room for {volume}'s backup beside what it holds: its data needs "
                            f"{seen.holds:,} bytes and {short[0]:,} are free on the disk that holds it "
                            f"({seen.holds - short[0]:,} more are needed): nothing of {volume} is changed. Make room "
                            "there, then ask again")
        code, _, said = got
        words = [w.strip()[:300] for w in str(said or "").splitlines() if w.strip()]
        if code != 0:  # tar's own reason, then what the script said of the volume
            why = "; ".join(words[-2:]) if words else f"the restore of {volume} failed ({code})"
            raise unchanged(why) if code == AS_IT_WAS else KubeFailed(why)
        for w in words:  # what its pod said while it ended well: what is left of the old, if anything
            line(w)
        return size

    def logs(self, container: str, lines: int) -> list[str]:
        """Its Pod's last lines, running or ended (a crashed one stays, so its last words are read); none once it was
        stopped (its Pod deleted)."""
        name, _ = split(container)
        cm = self._get("configmap", name)
        if cm is None:
            return []
        part = annotations(cm).get("liminal.part", "")
        code, out, _ = self.run("logs", f"pod/{name}", "-c", part, "--tail", str(int(lines)), "--timestamps",
                                check=False)
        if code != 0:
            return [f"no pod of {name} now: a stopped service's log goes with its pod"]
        return log_lines(str(out or ""))

    def read(self, container: str, path: str, most: int) -> bytes:
        name, _ = split(container)
        cm = self._part(name)
        st = self.state(container) or {}
        part = annotations(cm).get("liminal.part", "")
        if st.get("state") == "running":
            _, out, _ = self.run("exec", f"pod/{name}", "-c", part, "--", "cat", path, binary=True)
            return bytes(out or b"")[:most]
        for claim, root, _ in self._mounts(cm):
            root = root.rstrip("/")
            if path.startswith(root + "/"):
                rel = path[len(root) + 1:]
                got = self._with_copy(claim, self._image(cm), True, lambda p: self.run(
                    "exec", p, "--", "cat", f"/v/{rel}", binary=True)[1])
                return bytes(got or b"")[:most]
        raise KubeFailed(f"{path} is in no claim of {name}")
