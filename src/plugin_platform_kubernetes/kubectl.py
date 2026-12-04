"""The Kubernetes plugin's kubectl: where one is (this machine's, on PATH, or one inside a WSL distribution of Liminal's
own, reached as its WSL plugin reaches it), how it is asked (windowless, without this process's standard input, its
output read as UTF-8; inside a distribution through the WSL plugin's own wsl), and what its JSON says in words: a
context's cluster and server, a node's readiness, a pod's phase, readiness and restarts, a deployment's replicas, a
service's ports, an object's age, a log's lines in the order written."""
from __future__ import annotations

import json
import os
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone

from liminal_libs.machines.wsl import WslError
from liminal_libs.proc import no_window

READ_TIMEOUT_S = 30.0  # a command's process at most
LINE_CHARS = 2000  # a log line longer than this is cut
UTF8_WSL = {"WSL_UTF8": "1"}  # wsl's own words in UTF-8 (UTF-16 otherwise)
STAMP = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z ?(.*)$")  # kubectl logs --timestamps
LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")  # a namespace's or a container's name (RFC 1123 label)
SUBDOMAIN = re.compile(r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$")  # a pod's or a deployment's name (RFC 1123 subdomain)


class KubeError(Exception):
    """kubectl refused or failed, in its own words."""


def text(raw) -> str:
    """A command's output as text: UTF-8 (a pod's log may hold any bytes: replaced, never raised), or UTF-16 for wsl's
    own words when it does not honor WSL_UTF8 (a NUL after every letter)."""
    if isinstance(raw, str):
        return raw
    raw = raw or b""
    if len(raw) >= 2 and raw[1:2] == b"\x00" and raw.count(b"\x00") * 3 >= len(raw):
        return raw.decode("utf-16-le", "replace").replace("﻿", "")
    return raw.decode("utf-8", "replace")


def program(path) -> str:
    """A program by its name: C:/bin/kubectl.exe as kubectl."""
    name = os.path.basename(str(path))
    return name[:-4] if name.lower().endswith(".exe") else name


def run(args, timeout: float) -> tuple[int, str, str]:
    """`args` run without a window of its own (the platform has no console: a console child would open a Windows
    Terminal window that stays) and without this process's standard input: (exit code, output, errors)."""
    args = [str(a) for a in args]
    try:
        done = subprocess.run(args, capture_output=True, stdin=subprocess.DEVNULL, timeout=timeout,
                              env={**os.environ, **UTF8_WSL}, **no_window())
    except subprocess.TimeoutExpired:
        raise KubeError(f"{program(args[0])} {' '.join(args[1:4])} took more than {timeout:g} s") from None
    except OSError as e:
        raise KubeError(f"{program(args[0]) if args else 'kubectl'} could not run: {e}") from None
    return done.returncode, text(done.stdout), text(done.stderr)


def _dropped(env: dict) -> dict:
    """A child's environment without Liminal's own variables (LIMINAL_*) and without the pairs the installed plugins
    declare (their keys: on Windows kept as user variables every process inherits), as plugin-platform-docker's."""
    try:
        from liminal_libs.sources.registry import variables

        declared = set(variables() or ())
    except Exception:  # noqa: BLE001 - a registry that cannot say: Liminal's own names still go
        declared = set()
    return {k: v for k, v in env.items() if not k.upper().startswith("LIMINAL_") and k not in declared}


def service_run(args, timeout: float, stdin: bytes | None = None, binary: bool = False, out: str | None = None,
                source: str | None = None):
    """A service's kubectl command (0.3.0, the service runtime's runner), windowless: `stdin` given to it (a manifest's
    JSON, a Secret's value travelling there alone), its output as bytes (`binary`) or written to the file `out` (a
    backup), never this process's standard input. `source` (0.3.4): a file whose bytes are its standard input, opened
    here and read by the command itself (a backup put back: none of it is held in this process, whatever its size).
    Liminal's own variables and every plugin's declared pairs are left out of its environment. (exit code, output,
    errors)."""
    args = [str(a) for a in args]
    environment = _dropped({**os.environ, **UTF8_WSL})
    if source is not None and stdin is not None:
        raise KubeError("a command takes its standard input from bytes or from a file, not both")
    try:
        feeding = open(source, "rb") if source is not None else None
    except OSError as e:
        raise KubeError(f"{os.path.basename(str(source))} could not be read: {e}") from None
    feed = {"stdin": feeding} if feeding is not None else {"input": stdin} if stdin is not None else {"stdin": subprocess.DEVNULL}
    try:
        if out:
            with open(out, "wb") as sink:
                done = subprocess.run(args, stdout=sink, stderr=subprocess.PIPE, timeout=timeout, env=environment,
                                      **feed, **no_window())
            return done.returncode, b"", text(done.stderr)
        done = subprocess.run(args, capture_output=True, timeout=timeout, env=environment, **feed, **no_window())
    except subprocess.TimeoutExpired:
        raise KubeError(f"{program(args[0])} {' '.join(args[1:4])} took more than {timeout:g} s") from None
    except OSError as e:
        raise KubeError(f"{program(args[0]) if args else 'kubectl'} could not run: {e}") from None
    finally:
        if feeding is not None:
            feeding.close()
    return done.returncode, (done.stdout or b"") if binary else text(done.stdout), text(done.stderr)


@dataclass(frozen=True)
class Kubectl:
    """A kubectl to ask: this machine's (`path`, on PATH) or one inside a WSL distribution of Liminal's own
    (`distribution`, reached through its WSL plugin's wsl: `wsl -d Liminal-Ubuntu --exec kubectl`), its client version.
    `runner(args, timeout) -> (code, out, err)` stands in for this machine's in tests (`run` otherwise)."""

    name: str  # "local" (this machine's), else the WSL plugin's name (wsl-ubuntu)
    where: str  # in words: this machine, Liminal-Ubuntu under WSL 2
    path: str = ""
    distribution: str = ""
    plugin: object = None  # the WSL plugin whose wsl reaches the distribution
    client: str = ""
    runner: object = None
    # (argv, timeout, stdin=, binary=, out=) -> (code, out, err): a service's commands (0.3.0), which take standard input
    # (the manifests' JSON), bytes and a file; set by the plugin (service_run, or a test's stand-in). 0.3.4: and
    # `source=`, a file read as its standard input, named only when a command has one
    service: object = None

    def argv(self, *args: str) -> list[str]:
        """The command line of a service's kubectl command: this machine's kubectl, or the distribution's reached
        through wsl itself (`wsl -d <distribution> --exec kubectl`), since a backup's bytes cross unchanged that way."""
        head = ["wsl", "-d", self.distribution, "--exec", "kubectl"] if self.distribution else [self.path or "kubectl"]
        return [*head, *[str(a) for a in args]]

    def call(self, *args: str, timeout: float = READ_TIMEOUT_S, stdin: bytes | None = None, binary: bool = False,
             out: str | None = None, source: str | None = None) -> tuple:
        """A service's kubectl command with standard input (0.3.0): (exit code, output, errors), never raising on a
        refusal of kubectl's own; KubeError when no service runner was given. `source` (0.3.4): a file read as its
        standard input by the command itself."""
        if self.service is None:
            raise KubeError("this kubectl takes no service command: no service runner was given")
        fed = {"source": source} if source is not None else {}
        return self.service(self.argv(*args), timeout, stdin=stdin, binary=binary, out=out, **fed)

    def run(self, *args: str, timeout: float = READ_TIMEOUT_S) -> str:
        """kubectl's output; KubeError in its own words when it refuses or fails."""
        if self.distribution:
            try:
                return self.plugin.wsl.run(self.distribution, "kubectl", *args, timeout=timeout)
            except WslError as e:
                raise KubeError(str(e).strip() or f"kubectl {' '.join(args[:2])} failed in {self.distribution}") from None
        code, out, err = (self.runner or run)([self.path or "kubectl", *args], timeout)
        if code != 0:
            raise KubeError((err or out or f"kubectl {' '.join(args[:2])} failed ({code})").strip())
        return out

    def json(self, *args: str, timeout: float = READ_TIMEOUT_S) -> dict:
        raw = self.run(*args, timeout=timeout)
        try:
            data = json.loads(raw or "{}")
        except ValueError as e:
            raise KubeError(f"kubectl gave no JSON ({e})") from None
        return data if isinstance(data, dict) else {}


def absent(e: Exception) -> bool:
    """Whether a failure says there is no kubectl there (WSL could not find it to run)."""
    low = str(e).lower()
    return "execvpe(kubectl)" in low or "kubectl: not found" in low or "kubectl: command not found" in low


def words(e: Exception) -> str:
    """kubectl's refusal or failure in words: its last line, said plainly where it is a known one."""
    s = str(e).strip()
    last = s.splitlines()[-1].strip() if s else type(e).__name__
    low = s.lower()
    m = re.search(r"the connection to the server (\S+) was refused", low)
    if m:
        return f"its server {m.group(1)} refuses connections (is the cluster running?)"
    if "context deadline exceeded" in low or "i/o timeout" in low or "timeout awaiting" in low or "client.timeout exceeded" in low:
        return "its server does not answer (is the cluster running? is it reachable from here?)"
    if "no such host" in low:
        return "its server's name is not known here"
    if "unauthorized" in low or "you must be logged in" in low:
        return "its credentials are refused (Unauthorized)"
    if "forbidden" in low:
        return f"forbidden: {last}"
    if "permission denied" in low and ("k3s.yaml" in low or "kubeconfig" in low or ".kube" in low):
        return "its kubeconfig cannot be read (k3s's is root's: copy /etc/rancher/k3s/k3s.yaml to ~/.kube/config)"
    return last


def version_of(data: dict, key: str = "") -> str:
    """A version's gitVersion: kubectl version --client's (`key` clientVersion) or a server's /version."""
    part = data.get(key) if key else data
    return str((part or {}).get("gitVersion") or "") if isinstance(part, dict) else ""


def contexts_of(config: dict) -> list[dict]:
    """The contexts of a kubeconfig as `kubectl config view -o json` gives it (its secrets left out by kubectl): each
    one's name, cluster, server, user, namespace and whether it is the current one."""
    clusters = {str(c.get("name") or ""): (c.get("cluster") or {}) for c in config.get("clusters") or [] if isinstance(c, dict)}
    current = str(config.get("current-context") or "")
    out = []
    for c in config.get("contexts") or []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        ctx = c.get("context") or {}
        cluster = str(ctx.get("cluster") or "")
        out.append({"name": str(c["name"]), "cluster": cluster, "server": str((clusters.get(cluster) or {}).get("server") or ""),
                    "user": str(ctx.get("user") or ""), "namespace": str(ctx.get("namespace") or ""), "current": c["name"] == current})
    return out


def log_stamp(seconds: str, fraction: str | None) -> str:
    """A log line's UTC stamp (its seconds and their fraction) in the logs' form: local time with microseconds and
    its offset (liminal-libs 1.115.0's logs.shown); with an older library, the local time of day as before."""
    try:
        from liminal_libs.logs import shown
    except ImportError:
        shown = None
    if shown is not None:
        try:  # (a library whose shown raised on a stamp before 1970 or of year 1: the time of day instead)
            return shown(f"{seconds}.{(fraction or '').ljust(9, '0')}Z")
        except (OSError, OverflowError, ValueError):
            pass
    try:
        return local_time(datetime.strptime(seconds, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc), "%H:%M:%S")
    except (OSError, OverflowError, ValueError):  # never a whole read lost for one odd stamp: shown as it came
        return f"{seconds}Z"


def local_time(moment: datetime, fmt: str = "%b %d %H:%M") -> str:
    """An aware time at this machine's local time (in UTC where Windows cannot take it there: a time near 1970)."""
    try:
        return moment.astimezone().strftime(fmt)
    except (OSError, OverflowError, ValueError):
        return moment.astimezone(timezone.utc).strftime(fmt) + " UTC"


def moment(value) -> datetime | None:
    """Kubernetes' "2026-11-08T07:10:44Z" as an aware time (None when it is not one)."""
    try:
        return datetime.strptime(str(value or "")[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def age(value, now: float) -> str:
    """How long ago, as kubectl says it: 45s, 13m, 5h, 9d, 2y ("–" when unknown)."""
    t = moment(value)
    if t is None:
        return "–"
    s = max(0, int(now - t.timestamp()))
    for limit, unit, size in ((120, "s", 1), (7200, "m", 60), (172800, "h", 3600), (730 * 86400, "d", 86400)):
        if s < limit:
            return f"{s // size}{unit}"
    return f"{s // (365 * 86400)}y"


def meta(obj: dict) -> dict:
    return obj.get("metadata") or {}


def node_view(n: dict) -> dict:
    """A node: its name, roles, readiness (and why not), kubelet version, internal address, system and runtime."""
    m, st = meta(n), n.get("status") or {}
    ready = next((c for c in st.get("conditions") or [] if c.get("type") == "Ready"), {})
    roles = sorted(k.split("/", 1)[1] for k in (m.get("labels") or {}) if k.startswith("node-role.kubernetes.io/") and k.split("/", 1)[1])
    info = st.get("nodeInfo") or {}
    state = ("Ready" if ready.get("status") == "True" else "NotReady") + (",SchedulingDisabled" if (n.get("spec") or {}).get("unschedulable") else "")
    return {"name": str(m.get("name") or ""), "roles": roles, "ready": ready.get("status") == "True", "state": state,
            "why": "" if ready.get("status") == "True" else str(ready.get("message") or ready.get("reason") or ""),
            "version": str(info.get("kubeletVersion") or ""), "os": str(info.get("osImage") or ""),
            "arch": str(info.get("architecture") or ""), "runtime": str(info.get("containerRuntimeVersion") or ""),
            "address": next((str(a.get("address")) for a in st.get("addresses") or [] if a.get("type") == "InternalIP"), ""),
            "created": m.get("creationTimestamp")}


def pod_view(p: dict) -> dict:
    """A pod: its namespace and name, phase and what kubectl's STATUS would say beneath (a container waiting:
    CrashLoopBackOff; ended: Completed; Terminating), its containers ready of all, restarts, node, containers' names and
    whether a controller (a ReplicaSet, a StatefulSet, a DaemonSet, a Job) owns it."""
    m, spec, st = meta(p), p.get("spec") or {}, p.get("status") or {}
    statuses = st.get("containerStatuses") or []
    states = [c.get("state") or {} for c in statuses]
    reason = (next((s["waiting"].get("reason") for s in states if (s.get("waiting") or {}).get("reason")), "")
              or next((s["terminated"].get("reason") for s in states if (s.get("terminated") or {}).get("reason")), "")
              or str(st.get("reason") or ""))
    if m.get("deletionTimestamp"):
        reason = "Terminating"
    containers = [str(c.get("name") or "") for c in spec.get("containers") or []]
    return {"namespace": str(m.get("namespace") or ""), "name": str(m.get("name") or ""), "phase": str(st.get("phase") or "Unknown"),
            "reason": reason, "ready": sum(1 for c in statuses if c.get("ready")), "total": len(containers) or len(statuses),
            "restarts": sum(int(c.get("restartCount") or 0) for c in statuses), "node": str(spec.get("nodeName") or ""),
            "containers": containers, "owned": any(o.get("controller") for o in m.get("ownerReferences") or []),
            "created": m.get("creationTimestamp")}


def deployment_view(d: dict) -> dict:
    """A deployment: its namespace and name, replicas wanted (1 when its spec says none), ready, up to date and available,
    its containers' images."""
    m, spec, st = meta(d), d.get("spec") or {}, d.get("status") or {}
    wanted = spec.get("replicas")
    images = [str(c.get("image") or "") for c in ((spec.get("template") or {}).get("spec") or {}).get("containers") or []]
    return {"namespace": str(m.get("namespace") or ""), "name": str(m.get("name") or ""), "wanted": 1 if wanted is None else int(wanted),
            "ready": int(st.get("readyReplicas") or 0), "updated": int(st.get("updatedReplicas") or 0),
            "available": int(st.get("availableReplicas") or 0), "images": images, "created": m.get("creationTimestamp")}


def service_view(s: dict) -> dict:
    """A service: its namespace, name, type, cluster address, ports (port[:node port]/protocol) and external address."""
    m, spec, st = meta(s), s.get("spec") or {}, s.get("status") or {}
    kind = str(spec.get("type") or "ClusterIP")
    ports = ", ".join(f"{p.get('port')}" + (f":{p['nodePort']}" if p.get("nodePort") else "") + f"/{p.get('protocol') or 'TCP'}"
                      for p in spec.get("ports") or [])
    ingress = [str(i.get("ip") or i.get("hostname") or "") for i in (st.get("loadBalancer") or {}).get("ingress") or []]
    external = ", ".join(x for x in ingress if x) or ", ".join(spec.get("externalIPs") or []) or ("<pending>" if kind == "LoadBalancer" else "")
    return {"namespace": str(m.get("namespace") or ""), "name": str(m.get("name") or ""), "type": kind,
            "address": str(spec.get("clusterIP") or "None"), "ports": ports, "external": external, "created": m.get("creationTimestamp")}


def log_lines(out: str) -> list[str]:
    """kubectl logs --timestamps' lines, each at this machine's local time (the logs' form: microseconds and the
    offset) and cut at LINE_CHARS."""
    shown = []
    for line in (out or "").splitlines():
        m = STAMP.match(line)
        if m:  # the logs' form (0.3.6): local time, microseconds, its offset
            shown.append(f"{log_stamp(m.group(1), m.group(2))} {m.group(3)}"[:LINE_CHARS])
        elif line.strip():
            shown.append(line[:LINE_CHARS])
    return shown


def span(out: str) -> str:
    """A log's first and last stamp at this machine's local time ("" when it has none)."""
    stamps = [m.group(1) for line in (out or "").splitlines() for m in [STAMP.match(line)] if m]
    if not stamps:
        return ""
    first, last = (datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc) for s in (stamps[0], stamps[-1]))
    return local_time(first) if stamps[0][:16] == stamps[-1][:16] else f"{local_time(first)} to {local_time(last)}"
