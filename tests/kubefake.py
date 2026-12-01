"""A stand-in cluster for a service's kubectl commands (0.3.0): the plugin's service runner, answering from memory.
Objects are kept as kubectl's JSON gives them; `apply --server-side` takes a List on standard input (each object
replaced by its manifest), and refuses an object in a namespace that is not there, as a cluster does; a service's Pod
runs at once (running and ready), or ends with exit code 1 for a Pod named in `crash`, and is never restarted
(restartPolicy Never); a claim is bound at once to a volume of its own (Delete, as a default storage class makes it),
its files kept as {path: bytes}; a seed pod runs its script's lines, a copy pod answers `exec tar`, `exec cat` and
the plugin's restore script (0.3.4: `exec -i ... sh -c RESTORE sh LAST`, the tar read from the file named as its
standard input, never handed over as bytes), as that script was seen to run with a real sh, tar and find: the backup
unpacked beside what the claim holds; cut on its way (`cut`: only that many bytes arrive) or without room for both
(`room`), the claim is as it was (exit 3, AS_IT_WAS); whole, it replaces what the claim held. A copy pod's `df -Pk /v`
says the room left under `room` (any: 20 GiB), or fails where `df` is False (an image without df). `cut_backup`: a
backup's stream ends after that many bytes, kubectl ending well all the same. Every command is kept with its standard
input, the file named as its standard input and its process's timeout (`calls`). Nothing runs: no process, no
network."""
from __future__ import annotations

import copy
import io
import json
import re
import shlex
import tarfile

from plugin_platform_kubernetes.services import AS_IT_WAS, RESTORE

LEFT = ": the volume was left as it was"  # how the restore script ends every refusal made before its swap
KINDS = {"pods": "Pod", "pod": "Pod", "persistentvolumeclaims": "PersistentVolumeClaim",
         "persistentvolumeclaim": "PersistentVolumeClaim", "pvc": "PersistentVolumeClaim",
         "persistentvolume": "PersistentVolume", "networkpolicies": "NetworkPolicy", "networkpolicy": "NetworkPolicy",
         "services": "Service", "service": "Service", "secret": "Secret", "secrets": "Secret", "configmap": "ConfigMap",
         "configmaps": "ConfigMap", "nodes": "Node", "namespace": "Namespace", "storageclass": "StorageClass",
         "deployments": "Deployment", "statefulsets": "StatefulSet", "daemonsets": "DaemonSet", "jobs": "Job"}
CLUSTER_WIDE = ("Node", "PersistentVolume", "Namespace", "StorageClass")
SEED = re.compile(r"^if \[ ! -e (\S+) \]; then mkdir -p \S+ && cp /liminal-seeds/(s\d+) \S+ && chmod ([0-7]+) \S+; fi$")


def k3s_node(name="liminal-ubuntu", address="172.27.150.12", servicelb=True, arch="amd64", images=()):
    args = ["server"] + ([] if servicelb else ["--disable", "servicelb"])
    return {"apiVersion": "v1", "kind": "Node",
            "metadata": {"name": name, "annotations": {"k3s.io/node-args": json.dumps(args)},
                         "labels": {"kubernetes.io/os": "linux", "kubernetes.io/arch": arch}},
            "spec": {"podCIDR": "10.42.0.0/24", "podCIDRs": ["10.42.0.0/24"]},
            "status": {"addresses": [{"type": "InternalIP", "address": address}, {"type": "Hostname", "address": name}],
                       "conditions": [{"type": "Ready", "status": "True"}],
                       "nodeInfo": {"architecture": arch, "operatingSystem": "linux", "kubeletVersion": "v1.34.2+k3s1",
                                    "containerRuntimeVersion": "containerd://2.1.4-k3s1"},
                       "images": [{"names": list(images)}]}}


def kind_node(name="kind-liminal-control-plane", address="172.18.0.2"):
    n = k3s_node(name, address)
    n["metadata"]["annotations"] = {}
    n["spec"] = {"podCIDR": "10.244.0.0/24", "podCIDRs": ["10.244.0.0/24"]}
    n["status"]["nodeInfo"]["kubeletVersion"] = "v1.34.0"
    return n


def tar_of(files: dict) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for path, raw in sorted(files.items()):
            info = tarfile.TarInfo("./" + path)
            info.size, info.mtime = len(raw), 0
            tar.addfile(info, io.BytesIO(raw))
    return buf.getvalue()


def untar(raw: bytes) -> dict:
    out = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as tar:
        for m in tar.getmembers():
            if m.isfile():
                out[m.name[2:] if m.name.startswith("./") else m.name] = tar.extractfile(m).read()
    return out


def matches(labels: dict, sel: str) -> bool:
    for part in [p for p in (sel or "").split(",") if p]:
        k, _, v = part.partition("=")
        if labels.get(k) != v:
            return False
    return True


class FakeKube:
    def __init__(self, nodes=None, namespaces=("ci-services", "default"), classes=("local-path",)):
        self.nodes = list(nodes) if nodes is not None else [k3s_node()]
        self.objects: dict[tuple, dict] = {}
        for n in namespaces:
            self.objects[("Namespace", None, n)] = {"kind": "Namespace", "metadata": {"name": n}}
            self.objects[("ConfigMap", n, "kube-root-ca.crt")] = {"kind": "ConfigMap", "metadata": {
                "name": "kube-root-ca.crt", "namespace": n}, "data": {}}  # what every namespace holds
        for c in classes:
            self.objects[("StorageClass", None, c)] = {"kind": "StorageClass", "metadata": {"name": c}}
        self.files: dict[str, dict[str, bytes]] = {}  # a claim's files
        self.cut: int | None = None  # a restore's stream ends after this many bytes (the connection lost on its way)
        self.room: int | None = None  # the bytes a claim holds at most (None: any)
        self.df = True  # a copy pod's image has df (False: it has none, and the room is not known)
        self.cut_backup: int | None = None  # a backup's stream ends after this many bytes, kubectl ending well
        self._source: str | None = None
        self.crash: set[str] = set()
        self.fail: dict[str, str] = {}  # a verb -> kubectl's error, once
        self.calls: list[dict] = []
        self.ports = 30000
        self.ips = 10

    # -- the runner -------------------------------------------------------------------------------------------------
    def __call__(self, argv, timeout, stdin=None, binary=False, out=None, source=None):
        self._source = source
        at = next(i for i, a in enumerate(argv) if str(a).startswith("--context="))
        args = [a for a in argv[at + 1:] if not str(a).startswith("--request-timeout=")]
        ns = None
        if "-n" in args:
            j = args.index("-n")
            ns, args = args[j + 1], args[:j] + args[j + 2:]
        verb = args[0]
        self.calls.append({"argv": list(argv), "args": args, "ns": ns, "stdin": stdin, "verb": verb, "out": out,
                           "source": source, "timeout": timeout})
        if verb in self.fail:
            return 1, "", self.fail.pop(verb)
        code, got, err = getattr(self, "_" + verb)(args, ns, stdin)
        if out is not None:
            with open(out, "wb") as f:
                f.write(got if isinstance(got, bytes) else str(got).encode("utf-8"))
            return code, b"", err
        if binary and isinstance(got, str):
            got = got.encode("utf-8")
        if not binary and isinstance(got, bytes):
            got = got.decode("utf-8", "replace")
        return code, got, err

    def verbs(self) -> list[str]:
        return [c["verb"] for c in self.calls]

    def changes(self) -> list[dict]:
        return [c for c in self.calls if c["verb"] not in ("get", "logs", "wait")
                and not (c["verb"] == "exec" and "cat" in c["args"])]

    # -- the objects ----------------------------------------------------------------------------------------------------
    def find(self, kind, ns, name):
        return self.objects.get((kind, None if kind in CLUSTER_WIDE else ns, name))

    def of_kind(self, kind) -> list[dict]:
        return [o for (k, _, _), o in self.objects.items() if k == kind]

    def pod(self, name, ns="ci-services"):
        return self.find("Pod", ns, name)

    def part(self, name, ns="ci-services"):
        return self.find("ConfigMap", ns, name)

    def _listed(self, kind, ns):
        if kind == "Node":
            return copy.deepcopy(self.nodes)
        return [copy.deepcopy(o) for (k, n, _), o in self.objects.items() if k == kind
                and (kind in CLUSTER_WIDE or n == ns)]

    # -- kubectl's verbs ----------------------------------------------------------------------------------------------
    def _get(self, args, ns, stdin):
        sel = args[args.index("-l") + 1] if "-l" in args else ""
        positional = [a for i, a in enumerate(args[1:], 1) if not a.startswith("-") and args[i - 1] not in ("-l", "-o")]
        kinds = [KINDS[k] for k in positional[0].split(",")]
        if len(positional) > 1:
            name = positional[1]
            found = next((o for o in self._listed(kinds[0], ns) if o["metadata"]["name"] == name), None)
            if found is None:
                return 1, "", f'Error from server (NotFound): {positional[0]} "{name}" not found'
            return 0, json.dumps(found), ""
        items = [o for k in kinds for o in self._listed(k, ns) if matches(o["metadata"].get("labels") or {}, sel)]
        return 0, json.dumps({"apiVersion": "v1", "kind": "List", "items": items}), ""

    def _create(self, args, ns, stdin):
        assert args[1] == "namespace", args
        if self.find("Namespace", None, args[2]):
            return 1, "", f'Error from server (AlreadyExists): namespaces "{args[2]}" already exists'
        self.objects[("Namespace", None, args[2])] = {"kind": "Namespace", "metadata": {"name": args[2]}}
        return 0, f"namespace/{args[2]} created\n", ""

    def _apply(self, args, ns, stdin):
        assert args[:5] == ["apply", "--server-side", "--field-manager=liminal", "--force-conflicts", "-f"], args
        doc = json.loads(stdin.decode("utf-8"))
        assert doc["kind"] == "List"
        said = []
        for item in doc["items"]:
            kind, m = item["kind"], item["metadata"]
            assert kind not in ("Namespace", "Deployment"), item  # never a namespace, never a controller
            key = (kind, None if kind in CLUSTER_WIDE else m.get("namespace"), m["name"])
            if kind not in CLUSTER_WIDE and not self.find("Namespace", None, m.get("namespace")):
                return 1, "", f'Error from server (NotFound): namespaces "{m.get("namespace")}" not found'
            was = self.objects.get(key)
            new = copy.deepcopy(item)
            if kind == "PersistentVolumeClaim":
                if was is None:
                    pv = f"pvc-{m['name']}"
                    new["spec"]["volumeName"] = pv
                    new["status"] = {"phase": "Bound", "capacity": {"storage": item["spec"]["resources"]["requests"]
                                                                    ["storage"]}}
                    self.objects[("PersistentVolume", None, pv)] = {
                        "apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": pv},
                        "spec": {"persistentVolumeReclaimPolicy": "Delete", "claimRef": {"name": m["name"]},
                                 "storageClassName": item["spec"]["storageClassName"]},
                        "status": {"phase": "Bound"}}
                    self.files.setdefault(m["name"], {})
                else:
                    new["spec"], new["status"] = was["spec"], was["status"]
            elif kind == "Service":
                if new["spec"]["type"] == "NodePort":
                    old = {p["name"]: p.get("nodePort") for p in ((was or {}).get("spec") or {}).get("ports") or []}
                    for p in new["spec"]["ports"]:
                        if not p.get("nodePort"):
                            p["nodePort"] = old.get(p["name"]) or self._port()
            elif kind == "Pod":
                if was is not None:
                    return 1, "", f'Error from server (Conflict): pod "{m["name"]}" is invalid: spec: Forbidden: pod ' \
                                  "updates may not change fields other than ..."
                self._pod_applied(new)
            self.objects[key] = new
            said.append(f"{kind.lower()}/{m['name']} serverside-applied")
        return 0, "\n".join(said) + "\n", ""

    def _port(self) -> int:
        self.ports += 1
        return self.ports

    def _mounts(self, spec) -> list[tuple[str, str]]:
        """(claim, mount path) of a pod's first container."""
        claims = {v["name"]: v["persistentVolumeClaim"]["claimName"] for v in spec.get("volumes") or []
                  if v.get("persistentVolumeClaim")}
        return [(claims[m["name"]], m["mountPath"]) for m in spec["containers"][0].get("volumeMounts") or []
                if m["name"] in claims]

    def _where(self, spec, path) -> tuple[str, str]:
        for claim, root in self._mounts(spec):
            if path.startswith(root.rstrip("/") + "/"):
                return claim, path[len(root.rstrip("/")) + 1:]
        raise AssertionError(f"{path} is in no claim")

    def _pod_applied(self, pod):
        spec = pod["spec"]
        assert spec["restartPolicy"] == "Never" and spec["automountServiceAccountToken"] is False
        kind = pod["metadata"]["labels"].get("liminal/kind")
        if kind == "seed":
            cm = next(v["configMap"]["name"] for v in spec["volumes"] if v.get("configMap"))
            data = self.find("ConfigMap", pod["metadata"]["namespace"], cm)["data"]
            script = spec["containers"][0]["command"][2]
            for line in script.splitlines()[1:]:
                m = SEED.match(line)
                assert m, line
                dst = shlex.split(m.group(1))[0]
                claim, rel = self._where(spec, dst)
                self.files[claim].setdefault(rel, data[m.group(2)].encode("utf-8"))
            pod["status"] = {"phase": "Succeeded"}
        elif kind == "service":
            self.ips += 1
            name = pod["metadata"]["name"]
            image = spec["containers"][0]["image"]
            self.nodes[0]["status"]["images"][0]["names"].append(image)  # the kubelet pulled it as the pod started
            crashed = name in self.crash
            pod["status"] = {"phase": "Failed" if crashed else "Running", "podIP": f"10.42.0.{self.ips}",
                             "startTime": "2026-11-25T10:00:00Z",
                             "containerStatuses": [{"name": spec["containers"][0]["name"], "ready": not crashed,
                                                    "restartCount": 0,
                                                    "state": {"terminated": {"exitCode": 1}} if crashed
                                                    else {"running": {}}}]}
        else:
            pod["status"] = {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}

    def _delete(self, args, ns, stdin):
        rest = [a for a in args[1:] if not a.startswith("--")]
        targets = [tuple(a.split("/", 1)) for a in rest] if "/" in rest[0] else [(rest[0], n) for n in rest[1:]]
        for kind_word, name in targets:
            kind = KINDS[kind_word]
            assert kind != "Namespace", "a namespace is never deleted here"
            key = (kind, None if kind in CLUSTER_WIDE else ns, name)
            obj = self.objects.pop(key, None)
            if obj is None:
                if "--ignore-not-found" not in args:
                    return 1, "", f'Error from server (NotFound): {kind_word} "{name}" not found'
                continue
            if kind == "PersistentVolumeClaim":
                pv = self.objects.get(("PersistentVolume", None, obj["spec"]["volumeName"]))
                if pv["spec"]["persistentVolumeReclaimPolicy"] == "Delete":
                    del self.objects[("PersistentVolume", None, obj["spec"]["volumeName"])]
                    self.files.pop(name, None)
                else:
                    pv["status"]["phase"] = "Released"
        return 0, "deleted\n", ""

    def _patch(self, args, ns, stdin):
        assert args[1] == "persistentvolume" and args[3] == "--type=merge"
        pv = self.find("PersistentVolume", None, args[2])
        pv["spec"].update(json.loads(args[5])["spec"])
        return 0, f"persistentvolume/{args[2]} patched\n", ""

    def _wait(self, args, ns, stdin):
        cond = args[1]
        for target in [a for a in args[2:] if "/" in a and not a.startswith("--")]:
            kind_word, name = target.split("/", 1)
            obj = next((o for o in self._listed(KINDS[kind_word], ns) if o["metadata"]["name"] == name), None)
            if obj is None:
                return 1, "", f'Error from server (NotFound): {kind_word} "{name}" not found'
            if cond.startswith("--for=jsonpath={.status.phase}="):
                if obj["status"]["phase"] != cond.rsplit("=", 1)[1]:
                    return 1, "", f"error: timed out waiting for the condition on {target}"
            elif cond == "--for=condition=Ready":
                if obj["status"].get("phase") != "Running":
                    return 1, "", f"error: timed out waiting for the condition on {target}"
        return 0, "condition met\n", ""

    def _exec(self, args, ns, stdin):
        rest = args[1:]
        if rest[0] == "-i":
            rest = rest[1:]
        target, rest = rest[0], rest[1:]
        if rest[0] == "-c":
            rest = rest[2:]
        assert rest[0] == "--"
        command = rest[1:]
        pod = self.find("Pod", ns, target.split("/", 1)[-1])
        if pod is None or pod["status"].get("phase") != "Running":
            return 1, "", "error: unable to upgrade connection: container not found"
        spec = pod["spec"]
        if command[:1] == ["cat"]:
            claim, rel = self._where(spec, command[1])
            if rel not in self.files[claim]:
                return 1, "", f"cat: {command[1]}: No such file or directory"
            return 0, self.files[claim][rel], ""
        claim = self._mounts(spec)[0][0]
        if command == ["df", "-Pk", "/v"]:
            if not self.df:
                return 1, "", ('error: Internal error occurred: error executing command in container: exec: "df": '
                               "executable file not found in $PATH")
            used = sum(map(len, self.files[claim].values()))
            left = max(0, (20 << 30 if self.room is None else self.room) - used) // 1024
            return 0, ("Filesystem     1024-blocks  Used Available Capacity Mounted on\n"
                       f"/dev/sdb          20971520 {used // 1024:>5} {left:>9}       1% /v\n"), ""
        if command[:3] == ["tar", "-C", "/v"]:
            raw = tar_of(self.files[claim])
            return 0, raw if self.cut_backup is None else raw[:self.cut_backup], ""
        if command[:2] == ["sh", "-c"] and command[2] == RESTORE:
            assert stdin is None and self._source, "a backup is read from its file by kubectl itself, never handed over"
            with open(self._source, "rb") as f:
                raw = f.read() if self.cut is None else f.read(self.cut)
            held = self.files[claim]
            beside = ("the backup could not be unpacked beside what the volume holds (it was cut on its way, or there is no "
                      "room for both)" + LEFT)
            try:
                staged = untar(raw)
            except tarfile.TarError:
                return AS_IT_WAS, "", "tar: Unexpected EOF in archive\n" + beside
            if self.room is not None and sum(map(len, held.values())) + sum(map(len, staged.values())) > self.room:
                return AS_IT_WAS, "", "tar: ./config.xml: Cannot write: No space left on device\n" + beside
            last = command[4]
            if last and last.removeprefix("./") not in staged:
                return AS_IT_WAS, "", "the backup did not arrive whole (its last entry is missing)" + LEFT
            # then, as the script: what the backup took along of an earlier restore's leftovers is not put back
            self.files[claim] = {k: v for k, v in staged.items()
                                 if not k.startswith((".liminal-restore/", ".liminal-old."))}
            return 0, "", ""
        raise AssertionError(f"exec {command}")

    def _logs(self, args, ns, stdin):
        name = args[1].split("/", 1)[1]
        pod = self.find("Pod", ns, name)
        if pod is None:
            return 1, "", f'Error from server (NotFound): pods "{name}" not found'
        if pod["status"]["phase"] == "Failed":
            return 0, "2026-11-25T10:00:01.5Z SEVERE: out of memory: ending\n", ""
        return 0, "2026-11-25T10:00:01.5Z Jenkins is fully up and running\n", ""
