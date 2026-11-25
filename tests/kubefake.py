"""A stand-in cluster for a service's kubectl commands (0.3.0): the plugin's service runner, answering from memory.
Objects are kept as kubectl's JSON gives them; `apply --server-side` takes a List on standard input (each field the
manifest names replaced, annotations set by `annotate` kept); a Deployment's revisions are kept as the controller keeps
them (a template applied again is a new revision, `rollout undo --to-revision` makes an old one the newest); its pods are
made from its replicas (running and ready, or crashing for a Deployment named in `crash`); a claim is bound at once to a
volume of its own (Delete, as a default storage class makes it), its files kept as {path: bytes}; a seed pod runs its
script's lines, a copy pod answers `exec tar`, `exec sh -c '... tar -xf -'` and `exec cat`. Every command is kept with its
standard input (`calls`). Nothing runs: no process, no network."""
from __future__ import annotations

import copy
import io
import json
import re
import shlex
import tarfile

KINDS = {"deployments": "Deployment", "deployment": "Deployment", "pods": "Pod", "pod": "Pod",
         "persistentvolumeclaims": "PersistentVolumeClaim", "persistentvolumeclaim": "PersistentVolumeClaim",
         "pvc": "PersistentVolumeClaim", "persistentvolume": "PersistentVolume", "networkpolicies": "NetworkPolicy",
         "networkpolicy": "NetworkPolicy", "services": "Service", "service": "Service", "secret": "Secret",
         "configmap": "ConfigMap", "nodes": "Node"}
CLUSTER_WIDE = ("Node", "PersistentVolume", "Namespace")
REV = "deployment.kubernetes.io/revision"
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
    def __init__(self, nodes=None):
        self.nodes = list(nodes) if nodes is not None else [k3s_node()]
        self.objects: dict[tuple, dict] = {}
        self.owned: dict[tuple, set] = {}  # the annotations an apply set, per object (an apply replaces only those)
        self.revisions: dict[str, dict[int, dict]] = {}
        self.files: dict[str, dict[str, bytes]] = {}  # a claim's files
        self.crash: set[str] = set()
        self.fail: dict[str, str] = {}  # a verb -> kubectl's error, once
        self.calls: list[dict] = []
        self.ports = 30000

    # -- the runner -------------------------------------------------------------------------------------------------
    def __call__(self, argv, timeout, stdin=None, binary=False, out=None):
        at = next(i for i, a in enumerate(argv) if str(a).startswith("--context="))
        args = [a for a in argv[at + 1:] if not str(a).startswith("--request-timeout=")]
        ns = None
        if "-n" in args:
            j = args.index("-n")
            ns, args = args[j + 1], args[:j] + args[j + 2:]
        verb = " ".join(args[:2]) if args[0] in ("rollout",) else args[0]
        self.calls.append({"argv": list(argv), "args": args, "ns": ns, "stdin": stdin, "verb": verb, "out": out})
        if verb in self.fail:
            return 1, "", self.fail.pop(verb)
        code, got, err = getattr(self, "_" + verb.replace(" ", "_"))(args, ns, stdin)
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

    def deployment(self, name):
        return self.find("Deployment", "liminal", name)

    def _pods(self) -> list[dict]:
        pods = [copy.deepcopy(o) for o in self.of_kind("Pod")]
        for n, d in enumerate(sorted(self.of_kind("Deployment"), key=lambda d: d["metadata"]["name"])):
            want = int(d["spec"].get("replicas") or 0)
            name = d["metadata"]["name"]
            rev = d["metadata"]["annotations"].get(REV, "1")
            tmpl = d["spec"]["template"]
            for i in range(want):
                crashed = name in self.crash
                status = {"phase": "Running", "podIP": f"10.42.0.{10 + n}", "startTime": "2026-11-25T10:00:00Z",
                          "containerStatuses": [{
                              "name": tmpl["spec"]["containers"][0]["name"], "ready": not crashed,
                              "restartCount": 3 if crashed else 0,
                              "state": {"waiting": {"reason": "CrashLoopBackOff"}} if crashed else {"running": {}},
                              "lastState": {"terminated": {"exitCode": 1}} if crashed else {}}]}
                pods.append({"apiVersion": "v1", "kind": "Pod",
                             "metadata": {"name": f"{name}-{rev}-p{i}", "namespace": "liminal",
                                          "labels": dict(tmpl["metadata"]["labels"]),
                                          "annotations": dict(tmpl["metadata"].get("annotations") or {}),
                                          "creationTimestamp": "2026-11-25T10:00:00Z"},
                             "spec": copy.deepcopy(tmpl["spec"]), "status": status})
        return pods

    def _listed(self, kind, ns):
        if kind == "Node":
            return copy.deepcopy(self.nodes)
        if kind == "Pod":
            return [p for p in self._pods() if p["metadata"].get("namespace") == ns]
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

    def _apply(self, args, ns, stdin):
        assert args[:5] == ["apply", "--server-side", "--field-manager=liminal", "--force-conflicts", "-f"], args
        doc = json.loads(stdin.decode("utf-8"))
        assert doc["kind"] == "List"
        said = []
        for item in doc["items"]:
            kind, m = item["kind"], item["metadata"]
            key = (kind, None if kind in CLUSTER_WIDE else m.get("namespace"), m["name"])
            if kind not in CLUSTER_WIDE:
                assert m.get("namespace") == "liminal", item
            was = self.objects.get(key)
            new = copy.deepcopy(item)
            ann = dict((was or {}).get("metadata", {}).get("annotations") or {})
            for k in self.owned.get(key, set()):
                ann.pop(k, None)
            ann.update(m.get("annotations") or {})
            self.owned[key] = set((m.get("annotations") or {}))
            new["metadata"]["annotations"] = ann
            if kind == "Deployment":
                self._deployment_applied(key, was, new)
            elif kind == "PersistentVolumeClaim":
                if was is None:
                    pv = f"pvc-{m['name']}"
                    new["spec"]["volumeName"] = pv
                    new["status"] = {"phase": "Bound", "capacity": {"storage": item["spec"]["resources"]["requests"]
                                                                    ["storage"]}}
                    self.objects[("PersistentVolume", None, pv)] = {
                        "apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": pv},
                        "spec": {"persistentVolumeReclaimPolicy": "Delete", "claimRef": {"name": m["name"]}},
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
                else:
                    new["status"] = {"loadBalancer": {"ingress": [{"ip": self.nodes[0]["status"]["addresses"][0]
                                                                   ["address"]}]}}
            elif kind == "Pod":
                self._pod_applied(new)
            self.objects[key] = new
            said.append(f"{kind.lower()}/{m['name']} serverside-applied")
        return 0, "\n".join(said) + "\n", ""

    def _port(self) -> int:
        self.ports += 1
        return self.ports

    def _deployment_applied(self, key, was, new):
        name = key[2]
        tmpl = new["spec"]["template"]
        revs = self.revisions.setdefault(name, {})
        if was is None or not revs:
            revs.clear()
            revs[1] = copy.deepcopy(tmpl)
            new["metadata"]["annotations"][REV] = "1"
            return
        new["metadata"]["annotations"][REV] = was["metadata"]["annotations"].get(REV, "1")
        current = was["spec"]["template"]
        if tmpl != current:
            for r, t in list(revs.items()):
                if t == tmpl:
                    del revs[r]
            n = max(revs) + 1
            revs[n] = copy.deepcopy(tmpl)
            new["metadata"]["annotations"][REV] = str(n)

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
            data = self.find("ConfigMap", "liminal", cm)["data"]
            script = spec["containers"][0]["command"][2]
            for line in script.splitlines()[1:]:
                m = SEED.match(line)
                assert m, line
                dst = shlex.split(m.group(1))[0]
                claim, rel = self._where(spec, dst)
                self.files[claim].setdefault(rel, data[m.group(2)].encode("utf-8"))
            pod["status"] = {"phase": "Succeeded"}
        else:
            pod["status"] = {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}

    def _scale(self, args, ns, stdin):
        name = args[1].split("/", 1)[1]
        d = self.deployment(name)
        if d is None:
            return 1, "", f'Error from server (NotFound): deployments.apps "{name}" not found'
        d["spec"]["replicas"] = int(args[2].split("=", 1)[1])
        if d["spec"]["replicas"]:
            image = d["spec"]["template"]["spec"]["containers"][0]["image"]
            self.nodes[0]["status"]["images"][0]["names"].append(image)  # the kubelet pulled it as its pod started
        return 0, f"deployment.apps/{name} scaled\n", ""

    def _annotate(self, args, ns, stdin):
        d = self.deployment(args[1].split("/", 1)[1])
        assert args[2] == "--overwrite"
        for pair in args[3:]:
            if pair.endswith("-"):
                d["metadata"]["annotations"].pop(pair[:-1], None)
            else:
                k, _, v = pair.partition("=")
                d["metadata"]["annotations"][k] = v
        return 0, "annotated\n", ""

    def _rollout_undo(self, args, ns, stdin):
        name = args[2].split("/", 1)[1]
        to = int(args[3].split("=", 1)[1])
        revs, d = self.revisions[name], self.deployment(name)
        if to not in revs:
            return 1, "", f"error: unable to find specified revision {to} in history"
        tmpl = revs.pop(to)
        n = max([*revs, to]) + 1
        revs[n] = tmpl
        d["spec"]["template"] = copy.deepcopy(tmpl)
        d["metadata"]["annotations"][REV] = str(n)
        return 0, f"deployment.apps/{name} rolled back\n", ""

    def _delete(self, args, ns, stdin):
        rest = [a for a in args[1:] if not a.startswith("--")]
        targets = [tuple(a.split("/", 1)) for a in rest] if "/" in rest[0] else [(rest[0], n) for n in rest[1:]]
        for kind_word, name in targets:
            kind = KINDS[kind_word]
            key = (kind, None if kind in CLUSTER_WIDE else ns, name)
            obj = self.objects.pop(key, None)
            if obj is None:
                if "--ignore-not-found" not in args:
                    return 1, "", f'Error from server (NotFound): {kind_word} "{name}" not found'
                continue
            if kind == "Deployment":
                self.revisions.pop(name, None)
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
        names = [a for a in args[2:] if "/" in a and not a.startswith("--")]
        if cond == "--for=delete":
            return 0, "", ""
        for target in names:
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
        if target.startswith("deployment/"):
            d = self.deployment(target.split("/", 1)[1])
            if not int(d["spec"].get("replicas") or 0):
                return 1, "", "error: unable to upgrade connection: container not found"
            spec = d["spec"]["template"]["spec"]
        else:
            spec = self.find("Pod", "liminal", target)["spec"]
        if command[:1] == ["cat"]:
            claim, rel = self._where(spec, command[1])
            if rel not in self.files[claim]:
                return 1, "", f"cat: {command[1]}: No such file or directory"
            return 0, self.files[claim][rel], ""
        claim = self._mounts(spec)[0][0]
        if command[:3] == ["tar", "-C", "/v"]:
            return 0, tar_of(self.files[claim]), ""
        if command[:2] == ["sh", "-c"] and command[2] == "find /v -mindepth 1 -delete && tar -C /v -xf -":
            self.files[claim] = untar(stdin)
            return 0, "", ""
        raise AssertionError(f"exec {command}")

    def _logs(self, args, ns, stdin):
        name = args[1].split("/", 1)[1]
        d = self.deployment(name)
        if d is None or not int(d["spec"].get("replicas") or 0):
            return 1, "", f'error: timed out waiting for the condition (no pod of deployment/{name})'
        return 0, "2026-11-25T10:00:01.5Z Jenkins is fully up and running\n", ""
