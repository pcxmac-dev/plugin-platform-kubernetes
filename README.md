# plugin-platform-kubernetes

Kubernetes for Liminal: the clusters kubectl knows, each context's nodes, namespaces, pods, deployments and services,
and the changes the platform's page confirms.

The user's words (2026-11-08): "and then i need a kubernetes and docker plugin for platform"; earlier, of the
platform: "basically the platform is the interface for the software/hardware which facilitates the liminal framework".

## What it does

A machine plugin of the platform (`liminal_libs.machines.MachinePlugin`, plugin API 2.2, its icon the two turning
arrows: the library's icons.js has no helm yet), driving kubectl itself (`kubectl --context=X ... -o json`):

- **kubectl**: this machine's, found on PATH (Docker Desktop's, winget's), and one inside each WSL distribution of
  Liminal's own while it runs, reached as its WSL plugin reaches it (`wsl -d Liminal-Ubuntu --exec kubectl`, as the
  distribution's default user). A distribution that is not Liminal's own is never looked in.
- **The contexts**: from each kubectl's kubeconfig (`kubectl config view -o json`: read only, and kubectl leaves the
  keys and tokens out), each one's cluster, server, namespace and whether it is the current one; each cluster asked
  whether it answers (`get --raw /version`, 5 s; at most 12 contexts, at once).
- **The context shown** (chosen above the contexts' table, kept until the platform restarts; the current one when it
  answers otherwise): its nodes (status, version, address, system, age), namespaces (with their pods), and, in the
  namespace chosen above the namespaces' table (every namespace unless chosen), its pods (phase, and beneath what
  kubectl's STATUS would say: CrashLoopBackOff, Completed, Terminating; ready, restarts, node, age), deployments
  (ready of wanted, up to date, available) and services (type, cluster address, ports, external address), read in one
  `kubectl get`, else one kind at a time so what can be read is shown and why the rest is not.
- **The changes**, each through a form the page confirms first: a deployment scaled (0 to 100 replicas from here, and
  only if it still wants as many as when it was read: `--current-replicas`), a deployment's rollout restarted, a pod
  deleted (its grace period kept; one no controller makes again only once accepted again), a pod's last lines read (a
  container of it, this run or the run before). Since 0.3.4 a log is read from the page alone (`logs` in
  `PAGE_ONLY_HOOKS`): it holds whatever its software prints (Jenkins prints its unlock password into it) and is read
  with your kubeconfig's rights, of any pod in any namespace. Another plugin's ask and an ask that names no one are
  refused before kubectl is asked anything; liminal-platform asks its login whether you are at the page.

It is valid when kubectl is found and one of its contexts' clusters answers. With no kubectl: "no kubectl: a local
cluster can be made with k3s or kind inside Liminal-Ubuntu, or with Docker Desktop's Kubernetes (which brings
kubectl)"; with a kubeconfig of no context, or clusters that do not answer, each one's reason.

**Never started to look.** A kubectl inside WSL is looked for, and asked, only while WSL lists its distribution running
(`wsl --list --verbose`, which starts nothing): any `wsl -d` boots a stopped distribution. A change refuses then too.
Nothing runs on its own: the plugin reads when the platform asks, keeps what it read 30 s (the page asks every few
seconds; a change reads again at once; Read again asks now), holds no process and no thread between asks, and forgets
what it read when detached. Each context's cluster is asked whether it answers at every read: a cloud context runs its
credential plugin (aws, gcloud) then too.

This machine's kubectl runs windowless (`CREATE_NO_WINDOW` on Windows), without this process's standard input, its
output read as UTF-8; inside a distribution it runs through the WSL plugin's own `wsl` (the library's, windowless too).

## Liminal's services (0.3.0)

It is a container plugin: liminal-libs 1.93.0's `ContainerHost`, the one "run a service" interface the service plugins
(Jenkins, GoCD, Buildbot) ask, through its own runtime (`services.py`). Only this machine's clusters host a service: a
context whose server is a loopback address or `kubernetes.docker.internal`, or a kubectl inside a running Liminal
distribution (k3s).

**What you define first**, on its page's Yours to define (liminal-libs 1.95.0's settings, since 0.3.1), for each
cluster: the namespace (one of Liminal's alone: a namespace holding anything else is refused; one that is not there is
made when you set it, on your second confirmation), the
storage class, and each service's claim size. Until then every plan there is refused, saying which is missing. You also
let a service plugin use a context once (Service plugins, Let it…); each change it asks for is a plan in Kubernetes' own
words that you approve on the page (Waiting for your answer), beside the firewall plugin's plan for its network.

Its objects are applied as JSON on standard input (`kubectl apply --server-side --field-manager=liminal -f -`): per part
a bare Pod while it runs (`restartPolicy: Never`: a crashed service stays down, its exit and last lines on the page),
kept in a ConfigMap while it is stopped, a LoadBalancer Service for its ports (else a NodePort, said as "differs"), a
Secret for its secrets and a NetworkPolicy for its ports; per volume a claim kept with Retain; per service a
NetworkPolicy keeping other pods out. An update keeps the previous part for a rollback and backs the claims up first
through the image's own tar; since 0.3.5 it keeps the part it sets aside as `…-before` until its new part has
answered, and the older `…-previous` until then (liminal-libs 1.111.1; the user, 2026-11-30: "Keep it until
answered"). Remove keeps the claims; only Delete its data… (asked twice) deletes them and their files.
Its "page" services are stopped when the platform stops and when you turn the plugin off.

A backup and a restore are streams (0.3.4): `kubectl exec` with `--request-timeout=0` (a read's 15 s or a change's 60 s
is not laid on a stream that runs as long as the claim is large) and an hour for its process; the tar is written to its
file, and read back from it, by kubectl itself, never held by the platform. A backup is kept only once it is whole
(every entry's bytes there, and the archive's end after the last: read from its headers alone); one that is not is
deleted and the update stops before anything of the service is touched. A restore first checks the tar whole on this
machine, then unpacks it inside the claim beside what the claim holds (`.liminal-restore`), checks that it arrived
whole (tar ended well and the backup's last entry is there), and only then sets the old aside by renames, moves the
new up and deletes the old last. A stream cut on its way, or a claim without room for both, leaves the claim as it
was, in words. It needs room for both: where a claim cannot hold the backup beside what it holds now, the restore is
refused and nothing is changed (the user, 2026-11-27: "refused, nothing changed"). The room on the claim's disk is read
in the copy pod first (its image's `df -Pk /v`), and a backup whose files need more is refused before anything is
unpacked, saying what its data needs, what is free and what more is needed; an image whose df does not answer is said
(the room not known), and the unpack is tried: no room there ends it as it was. A restore that changed nothing says so
to liminal-libs 1.111.0 (`containers.Unchanged`), whose Roll back… puts the backup back before it swaps the parts and
then starts the service again as it was. Each part's ConfigMap names the backup its update made (`liminal.backup`, an
annotation as every label of Liminal's, carried by a rename), read back as its row's `backup`: liminal-libs 1.111.0
puts back exactly that one (the user, 2026-11-30: "Label with its backup"), never a newer whole backup a later update
made before it failed.

## A local cluster on this PC (none is installed by the plugin)

As the projects document them (2026-11-08):

- **k3s inside Liminal-Ubuntu**: `curl -sfL https://get.k3s.io | sh -` installs k3s as a systemd service (the WSL
  plugins' setup turns systemd on in wsl.conf) with its own containerd, and kubectl beside it. Its kubeconfig is
  `/etc/rancher/k3s/k3s.yaml`, root's only: the plugin runs kubectl as the distribution's user, so copy it to
  `~/.kube/config` (`sudo cp /etc/rancher/k3s/k3s.yaml ~/.kube/config && sudo chown $(id -u):$(id -g) ~/.kube/config`)
  or install with `--write-kubeconfig-mode 644`. Its context is `default`.
- **kind inside Liminal-Ubuntu**: a cluster whose nodes are containers of Liminal-Ubuntu's own Docker (the Docker plugin
  then lists them too): `kind create cluster` makes one node (`kind-control-plane`) and kubectl's context `kind-kind`;
  kubectl is installed on its own. On WSL 2, kind's documentation notes the default kernel lacks `xt_recent` (a
  service's `sessionAffinity: ClientIP` does not work), and that services are reached through `extraPortMappings` or
  `kubectl port-forward --address=0.0.0.0`.
- **Docker Desktop's Kubernetes**: Docker Desktop on Windows, its Kubernetes view (its settings in older versions), a
  cluster made by kubeadm (one node, its version Docker Desktop's) or by kind (several nodes, a version of your choice).
  It installs kubectl on Windows, and the context is `docker-desktop`.
- **minikube**: `minikube start --driver=docker` (Docker 18.09 or later, 20.10 recommended, used as a user who is not
  root; on WSL 2 it is experimental, and the node's address is not reachable from Windows: `minikube service NAME
  --url`, `minikube tunnel`); its context is `minikube`.

A cluster inside WSL is reached by Windows' kubectl too (WSL forwards its localhost ports to Windows) once its
kubeconfig is copied to `%USERPROFILE%\.kube\config`, but only while the distribution runs.

Sources: [Docker Desktop: Kubernetes](https://docs.docker.com/desktop/use-desktop/kubernetes/),
[kind: Using WSL2](https://kind.sigs.k8s.io/docs/user/using-wsl2/), [K3s: Quick start](https://docs.k3s.io/quick-start),
[minikube: docker driver](https://minikube.sigs.k8s.io/docs/drivers/docker/).

## Its API

What it attaches to, as its page shows it (plugin API 2.2: `apis.py`, read on kubernetes.io on 2026-11-11), each one's
parts and calls, those the plugin uses first and the rest after them:

- **kubectl**: [kubectl](https://kubernetes.io/docs/reference/kubectl/), its
  [commands](https://kubernetes.io/docs/reference/kubectl/generated/kubectl/), the
  [quick reference](https://kubernetes.io/docs/reference/kubectl/quick-reference/),
  [kubeconfig files](https://kubernetes.io/docs/concepts/configuration/organize-cluster-access-kubeconfig/) and the
  [version skew policy](https://kubernetes.io/releases/version-skew-policy/) (a kubectl within one minor version of its
  cluster).
- **Kubernetes API**, which kubectl speaks for the plugin: the [API reference](https://kubernetes.io/docs/reference/kubernetes-api/)
  by API group, the [API concepts](https://kubernetes.io/docs/reference/using-api/api-concepts/),
  [authenticating](https://kubernetes.io/docs/reference/access-authn-authz/authentication/) and
  [API Priority and Fairness](https://kubernetes.io/docs/concepts/cluster-administration/flow-control/) (the server's limits).

`api_facts()` says what it learned while it ran, asking nothing: each kubectl's version, each context's server version
(or why it did not answer), what is shown and when it was read. `LIMINAL_VENDOR_PAGES=1 pytest tests/test_apis.py`
checks that every address on the cards still answers.

## Its hooks

`present` (a kubectl is found), `status` (the summary, the facts, `tables`, `forms`, `actions`),
`choose_context(context)`, `choose_namespace(namespace)` (`*`: every namespace), `refresh()` (every context asked again
now), `scale(context, deployment, replicas)`, `restart(context, deployment)`, `delete_pod(context, pod, gone)`,
`logs(context, pod, container, lines, previous)` (100 lines unless given, at most 2,000). A deployment and a pod are
named `namespace/name`; a context by its name (`kubectl:name` when two kubectls know one name). A refusal that `gone`
accepts names it (`accept`), and the page asks a second confirmation before sending it. Who may ask: `refresh` is a
read anyone here may ask (`READ_HOOKS`); every change, a cluster's settings and, since 0.3.4, `logs` are the page's
alone (`PAGE_ONLY_HOOKS`). The command line calls the code itself: that is not an ask.

Since 0.3.0, beside the base's service hooks (`hosting`, `service_plan`, `approve_plan`, `apply_plan` and the rest):
`set_cluster(context, namespace, storage_class, create)` and `set_claim_size(context, service, size)`; since 0.3.1 the
library's `set_target_setting(target, setting, value, service, confirm)` in their place (`namespace`, `storage_class`,
and `size` per service, `20Gi`), its page's alone; what 0.3.0 kept (`KUBERNETES_CLUSTERS`) is read until a cluster's
settings are set again, then moved.

## From the command line

```
python -m plugin_platform_kubernetes status
python -m plugin_platform_kubernetes contexts
python -m plugin_platform_kubernetes nodes [CONTEXT]                    # namespaces alike
python -m plugin_platform_kubernetes pods [CONTEXT [NAMESPACE]]         # deployments, services alike; * for every namespace
python -m plugin_platform_kubernetes logs default liminal/web-7d4b9c6f5-abcde 200 [--container nginx] [--previous]
python -m plugin_platform_kubernetes scale default liminal/web 3
python -m plugin_platform_kubernetes restart default liminal/web
python -m plugin_platform_kubernetes delete default liminal/web-7d4b9c6f5-abcde [--gone]
```

`--gone` accepts what the page would ask again.
