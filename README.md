# plugin-platform-kubernetes

Kubernetes for Liminal: the clusters kubectl knows, each context's nodes, namespaces, pods, deployments and services,
and the changes the platform's page confirms.

The user's words (2026-11-08): "and then i need a kubernetes and docker plugin for platform"; earlier, of the
platform: "basically the platform is the interface for the software/hardware which facilitates the liminal framework".

## What it does

A machine plugin of the platform (`liminal_libs.machines.MachinePlugin`, plugin API 2.1, its icon the two turning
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
  container of it, this run or the run before).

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

## Its hooks

`present` (a kubectl is found), `status` (the summary, the facts, `tables`, `forms`, `actions`),
`choose_context(context)`, `choose_namespace(namespace)` (`*`: every namespace), `refresh()` (every context asked again
now), `scale(context, deployment, replicas)`, `restart(context, deployment)`, `delete_pod(context, pod, gone)`,
`logs(context, pod, container, lines, previous)` (100 lines unless given, at most 2,000). A deployment and a pod are
named `namespace/name`; a context by its name (`kubectl:name` when two kubectls know one name). A refusal that `gone`
accepts names it (`accept`), and the page asks a second confirmation before sending it.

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
