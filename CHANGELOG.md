# Changelog

## 0.3.0 (2026-11-25)

Kubernetes hosts Liminal's services: liminal-libs 1.93.0's one "run a service" interface (`ContainerHost`), through a
runtime of its own (`services.KubeRuntime`), on this machine's clusters, k3s inside Liminal-Ubuntu first. Monday list
items 34 and 35's foundation; service-containers-design §4.3, and the networking design's §8. Needs liminal-libs>=1.93.0.
- **Its targets**: each context whose server is this machine's (a loopback address, `kubernetes.docker.internal`), or
  whose kubectl runs inside a running Liminal distribution (k3s), ready while its cluster answers and its nodes can be
  read; a server elsewhere is "not here" (decision 13: a service's data stays on this machine); a kubectl in a stopped
  distribution is not even looked for, and a distribution stopped since it was read refuses every plan before any
  command. Its nodes say which balancer binds their addresses (Docker Desktop's on this PC's own; k3s' ServiceLB; none),
  where this machine reaches a published port, their architecture, their pods' ranges and the images they hold; they are
  read only once a service plugin asked, a grant, a plan or a work is held, or the shown context has one of Liminal's
  services (otherwise its page asks nothing more than before).
- **Its objects**, applied with `kubectl apply --server-side --field-manager=liminal --force-conflicts -f -`, their JSON
  on standard input (`Kubectl.call`: kubectl given standard input, bytes and a file; through WSL as `wsl -d <distribution>
  --exec kubectl`, so that a backup's bytes cross unchanged), in the namespace `liminal` (made by the first install,
  never deleted). Per part, named as the interface names its container: a Deployment (replicas 0 when made and while
  stopped, 1 while it runs; Recreate; `<ref>@<digest>` with IfNotPresent; its memory limit; a nodeSelector on
  kubernetes.io/os; terminationGracePeriodSeconds from stop_s; readiness on its health port; fsGroup from its volume's
  owner; no service account token, no service links), the interface's labels as its pod template's annotations (a
  label's value holds no `/`: the labels are app.kubernetes.io/managed-by=liminal, liminal/kind, liminal/service
  `<owner>-<name>` and liminal/part); a LoadBalancer Service for its ports, else a NodePort (decision 12 a, "differs":
  its port at the node's address is one from 30000 to 32767, read back from the Service); a Secret for its secrets (the
  value on standard input alone, handed to the container by `secretKeyRef`; `accept_kept_secret` says it lives in the
  cluster's datastore, k3s' unencrypted unless set up so); a NetworkPolicy for its published ports. Per volume a claim
  (ReadWriteOnce, the default storage class, 8Gi asked), its volume set to Retain once bound. Per service a
  NetworkPolicy, `liminal-<owner>-<name>`: its pods take nothing in but from each other and on their published ports.
  Nothing is made over a claim, a policy or a Deployment of that name that is not the service's own.
- **Its mapping of the interface**: Start and Stop scale to 1 and 0 (Stop waits for its pods to go); a pull is the
  kubelet's, by digest, as the pod starts ("differs"); a seed is written into its new claim by a throwaway pod of the
  service's own image, run as the volume's owner, from a ConfigMap, never over a file already there (an image pinned
  without tar takes no seed: "cannot"); an update's backup is a tar through its own image's tar in a throwaway pod
  (`kubectl exec`), a rollback's restore the same, and a stopped service's readable file is read the same way. The
  interface's `…-previous` container is a revision: kept as previous, the Deployment's revision is marked (annotations)
  and its current name left vacant until the next create applies the new template; named back, it is `kubectl rollout
  undo --to-revision`. Remove deletes a part's Deployment, Service, Secret and NetworkPolicy, never a claim; Delete its
  data sets each claim's volume to Delete, then deletes the claim, so that its provisioner deletes its files.
- **Its fit says what differs**: the pull; the lifecycle (a Deployment's pod is restarted by the kubelet after a crash,
  and one running comes back when its cluster restarts: replicas 0 stays stopped); the network (its pods take the
  cluster's own addresses, not the subnet the firewall hands out, which is held for its names); a NodePort; a port for
  this machine alone on Docker Desktop's balancer or on k3s' ServiceLB outside WSL.
- **Its page** gains Liminal's services, Waiting for your answer, Service plugins and Kept data (the base's). Its own
  changes (choose_context, choose_namespace, scale, restart, delete_pod) are its page's alone (PAGE_ONLY_HOOKS), its
  reads declared (READ_HOOKS: refresh, logs); Scale… of a service's Deployment past 1 is refused, pointing at its owner's
  page.
- Its API cards name every command a service's plans run (apply, annotate, patch, rollout undo, wait, exec; get, scale,
  delete and logs of more kinds) and what each sends the API server.
- Tests: `test_services.py` (k3s inside Liminal-Ubuntu, kind on this machine and a cluster elsewhere, on the stand-in
  cluster `kubefake.py`, the library's stand-in firewall and WSL plugin, attached to a real apps.App: the manifests on
  standard input, the canary secret, the stopped distribution, the guards, the revisions, the conformance sequence); each
  of its 21 gates taken out once made a test fail.

## 0.2.2 (2026-11-15)

Drawn under the platform's Virtualization plugins section, in the list on the left (the user: "platform needs a virtualization plugins section"; "just like cloud plugins"; "docker, libvirt, kubernetes, lxc should be in virtualization"): `SECTION = "virtualization"`, liminal-libs 1.51.0's machine-plugin attribute. liminal-platform 0.26.0 draws it; an older platform keeps the plugin under Machine plugins. Nothing else changes.

## 0.2.1 (2026-11-11)

The cards say what can cost money: on a cloud's cluster, Scale… can raise that cloud's bill where an autoscaler adds nodes (the audit before the cloud plugins' keys).

## 0.2.0 (2026-11-11)

Its API on its page (plugin API 2.2, liminal-libs 1.49.0; the user: "each plugin should reflect the the API its attached
to, and present links that provide documentation, the plugin interface should more or less contain what it already has,
BUT, it should also expose more of what the API is about"). Needs liminal-libs>=1.49.0.

- `apis` (apis.py): two cards, read on kubernetes.io on 2026-11-11. **kubectl**: its pages (the command reference, the
  quick reference, kubeconfig, the version skew policy), 11 parts of its commands, 7 used, and 18 commands: the 9 it
  runs, each with what it runs it for (the contexts table, each cluster's version, the five tables, a change's read
  first, Scale, Restart, Delete, a log), and the notable others (describe, apply, exec, drain …). **Kubernetes API**: the
  API reference by API group (23 parts: core and apps used, with the version endpoint), its limits in numbers (API
  Priority and Fairness; 400 requests and 200 changes in flight by default), and the calls kubectl sends for the
  plugin's commands, read in kubectl's own source where it matters: `scale --current-replicas` reads the deployment's
  scale subresource and puts it back, `rollout restart` patches the template's restartedAt.
- `api_facts()`: what it already holds, asking nothing: each kubectl and its version, each context's cluster and the
  server version it answered with (or why not), the context and namespace shown, when they were read.
- Tests: the cards are sound; the kubectl card names every command the plugin runs (read from the stand-in kubectl) and
  no other, and the API card the calls those commands send; the facts ask nothing; with LIMINAL_VENDOR_PAGES=1, every
  address on the cards answers (all did on 2026-11-11).

## 0.1.0 (2026-11-08)

Its icon is Kubernetes' helm, drawn in the library's line (liminal-libs 1.33.0's `kubernetes`; the user: "for the docker and kubernetes plugins, use their respective logos"). Needs liminal-libs>=1.33.0.

The first release (the user: "and then i need a kubernetes and docker plugin for platform"): Kubernetes as a machine
plugin of the platform, through kubectl, on liminal-libs 1.30.0.

- kubectl on this machine's PATH, or inside a WSL distribution of Liminal's own while it runs (through its WSL plugin's
  `wsl`); the kubeconfig's contexts (`kubectl config view -o json`, read only), each cluster asked whether it answers.
- The context shown (chosen on the page): its nodes, namespaces, pods, deployments and services as tables, in the
  namespace chosen or every one.
- Confirmed forms: a deployment scaled (`--current-replicas`) or its rollout restarted, a pod deleted (one no
  controller makes again asked again: `gone`), a pod's last log lines (a container, the run before).
- Valid when kubectl and an answering context exist; otherwise why, and how a local cluster is made (k3s or kind inside
  Liminal-Ubuntu, Docker Desktop's Kubernetes, minikube: the README).
- A kubectl in a stopped WSL distribution is never looked for (no `wsl -d` until WSL lists it running); what was read
  is kept 30 s; nothing runs between asks; detached, what was read goes.
- On this PC (2026-11-08): no kubectl on Windows' PATH, Liminal-Ubuntu stopped (not looked in): not valid, saying how.
