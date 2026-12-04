# Changelog

## 0.3.6 (2026-12-04)

Timestamps on every log for performance review (the user, 2026-12-04). A container's log lines on the plugin's
page carry their stamp in the logs' standard form, local time with microseconds and its offset (liminal-libs
1.115.0's `logs.shown`), where they showed the time of day alone; with an older library, as before.

## 0.3.5 (2026-11-30, provisional)

The user's answer of 2026-11-30 to what NL 6 left open ("Keep it until answered"). On liminal-libs 1.111.1; also holds
on 1.111.0 and 1.110.1, where the tests of the library's part are skipped.

- **A part set aside is kept as `…-before` until its update's new part has answered** (`KubeRuntime.keeps_before`,
  `split`, `rename`, `remove`, `BEFORE`, `KEPT`). The cluster's runtime kept no `…-before`: an update renamed the
  current part `…-previous` at once, so liminal-libs deleted the older `…-previous` before the swap, an update whose
  new part never answered left nothing to go back to, and the fit said "undo: differs". A ConfigMap is renamed
  whatever its state and its name is the cluster's own, so the runtime keeps that name now: liminal-libs 1.111.1
  keeps the older `…-previous` until the new part has answered and deletes it only then, and a Roll back… after a
  failed update goes back to it. A `…-before` is read as a part kept for a rollback (never started; its row's role
  "previous"); it is named on to `…-previous` or back, never from `…-previous` to `…-before`; the part's Service,
  Secret and policy stay while any of its three ConfigMaps is there. The fit no longer says "undo: differs", and
  after a restart of the platform an update that was not proven is read back from the cluster (liminal-libs
  1.111.0's guard "On the container itself"), as on Docker. The card says it.
- Tests: a `…-before` part read as a previous one, named on or back, and holding its Service; while a second update's
  new part is waited for, all three ConfigMaps are there, and the older one is deleted only once the new one has
  answered; a second update whose new part never answers keeps it, and the Roll back… goes back to it (these two
  skipped before liminal-libs 1.111.1); the fit says no "undo"; the card. Each piece taken out once fails one of them
  (5 of 5), and the library's two pieces taken out fail them too (2 of 2).

## 0.3.4 (2026-11-27)

Three findings of the review of 2026-11-26 (item 14), each P2. No new requirement.

- **A pod's log is read from the page alone** (F2): `logs` moves from `READ_HOOKS` to `PAGE_ONLY_HOOKS`. A log holds
  whatever its software prints (Jenkins prints its unlock password into it) and is read with your kubeconfig's rights,
  of any pod in any namespace of any context; as a read, any plugin, and any program on this machine through the
  platform, had it. Another plugin's ask and an ask that names no one are refused (403) before kubectl is asked
  anything; liminal-platform asks its login whether you are at the page (401 otherwise). `refresh` stays a read.
- **A restore no longer holds the backup, and no longer empties the claim first** (F5). It read the whole tar into
  the platform (`read_bytes`), which the pipe to kubectl held a second time, and its pod ran `find /v -mindepth 1
  -delete && tar -xf -`: a stream cut on its way, or a platform out of memory on a large claim, left the claim empty.
  Now the tar is checked whole on this machine before the cluster is asked anything (`whole_tar`: its headers alone
  are read, one kept at a time); kubectl reads it from its file itself (`source`, through `service_run`,
  `Kubectl.call` and the runtime's `run`); and the pod's script (`RESTORE`) unpacks it beside what the claim holds,
  refuses it unless tar ended well and the backup's last entry is there (a stream cut between two entries ends well
  too), drops from it what it took along of an earlier restore's leftovers (after that look: its last entry may be one
  of them), and only then sets the old aside by renames, moves the new up and deletes the old last. Every refusal
  before the swap says "the volume was left as it was", tar's own reason before it. It needs room for both.
- **A backup's and a restore's stream has its own timeouts** (F6): `kubectl exec` carried a read's
  `--request-timeout=15s` (a restore a change's 60 s) beside a process timeout of an hour. Both now carry
  `--request-timeout=0` (`STREAM`), the process's hour alone bounding them, and their throwaway pod lives longer than
  the step (`COPY_S`). Whether kubectl lays its request timeout on an exec stream was not tried on a cluster: with 0
  the question is gone.
- **A backup is kept only whole** (F6): a stream that ended early while kubectl ended well left a cut tar, kept as the
  backup. `backup` now checks it (`whole_tar`: every entry's bytes there, the archive's end after the last); one that
  is not whole is deleted and the update stops, in words, before anything of the service is touched.

- Then the user's answers of 2026-11-27 (the review's second pass, 2026-11-30). **A restore with no room for both
  copies is refused, nothing changed** (answer D): the room on the claim's disk is read in the copy pod before anything
  is unpacked (its image's `df -Pk /v`, read as KiB: `room_in`), and a backup whose files need more (`whole_tar`'s
  `holds`, counted from its headers) is refused with what its data needs, what is free and what more is needed; where
  df does not answer, the room is said not known and the unpack tried. **A restore that changed nothing says so**
  (answer 6, "Restore first, swap after", in liminal-libs 1.111.0): RESTORE's refusals before its swap exit 3
  (`AS_IT_WAS`), and those, the room's refusal, a tar not whole on this machine and a copy pod that never came raise
  `containers.Unchanged` (KubeFailed on a library before it), so that the Roll back… starts the service again as it
  was; RESTORE's `back()` says the volume was left as it was only once everything it set aside is back (else where it
  is, and that the backup is whole in its staging folder). On 1.111.0 a backup that is not whole is refused by the
  library itself as the Roll back… is planned, and the fit says "undo: differs" (a cluster's runtime keeps no
  …-before).

- And the user's answer of 2026-11-30 ("Label with its backup"): **a part's row reads the backup its update made**
  (`_row`'s `backup`, from its ConfigMap's `liminal.backup` annotation, which `labelled` writes as every label and
  `rename` carries), so that liminal-libs 1.111.0's Roll back… puts back exactly the backup the update it undoes made,
  and its pruning keeps that one. Before it, a later update that made another whole backup and then failed left that
  newer one to be put back: the data as the version being left wrote it. On a library before 1.111.0 nothing is
  labelled, and the row says "".

Not this plugin's to change, said to the library: `hosted_logs` is still declared a read in `ContainerHost`; a
failed backup leaves its dated folder, which a later rollback takes for the latest; a rollback names the previous part
back before it puts the data back, so one whose restore fails cannot be asked again. (Each is done in liminal-libs
1.111.0.)

Tests: a log refused to another plugin and to no one with nothing asked of kubectl, read for the page; no hook left
undeclared; a backup's and a restore's commands (no request timeout but 0, the process's hour, the file named and no
bytes handed over, the copy pod's life); a backup cut inside an entry, between two and after a header: none kept, the
service as it was; a backup not whole on this machine never put back, the cluster not asked; a restore cut inside an
entry, cut between two, and without room: the claim as it was; a backup that took an earlier restore's leftovers
along, its last entry one of them: put back without them; the script's text and its order; a tar found whole from its
headers alone (what is read is counted, nothing of it kept), each way of being cut refused; the service runner handing
a file to the command and closing it. Each part taken out once fails one of them (24 of 24). The script itself was run
by hand with sh and with dash, GNU tar and find, over scratch folders (no test starts a process): a whole backup, each
cut, what a cut restore left behind, in the claim and in a backup (its last entry too). Not tried: busybox's tar and
find, a cluster. The second pass: a restore without room refused with both numbers and nothing sent, the room not
known said, a copy pod that never came, a tar not whole on this machine refused with the cluster asked nothing, the
service started again on liminal-libs 1.111.0, df read in KiB, the script's exit 3 and its `back()`; on liminal-libs
1.110.1 and 1.111.0 alike. Each part taken out once fails one of them (10 of 10). The new script lines were not run by
hand. The label (2026-11-30): two updates that failed after their whole backups, the backup of the update undone kept
and put back, never a newer one (taken out, the row's `backup` fails it).

## 0.3.3 (2026-11-25)

Its tests pass on Linux (CI's ubuntu runners failed two). Nothing the plugin does changed.
- The tests' world is Windows whatever runs them: `KubernetesPlugin(system=...)` gives the system `sys.platform` says
  unless given, and the tests' world gives "win32" (it stood on the test runner's own: on Linux its kind cluster's
  stack came out "linux", which its stand-in Windows firewall does not route). `WSL_DISTRO_NAME` is out of every test.
- New tests of this machine's kubectl on a Linux machine of its own (stack and firewall "linux") and inside a WSL
  distribution (stack "wsl", the Windows firewall's), run on every system; the stack is said by
  `containers.stack_of`, as the other container plugins say it.

## 0.3.2 (2026-11-25)

On liminal-libs 1.97.0, whose update takes an engine's pull as an install's does (P1). Needs liminal-libs>=1.97.0.
- 0.3.1's workaround is gone: an update's work is no longer handed a runtime whose pull answers the pinned digest
  (`digest_pull`, the `apply_plan` override and its thread-local); every pull answers `containers.PULLED_BY_ENGINE`
  (the kubelet pulls `<ref>@<digest>` as the pod starts), said so on the update's lines too.

## 0.3.1 (2026-11-25)

On liminal-libs 1.95.0's hooks (SERVICE-INTERFACE.md §9.2); needs liminal-libs>=1.95.0.
- **What you define first, as the library's settings**: `TARGET_SETTINGS` (Namespace, Storage class, and a Claim size
  per service), `SETTING_HOOKS` spread into its hooks and its page-only hooks; `set_cluster` and `set_claim_size` are
  gone, onto `set_target_setting` with `check_target_setting` doing their checks: a cluster of this machine alone; a
  namespace that is not there kept only on your second confirmation (`confirm`); one holding what is not Liminal's
  refused; another refused while Liminal's services or their claims are in the one set; a storage class the cluster has;
  a size in Mi, Gi or Ti. A namespace or a storage class is not cleared while services or their data are there. The
  base's gate, hosting's `unset`, its Yours to define table and Set… form say the same (its own Clusters for services
  table and forms are gone). Still no default: Liminal picks none of them.
- **What 0.3.0 kept stays readable**: `KUBERNETES_CLUSTERS` is read for a cluster until one of its settings is set
  again, then moved into `KUBERNETES_TARGET_SETTINGS` whole (so setting one keeps the others).
- **The namespace is made when you set it** (the user, 2026-11-25: "When you set it"): one that is not there is made
  (`kubectl create namespace`) by `set_target_setting` on your second confirmation (`confirm`), from the page alone,
  its lines said; no plan makes one, and an install on a namespace gone since is refused ("set this cluster's
  namespace on its page again"). It declares no `MORE_ACCEPTS`. Never labelled or deleted.
- **Its network in the library's words**: `network_want` answers the pods' range as found (the first IPv4 one its nodes
  say), `assigns="kubernetes"`, shared, no route: the firewall reserves it as it is and hands out no address. Since the
  base never drops a shared network, the service's own NetworkPolicy goes with its last part's Remove.
- **Pulled by its engine**: `pull` answers `containers.PULLED_BY_ENGINE` (the kubelet pulls by digest as the pod
  starts), said as such on the work. An update's work alone still answers the pinned digest, as 0.3.0 did: liminal-libs
  1.95.0's update checks the digest itself and takes no `PULLED_BY_ENGINE` (install's and an added part's do).
- **A seed asks the image's shell** (`ImagePin.has_shell`, its `tar` where `shell` is not said).
- A volume's `least` is checked against the claim size you set (the base's).
- Unchanged, as the user decided: bare Pods with `restartPolicy: Never`, never restarted after a crash; the ConfigMap
  that keeps a stopped part (SERVICE-INTERFACE K11); an engine that is off is never started.

## 0.3.0 (2026-11-25)

Kubernetes hosts Liminal's services: liminal-libs 1.93.0's one "run a service" interface (`ContainerHost`), through a
runtime of its own (`services.KubeRuntime`), on this machine's clusters, k3s inside Liminal-Ubuntu first. Monday list
items 34 and 35's foundation; service-containers-design §4.3, and the networking design's §8; with the user's answers of
2026-11-25: "Bare Pods, no restart" and "user has to define these things before creating instances". Needs
liminal-libs>=1.93.0.
- **Its targets**: each context whose server is this machine's (a loopback address, `kubernetes.docker.internal`), or
  whose kubectl runs inside a running Liminal distribution (k3s), ready while its cluster answers and its nodes can be
  read; a server elsewhere is "not here" (decision 13: a service's data stays on this machine); a kubectl in a stopped
  distribution is not even looked for, and a distribution stopped since it was read refuses every plan before any
  command. Its nodes say which balancer binds their addresses (Docker Desktop's on this PC's own; k3s' ServiceLB; none),
  where this machine reaches a published port, their architecture, their pods' ranges and the images they hold; they are
  read only once a service plugin asked, a grant, a setting, a plan or a work is held, or the shown context has one of
  Liminal's services (otherwise its page asks nothing more than before).
- **What you define first, per cluster** (its page's Clusters for services, kept through the login as
  `KUBERNETES_CLUSTERS`; Set… and Claim size…, its page's alone): the namespace, the storage class and each service's
  claim size. Nothing of the cluster's is guessed: until they are set, every plan there is refused in words ("set this
  cluster's namespace on its page first", its storage class, "set the claim size of jenkins/ci …"). No namespace is ever
  made, labelled or deleted by a plan: one you name that is not there is made (`kubectl create namespace`) only on your
  second confirmation on the page (`create`); one that holds anything that is not Liminal's (beyond what every namespace
  holds of its own) is refused, when you set it and again at each plan: never shared, the stricter of the two paths. A
  storage class that is not there is refused; another namespace is refused while services or their claims of Liminal's
  are in the one set.
- **Its objects**, applied with `kubectl apply --server-side --field-manager=liminal --force-conflicts -f -`, their JSON
  on standard input (`Kubectl.call`: kubectl given standard input, bytes and a file; through WSL as `wsl -d <distribution>
  --exec kubectl`, so that a backup's bytes cross unchanged), in the namespace you set. Per part, named as the interface
  names its container: a ConfigMap keeping the part while it is stopped (its Pod's, Service's and ports' policy's
  manifests; the interface's labels as its annotations, since a label's value holds no `/`), and while it runs a bare Pod
  of that name, `restartPolicy: Never` (decision 6: a crashed service stays down, its exit code and last lines read for
  the page), made by Start and deleted by Stop, so one Pod at most and the old one always gone before the new one
  (`<ref>@<digest>` with IfNotPresent; its memory limit; a nodeSelector on kubernetes.io/os; terminationGracePeriodSeconds
  from stop_s; readiness on its health port; fsGroup from its volume's owner; no service account token, no service
  links); a LoadBalancer Service for its ports, else a NodePort (decision 12 a, "differs": its port at the node's address
  is one from 30000 to 32767, read back from the Service); a Secret for its secrets (the value on standard input alone,
  read by `secretKeyRef`; `accept_kept_secret` says it lives in the cluster's datastore, k3s' unencrypted unless set up
  so); a NetworkPolicy for its ports. The Service, Secret and ports' policy are the part's while its current or previous
  ConfigMap is. Per volume a claim (ReadWriteOnce, the storage class and the size you set), its volume set to Retain once
  bound. Per service a NetworkPolicy, `liminal-<owner>-<name>`: its pods take nothing in but from each other and on their
  published ports. Nothing is made over a claim, a policy or a part of that name that is not the service's own.
- **Its mapping of the interface**: the previous container is the part's ConfigMap renamed …-previous, as Docker renames
  its container; a rollback names it back, the base's kept backup put back when asked. A pull is the kubelet's, by
  digest, as the pod starts ("differs"); a seed is written into its new claim by a throwaway pod of the service's own
  image, run as the volume's owner, from a ConfigMap, never over a file already there (an image pinned without tar takes
  no seed: "cannot"); an update's backup is a tar through its own image's tar in a throwaway pod (`kubectl exec`), a
  rollback's restore the same, and a stopped service's readable file is read the same way. Remove deletes a part's Pod,
  ConfigMap, Service, Secret and NetworkPolicy, never a claim; Delete its data sets each claim's volume to Delete, then
  deletes the claim, so that its provisioner deletes its files.
- **Its fit says what differs**: the pull; the network (its pods take the cluster's own addresses, not the subnet the
  firewall hands out, which is held for its names); a NodePort; a port for this machine alone on Docker Desktop's
  balancer or on k3s' ServiceLB outside WSL. Its lifecycle is exact: nothing restarts a bare Pod.
- **Its page** gains Liminal's services, Waiting for your answer, Service plugins and Kept data (the base's) and Clusters
  for services (its own). Its own changes (choose_context, choose_namespace, scale, restart, delete_pod, set_cluster,
  set_claim_size) are its page's alone (PAGE_ONLY_HOOKS), its reads declared (READ_HOOKS: refresh, logs); Delete… of a
  service's Pod is refused, pointing at its owner's page.
- Its API cards name every command a service's plans and its settings run (apply, create namespace, patch, wait, exec;
  get, delete and logs of more kinds) and what each sends the API server.
- Tests: `test_services.py` (k3s inside Liminal-Ubuntu, kind on this machine and a cluster elsewhere, on the stand-in
  cluster `kubefake.py`, the library's stand-in firewall and WSL plugin, attached to a real apps.App: the settings and
  their refusals, the manifests on standard input, the canary secret, a crash left down, the stopped distribution, the
  guards, the previous part, the conformance sequence); each of its 30 gates taken out once made a test fail.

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
