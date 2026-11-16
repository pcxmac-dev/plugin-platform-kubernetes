# Changelog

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
