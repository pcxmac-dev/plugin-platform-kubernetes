# Changelog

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
