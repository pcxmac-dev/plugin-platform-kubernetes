"""What the Kubernetes plugin attaches to (plugin API 2.2; the user, 2026-11-11: "each plugin should reflect the the API
its attached to, and present links that provide documentation ... it should also expose more of what the API is
about"): kubectl, and the Kubernetes API every cluster's API server serves, which kubectl speaks for the plugin. Each part
of each is named with what the plugin does with it, each call it makes with what for, and the notable ones it does not
make; every address was read on kubernetes.io (and the project's GitHub) on 2026-11-11."""
from __future__ import annotations

from liminal_libs.sources.apis import Api, Area, Call, Link

VERIFIED = "2026-11-11"
KUBECTL = "kubectl"
KUBE_API = "Kubernetes API"

_K = "https://kubernetes.io/docs/reference/kubectl/generated/"
_API = "https://kubernetes.io/docs/reference/kubernetes-api/"
_POD = _API + "core/pod-v1/"
_DEPLOYMENT = _API + "apps/deployment-v1/"
_CLAIM = _API + "core/persistent-volume-claim-v1/"
_POLICY = _API + "networking/network-policy-v1/"
_CONFIG = _API + "core/config-map-v1/"
_SVC = "inside an approved plan's work alone (0.3.0)"


def _cmd(name: str) -> str:
    return f"{_K}kubectl_{name}/"


KUBECTL_CLI = Api(
    name=KUBECTL, maker="The Kubernetes project (CNCF)", kind="command",
    about=("Kubernetes' command line: it reads a kubeconfig (the clusters, the users and the contexts pairing them) and "
           "speaks each cluster's API for every kind of object. The plugin runs kubectl (this machine's, or one inside a WSL "
           "distribution of Liminal's own), always naming the context and a request timeout, its answers read as JSON."),
    base="kubectl (or wsl -d Liminal-<distribution> --exec kubectl) --context=NAME",
    version="any kubectl within one minor version of its cluster's API server (the version skew policy); read against 1.37",
    auth=("the kubeconfig's, per context: a client certificate, a bearer token or an exec plugin (a cloud's sign-in); "
          "kubectl config view leaves the secrets out of what the plugin reads"),
    limits="none of its own; the API server's (the Kubernetes API's)",
    costs=("nothing of its own; on a cloud's cluster (EKS, AKS, GKE and the like) more replicas can mean more (billed) nodes where an autoscaler adds them, so Scale… can raise that cloud's bill"),
    links=(
        Link("kubectl", "https://kubernetes.io/docs/reference/kubectl/", "docs"),
        Link("kubectl commands", _K + "kubectl/", "reference"),
        Link("kubectl Quick Reference", "https://kubernetes.io/docs/reference/kubectl/quick-reference/", "guide"),
        Link("Organizing cluster access (kubeconfig)",
             "https://kubernetes.io/docs/concepts/configuration/organize-cluster-access-kubeconfig/", "auth"),
        Link("Version skew policy", "https://kubernetes.io/releases/version-skew-policy/", "guide"),
        Link("Releases", "https://kubernetes.io/releases/", "changelog"),
        Link("Install tools", "https://kubernetes.io/docs/tasks/tools/", "tool"),
        Link("kubernetes/kubectl", "https://github.com/kubernetes/kubectl", "source"),
    ),
    areas=(
        Area("Reading objects", "get, describe, explain, api-resources, api-versions, events: objects and kinds read",
             _cmd("get"), covered="nodes, namespaces, pods, deployments and services read as JSON; each cluster's version "
                                  "(get --raw /version); an object read again before a change"),
        Area("Contexts and kubeconfig", "config: contexts, clusters and users listed, chosen, set", _cmd("config"),
             covered="the contexts, their clusters and servers (config view: secrets left out)"),
        Area("Version", "version: kubectl's own and the server's", _cmd("version"), covered="each kubectl's own version"),
        Area("Scaling", "scale and autoscale: a workload's replicas", _cmd("scale"), covered="a deployment scaled"),
        Area("Rollouts", "rollout: restart, status, history, undo, pause, resume", _cmd("rollout"),
             covered="a deployment's rollout restarted"),
        Area("Deleting", "delete: objects deleted by name, label or file", _cmd("delete"),
             covered="a pod deleted; a service's objects removed, its claims only by Delete its data…"),
        Area("Logs and debugging", "logs, attach, exec, port-forward, proxy, cp, debug, top", _cmd("logs"),
             covered="a pod's last log lines (this run or the one before); a service's readable file, backup and restore "
                     "(exec)"),
        Area("Making and changing objects", "create, apply, edit, patch, replace, set, label, annotate, expose, run, diff, "
                                            "kustomize, wait", _cmd("apply"),
             covered="a service's objects applied server-side from standard input, its volume's reclaim policy set "
                     "(patch), each step waited for (wait); a namespace you name made on your second confirmation "
                     "(create)"),
        Area("Cluster management", "cluster-info, cordon, uncordon, drain, taint, certificate", _cmd("drain")),
        Area("Access checks", "auth can-i and auth whoami: what a user may do", _cmd("auth")),
        Area("Plugins and preferences", "plugin, kuberc, completion, options", _cmd("plugin")),
    ),
    calls=(
        Call("kubectl version --client -o json", "kubectl's own version", "Version",
             used="each kubectl's version (the contexts table)", docs=_cmd("version")),
        Call("kubectl config view -o json", "the kubeconfig: contexts, clusters, users (secrets left out)",
             "Contexts and kubeconfig", used="the Kubernetes contexts table",
             docs=f"{_K}kubectl_config/kubectl_config_view/"),
        Call("kubectl get --raw /version", "the API server's version (GET /version)", "Reading objects",
             used="whether each context's cluster answers (5 s), and its version", docs=_cmd("get")),
        Call("kubectl get nodes,namespaces,pods,deployments,services -A -o json", "the five kinds at once, in every namespace "
             "(-n NAMESPACE for one; one kind at a time when that is refused)", "Reading objects",
             used="the Nodes, Namespaces, Pods, Deployments and Services tables", docs=_cmd("get")),
        Call("kubectl get deployment NAME -o json", "one object read (a deployment, a pod)", "Reading objects",
             used="a deployment or a pod read again before it is changed; a service's part, Pod, claim, volume and "
                  "network policy read back; a namespace and a storage class you name, and what the namespace holds "
                  "(0.3.0)", docs=_cmd("get")),
        Call("kubectl scale deployment/NAME --replicas=N --current-replicas=M", "a deployment's replicas set, only if it "
             "still wants M", "Scaling", used="Scale… a deployment (0 to 100 replicas)", docs=_cmd("scale"), writes=True),
        Call("kubectl rollout restart deployment/NAME", "its pods replaced as its rollout strategy says", "Rollouts",
             used="Restart… a deployment's rollout", docs=f"{_K}kubectl_rollout/kubectl_rollout_restart/", writes=True),
        Call("kubectl delete pod NAME --wait=false", "a pod deleted, its grace period kept", "Deleting",
             used="Delete… a pod (one no controller makes again only once accepted again; never a service's); a "
                  "service's Stop (its Pod, --grace-period from stop_s) and Remove… (its ConfigMap, Pod, Service, Secret "
                  "and network policies), a throwaway pod after its step, and its claims by Delete its data… alone "
                  "(asked twice)", docs=_cmd("delete"), writes=True),
        Call("kubectl logs POD --tail N --timestamps", "a container's last lines (-c CONTAINER, --previous for the run "
             "before)", "Logs and debugging", used="Read a pod's log; a service's log, running or ended (logs pod/NAME)",
             docs=_cmd("logs")),
        Call("kubectl apply --server-side --field-manager=liminal --force-conflicts -f -", "objects made or changed "
             "server-side from standard input", "Making and changing objects",
             used=("a service's objects (its claims, Secret, Service, network policies, the ConfigMap it is kept in, its "
                   "bare Pod, and throwaway pods of its image), their JSON on standard input, a Secret's value there "
                   "alone, never a namespace, " + _SVC), docs=_cmd("apply"), writes=True),
        Call("kubectl create namespace NAME", "a namespace made", "Making and changing objects",
             used="a namespace you named for Liminal's services, made on your second confirmation on the page alone",
             docs=_cmd("create"), writes=True),
        Call("kubectl patch persistentvolume NAME --type=merge -p JSON", "an object changed by a merge patch",
             "Making and changing objects",
             used=("a service's volume set to Retain once bound; set to Delete just before Delete its data… deletes its "
                   "claim, so that its files go with it"), docs=_cmd("patch"), writes=True),
        Call("kubectl wait --for=CONDITION KIND/NAME --timeout=300s", "until an object's condition holds",
             "Making and changing objects", used="a claim bound, a throwaway pod ready or done", docs=_cmd("wait")),
        Call("kubectl describe pod NAME", "an object in words, with its events", "Reading objects", docs=_cmd("describe")),
        Call("kubectl events", "the cluster's events", "Reading objects", docs=_cmd("events")),
        Call("kubectl exec POD -- COMMAND", "a command run in a container", "Logs and debugging", docs=_cmd("exec"),
             writes=True, used=("a service's readable file (cat, its spec names it), an update's backup (tar -c) and a "
                                "rollback's restore (tar -x beside what the claim holds, then swapped: 0.3.4) through "
                                "its own image in a throwaway pod; a backup's and a restore's with --request-timeout=0")),
        Call("kubectl port-forward POD PORT", "a local port forwarded to a pod", "Logs and debugging",
             docs=_cmd("port-forward")),
        Call("kubectl top pod", "pods' processor and memory use (the metrics server's)", "Logs and debugging",
             docs=_cmd("top")),
        Call("kubectl drain NODE", "a node emptied of its pods for maintenance", "Cluster management", docs=_cmd("drain"),
             writes=True),
        Call("kubectl auth can-i VERB RESOURCE", "whether the user may do something", "Access checks", docs=_cmd("auth")),
        Call("kubectl config use-context NAME", "kubectl's current context changed (the kubeconfig written)",
             "Contexts and kubeconfig", docs=_cmd("config"), writes=True),
    ),
    verified=VERIFIED)

KUBERNETES_API = Api(
    name=KUBE_API, maker="The Kubernetes project (CNCF)", kind="rest",
    about=("The HTTP API of a cluster's API server: every object of the cluster (pods, deployments, services, nodes, "
           "namespaces and every other kind) read, watched, made, changed and deleted, by API group and version. The plugin "
           "reaches it only through kubectl: each call below is what kubectl sends for one of its commands."),
    base="https://<the context's API server> (the kubeconfig's server)",
    version="Kubernetes 1.37 (core/v1, apps/v1)",
    auth=("a client certificate, a bearer token (a service account's or a cloud's) or an exec plugin, as the kubeconfig "
          "says; what each may do is RBAC's"),
    limits=("API Priority and Fairness queues the requests by priority level; the API server takes at most 400 requests and "
            "200 changes in flight by default (--max-requests-inflight, --max-mutating-requests-inflight), 429 past them"),
    costs=("nothing of its own; on a cloud's cluster (EKS, AKS, GKE and the like) more replicas can mean more (billed) nodes where an autoscaler adds them, so Scale… can raise that cloud's bill"),
    links=(
        Link("Kubernetes API reference", _API, "reference"),
        Link("API overview", "https://kubernetes.io/docs/reference/using-api/", "docs"),
        Link("Kubernetes API concepts", "https://kubernetes.io/docs/reference/using-api/api-concepts/", "guide"),
        Link("API health endpoints", "https://kubernetes.io/docs/reference/using-api/health-checks/", "guide"),
        Link("Authenticating", "https://kubernetes.io/docs/reference/access-authn-authz/authentication/", "auth"),
        Link("API Priority and Fairness", "https://kubernetes.io/docs/concepts/cluster-administration/flow-control/",
             "limits"),
        Link("kube-apiserver (its in-flight limits)",
             "https://kubernetes.io/docs/reference/command-line-tools-reference/kube-apiserver/", "limits"),
        Link("Kubernetes changelogs", "https://github.com/kubernetes/kubernetes/tree/master/CHANGELOG", "changelog"),
        Link("OpenAPI specification", "https://github.com/kubernetes/kubernetes/tree/master/api/openapi-spec", "spec"),
    ),
    areas=(
        Area("Core", "core/v1: pods, nodes, namespaces, services, config maps, secrets, volumes, events …", _API + "core/",
             covered="nodes, namespaces, pods and services read; a pod's log read; a pod deleted; a service's claims, "
                     "volumes, Secret, Service, config maps and bare Pods applied and deleted, a namespace you named made "
                     "(0.3.0)"),
        Area("Apps", "apps/v1: deployments, replica sets, stateful sets, daemon sets", _API + "apps/",
             covered="deployments read, scaled (their scale subresource) and restarted (a patch)"),
        Area("Version and health", "GET /version, /livez, /readyz", "https://kubernetes.io/docs/reference/using-api/health-checks/",
             covered="each cluster's version"),
        Area("Batch", "jobs and cron jobs", _API + "batch/", covered="a namespace's jobs read: whether it holds another's"),
        Area("Autoscaling", "horizontal pod autoscalers", _API + "autoscaling/"),
        Area("Networking", "ingresses, network policies, IP addresses", _API + "networking/",
             covered="a service's network policies applied, read and deleted"),
        Area("Storage", "storage classes, CSI drivers and nodes, volume attachments", _API + "storage/",
             covered="the storage class you name read"),
        Area("Policy", "pod disruption budgets", _API + "policy/"),
        Area("Rbac", "roles, cluster roles and their bindings", _API + "rbac/"),
        Area("Certificates", "certificate signing requests", _API + "certificates/"),
        Area("Coordination", "leases", _API + "coordination/"),
        Area("Discovery", "endpoint slices", _API + "discovery/"),
        Area("Events", "events.k8s.io's events", _API + "events/"),
        Area("Flowcontrol", "API Priority and Fairness' own objects", _API + "flowcontrol/"),
        Area("Scheduling", "priority classes", _API + "scheduling/"),
        Area("Node", "runtime classes", _API + "node/"),
        Area("Resource", "dynamic resource allocation (devices claimed by pods)", _API + "resource/"),
        Area("Admissionregistration", "admission webhooks and policies", _API + "admissionregistration/"),
        Area("Apiextensions", "custom resource definitions", _API + "apiextensions/"),
        Area("Apiregistration", "aggregated API services", _API + "apiregistration/"),
        Area("Apiserverinternal", "storage version tracking", _API + "apiserverinternal/"),
        Area("Lifecycle", "lifecycle resources", _API + "lifecycle/"),
        Area("Storagemigration", "storage version migrations", _API + "storagemigration/"),
    ),
    calls=(
        Call("GET /version", "the API server's version", "Version and health", used="whether each cluster answers, its version"),
        Call("GET /api/v1/nodes", "the nodes", "Core", used="the Nodes table", docs=_API + "core/node-v1/"),
        Call("GET /api/v1/namespaces", "the namespaces", "Core", used="the Namespaces table", docs=_API + "core/namespace-v1/"),
        Call("GET /api/v1/pods", "every namespace's pods (/api/v1/namespaces/{namespace}/pods for one)", "Core",
             used="the Pods table", docs=_POD + "#get-list-all-namespaces"),
        Call("GET /apis/apps/v1/deployments", "every namespace's deployments (…/namespaces/{namespace}/deployments for one)",
             "Apps", used="the Deployments table", docs=_DEPLOYMENT + "#get-list-all-namespaces"),
        Call("GET /api/v1/services", "every namespace's services (…/namespaces/{namespace}/services for one)", "Core",
             used="the Services table", docs=_API + "core/service-v1/"),
        Call("GET /api/v1/namespaces/{namespace}/pods/{name}", "one pod", "Core", used="a pod read before it is deleted",
             docs=_POD + "#get-read"),
        Call("GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}", "one deployment", "Apps",
             used="a deployment read before it is scaled or restarted", docs=_DEPLOYMENT + "#get-read"),
        Call("GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale", "a deployment's scale subresource", "Apps",
             used="Scale…: its replicas checked (--current-replicas)", docs=_DEPLOYMENT + "#get-read-scale"),
        Call("PUT /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale", "its replicas set", "Apps",
             used="Scale… a deployment", docs=_DEPLOYMENT + "#put-replace-scale", writes=True),
        Call("PATCH /apis/apps/v1/namespaces/{namespace}/deployments/{name}", "a deployment patched (rollout restart: its "
             "template's kubectl.kubernetes.io/restartedAt)", "Apps", used="Restart… a deployment's rollout",
             docs=_DEPLOYMENT + "#patch-patch", writes=True),
        Call("DELETE /api/v1/namespaces/{namespace}/pods/{name}", "a pod deleted", "Core",
             used="Delete… a pod; a service's Stop; a throwaway pod after its step", docs=_POD + "#delete-delete",
             writes=True),
        Call("POST /api/v1/namespaces", "a namespace made", "Core", used="a namespace you named, on your second "
             "confirmation", docs=_API + "core/namespace-v1/", writes=True),
        Call("GET /api/v1/namespaces/{name}", "one namespace", "Core", used="whether the namespace you name is there",
             docs=_API + "core/namespace-v1/"),
        Call("GET /apis/storage.k8s.io/v1/storageclasses/{name}", "one storage class", "Storage",
             used="whether the storage class you name is there", docs=_API + "storage/storage-class-v1/"),
        Call("GET /api/v1/namespaces/{namespace}/configmaps", "a namespace's config maps", "Core",
             used="Liminal's services (each part kept in one), and whether a namespace holds another's",
             docs=_CONFIG),
        Call("GET /api/v1/namespaces/{namespace}/configmaps/{name}", "one config map", "Core",
             used="a service's part read back", docs=_CONFIG),
        Call("PATCH /api/v1/namespaces/{namespace}/configmaps/{name}", "a config map applied (server-side)", "Core",
             used=("a service's part kept, renamed for a rollback (0.3.5: …-before until its update's new part has "
                   "answered, then …-previous, the older …-previous deleted only then); its seeds for its seed pod"),
             docs=_CONFIG, writes=True),
        Call("DELETE /api/v1/namespaces/{namespace}/configmaps/{name}", "a config map deleted", "Core",
             used="a service's Remove…; the seeds once written", docs=_CONFIG, writes=True),
        Call("GET /api/v1/namespaces/{namespace}/secrets", "a namespace's Secrets", "Core",
             used="whether a namespace holds another's", docs=_API + "core/secret-v1/"),
        Call("PATCH /api/v1/namespaces/{namespace}/secrets/{name}", "a Secret applied (server-side)", "Core",
             used="a service's secrets, from standard input alone", docs=_API + "core/secret-v1/", writes=True),
        Call("DELETE /api/v1/namespaces/{namespace}/secrets/{name}", "a Secret deleted", "Core",
             used="a service's Remove…", docs=_API + "core/secret-v1/", writes=True),
        Call("PATCH /api/v1/namespaces/{namespace}/services/{name}", "a Service applied (server-side)", "Core",
             used="a service's ports: a LoadBalancer, else a NodePort", docs=_API + "core/service-v1/", writes=True),
        Call("DELETE /api/v1/namespaces/{namespace}/services/{name}", "a Service deleted", "Core",
             used="a service's Remove…", docs=_API + "core/service-v1/", writes=True),
        Call("PATCH /api/v1/namespaces/{namespace}/pods/{name}", "a pod applied (server-side)", "Core",
             used="a service's bare Pod (Start), and throwaway pods of its image", docs=_POD, writes=True),
        Call("GET /api/v1/namespaces/{namespace}/persistentvolumeclaims", "a namespace's claims", "Core",
             used="Liminal's volumes, by their labels; whether a namespace holds another's", docs=_CLAIM),
        Call("GET /api/v1/namespaces/{namespace}/persistentvolumeclaims/{name}", "one claim", "Core",
             used="a claim found from before, its volume's name; kubectl wait until it is bound", docs=_CLAIM),
        Call("PATCH /api/v1/namespaces/{namespace}/persistentvolumeclaims/{name}", "a claim applied (server-side)",
             "Core", used="a service's claim, made at its install", docs=_CLAIM, writes=True),
        Call("DELETE /api/v1/namespaces/{namespace}/persistentvolumeclaims/{name}", "a claim deleted", "Core",
             used="Delete its data… and Forget… (asked twice)", docs=_CLAIM, writes=True),
        Call("GET /api/v1/persistentvolumes/{name}", "one volume", "Core", used="whether a claim's volume is Retain",
             docs=_API + "core/persistent-volume-v1/"),
        Call("PATCH /api/v1/persistentvolumes/{name}", "a volume patched", "Core",
             used="its reclaim policy: Retain once bound, Delete just before its claim is deleted",
             docs=_API + "core/persistent-volume-v1/", writes=True),
        Call("GET /apis/apps/v1/namespaces/{namespace}/statefulsets", "a namespace's stateful sets", "Apps",
             used="whether a namespace holds another's", docs=_API + "apps/stateful-set-v1/"),
        Call("GET /apis/apps/v1/namespaces/{namespace}/daemonsets", "a namespace's daemon sets", "Apps",
             used="whether a namespace holds another's", docs=_API + "apps/daemon-set-v1/"),
        Call("GET /apis/batch/v1/namespaces/{namespace}/jobs", "a namespace's jobs", "Batch",
             used="whether a namespace holds another's", docs=_API + "batch/job-v1/"),
        Call("GET /apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies", "a namespace's network policies",
             "Networking", used="a service's segment; whether a namespace holds another's", docs=_POLICY),
        Call("GET /apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies/{name}", "one network policy",
             "Networking", used="a service's network found from before", docs=_POLICY),
        Call("PATCH /apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies/{name}", "a network policy applied "
             "(server-side)", "Networking", used="a service's own policy and its ports'", docs=_POLICY, writes=True),
        Call("DELETE /apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies/{name}", "a network policy "
             "deleted", "Networking", used="a service's Remove…", docs=_POLICY, writes=True),
        Call("GET /api/v1/namespaces/{namespace}/pods/{name}/log", "a container's log", "Core", used="Read a pod's log",
             docs=_POD + "#get-read-log"),
        Call("GET /api/v1/watch/pods", "pods watched as they change", "Core", docs=_POD + "#get-watch-list-all-namespaces"),
        Call("POST /api/v1/namespaces/{namespace}/pods", "a pod made", "Core", docs=_POD + "#post-create", writes=True),
        Call("POST /apis/apps/v1/namespaces/{namespace}/deployments", "a deployment made", "Apps",
             docs=_DEPLOYMENT + "#post-create", writes=True),
        Call("DELETE /apis/apps/v1/namespaces/{namespace}/deployments/{name}", "a deployment deleted", "Apps",
             docs=_DEPLOYMENT + "#delete-delete", writes=True),
        Call("POST /api/v1/namespaces/{namespace}/pods/{name}/exec", "a command run in a container", "Core",
             used="a service's readable file, backup and restore (kubectl exec)", docs=_POD, writes=True),
        Call("POST /api/v1/namespaces/{namespace}/pods/{name}/eviction", "a pod evicted (as drain does)", "Core",
             docs=_POD, writes=True),
    ),
    verified=VERIFIED)

APIS = (KUBECTL_CLI, KUBERNETES_API)
