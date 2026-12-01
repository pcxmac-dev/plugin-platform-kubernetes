"""What the plugin attaches to (plugin API 2.2; the user, 2026-11-11: "each plugin should reflect the the API its attached
to, and present links that provide documentation"): its cards are sound; the kubectl card names every command the
plugin runs (read from the stand-in kubectl as the plugin runs it) and none it does not; the Kubernetes API card names
the calls those commands send; its facts ask nothing; and, with LIMINAL_VENDOR_PAGES=1 alone, every address on them
answers (the only test here that reaches the network)."""
from __future__ import annotations

import os

import pytest

import plugin_platform_kubernetes as kp
from liminal_libs.sources import apis as A
from liminal_libs.sources.conformance import problems
from plugin_platform_kubernetes import apis as cards
from test_plugin import FakeCluster, Kubectl, here

TWO = {"auth", "certificate", "config", "plugin", "rollout", "set", "top"}  # commands of two words (kubectl rollout restart)
VALUED = {"-o", "-n", "-c", "-f", "-l", "-p", "--tail", "--raw"}  # flags that take the next word
NS_ = "/api/v1/namespaces/{namespace}"
NET = "/apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies"
APPS = "/apis/apps/v1/namespaces/{namespace}"
# what kubectl sends the API server for each command the plugin runs (kubectl's own source for scale and rollout restart:
# --current-replicas reads the scale subresource and puts it back; a restart patches the template's restartedAt)
SENDS = {
    "version": set(), "config view": set(),  # kubectl's own: no request
    "get --raw": {"GET /version"},
    "get KIND": {"GET /api/v1/nodes", "GET /api/v1/namespaces", "GET /api/v1/pods", "GET /apis/apps/v1/deployments",
                 "GET /api/v1/services",
                 # 0.3.0: a service's parts, claims and policies by their labels; what a namespace you name holds
                 f"GET {NS_}/configmaps", f"GET {NS_}/secrets", f"GET {NS_}/persistentvolumeclaims", f"GET {NET}",
                 f"GET {APPS}/statefulsets", f"GET {APPS}/daemonsets", "GET /apis/batch/v1/namespaces/{namespace}/jobs"},
    "get KIND NAME": {"GET /api/v1/namespaces/{namespace}/pods/{name}",
                      "GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}",
                      f"GET {NS_}/configmaps/{{name}}", f"GET {NS_}/persistentvolumeclaims/{{name}}",
                      "GET /api/v1/persistentvolumes/{name}", f"GET {NET}/{{name}}", "GET /api/v1/namespaces/{name}",
                      "GET /apis/storage.k8s.io/v1/storageclasses/{name}"},
    "scale": {"GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale",
              "PUT /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale"},
    "rollout restart": {"PATCH /apis/apps/v1/namespaces/{namespace}/deployments/{name}"},
    "delete": {"DELETE /api/v1/namespaces/{namespace}/pods/{name}",
               f"DELETE {NS_}/services/{{name}}", f"DELETE {NS_}/secrets/{{name}}", f"DELETE {NS_}/configmaps/{{name}}",
               f"DELETE {NS_}/persistentvolumeclaims/{{name}}", f"DELETE {NET}/{{name}}"},
    "logs": {"GET /api/v1/namespaces/{namespace}/pods/{name}/log"},
    # 0.3.0: a service's commands (server-side apply sends a PATCH of each object it names)
    "apply": {f"PATCH {NS_}/persistentvolumeclaims/{{name}}", f"PATCH {NS_}/secrets/{{name}}",
              f"PATCH {NS_}/services/{{name}}", f"PATCH {NS_}/configmaps/{{name}}", f"PATCH {NS_}/pods/{{name}}",
              f"PATCH {NET}/{{name}}"},
    "create": {"POST /api/v1/namespaces"},
    "patch": {"PATCH /api/v1/persistentvolumes/{name}"},
    "wait": {f"GET {NS_}/pods/{{name}}", f"GET {NS_}/persistentvolumeclaims/{{name}}"},
    "exec": {f"POST {NS_}/pods/{{name}}/exec"},
}


def verb(words) -> str:
    """A kubectl command by its command words, its context, timeout and namespace left out: get KIND, rollout restart."""
    words = [w for w in words if not w.startswith(("--context=", "--request-timeout="))]
    out, skip = [], False
    for i, w in enumerate(words):
        if skip:
            skip = False
            continue
        if w in VALUED and w != "--raw":
            skip = True
            continue
        out.append(w)
    if out[0] == "get":
        if "--raw" in out:
            return "get --raw"
        positional = [w for w in out[1:] if not w.startswith("-")]
        return "get KIND NAME" if len(positional) > 1 else "get KIND"
    return " ".join(out[:2]) if out[0] in TWO else out[0]


def card(name: str) -> A.Api:
    return next(a for a in kp.MACHINE.apis if a.name == name)


def flows():
    """The plugin doing everything it does, against a stand-in kubectl: the contexts read and asked, every namespace's
    objects and then one namespace's, a cluster that refuses a kind (read one kind at a time), a deployment scaled and
    restarted, a pod deleted, a log read. Every kubectl command, as run."""
    k = Kubectl(**{"kind-liminal": FakeCluster(), "docker-desktop": FakeCluster(forbidden={"Node"})})
    p, _ = here(k)
    p.status()
    p.choose_namespace("liminal")
    p.status()
    p.choose_context("docker-desktop")
    p.status()
    p.choose_context("kind-liminal")
    p.scale("kind-liminal", "liminal/web", 3)
    p.restart("kind-liminal", "liminal/worker")
    p.delete_pod("kind-liminal", "liminal/web-7d4b9c6f5-abcde")
    p.logs("kind-liminal", "liminal/worker-5f6d7c8b9-x2k4q", "worker", 50, "yes")
    return p, k


def test_its_cards_are_sound_and_written_for_plugin_api_2_2():
    p = kp.MACHINE
    assert p.api == "2.2" and problems(p) == [] and A.problems(p.apis) == []
    assert [a.name for a in p.apis] == [cards.KUBECTL, cards.KUBE_API]
    for a in p.apis:
        assert a.verified == "2026-11-11" and a.docs.startswith("https://kubernetes.io/") and a.used and a.covered
        assert all(c.area in {x.name for x in a.areas} for c in a.calls), a.name
        assert len(a.areas) > len(a.covered) and len(a.calls) > len(a.used)  # more of the API than the plugin uses
    assert p.interface()["apis"] == [cards.KUBECTL, cards.KUBE_API]


def test_the_kubectl_card_names_every_command_the_plugin_runs_and_no_other(tmp_path):
    p, k = flows()
    ran = {verb(argv[1:]) for argv in k.calls}
    # 0.3.0: every command a service's plans and its cluster settings run (FakeKube records them as the plugin sends
    # them), on k3s and on kind
    from test_services import node_port_flow, service_flow

    for fake in (service_flow(tmp_path / "k3s"), node_port_flow(tmp_path / "kind")):
        ran |= {verb(c["args"]) for c in fake.calls}
    claimed = {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used}
    assert ran == claimed, ran ^ claimed
    assert {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used if c.writes} == {
        "scale", "rollout restart", "delete", "apply", "create", "patch", "exec"}
    assert all(c.name.startswith("kubectl ") for c in card(cards.KUBECTL).calls)


def test_the_api_card_names_what_those_commands_send():
    api = card(cards.KUBE_API)
    used = {c.name for c in api.used}
    assert set().union(*SENDS.values()) == used
    assert set(SENDS) == {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used}
    assert {c.name for c in api.used if c.writes} == {n for n in used if n.split()[0] in ("PATCH", "PUT", "DELETE", "POST")}
    assert not any(c.costs for a in kp.MACHINE.apis for c in a.calls)


def test_the_card_says_a_part_is_kept_as_before_until_its_update_has_answered():
    """0.3.5 (liminal-libs 1.111.1; the user, 2026-11-30: "Keep it until answered"): a part set aside is kept as
    …-before until its update's new part has answered, then …-previous, the older one deleted only then: said where
    the card names what a part's ConfigMap is written for."""
    call = next(c for c in card(cards.KUBE_API).used
                if c.name.startswith("PATCH /api/v1/namespaces/{namespace}/configmaps/"))
    assert "…-before until its update's new part has answered" in call.used
    assert "the older …-previous deleted only then" in call.used


def test_its_facts_say_what_it_learned_and_ask_nothing():
    assert kp.KubernetesPlugin().api_facts() == {}  # nothing read yet: nothing asked
    p, k = flows()
    p.status()
    before = len(k.calls)
    facts = A.facts_of(p)
    assert len(k.calls) == before  # asked nothing to answer
    assert facts[cards.KUBECTL]["kubectl on this machine"].startswith("v1.")
    assert facts[cards.KUBE_API]["kind-liminal"].startswith("Kubernetes v1.")
    assert facts[cards.KUBE_API]["Shown"] == "kind-liminal, every namespace"


@pytest.mark.skipif(os.environ.get("LIMINAL_VENDOR_PAGES") != "1", reason="reaches the makers' pages: LIMINAL_VENDOR_PAGES=1")
def test_every_address_on_its_cards_answers(monkeypatch):
    monkeypatch.undo()  # this test alone reaches the network (conftest refuses it to every other)
    assert A.dead_links(kp.MACHINE.apis) == []
