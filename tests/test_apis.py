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
VALUED = {"-o", "-n", "-c", "-f", "--tail", "--raw"}  # flags that take the next word
# what kubectl sends the API server for each command the plugin runs (kubectl's own source for scale and rollout restart:
# --current-replicas reads the scale subresource and puts it back; a restart patches the template's restartedAt)
SENDS = {
    "version": set(), "config view": set(),  # kubectl's own: no request
    "get --raw": {"GET /version"},
    "get KIND": {"GET /api/v1/nodes", "GET /api/v1/namespaces", "GET /api/v1/pods", "GET /apis/apps/v1/deployments",
                 "GET /api/v1/services"},
    "get KIND NAME": {"GET /api/v1/namespaces/{namespace}/pods/{name}",
                      "GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}"},
    "scale": {"GET /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale",
              "PUT /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale"},
    "rollout restart": {"PATCH /apis/apps/v1/namespaces/{namespace}/deployments/{name}"},
    "delete": {"DELETE /api/v1/namespaces/{namespace}/pods/{name}"},
    "logs": {"GET /api/v1/namespaces/{namespace}/pods/{name}/log"},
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


def test_the_kubectl_card_names_every_command_the_plugin_runs_and_no_other():
    p, k = flows()
    ran = {verb(argv[1:]) for argv in k.calls}
    claimed = {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used}
    assert ran == claimed, ran ^ claimed
    assert {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used if c.writes} == {"scale", "rollout restart", "delete"}
    assert all(c.name.startswith("kubectl ") for c in card(cards.KUBECTL).calls)


def test_the_api_card_names_what_those_commands_send():
    api = card(cards.KUBE_API)
    used = {c.name for c in api.used}
    assert set().union(*SENDS.values()) == used
    assert set(SENDS) == {verb(c.name.split()[1:]) for c in card(cards.KUBECTL).used}
    assert {c.name for c in api.used if c.writes} == SENDS["rollout restart"] | SENDS["delete"] | {
        "PUT /apis/apps/v1/namespaces/{namespace}/deployments/{name}/scale"}
    assert not any(c.costs for a in kp.MACHINE.apis for c in a.calls)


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
