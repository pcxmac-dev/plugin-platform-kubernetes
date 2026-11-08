"""`python -m plugin_platform_kubernetes ...`: the plugin from the command line (the platform's page asks the same hooks).
`status` prints the status as the page gets it; `contexts` each context in a line; `nodes` and `namespaces` the table
of the context named, `pods`, `deployments` and `services` of the context and the namespace named (`*`: every one; the
ones the page would show unless named); `logs` a pod's last lines; `scale`, `restart` and `delete` change what they say,
`--gone` accepting what the page asks again (a pod no controller makes again deleted). A kubectl in a stopped WSL
distribution is not asked, and not started."""
from __future__ import annotations

import json
import sys

from . import MACHINE, Refusal
from .kubectl import KubeError

USAGE = ("python -m plugin_platform_kubernetes status | contexts | nodes|namespaces [CONTEXT] | pods|deployments|services "
         "[CONTEXT [NAMESPACE]] | logs CONTEXT NAMESPACE/POD [LINES] [--container NAME] [--previous] "
         "| scale CONTEXT NAMESPACE/DEPLOYMENT REPLICAS | restart CONTEXT NAMESPACE/DEPLOYMENT | delete CONTEXT NAMESPACE/POD [--gone]")
TABLES = {"nodes": "Nodes", "namespaces": "Namespaces", "pods": "Pods", "deployments": "Deployments", "services": "Services"}


def flat(c) -> str:
    """A table's cell as text: its words with what is beneath in brackets; a button is left out."""
    if isinstance(c, dict):
        if "form" in c:
            return ""
        return f"{c.get('text', '')} ({c['sub']})" if c.get("sub") else str(c.get("text", ""))
    return str(c)


def said(answer: dict) -> int:
    print(answer.get("said", ""))
    for line in answer.get("lines") or []:
        print(f"  {line}")
    return 0 if answer.get("ok", True) else 1


def option(rest: list[str], name: str) -> tuple[str | None, list[str]]:
    """`--name VALUE` taken out of the arguments."""
    if name in rest:
        i = rest.index(name)
        if i + 1 < len(rest):
            return rest[i + 1], rest[:i] + rest[i + 2:]
        raise ValueError(f"{name} needs a value")
    return None, rest


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    what, rest = (argv[0], argv[1:]) if argv else ("status", [])
    flags = {f for f in ("--gone", "--previous") if f in rest}
    rest = [r for r in rest if r not in flags]
    try:
        container, rest = option(rest, "--container")
        if what == "status" and not rest:
            s = MACHINE.status()
            print(json.dumps(s, indent=1))
            return 0 if s.get("valid") else 1
        if what == "contexts" and not rest:
            s = MACHINE.status()
            table = s["tables"][0]
            for row in table["rows"]:
                print("  ".join(x for x in (flat(c) for c in row) if x))
            if not table["rows"]:
                print(s["why"])
            return 0 if s.get("valid") else 1
        if what in TABLES and len(rest) <= (1 if what in ("nodes", "namespaces") else 2):
            if rest:
                MACHINE.choose_context(rest[0])
            if len(rest) > 1:
                MACHINE.choose_namespace(rest[1])
            s = MACHINE.status()
            table = next((t for t in s["tables"] if t["title"] == TABLES[what]), None)
            if table is None:
                print(next((t.get("empty") for t in s["tables"] if t["title"] == "Nodes"), None) or s["why"], file=sys.stderr)
                return 1
            print(f"{table['title']} {table.get('note', '')}".strip())
            for row in table["rows"]:
                print("  " + "  ".join(x for x in (flat(c) for c in row) if x))
            if not table["rows"]:
                print(f"  {table.get('empty', 'none')}")
            return 0
        if what == "logs" and len(rest) in (2, 3):
            return said(MACHINE.logs(rest[0], rest[1], container, rest[2] if len(rest) > 2 else None, "--previous" in flags))
        if what == "scale" and len(rest) == 3:
            return said(MACHINE.scale(*rest))
        if what == "restart" and len(rest) == 2:
            return said(MACHINE.restart(*rest))
        if what == "delete" and len(rest) == 2:
            return said(MACHINE.delete_pod(rest[0], rest[1], "--gone" in flags))
    except Refusal as e:
        print(f"refused: {e}" + (" (--gone does it anyway)" if e.accept == "gone" else ""), file=sys.stderr)
        return 1
    except ValueError as e:
        print(f"refused: {e}", file=sys.stderr)
        return 1
    except KubeError as e:
        print(f"failed: {e}", file=sys.stderr)
        return 1
    print(USAGE, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
