"""Prints the results of the clients as a list, one line per function.

usage: report.py DESIGN RESULTS...

DESIGN is docs/spot-api-architecture.md. Each row that is "supported" there must
have been called: by both connectors, or by the plain client if a connector does
not have the function or cannot present the reply. RESULTS are the outputs of the
clients.
"""

import re
import sys
from collections import defaultdict

INTERVALS = "1s 1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1M".split()
CLIENTS = ["go", "python", "plain"]
BY_CONNECTORS = {"REST", "WebSocket API", "Stream"}
KINDS = ["REST", "WebSocket API", "Stream", "Connection", "SBE stream", "REST in SBE", "WebSocket API in SBE", "Other"]


def rows(section):
    """Yields the names in the first cell of each row that is supported."""
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) > 1 and cells[1] == "supported":
            yield re.findall(r"`([^`]+)`", cells[0])


def supported(design):
    """Returns the functions of the design as (kind, name), in its order."""
    part = design.split("\n## Endpoints and streams\n")[1]
    sections = dict(s.split("\n", 1) for s in part.split("\n### ")[1:])
    found = []
    for names in rows(sections["REST"]):
        found += [(kind, name) for name in names for kind in ("REST", "REST in SBE")]
    for names in rows(sections["WebSocket API"]):
        found += [(kind, name) for name in names for kind in ("WebSocket API", "WebSocket API in SBE")]
    for names in rows(sections["JSON streams"]):
        if names[-1] == "@100ms":  # "each also with"
            names = names[:-1] + [name + "@100ms" for name in names[:-1]]
        for name in names:
            name = name if name[0] in "<!" else "<symbol>" + name
            found += [("Stream", name.replace("<interval>", i)) for i in (INTERVALS if "<interval>" in name else [""])]
    for names in rows(sections["SBE streams"]):
        found += [("SBE stream", name) for name in names]
    control = next(line for line in sections["JSON streams"].splitlines() if line.startswith("`/ws`"))
    found += [("Connection", name) for name in re.findall(r"`([^`]+)`", control)]
    return list(dict.fromkeys(found))


def main(design_path, *result_paths):
    with open(design_path, encoding="utf-8") as f:
        expected = supported(f.read())
    results = defaultdict(dict)  # (kind, name) -> client -> (result, detail)
    for path in result_paths:
        with open(path, encoding="utf-8") as f:
            for line in f:
                result, client, kind, name, detail = line.rstrip("\n").split("\t")
                old = results[kind, name].get(client)
                if old is None or old[0] != "FAIL":
                    results[kind, name][client] = result, detail

    errors, limits, last = [], [], None
    extra = [key for key in results if key not in expected]
    for key in sorted(expected + extra, key=lambda k: KINDS.index(k[0])):
        kind, name = key
        got = results.get(key, {})
        if kind != last:
            print(f"\n{kind:<42}" + "".join(f"{c:<8}" for c in CLIENTS))
            last = kind
        print(f"  {name:<40}" + "".join(f"{got[c][0].lower() if c in got else '-':<8}" for c in CLIENTS))
        if key in extra and kind != "Other":
            errors.append(f"{kind} {name}: the design does not have it")
        errors += [f"{kind} {name}: {c}: {detail}" for c, (result, detail) in got.items() if result == "FAIL"]
        limited = [f"{kind} {name}: {c}: {detail}" for c, (result, detail) in got.items() if result == "LIMIT"]
        limits += limited
        if limited and "plain" not in got:
            errors.append(f"{kind} {name}: the plain client has not called it")
        if kind in BY_CONNECTORS and name != "serverShutdown":
            errors += [f"{kind} {name}: {c} has not called it" for c in CLIENTS[:2] if c not in got]
        elif not got:
            errors.append(f"{kind} {name}: nobody has called it")

    if limits:
        print("\nlimit: the connector cannot make the call or present the reply, so the plain client checked it", *limits, sep="\n  ")
    if errors:
        print("\nFAIL", *errors, sep="\n  ")
        raise SystemExit(1)
    print(f"\nPASS: {len(expected)} functions of the design, {len(extra)} other checks")


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    main(*sys.argv[1:])
