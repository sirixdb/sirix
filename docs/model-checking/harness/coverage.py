#!/usr/bin/env python3
"""Counts the actions of each model that an accepted trace took (called by check-traces.sh)."""
import collections
import pathlib
import re
import sys

# Actions without a counterpart in the present code: proposed repairs.
REPAIRS = {
    "commit": {"RecoverRecords", "TruncAlign", "TruncAlignForce"},
}

root, work, models = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3:]


# The end of a finite program, which lets TLC tell it from a deadlock, and what only wraps an action.
GHOSTS = {"Finished", "Kept"}


def definition(text, name):
    """The body of an operator, or None."""
    found = re.search(rf"^{name}(?:\([^)]*\))? ==(.*?)(?=^\S|\Z)", text, re.S | re.M)
    return found and found.group(1)


def actions(text, name="Next"):
    """The names of the actions that Next offers; a disjunction of actions is replaced by its parts."""
    names = []
    for part in dict.fromkeys(re.findall(r"\b([A-Z][A-Za-z0-9]+)\b", definition(text, name))):
        body = definition(text, part)
        if body is None or part in GHOSTS:
            continue
        names += [part] if "'" in body or "UNCHANGED" in body or "Goto(" in body or "Step(" in body and part != "HardenStep" \
            else actions(text, part)
    return list(dict.fromkeys(names))


total = hit = 0
for model in models:
    spec = next(p for p in (root / model).glob("*.tla") if not p.stem.endswith("Trace"))
    seen = collections.Counter()
    for log in work.glob(f"{model}.*.log"):
        text = log.read_text()
        if "Invariant Unexplained is violated" in text:
            seen.update(re.findall(r'act \|-> "([^"]+)"|act = "([^"]+)"', text) and
                        [a or b for a, b in re.findall(r'act \|-> "([^"]+)"|act = "([^"]+)"', text)])
    names = [name for name in actions(spec.read_text()) if name not in REPAIRS.get(model, set())]
    covered = [name for name in names if seen[name]]
    total, hit = total + len(names), hit + len(covered)
    print(f"{model}: {len(covered)}/{len(names)} actions; not taken: "
          f"{', '.join(n for n in names if not seen[n]) or 'none'}")
    print("  " + ", ".join(f"{n} {seen[n]}" for n in covered))
print(f"Real coverage: {hit}/{total} ({100 * hit // max(total, 1)}%)")
