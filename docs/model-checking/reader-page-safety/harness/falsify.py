#!/usr/bin/env python3
"""Writes traces that did not happen, 20 for each set. The trace specs must reject every one of them.

    falsify.py TRACE_DIR OUT_DIR

One part of the state at the end is changed; the traces of a close get a guard that stayed.
"""
import json
import pathlib
import sys

FINAL = {'guards': ('guard', lambda v: v + 1), 'stamp': ('closed', lambda v: not v),
         'slots': ('credit1', lambda v: v + 1), 'cache': ('map', lambda v: v + 1),
         'overflow': ('entries', lambda v: v + 3), 'fragments': ('guards', lambda v: v + 1),
         'close': ('page2', lambda v: v + 1), 'writer': ('closed', lambda v: not v),
         'mini': ('entries', lambda v: v + 5), 'lookup': ('answer', lambda v: 1),
         'removal': ('guards', lambda v: v + 1)}


def falsify(kind, trace):
    field, change = FINAL[kind]
    trace['final'][field] = change(trace['final'][field])
    return trace


source, target = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
target.mkdir(parents=True, exist_ok=True)
for path in sorted(source.glob('*.ndjson')):
    traces = [json.loads(line) for line in path.open()]
    changed = [falsify(path.stem.split('_')[0], trace) for trace in traces[:20]]
    with (target / path.name).open('w') as out:
        for trace in changed:
            out.write(json.dumps(trace, separators=(',', ':')) + '\n')
