#!/usr/bin/env python3
"""Writes traces that did not happen, 20 for each set. The trace specs must reject every one of them.

    falsify.py TRACE_DIR OUT_DIR

One part of the state at the end is changed. A close that overlaps a move has several possible ends, so
of the traces of a close only those without an overlap are taken; they get a guard that stayed.
"""
import json
import pathlib
import sys

FINAL = {'guards': ('guard', lambda v: v + 1), 'stamp': ('closed', lambda v: not v),
         'slots': ('credit1', lambda v: v + 1), 'cache': ('map', lambda v: v + 1),
         'overflow': ('entries', lambda v: v + 3), 'fragments': ('guards', lambda v: v + 1)}


def falsify(kind, trace):
    """Changes the trace; False when it has nothing to change."""
    if kind == 'close':
        close = trace['threads']['closer'][0]
        if any(move['start'] < close['end'] and close['start'] < move['end'] for move in trace['threads']['reader']):
            return False
        trace['final']['page2'] = 1
        return True
    field, change = FINAL[kind]
    trace['final'][field] = change(trace['final'][field])
    return True


source, target = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
target.mkdir(parents=True, exist_ok=True)
for path in sorted(source.glob('*.ndjson')):
    traces = [json.loads(line) for line in path.open()]
    changed = [trace for trace in traces if falsify(path.stem.split('_')[0], trace)][:20]
    with (target / path.name).open('w') as out:
        for trace in changed:
            out.write(json.dumps(trace, separators=(',', ':')) + '\n')
