#!/usr/bin/env python3
"""Prints for each trace file how many traces have operations of two threads that overlap in time."""
import json
import pathlib
import sys

for path in sorted(pathlib.Path(sys.argv[1]).glob('*.ndjson')):
    traces = overlapping = events = 0
    for line in path.open():
        operations = [(e['start'], e['end'], thread) for thread, es in json.loads(line)['threads'].items() for e in es]
        traces += 1
        events += len(operations)
        overlapping += any(a[2] != b[2] and a[0] < b[1] and b[0] < a[1] for a in operations for b in operations)
    print(f'{path.stem}: {traces} traces, {events} operations, {overlapping} traces with overlap')
