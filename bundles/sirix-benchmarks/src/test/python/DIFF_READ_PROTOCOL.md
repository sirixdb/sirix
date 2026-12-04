# REST-311 HTTP timing protocol

Reserve a dedicated timing slot and use the active CONV-303 conditions entry. Prepare all revisions before the slot. Save the fixture seed, ordered edits, node counts, maximum depth, resource settings, revision numbers, file operation counts and build identity alongside the report. Give each source a separate copy of the same committed data. For recorded reads keep the usable consecutive file. For computed reads remove a step file. For accumulated reads set the operation limit above the summed operations. Check identical response bytes on the copies before measuring.

| Series | Fixture and independent variable |
|---|---|
| F1 | 50,000 nodes, depth 12, 2,000 updates, 1,500 inserts and 1,500 deletes distributed over all depths in a consecutive pair. Place in-place siblings between inserts and deletes that must count separately. Use hashes and stored counts. |
| F2 | 100,000, 1,000,000 and 10,000,000 nodes, identical ten updates. Run each size with hashes and counts for recorded and computed reads. Repeat recorded reads without hashes for both count settings. |
| Crossover | Use one many-revision resource. Compare accumulated and computed reads of the same endpoints at each of a predeclared increasing set of summed operation counts. |

The JSON plan supplies the following fields.

| Field | Contents |
|---|---|
| `head` | Ledger arm descriptor, such as `head,commit=<40 hexadecimal digits>,binary=jvm,java=java`. |
| `data` | Prepared fixture directory for the ledger's environment capture. |
| `admit` | Argument vector for the slot's external-load probe. It returns zero during an admissible interval. Record its load criterion and evidence with the plan. |
| `F1` | Cases named `recorded` and `computed`. |
| `F2` | Series named `hash-counts-recorded`, `hash-counts-computed`, `nohash-counts-recorded` and `nohash-nocounts-recorded`, each mapping the three decimal node counts to cases. |
| `spans` | Decimal summed operation counts, each mapping `accumulated` and `computed` to cases. |

Each case supplies the argument vector of a foreground server, its optional working directory, its local HTTP origin, the resource path, the two revision numbers and the expected source. For example, a fixture launcher that accepts a configuration file can be described by:

```json
{"argv":["./start-server","fixtures/f1-recorded.json"],"origin":"http://127.0.0.1:9443","resource":"/db/res","old":1,"new":2,"source":"recorded"}
```

From this directory run `python3 diff_read_benchmark.py plan.json RUN_DIRECTORY LEDGER.jsonl` with an existing empty run directory. The harness resolves the conditions entry before starting a measured process. Each measurement starts a fresh server, waits for its health response, then clocks a single GUI-shaped GET through the last response byte. It checks revision numbers, source and fixture change counts outside the clock. Each round visits the cases in forward order on odd rounds and reverse order on even rounds. External load before or after a round rejects every process in that round. The ledger records each process and its admission outcome. If a round is interrupted, the harness flushes its measured requests as rejected before propagating the error, preserving completed durations and the elapsed duration of a failed HTTP request. A case that fails before its measured GET starts has no HTTP duration.

F1 uses ten accepted processes per source and reports both medians in milliseconds. Each must be at most 200. F2 analyses each size triple together, comparing the two larger sizes to the same 100,000-node process within a round. Each series stops at the first joint CONV-302 stop point. The output names each verdict in increasing size order. An unstable series requires follow-up and provides no acceptance result. Crossover uses paired log ratios of accumulated time to computed time. Prefer accumulation only when its advantage exceeds both the noise threshold and the 4% floor. Publish the first measured count at which accumulation misses that criterion. When every count qualifies, report the crossover as unestablished and retain the unmeasured default of zero. Retain all measured counts and their thresholds even if no crossover occurs.

Attach the plan, fixture evidence, ledger row identities and report to the implementation review. Record the measured crossover in REST-308. Use CONV-302 unchanged for later comparisons against this build. CI exercises the verdict on synthetic numbers only.
