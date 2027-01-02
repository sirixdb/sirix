# Run sheet: timing the row form on the laptop

For whoever takes the times. Nothing else has to be read first. The times confirm counts that are already there; a time that disagrees with its count is the interesting result.

## What is compared

| Arm | Commit | What it is |
|---|---|---|
| main | `aa29328a9348532e503ce97469673af6049f1687` | the state before the new format |
| joined format | `38159d7d4f86becba687763ccd02644acdd5976d` | landing 1, without row pages: the finished joined branch, `claude/sirixdb-integrate-repairs-7bxmsm` on 2 January. The row form contains it |
| row form | the head of `claude/row-form-writer-integration-610pm1` | landing 3, with the storage base of landing 2 and the joined repairs in it |

## One command: reads, commits and updates, joined branch against row form

With mains power, no other work, `JAVA_HOME` set to the JDK 25 and about 5 GB free in `/var/tmp`, in a checkout of sirix:

```bash
git fetch origin claude/row-form-writer-integration-610pm1 claude/sirixdb-integrate-repairs-7bxmsm && git checkout --detach origin/claude/row-form-writer-integration-610pm1 && \
  mkdir -p ~/.local/state/sirix-bench && SIRIX_BENCH_LEDGER=~/.local/state/sirix-bench/ledger.jsonl GRADLE_USER_HOME=~/.gradle SH1_TIER=development \
  taskset -c 0-11 bundles/sirix-benchmarks/scripts/row-form-timing.sh 38159d7d4f86becba687763ccd02644acdd5976d "$(git rev-parse HEAD)" \
  /var/tmp/sirix-bitemporal/row-form/laptop build stores read commit update
```

It builds both commits, fills their stores and runs the two in turn. `read` and `commit` take 10 to 20 pairs and print a verdict for each benchmark; `update` runs five rounds of 72 processes, every kind of change of one and of 200 records with its commit, on flat records
and on records with a list, and writes `laptop/updates.md`: the median and the 99th percentile of both arms, the ratio, and `better`, `worse` or `unclear`, where an arm is better or worse only if all its rounds lie on one side of the others. The dearest operation is the first row.
The exit code is 0 only if nothing is a regression or worse. At the least it takes about 80 minutes for `read` and two and a half hours for `update`; whoever has less time leaves a stage away. A stage that was stopped starts again after its directory is removed, with its name alone at the end of the command.

The command ran here on 2 January with one pair, small stores and two kinds of change: no error in any stage. Its times were not kept.

## The whole campaign

Two campaigns, each with the row form as the new arm: **A** against main, **B** against the joined format. A is the one that decides. If B is dropped for lack of time, nothing is lost for the decision.

## Before the first run

1. Mains power, no other work, no browser. The kit rejects a pair by itself when the machine is more than 5 % busy before a process, and takes another one.
2. JDK 25: `export JAVA_HOME=<Temurin 25.0.5>` (the runtime of the JMH gates in [CONDITIONS.md](bench/CONDITIONS.md)). Python 3 and Git are needed too.
3. In `/var/tmp`, about 10 GB of free disk for each campaign, for two builds and the stores of both arms, and 3 GB for the two data files at a million records each.
4. The machine needs its entry in CONDITIONS.md. `python3 bundles/sirix-query/bench/common/bench_ledger.py fingerprint` prints what it is now. If the kernel or the firmware is newer than the entry of
   2026-11-23, the ledger refuses to start and says which field differs; then an entry has to be added first (CONV-303).
5. The data sets, if they are not there: `hits.json` by [the ClickBench kit](../bundles/sirix-query/bench/clickbench/README.md), a prefix of 1,000,000 rows is enough; `bluesky-1m-clean.ndjson` by
   [the JSONBench kit](../bundles/sirix-query/bench/jsonbench/README.md).

```bash
cd <checkout of sirix>
git fetch origin main claude/row-form-writer-integration-610pm1
export NEW=$(git rev-parse origin/claude/row-form-writer-integration-610pm1)
export MAIN=aa29328a9348532e503ce97469673af6049f1687 JOINED=38159d7d4f86becba687763ccd02644acdd5976d
export SIRIX_BENCH_LEDGER="$HOME/.local/state/sirix-bench/ledger.jsonl"
export CLICKBENCH=<path>/hits-1m.json JSONBENCH=<path>/bluesky-1m-clean.ndjson
export GRADLE_USER_HOME="$HOME/.gradle"
export OUT=/var/tmp/sirix-bitemporal/row-form   # below /var/tmp/sirix-bitemporal, because Supply History 1 writes nowhere else
mkdir -p "$OUT"
git checkout --detach "$NEW"
KIT=bundles/sirix-benchmarks/scripts/row-form-timing.sh
```

## Trying it out

A pair of every stage in its shortest form. Its numbers mean nothing. Done once on 31 December in a container with four processors, main against `512666388`, with 2,000 records of ClickBench and of JSONBench: every stage ended without an
error, 3 minutes for the builds and 12 for the rest, and both builds gave the same 60 answers. Against the joined format `build`, `stores` and `answers` ran on
1 January, `4284b979b` against `9efae71ad`, with the same small files: 5.5 minutes for the builds and 2.5 for the rest, no error, and the same 60 answers from both builds. The container has no entry in CONDITIONS.md; the trial had one in a file of its own, named by `SIRIX_BENCH_CONDITIONS`. Do not do that for a campaign.

```bash
env -u CLICKBENCH -u JSONBENCH PAIRS=1 MAX_BUSY_PERCENT=100 RECORDS=5000 SH1_TIER=development HEAP=1g JMH_ARGS='-wi 1 -i 1 -w 100ms -r 100ms' \
  SIRIX_BENCH_LEDGER=/tmp/row-form-try.jsonl taskset -c 0-11 $KIT "$MAIN" "$NEW" "$OUT/try"
```

## The campaign against main

```bash
for stage in build stores answers load commit query open read walk; do
  taskset -c 0-11 $KIT "$MAIN" "$NEW" "$OUT/main" $stage || echo "$stage: FAILED OR SLOWER" | tee -a "$OUT/main/failed.txt"
done
```

`load` comes first because its result is the one that was in question. A stage that was stopped starts again after `rm -r "$OUT/main/<stage>"`; builds and stores are kept. `answers` has to pass before any time counts.

The campaign against the joined format is the same with `"$JOINED"` and `$OUT/joined`.

A gate takes 10 to 20 accepted pairs (CONV-302). What one pair needs at least, both arms, from the seconds that the benchmarks ask for: `read` 24 benchmarks of 10 s, 8 minutes; `walk` 9, 3 minutes; `open`
20 seconds; `query` 60 queries, each with and without caches, 40 minutes; `commit` and `load` as long as their work takes. So `query` is a night of its own: 7 to 14 hours. It can be split: run it once without `JSONBENCH` and `CLICKBENCH` in a directory of its
own, and the other two in the next nights.

## What it has to say

The verdict of each benchmark is *improvement*, *unchanged*, *regression* or *unstable*. The limit is 4 %. **Accepted** is a campaign without a regression. *Unstable* is no pass: it is named as not judged.

| Stage | Expected against main, from counted instructions | Look closer if |
|---|---|---|
| `stores` | ClickBench about 25 % smaller, JSONBench 33 %, Supply History 1 67 %, `records` about 65 % | any store is larger |
| `answers` | the same answer to all 60 queries | the kit stops |
| `read`, held page (`NEAR`) | move 0.51, links 0.46, name 0.37, text 0.82, time 0.84, number 0.62, fields 0.33, copy 0.78 | any of them is above 1. A `TIME` is built from a number, so it is the first to look at |
| `read`, `RANDOM` | about 0.5 for a move, with a fifth of the cache misses | above 0.9 |
| `read`, `PAGE` | about 0.36 for a move | above 0.9 |
| `walk` | 0.4 to 0.6 for each axis | above 0.9 |
| `open` | 0.05 | above 0.3 |
| `query`, `cached=true` | the sum equal, 1.00; single queries 0.9 to 1.04, ClickBench Q36 1.04 | one is above 1.04 and stays there in a second run |
| `query`, `cached=false` | the sum of ClickBench and JSONBench 0.92, of Supply History 1 0.64; no query reads as many pages as on main ([table](ROW_FORM_COUNTS.md#cold-reads)) | above 1.04 |
| `commit`, `ONE` | 0.25 to 0.45 | above 1 |
| `commit`, `PAGES` | 0.27 to 0.42 | above 1 |
| `load`, `RECORDS` | 0.94 to 0.97 | above 1.02 |
| `load`, `CONTRACTS` | 0.91 to 0.97 (before the repair of 31 December 1.07 to 1.12) | above 1.02 |
| `load`, `OWN_FIELDS` | 1.02 | above 1.04 |

Against the joined format the ratios of reads, axes, commits and loads are the same to within 0.05. Queries differ more: cold ones are at 0.84 (ClickBench), 0.91 (JSONBench) and 0.65 (Supply History 1); 13 warm ones of ClickBench are 1 to 4 % above it
([which](ROW_FORM_COUNTS.md#what-is-dearer-than-in-the-joined-format)), so look at these first. `commit` of the kit has one record and every page; commits of 200 and of 20,000 records have been counted only
([table](ROW_FORM_COUNTS.md#commits-of-1-200-and-20000-records)). That was counted on 31 December and not again for the joined state.

**What a time can show that no count can.** The counts are instructions and simulated cache misses with the C2 compiler of OpenJDK. They say nothing about branch prediction, prefetching and vector units, nor
about GraalVM. If the laptop runs GraalVM, say so with the result. Two places where I would look first: a `TIME` on the held page, where the text is built from a number (0.84 in counts since the repair of 1 January, 1.10 before); and the
first seconds of a process, see below.

## The first queries of a process

JMH warms up first, so the kit does not see them. By hand, 20 processes for each arm in turn, one run of the query each:

```bash
for i in $(seq 20); do for arm in baseline candidate; do
  taskset -c 0-11 "$JAVA_HOME/bin/java" --enable-preview --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED -jar "$OUT/main/$arm.jar" \
    'RowFormBenchmark.query$' -p query=CLICKBENCH-8 -p cached=false -bm ss -wi 0 -i 100 -f 1 \
    -jvmArgsAppend "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED -Xms4g -Xmx4g -Dsirix.rowForm.dir=$OUT/main/stores-$arm" \
    -rf json -rff "$OUT/main/first-$i-$arm.json"
done; done
```

Each file has 100 single runs in `rawData`. Expected: run 1 equal (0.99 in instructions), runs 10 to 20 about 0.9, the last ones equal. Before the repair of 31 December runs 10 to 20 were at 1.09 to 1.12.

## The latency of an update

`commit` of the kit has one changed number. The stage `update` times every kind of change of [What an update costs](ROW_FORM_BUILD.md#what-an-update-costs), with its commit: the first 100 commits of a process, and 1,000 commits (100 for 200 and 5,000 records) after it has run for ten
seconds. It needs `build` only. Both arms run the program of the new commit, which uses only what main has too. Against main:

```bash
UPDATE_ROUNDS=10 taskset -c 0-11 $KIT "$MAIN" "$NEW" "$OUT/main" update
```

`UPDATE_RECORDS="1 200 5000"` adds commits of 5,000 records, of which a process takes some minutes. `UPDATE_VERSIONING` names another versioning type (`FULL`, `INCREMENTAL`, `DIFFERENTIAL`), `UPDATE_CASES` some of the changes. Expected are the instructions of that table: 0.10 to 0.61 of main for the change and its
commit. The time of a commit holds the sync of the disk as well, which both arms pay, so the ratio of a small commit is nearer to 1.

## What to send back

`update/latency.txt`, `updates.md`, `sizes.txt`, `failed.txt` if there is one, the report of each stage (`python3 bundles/sirix-query/bench/common/bench_ledger.py report --run <directory>/<stage>` prints it again), and the lines that the run added to the ledger. With them the table of
[ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md) gets its last column.
