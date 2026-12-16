# The nightly benchmark tier

Every evening a GitHub Actions job builds `main`, measures a curated set of benchmarks in fresh
processes, appends the figures to the results ledger, and publishes a dashboard. A confirmed upward
change opens one issue. The rules are [CONV-303](../../../../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record)
and [CONV-304](../../../../spec/CONV-conventions.md#conv-304--nightly-trend-tier); the narrative is in
[DEVELOPMENT.md](../../../../docs/DEVELOPMENT.md#the-nightly-tier). This page says how the pieces fit
and how to run them.

| File | What it does |
|---|---|
| `benchmarks.json` | The curated set: JMH benchmark methods, their dashboard group, their parameters and their allocation batch; what an entry must satisfy is [CONV-305](../../../../spec/CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark) |
| `nightly_run.py` | Records one night: 10 fresh processes of the set, CPU time, wall-clock and allocation, into the ledger |
| `nightly_queries.py` | The query legs: loads their stores before the night (`prepare`), builds the kit runner's command, turns its per-try probe into ledger rows and checks every answer against `references/` |
| `references/` | The reference answers of the query legs and how they were computed ([its README](references/README.md)) |
| `nightly_analysis.py` | CONV-304 states and Apache Otava change points for every series, merged into `analysis.json` |
| `nightly_dashboard.py` | The static dashboard, one card per workload of `dashboard.json`: inline SVG, no script, no request to another site, in the look of sirix.io (its header, footer, stylesheet and dark palette); a series is named by its short label, the full JMH name beside it ([CONV-304 Labels and Dashboard](../../../../spec/CONV-conventions.md#conv-304--nightly-trend-tier)) |
| `dashboard.json` | The workload manifest: the groups of the page (point reads, range reads, the HOT indexes, queries, writes, time travel, diff, and the collapsed storage components) and, per workload, its title, the unit of one operation, its judged metrics and the JMH method whose series it claims |
| `nightly_issues.py` | One issue per change point, deduplicated, labelled, linked |
| `nightly_publish.py` | Pulls and pushes the `nightly-data` branch, replaces the `gh-pages` branch, merges the nights earlier runs deferred (`gather-pending`), asks sirix.io to deploy (`dispatch-site`) |
| `download-pending.sh` | Downloads the artifacts of the latest nightly runs for `gather-pending` |
| `nightly_window.py` | The reserved weekday window and the publishing context, judged in code; the night a run records (`night`) |
| `fixtures/` | Recorded ledgers: one benchmark of the `nightly-data` branch on 2026-12-06 and of the two deferred nights' artifacts |
| `requirements.txt` | Apache Otava and the two libraries its analysis needs, pinned by hash |
| `test_*.py` | Their tests; nothing in them is timed |

## What is measured

`:sirix-benchmarks` is built into its JMH jar, and each entry of `benchmarks.json` runs in its own JVM,
`-f 1`, once per process, 10 processes per night (CONV-304):

| Metric | From | On a hosted runner |
|---|---|---|
| `alloc_bytes_per_op` | the CONV-302 allocation leg: single-shot batches, `-prof gc`, escape analysis off, no collector | **judged**, one series over every CPU class |
| `cpu_ns_per_op` | `CpuTimeProfiler` (`-prof io.sirix.benchmark.CpuTimeProfiler`): process CPU time, all threads, per operation | informational, one series per CPU class |
| `ns_per_op` | the same process as the CPU figure: wall-clock average time | informational, analysed, not drawn |

Allocation does not depend on the CPU model: the first six nights, on three CPU classes, allocated the
same bytes (spread at most 2 % for 18 of 22 series). CPU time does depend on it (up to 2.3x between
classes, not by a constant factor), and on one CPU model it moved 0.5-20 % from night to night, about as
much as wall-clock time. So allocation is judged as one series over the pool, and the time series stay
per class, informational; the wall-clock series is kept in `analysis.json` for the dedicated machine of
stage 2. An engine work counter recorded as `work_<counter>_per_op` would be judged like allocation.

Every entry names the workload group the dashboard shows it under: `point-reads`, `range-reads`,
`index`, `writes`, `time-travel`, `diff`, or `storage-components` for the micro-benchmarks of
single storage components (codecs, varints, page serialisation, reference merges), whose place on the
dashboard is undecided. The group is not part of a series' identity. The read methods added for the
groups run once each on small fixtures, without timing, with
`./gradlew :sirix-benchmarks:verifyNightlyReadBenchmarks`.

## Query legs

The set's `queries` are whole benchmark queries, in the dashboard group `queries`: JSONBench Q1-Q5 on
the 1M-event Bluesky corpus and ten ClickBench queries (Q0, Q2, Q4, Q7, Q12, Q15, Q20, Q23, Q29, Q36)
on 1,000,000 synthetic rows ([CONV-305 Query legs](../../../../spec/CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark)).
Before the night the workflow loads one store per kit:

```bash
python3 bundles/sirix-query/bench/nightly/nightly_queries.py prepare \
    --jar bundles/sirix-benchmarks/build/libs/*-jmh.jar --java "$JAVA_HOME/bin/java" \
    --data ~/sirix-query-data --stores /tmp/stores
```

The cleaned JSONBench corpus (480 MB) is kept in the Actions cache under its SHA-256, which
`nightly_queries.py` pins; a corpus with another checksum is refused, because the references were
computed from that file. ClickBench's rows come from the loader's seeded generator. On four cores of a
workstation the two loads took 61 s and 284 s.

In every process, after the JMH entries, each leg runs the kit's runner (`JsonBenchRunMain`,
`ClickBenchRunMain`) twice in a fresh JVM, every query five times, with `--probe`, which writes per try
the wall-clock time, the process CPU time (`CLOCK_PROCESS_CPUTIME_ID`, in nanoseconds) and the bytes
all threads allocated:

| Leg | JVM | Records per query |
|---|---|---|
| timed | the runtime's defaults | `cpu_ns_per_op` and `ns_per_op`, the fastest of tries 2-5, informational |
| alloc | as CONV-302's allocation leg: escape analysis off, C2, Epsilon (the process must fit its 4 GB heap) | `alloc_bytes_per_op`, the fifth try's bytes, judged |

Each leg also writes every answer, and `compare-results.py` of the kit compares it with `references/`.
A wrong or missing answer records that query's rows of the leg as rejected, so its series is short and
the recorder exits 4; a missing store or a failed runner records nothing for the leg and is named.
The last try's allocation repeated within 0.7 % between fresh processes for most queries; ClickBench
Q12, Q15 and Q23, whose partial aggregates follow the scheduling of the four query threads, differed by
up to 6 %, 1 % and 1.7 %.

To run the legs by hand, pass the stores to the recorder:
`nightly_run.py ... --query-store jsonbench=/tmp/stores/jsonbench --query-store clickbench=/tmp/stores/clickbench`.

## Budget

One process of the whole set must fit a tenth of the recorder's budget (the workflow passes
13200 seconds, so 1320 seconds); the recorder stops a night whose first process does not. A change that
adds entries states its estimate (CONV-305). In the allocation leg nothing is collected, so a process's
whole allocation, setup included, must fit `allocation_heap`.

The recorder works one process at a time across the whole set, so a time budget that ends a night early
leaves every series with the same number of processes. A night with fewer than 10 processes is not a
recorded night of that series (CONV-304) and the job fails.

## The page

`dashboard.json` decides what the page shows and in which order. A workload claims the series of one
JMH method, and of only those parameter sets that carry every parameter it pins; the first workload
in the file that claims a series gets it. A workload whose benchmark has no recorded night yet is a
card marked *new – first nights pending*, so a benchmark added to `benchmarks.json` appears with its
first night. Add its workload to `dashboard.json` in the same change: `test_nightly_dashboard.py`
fails when an entry of `benchmarks.json` is claimed by no workload or by two, and a series nobody
claims is shown at the end of the page under *Other benchmarks*.

Each card shows the judged series first (on a hosted runner the allocation per operation, pooled over
the CPU classes), then one informational chart of CPU time with a colour per CPU class and no line
between classes. Every chart's value range spans at least 10 % of its midpoint, so a change of a few
percent is never drawn as a cliff. The *Storage components* group is folded away and draws allocation
only.

The page is served at `https://sirix.io/dashboard/` and wears that site's header, navigation, footer
and dark palette: it links the site's stylesheet `/css/main.css` and logo by root-relative paths, and
repeats the site's colour tokens inline so that it keeps its palette when opened on its own. To
preview it as served, copy the site's `css/`, `images/` and `favicon.ico` from `sirixdb.github.io`
next to a `dashboard/` directory written by `nightly_dashboard.py --out`, and serve that directory
(`python3 -m http.server`). The site's web fonts (Inter, from Google Fonts) are not loaded, because
the page requests nothing from another site; it falls back to the same font stack as the site.

## Where the history lives

| Branch | Holds | Writer |
|---|---|---|
| `nightly-data` | `ledger.jsonl`, the append-only results ledger, one commit per night | the workflow only |
| `gh-pages` | the generated dashboard and `ledger.sha256`, one commit that every publication replaces | the workflow only |

`https://sirix.io/dashboard/` is not served from this repository: the organisation site
`sirixdb/sirixdb.github.io` copies `gh-pages` into its own build (`.github/workflows/jekyll.yml`). After
every publish the nightly asks that workflow to deploy (see below); the site's own daily schedule
remains a fallback. The dashboard address is configured by `DASHBOARD_URL` in the
[workflow](../../../../.github/workflows/nightly-bench.yml). The ledger on `nightly-data` is checked to be
an append-only extension of the branch before it is pushed.

### The App that deploys sirix.io/dashboard

After both branches have been pushed, each publishing workflow mints a short-lived installation
token for the organisation's **sirix-bot** GitHub App (App ID 6135848). Set the repository's Actions
secrets `SIRIX_BOT_APP_ID` (the App ID) and `SIRIX_BOT_PRIVATE_KEY` (the App's private key). An
organisation owner must install the App on `sirixdb/sirixdb.github.io`, give it **Actions: Read
and write**, and approve that permission on the installation. Its existing Actions read permission
alone cannot dispatch a workflow. The token is narrowed to that one repository and Actions write
only; it is revoked when the job ends. It is not passed to the build, recorder or ledger publisher.

`nightly_publish.py dispatch-site` uses the installation token in `SIRIX_BOT_SITE_TOKEN` to send a
`workflow_dispatch` to `jekyll.yml` on `master` of the website repository. If either App secret
is missing, the publishing workflow reports a notice and skips the token and dispatch steps
without failing. The website's schedule remains a fallback. A configured App that lacks the
required permission fails visibly; the organisation owner must approve Actions write.

## Running it by hand

Commands run from the repository root. For the issue preview, set `DASHBOARD_URL` to the address
configured in the workflow above. A dedicated machine's fingerprint must be in
[`docs/bench/CONDITIONS.md`](../../../../docs/bench/CONDITIONS.md) before the recorder will measure; a hosted class starts its own baseline:

```bash
python3 bundles/sirix-query/bench/common/bench_ledger.py fingerprint \
    --runner kind=hosted,provider=github,label=ubuntu-24.04      # the fingerprint and its fields
./gradlew :sirix-benchmarks:jmhJar --no-daemon
python3 bundles/sirix-query/bench/nightly/nightly_run.py \
    --jar bundles/sirix-benchmarks/build/libs/*-jmh.jar --java "$JAVA_HOME/bin/java" \
    --ledger /tmp/ledger.jsonl --night "$(date -u +%F)" --out /tmp/night \
    --runner kind=hosted,provider=github,label=ubuntu-24.04 --budget-seconds 7800
pip install --require-hashes --no-deps -r bundles/sirix-query/bench/nightly/requirements.txt
python3 bundles/sirix-query/bench/nightly/nightly_analysis.py --ledger /tmp/ledger.jsonl --out /tmp/analysis.json
python3 bundles/sirix-query/bench/nightly/nightly_dashboard.py --analysis /tmp/analysis.json --out /tmp/site
python3 bundles/sirix-query/bench/nightly/nightly_issues.py --analysis /tmp/analysis.json --dry-run \
    --repository sirixdb/sirix --dashboard "$DASHBOARD_URL"
```

`nightly_run.py` exits 4 when a series is short of its processes and 5 when the night is already in the
ledger. Local runs publish nothing: the publisher and the issue step refuse outside a scheduled or
dispatched run of the default branch of the canonical repository.

## A new CPU class starts its own baseline

A hosted runner's fingerprint is its class: the label, the architecture, the CPU model, the logical CPU
count and the memory. GitHub's pool mixes processors. A night on a class that no conditions entry holds
does not refuse (CONV-303, automatic class baseline): the run records a conditions id derived from the
fingerprint (`bench_ledger.py fingerprint --runner ...` prints it), every later night on that class derives
the same id, and no file is edited. Its CPU and wall-clock times are compared only with earlier nights of
the same id, and the dashboard draws its CPU time under its own heading. Its allocation joins the pooled
series of the runner pool (`pooled-github-ubuntu-24-04`), whose chart names each night's class in its
tooltip. The pooling is done when the ledger is read; the recorded rows keep their class. The recorder still refuses on
a dedicated or unnamed runner, and on a hosted class whose CPU model, CPU count or memory could not be read.
A maintainer may describe a class with a `CONDITIONS.md` entry whose id is the derived one.

## The window

Nothing public is committed, pushed, deployed or opened on a weekday between 04:00 and 17:30
Europe/Berlin. The cron fires at 20:17 UTC, but GitHub starts scheduled runs 5 to 20 hours late, so a
weekday run often ends inside the window. `nightly_window.py` is the guard, called by the code that
pushes and dispatches (`nightly_publish.py`) and the code that opens issues (`nightly_issues.py`), with a
20 minute margin. A refused publication is a warning on the run (`check --annotate`), and the night is
not lost:

- its rows stay in the run's artifact (kept 90 days);
- every later nightly run downloads the artifacts of the latest runs (`download-pending.sh`) and merges
  the runs the branch lacks (`gather-pending`) before it records, so its own artifact carries them on;
- [nightly-publish.yml](../../../../.github/workflows/nightly-publish.yml) schedules an hourly attempt
  without measuring. It checks the window before downloading artifacts and installing the analyser.
  If the dashboard has no digest or its digest differs from the merged ledger, it publishes even
  when the ledger branch already holds every pending run. An explicit dispatch also republishes a
  current dashboard and requests the site's deployment; it never measures or claims a night.

A run is named by the cron firing it belongs to (`nightly_window.py night`), using the workflow run's
creation instant, not the later time when loading stores has finished. The manual dispatch date is
also taken from creation. Thus a late start before the next firing and a setup that crosses that
firing do not claim the following night. `test_nightly_window.py` checks the publication path against
the window on every day of three years, both clock changes included, with the same start delay up to
20 hours on all attempts; it also models a dropped evening attempt and independently delayed retry.
GitHub does not guarantee delivery of scheduled events, so the simulation does not promise an actual
publication deadline. If a night remains deferred after 17:30 Berlin, dispatch **Nightly benchmarks,
deferred publication** on main (not the benchmark recorder). The workflow merges its artifact, and
the site dispatch needs the token described above.
