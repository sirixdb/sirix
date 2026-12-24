# How SirixDB is developed

SirixDB never overwrites. Every revision it has ever committed stays readable, which makes a
correctness bug unusually expensive: a page written wrong today is still being read in five years,
and the first symptom can be a query against an old revision long after the commit that caused it.
The same property makes speed a contract rather than a preference — an engine that quietly starts
doing more work per row is as broken as one that returns the wrong row, and nobody notices until a
database is large.

This document is the project's development strategy: how we decide what to build, how tests come to
exist, how we know a change is finished, and why each of those practices is the way it is. It is
written for contributors and for the AI agents that do much of the work here. Both need the reasons
and not only the rules, because a rule whose reason is unknown gets satisfied literally and defeated
in substance. TigerBeetle's [TIGER_STYLE.md](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md)
and SQLite's [How SQLite Is Tested](https://www.sqlite.org/testing.html) are the models for its
form: one public narrative instead of folklore spread over review comments.

It explains the *why*. The authoritative detail lives in the documents it points to:

| Document | What it owns |
|---|---|
| [spec/README.md](../spec/README.md) | The requirement chapters: format, transactions, versioning, configuration, APIs. |
| [spec/CONV-conventions.md](../spec/CONV-conventions.md) | Requirement conventions, IDs, evidence rules, mutation policy (CONV-201 to CONV-206), the official work budgets and the timed acceptance rules (CONV-302 to CONV-304). |
| [docs/VERIFICATION.md](VERIFICATION.md) | Every verification layer, the bug class it catches, how to run it, and the PR mutation lane. |
| [CONTRIBUTING.md](../CONTRIBUTING.md) | Build, branch and pull-request mechanics. |
| [AGENTS.md](../AGENTS.md) | The HFT and low-latency hot-path rules every change must respect. |
| [budget README](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md) | Work-budget rules and how to add one. |
| [bench tools README](../bundles/sirix-query/bench/common/README.md) | How to record a timed run, judge a change and read the nightly trend. |
| [docs/bench/CONDITIONS.md](bench/CONDITIONS.md) | The dated record of the measurement environment. |
| [docs/postmortems/TEMPLATE.md](postmortems/TEMPLATE.md), [docs/LESSONS.md](LESSONS.md) | Bug write-ups and the lessons taken from them. |
| [changelog.d/README.md](../changelog.d/README.md) | How a pull request adds a changelog or lesson entry, and how a release collects them. |
| [docs/BENCHMARK_CAMPAIGNS.md](BENCHMARK_CAMPAIGNS.md) | The performance campaign record, its numbers and its measurement discipline. |

## 1. The specification is the source of truth

Behaviour is decided in `spec/` before it is implemented. Each chapter states numbered requirements
— `FMT-204`, `TXN-311`, `VER-201` — and every one carries its level (MUST, SHOULD), its status, the
code that implements it, the tests that verify it, an evidence class and a note naming what is still
missing.

The IDs are the point. A requirement ID is something an issue, a test, a review comment and a
changelog entry can all cite, and it still means the same thing a year later; a paragraph of prose in
a closed pull request does not. So work flows in one direction: **the spec first, then an issue that
names the requirement IDs it is about, then a pull request that cites them.** When the spec is silent
on the behaviour a change needs, the change begins by filling that gap rather than by guessing, and
the guess becoming permanent is exactly what the order prevents.

The second rule of the spec is honesty about its own evidence
([CONV-102](../spec/CONV-conventions.md#conv-102--conformance-and-evidence-honesty)). A requirement
is `enforced` only when the behaviour exists and a mapped deterministic test passed in a default CI
lane; otherwise it says `partial`, `gap`, `designed`, `proposed` or `open`, and the gap note says
what is absent. A specification that overstates its own evidence is worse than no specification,
because it moves the reader's attention away from the one part that needs it.

## 2. Tests are derived from the requirements, not from the code

A test written after the implementation, by reading the implementation, re-states what the code
does. It passes, it survives mutation, and it proves nothing about whether the behaviour is right —
it has recorded the bug along with everything else. So:

- **Feature tests are derived from the spec, before the implementation or independently of it.**
  Writing the oracle from the requirement forces the requirement to be precise enough to test, which
  is most of the value of writing it down at all.
- **A bug fix carries a regression test that fails on `main` first.** The failing run is the only
  evidence that the test actually observes the bug. A test added beside a fix and never seen to fail
  may be checking something adjacent to the defect, and will keep passing the next time the defect
  returns. [`fail_before.py`](../.github/scripts/fail_before.py) runs that proof mechanically and
  records it ([CONV-308](../spec/CONV-conventions.md#conv-308--mechanical-fail-before-proof)): see
  [§8](#evidence-that-is-not-a-ci-check).
- **Implementers never weaken a spec test.** If an implementation disagrees with a test derived from
  a requirement, either the implementation is wrong or the requirement is wrong. Changing the test's
  oracle to match the code turns a caught failure into a silent behaviour change. Change the
  requirement instead, in its own change, with the reason recorded
  ([CONV-105](../spec/CONV-conventions.md#conv-105--compatibility-and-versioning)).
- **Tests assert behaviour only.** No reading private state, no asserting on internal call sequences,
  no tests aimed at a particular line. The engine's internals move constantly — the HOT index alone
  has been through several encodings — and a test bound to internals is a tax paid again at every
  refactor while saying nothing about the contract. The deliberate exception is cost: a work budget
  asserts on counters the engine maintains, because cost *is* part of the observable contract
  (§6), not because the counters are convenient to reach.

### Independence without mandatory separate authorship

SQLite's test suite is written against the documented requirements rather than against the
implementation, with evidence marks tying each requirement to the tests that check it. We take that
model: **every requirement ID maps to the tests that verify it, and every test cites the requirement
it checks.** Tracing both directions is what makes the suite auditable — an unmapped MUST is visible,
and a citation that leads nowhere is visible too. A test cites its requirement with
`@Verifies("TXN-307")`, and a CI job reports what is missing
([Specification traceability](VERIFICATION.md#specification-traceability)).

We do not require that a different person or agent write the tests. Independence here is bought by
three other things: the bidirectional tracing above, review against the spec rather than against
the code (§8), and mutation testing (§4), which measures whether the tests assert anything at all,
regardless of who wrote them. For the maintainers' agent-built features one more layer is added on
top: a separate test author who works from the specification without seeing the implementation.

## 3. Requirements and acceptance criteria worth writing

A requirement states the behaviour, the invariants that must still hold after it, the errors it must
raise and its cost. It does not state how the code achieves any of that; a requirement that
describes an implementation cannot survive the implementation being replaced, and it silently
forbids better ones.

Acceptance criteria must be observable through an interface the project supports — a result, an
error, persisted bytes, a counter, a documented API. "Works correctly" is not acceptance; "a reader
opened at revision 3 returns the pre-move subtree, and the move is visible at revision 4" is.

For a documentation or CI change, name the observable acceptance checks — the links resolve, the
generated file matches, the validator rejects this fixture — instead of inventing application tests.
A unit test invented for prose asserts only that the prose exists, and it has to be maintained
forever.

## 4. Mutation testing, as a complement

A suite can execute every line of a change and assert almost nothing. This is the characteristic
failure of machine-written tests, and of human tests written against the code: they call the method,
then check something that was going to be true either way. Mutation testing is the one layer that
measures this directly. PIT changes the production code — flips a comparison, drops a call, returns
a constant — and reports which changes no test noticed. Coverage says a line ran; a killed mutant
says a test disagreed with a wrong version of it.

The pull-request lane judges a PR by **its own changed lines**, not by the classes it touched. A
whole-class criterion leaves every large change red for test debt it did not introduce, which
teaches authors to shrink diffs rather than to test them; the lane's exact attribution and
completeness rules are in
[VERIFICATION.md](VERIFICATION.md#blocking-criterion-the-prs-own-lines).

Every surviving or uncovered changed-line mutant is resolved in exactly one of four ways
([CONV-103](../spec/CONV-conventions.md#conv-103--specification-before-implementation)):

1. **A behaviour test, derived from a requirement, detects it.** The normal outcome. The mutant has
   pointed at a requirement whose test was too weak, so the fix is a better oracle for that
   requirement — not a test aimed at the mutant. Sometimes such a test already exists and the lane
   simply did not select it; then the fix is a `@Verifies` citation of the changed source's
   requirement, or an association, that makes the lane run it — never a record claiming the mutant
   is harmless.
2. **It is recorded as equivalent, with a reason.** The argument must come from the specification,
   the public contract or a documented invariant, and must show that no input the contract admits
   can tell the original from the mutant. Observable behaviour includes results, errors, persisted
   state and cost, so a mutant that only changes cost is not equivalent: it belongs to an
   allocation, work-budget or latency test — in the lane where that test can run, or under (3) when
   it cannot — and a cost that no test bounds needs a budget of its own. One narrow exception to the
   cost rule is accepted: a mutant that produces the same result and differs only at a single
   boundary input, by at most one extra constant-time step.
3. **It is recorded as killed out of lane, with counterfactual evidence.** Some effects are only
   checked by tests that cannot run under mutation instrumentation, such as a clean-JVM allocation
   budget. The record names that test and carries the evidence that it fails when the mutant is
   injected and passes without it: the injection patch, the command, both exit statuses, the failing
   output and the hashes of the touched sources.
4. **The mutated code is removed.** A mutant with no observable effect at all is telling you the
   code has none either.

An *uncovered* changed-line mutant is never recorded as either kind: a mutant that no test executed
has shown nothing about the code, so only a behaviour test, a requirement citation or lane
association that makes existing tests run, or removing the code resolves it. Untested new code is a
finding, not the absence of one.

Both kinds of record are per-mutant, reviewed beside the diff and re-confirmed when their method
changes. There are no class-, file-, line- or mutator-wide waivers, because a waiver that broad
removes the signal silently and permanently. The full rules — the record format, the verdicts, the
review obligation and the local helpers — are CONV-201 to CONV-204 in
[spec/CONV-conventions.md](../spec/CONV-conventions.md), with the workflow in
[VERIFICATION.md](VERIFICATION.md#pr-mutation-testing).

**A test is never written to kill a mutant or to cover a line.** Such a test is necessarily bound to
the implementation that produced the mutant, which is what §2 forbids, and it makes the suite worse
while making the report green. A surviving mutant is a question about the specification; answer that
question.

## 5. Coverage is a diagnostic, not a target

An uncovered branch in changed code is treated exactly like a surviving mutant: either some
specified behaviour needs this code and gets a requirement-derived test, which then happens to cover
it, or the code has no specified behaviour and is removed. There is no coverage percentage to hit,
and a test is never written to light up lines.

SQLite reaches 100% branch and MC/DC coverage, and it gets there through requirement-derived tests
in a dedicated harness over a feature set that barely changes. We take that principle and not the
number: a coverage percentage used as a gate in a fast-moving engine buys line-shaped tests — the
implementation-bound kind §2 rejects — and the number then certifies them. (One lane-level floor
does exist, on the small Python CI helper scripts; that is CI plumbing, not a target for product
code.)

## 6. Performance is part of correctness

Two layers guard it, and they catch different things.

**Work budgets** assert on counters — leaves read, routes taken, pages pinned, allocations — around
one operation, and they assert no wall-clock time: a time threshold on a shared runner is flaky and
cannot say what changed, while a counter is exact on any machine and names the path that grew. A
broken budget is a regression until shown otherwise. A bound is never widened to get a green build,
and a wall-clock assertion never replaces one
([CONV-301](../spec/CONV-conventions.md#conv-301--official-work-budgets), and the
[budget README](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md) for how to add one).
The hot-path rules these budgets defend — no per-element allocation, primitive collections,
monomorphic calls, cache-friendly layouts — are in [AGENTS.md](../AGENTS.md).

A green budget suite does not mean nothing got slower. It sees a change in the amount of counted
work and is blind to the same work done more slowly, which is how two benchmark queries once lost
about 150 ms each with every counter unchanged. That is the second layer's job.

### The benchmark protocol

Timed measurement is published in full, because a performance claim without its method is not a
claim. ClickHouse's ClickBench and DuckDB's published comparisons set that expectation for this
class of system; [BENCHMARK_CAMPAIGNS.md](BENCHMARK_CAMPAIGNS.md) is our record, including the
levers that were measured and rejected.

Timing is asked only for what timing can resolve. A fixed bar of +1% failed identical code in about
four of five ten-pair runs of a twelve-benchmark gate, because several of those benchmarks move by
more than 1% between two runs of the same build; the same bar judged a benchmark whose paired
difference moves by 1% and one where it moves by 8% with equal confidence. That control run, one
build measured against itself, is kept as a
[test fixture](../bundles/sirix-query/bench/common/testdata/aa-control-2026-11-23.tsv) of the rule
that replaced the bar. Three tiers therefore share the work:

- **Exact layers own the small effects**: work budgets and allocation checks today, a counter diff
  between the two arms and instruction counts as they are built. They take no time measurement, so
  they see one more page read or one more allocated byte on any machine.
- **The per-change gate** judges a change before it merges and stops slowdowns above 4%.
- **The nightly trend tier** compares each night's build with the nights before it and reports
  cumulative drift of about 2% that no single change shows
  ([CONV-304](../spec/CONV-conventions.md#conv-304--nightly-trend-tier)).

The per-change gate runs under these rules:

- **One timed campaign at a time, on a quiet machine.** Two campaigns on one box measure each other.
- **Alternating fresh-process pairs**: old, new, old, new, each arm in its own process. Block
  measurement on a thermally throttling machine once faked a 1.7× regression, and within one process
  JIT and page-cache state carry from the first arm into the second.
- **The plan is written down before the run**: what is compared, the decision rule, and the
  minimum number of pairs when it is raised above the default below. A bar chosen after seeing the
  numbers is not a bar.
- **A regression needs two things at once**: the paired difference is above the 4% floor, and it is
  above the benchmark's own noise threshold. The floor is policy — the smallest slowdown this gate
  is asked to stop. The threshold is measurement — how far this benchmark's paired difference moves
  when nothing changed, taken from the pairs of the same run. Cold paths are included in the
  comparison: a change that is free when warm and expensive on a fresh process has not been
  measured until the cold arm is in the pairs.
- **The threshold is a randomization of the run's own pairs.** Each pair gives the log ratio of
  candidate to baseline. After their mean is removed, the two arm labels are swapped within the
  pairs in every possible way, and the threshold is the 0.99 quantile of the absolute mean
  difference those relabelings produce
  ([CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict) has the exact
  definition). Removing the mean first makes the threshold a statement about spread alone: it is
  the same number whether the candidate is 10% slower, 10% faster or identical.
- **A run stops on precision, never on its result.** It collects at least 10 accepted pairs, stops
  as soon as every judged benchmark's threshold is at most 3%, and never exceeds 20. The stop reads
  only thresholds, and a threshold cannot see the sign or the size of the difference, so stopping
  early or late cannot favour an outcome. Extending a run until its difference clears a bar, or
  adding pairs once a verdict exists, stays forbidden: that is a stop on the result.
- **A benchmark too noisy to judge is reported as unstable, not judged.** When no regression is
  shown and the threshold is still above the floor at the stop, the run could not have seen a
  slowdown the size of the floor, and it says so instead of passing. Unstable is a defect of the
  benchmark, never a property of the change. It obliges fixture work — more work per invocation, a
  pinned source of spread, a cause found for a benchmark that lands on two plateaus — tracked in an
  issue the pull request names. It is never answered with a wider floor, a higher pair limit, or a
  benchmark left out of the report. The gate fails on a regression; an unstable benchmark does not
  fail it and is not evidence for the change either.
- **Allocation is judged exactly, apart from time.** The median allocation delta is at most 0,
  rounded to whole bytes
  ([CONV-302](../spec/CONV-conventions.md#conv-302--timed-acceptance-verdict) has the exact rule).
  Each arm's figure comes from its own fresh process with the allocation profiler attached and no
  time taken from it, so the profiler never sits inside a timed process.
- **A disturbed run is rejected on evidence of outside load, never on its result.** Load from
  another process or a competing job justifies discarding a run and retrying it; a number that
  merely looks wrong does not, and neither does throttling that the measured workload caused
  itself. Re-running until the answer is agreeable is how a campaign fools itself.
- **A failed gate is rerun whole**, never only its failing benchmarks, and never with more pairs
  added after a verdict. Both shortcuts turn a decision fixed in advance into a search for a pass.
- **Every run is written to the results ledger**, whatever its outcome: one row per fresh process,
  with the commit, the kind of binary and a capture of the machine's state taken before the first
  timed process. A change to the measurement environment — machine, firmware, kernel, runtime,
  frequency policy, benchmark set — gets a dated entry in
  [bench/CONDITIONS.md](bench/CONDITIONS.md), and results are compared across runs only within one
  condition ([CONV-303](../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record)).
  A run that leaves no record cannot be compared with the next one, and a machine that changed
  without a record turns a firmware or governor update into a regression nobody can explain.

### The nightly tier

The nightly tier is the third tier of the protocol, and a scheduled workflow
([nightly-bench.yml](../.github/workflows/nightly-bench.yml)) runs it every evening on a GitHub-hosted
runner. It builds `main`, runs a curated set of JMH benchmarks in 10 fresh processes, and records three
figures per benchmark in the results ledger as a single-arm run of tier `nightly`. The same processes run
whole JSONBench and ClickBench queries against stores loaded before the night and record the same three
figures per query, each answer checked against a committed reference
([CONV-305 Query legs](../spec/CONV-conventions.md#conv-305--nightly-benchmark-set-and-the-document-read-benchmark)):

- **Allocation per operation** is judged. It does not depend on the CPU model, so its nights are
  pooled over every CPU class GitHub's runner pool hands out into one series per benchmark.
- **CPU time per operation** is recorded and shown per CPU class, informational: it differs between
  classes and, on one class, moved by more than the 2 % bound from night to night.
- **Wall-clock time** is recorded in the same processes and analysed, but not drawn on a hosted runner.
  CPU and wall-clock time will be judged on a dedicated benchmark machine, a second runner kind with
  its own conditions.

The trend rule of [CONV-304](../spec/CONV-conventions.md#conv-304--nightly-trend-tier) is the judge.
[Apache Otava](https://otava.apache.org/) (E-divisive means over the nights' levels) runs beside it
and is advisory: when the two disagree the dashboard and the issue show both, and a change only Otava
finds says so. Making Otava the judge would be a decision recorded in the specification, not a setting.

The history is durable: the ledger is `ledger.jsonl` on the `nightly-data` branch, appended once a
night, and the dashboard is a static site on `gh-pages` generated from it, with no script and no
third-party request. A confirmed upward change of a judged series opens one issue, once, labelled
`benchmark-regression`, with the commit range and both detectors' answers; it is the investigation
CONV-304 asks `drift` to be answered with. Close it with the cause, never by widening a bound.

Two rules are enforced in code and not by convention. Nothing public is committed, pushed, deployed or
opened between 04:00 and 17:30 Europe/Berlin on a weekday: GitHub starts the evening cron 5 to 20 hours
late, so the publishing code refuses inside the window, the run shows the deferral as a warning, and
later runs merge the deferred night from its artifact and publish it at an allowed attempt. The
publisher schedules hourly retries; GitHub may delay or drop them independently, so this is not
a guaranteed delivery deadline. A dashboard left behind by a successful ledger push is retried too.
And nothing is
published from a fork, a pull request or a topic branch. The pieces, the files and how to run them by hand are in
[bench/nightly/README.md](../bundles/sirix-query/bench/nightly/README.md).

Machine-specific details — core assignment, load limits, lock paths — belong to the harness
configuration, not to the protocol. The campaign document's
[measurement discipline](BENCHMARK_CAMPAIGNS.md#3-measurement-discipline-why-the-numbers-can-be-trusted)
holds the rest of the hard-won rules, such as proving a route by its counter rather than by its
timing.

## 7. Exploration beyond the happy path

Requirement-derived tests check the cases someone thought of. The bugs that reach a storage engine
are in the cases nobody did, so every change that touches load-bearing logic is also explored:
adversarial inputs, property-based tests that generate and shrink their own counterexamples, and
differential comparison against an independently written oracle. The model-based oracle found a real
bug on its first run; the layer map in [VERIFICATION.md](VERIFICATION.md#layer-map) lists what each
of these harnesses proves and how to run it.

Record the cases, seeds and outcomes in the pull request, and promote every discovered failure to a
deterministic regression with its seed pinned. A random failure that is not pinned is a bug report
you cannot re-run.

## 8. Review against the written intent

Every change carries a written intent: what it must achieve, in the words of whoever asked for it.
**That intent is the acceptance contract.** Review asks whether the change does what the intent says
— not whether the code looks reasonable, which is a much weaker question. **Only the intent's owner
widens it.** A reviewer who thinks the intent is too narrow says so and asks; an implementer who
discovers that more work is needed records it and does not quietly absorb it.

The reason is that the dominant failure mode in both human and agent work is not bad code. It is
delivering something else: a scope narrowed because one part turned out to be hard, an unrequested
extra folded in, a goal reinterpreted into an easier one. Ordinary code review cannot catch any of
that, because the delivered code is self-consistent and often good. Only a comparison against the
written intent catches it, which is why the intent is written down before the work starts and is
widened only by whoever owns it.

The maintainers run this with `no-mistakes`, a pipeline that takes the intent as its input and runs
review, tests, lint, documentation checks, the mutation lane and CI against it, holding the change
at each gate until the finding is answered. **Outside contributors are not required to install it.**
Open a pull request with the intent stated plainly in the description — what it must achieve, and
which requirement IDs it is about — and a maintainer applies the same intent review. PostgreSQL's
commitfest process is the precedent: a named reviewer reads a submission against what it claims to
do, in rounds, before any committer takes it.

### Evidence that is not a CI check

A CI check is bound to the head it ran on. Evidence produced elsewhere - a timed gate's ledger rows,
a scoped mutation re-proof, a clean-JVM allocation run, a command under *Validation* in the PR - is
bound only by the prose that cites it, and a commit pushed afterwards (an automated fix, a rebase, a
review fix) can change what was measured without anyone noticing. So such evidence goes into an
**evidence manifest**, a JSON file under `.github/evidence/` that names, per entry, the command or
the ledger run and the full commit it ran on
([CONV-307](../spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check)):

```bash
# a command, run in a clean tree at the head; add --rerun when it is cheap enough to repeat
python3 .github/scripts/evidence_manifest.py record --manifest .github/evidence/<topic>.json \
  --id core-alloc -- ./gradlew --no-daemon :sirix-core:zeroAllocationBudgetTest
# a timed run, recorded by its ledger run ID and never run again by the check
python3 .github/scripts/evidence_manifest.py record-ledger --manifest .github/evidence/<topic>.json \
  --id leaf-gate --run <run ID> --arm candidate --commit <40-hex commit>
# a bug fix's regression test: passes at the head, fails at the merge base with only the head's
# test sources applied; set SIRIX_BUILD_LIMITER to the machine's build limiter, if it has one
python3 .github/scripts/fail_before.py --base origin/main --manifest .github/evidence/<topic>.json \
  --test :sirix-core:test io.sirix.SomeRegressionTest
```

Commit the manifest with the change. The `Evidence manifest` CI job then checks, on every push,
that each entry was produced on the head or on a commit that differs from it only in documentation,
changelog fragments, Markdown or Java and Python comments; anything else makes the entry stale and
the check red, naming the paths. Before asking for review, and again before merge, run
`python3 .github/scripts/evidence_manifest.py check --base-sha "$(git rev-parse origin/main)" --rerun`
in a clean tree: it re-runs the commands marked cheap and compares their exit status; timed runs
are compared by commit only. A stale entry is answered by recording the evidence again on the
head, never by editing the commit in the manifest. A pull request without a manifest passes the
check; the manifest proves where the evidence ran, not that it is enough.

## 9. Every bug leaves a lesson

A bug fix is three artifacts, not one: a root-cause [write-up](postmortems/TEMPLATE.md), a
regression test that fails before the fix, and a lesson. The lesson arrives as one fragment file in
[lessons.d/](lessons.d/README.md), which a release collects into [LESSONS.md](LESSONS.md); a
changelog entry arrives the same way, in [changelog.d/](../changelog.d/README.md). Shared files that
every branch appends to turn each merge into a rebase for every other open pull request, and a
rebase costs a full revalidation — one file per entry costs nothing and conflicts with nothing.

### Shared append-only files

One shared log has no fragment directory: [`spec/CHANGELOG.md`](../spec/CHANGELOG.md), where each
pull request prepends an independent paragraph under the same heading. `.gitattributes` marks it
`merge=union`, git's built-in driver, so a local `git rebase` or `git merge` of two such pull
requests keeps both paragraphs instead of stopping on a conflict, and the rebase then needs only CI,
not a new review round. Two limits apply:

- **GitHub ignores merge drivers.** Its mergeability check can still report a conflict on that file
  until the branch is rebased locally; the local result is clean.
- **The union is line-wise, not paragraph-wise.** Git hoists a line both sides share out of the
  conflict, so the blank line between the two new paragraphs may disappear, and two entries that
  share a non-blank line can interleave. Read the file after a union rebase.

A file belongs in the union list only when its entries are independent and order-insensitive,
nothing else edits it in place, and a union of two appended entries still parses. The measured
hotspots (edits to `main` since 2026-10-15) that stay out, and why:

| File | Why not |
| --- | --- |
| `CHANGELOG.md`, `docs/LESSONS.md` | Entries arrive as fragments; a union would let a direct entry bypass that check. |
| `.github/mutation-dispositions.toml`, `.github/mutation-test-associations.toml` | The union keeps a repeated `[[mutant]]` or `[[association]]` header once and fuses two appended tables into one with duplicate keys: invalid TOML. |
| `docs/VERIFICATION.md`, `README.md`, `docs/DISK_FORMAT.md` | Prose edited in place, not appended to. |
| `docs/bench/CONDITIONS.md` | Entries are dated and kept in date order, and share their table lines. |

`.github/scripts/tests/test_union_merge.py` builds two branches that each add an entry to every
union file and asserts the merge and the rebase keep both, and that the other files stay out.

The write-up's load-bearing field is *why tests missed it*. The root cause explains this bug; that
field explains the hole that let it through, and it is the only part that prevents the next one.
Name the broken invariant and the causal chain rather than the failing line, say which layer should
have caught it, and state what changes so the next bug of that shape is caught — then make the
lesson concrete enough to apply, and extend an existing lesson when a failure mode recurs rather
than adding a near-duplicate.

## 10. One format, no compatibility code

SirixDB 1.0 has exactly one on-disk format, and the engine contains no code for reading any other.

Compatibility code in a reader is permanently untested surface: it runs only for inputs no current
test writes, so it rots quietly and fails on the one store that actually needs it. The temporal
design makes this sharper than usual. Because old pages are never rewritten, every format variant
the reader admits stays alive forever in somebody's history, and each one multiplies the states
every later change has to be correct against. One format is far cheaper to verify than two formats
and a conversion in the read path.

## The short version

1. Write or cite the requirement first. Open an issue that names its ID; cite the ID in the PR.
2. Derive the tests from the requirement, before or independently of the implementation. For a bug,
   watch the regression test fail on `main` first, with `fail_before.py`.
3. Assert behaviour only. No private state, no internal call counts, no line-targeted tests.
4. Explore beyond the happy path, and pin every discovered failure with its seed.
5. Mutation-test the changed logic. Kill each survivor with a behaviour test, record a reviewed
   disposition with its reason and evidence, or delete the code. Never write a test to kill a mutant.
6. Treat coverage as a diagnostic. Explain an uncovered branch; do not chase a number.
7. If it touches a read, load or query path, run the work budgets and allocation checks. Never widen
   a bound to get a green build.
8. If it is a timed change, write the measurement plan down first, then measure it under the
   protocol in §6.
9. Map every requirement to its tests and every test to its requirement.
10. State the intent in the PR, and expect review against it rather than against the code. Bind
    evidence that is not a CI check to its commit in an evidence manifest.
11. For a bug: root-cause write-up, failing-first regression, lesson.
