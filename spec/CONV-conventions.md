# CONV — Conventions and conformance

Spec target: **1.0.0**. Chapter status: **Draft for adoption before the approximately
9 December 2026 freeze**. Code baseline: `13f65148b117b9c8e1858a7f1510d2f65501bad9` (17 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance.
Existing test links are evidence inventories, not assertions that tests passed in this task.

## Scope

P0 document conventions, traceability rollout, mutation dispositions, test associations, mutant scope and the scheduled full-scope report for the PR mutation lane (CONV-201 to CONV-207), the accepted work-budget classification, the timed acceptance verdict with its results ledger, nightly trend tier and nightly benchmark set (CONV-302 to CONV-305), every exact-zero allocation budget in the repository (CONV-306), and the evidence manifest with its freshness check, the mechanical fail-before proof, the command-line input both accept (CONV-307 to CONV-309), kernels with a pinned vector width (CONV-310), and the traceability tool with its reference forms, lane classification, waivers, rollout and derived test selection (CONV-401 to CONV-406). The mutation requirements are implemented in the CI reporter, its PIT interceptor plugin and the scheduled workflow. Code fields for process requirements point to the authoritative workflow artifacts; no product method enforces them.

## Requirements

### CONV-101 — Normative statements and stable identity

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CONTRIBUTING.md](../CONTRIBUTING.md); [VERIFICATION.md](../docs/VERIFICATION.md); [spec_trace.py](tools/spec_trace.py) `parse_chapter`, `parse_retired`
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `ChapterTest` (duplicate, malformed and retired IDs, missing metadata) and `FindingTest` (dangling citations).
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** The existing NATIVE chapter supplies the repository convention. `spec_trace.py` checks the IDs and the fields; that an ID keeps its meaning stays with review.

Every normative requirement MUST have a unique `CHAPTER-NNN` ID, Level, Status, Since, Code, Verified by, Evidence class and Gap/note. IDs MUST NOT be reused or renumbered; retirement records the reason in `RETIRED.md`. Only uppercase RFC 2119/8174 keywords inside requirement blocks (and tables explicitly incorporated by them) are normative. Unresolved questions carry `open` and impose no chosen behavior.

### CONV-102 — Conformance and evidence honesty

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [CONTRIBUTING.md](../CONTRIBUTING.md); [VERIFICATION.md](../docs/VERIFICATION.md)
- **Verified by:** No existing test mapped. **Planned:** SpecTraceEvidenceTest: reject an enforced mapping with no passing JUnit result; accept it only with a default-lane result for the same baseline.
- **Evidence class:** doc-only (unverified automation); decided target has unverified implementation gaps
- **Gap/note:** No P0 requirement is promoted to enforced by source inspection. `spec_trace.py` refuses an `enforced` claim without a test that a default lane runs (CONV-402). CI result attribution remains follow-up work.

Conformance to an adopted chapter MUST satisfy every decided MUST, including requirements with incomplete implementation or verification. Status MUST NOT weaken the target. An `enforced` claim requires an implemented behavior and a mapped deterministic test that passed in a default CI lane; skipped, disabled and assumption-aborted tests do not count. A planned test MUST be labelled planned.

### CONV-103 — Specification before implementation

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [CONTRIBUTING.md](../CONTRIBUTING.md); [VERIFICATION.md](../docs/VERIFICATION.md)
- **Verified by:** No existing test mapped. **Planned:** Review acceptance: requirement-to-test-to-change mapping, PIT artifact with survivor dispositions; for docs-only changes, links, IDs, traceability and evidence audit instead of artificial application tests.
- **Evidence class:** doc-only (unverified automation); decided target has unverified implementation gaps
- **Gap/note:** Process contract anchored in ../CONTRIBUTING.md and ../docs/VERIFICATION.md; no product behavior changes here.

A feature or behavioral fix MUST state behavior, invariants and errors before product implementation and derive tests from those requirements before or independently of the implementation. Each test oracle MUST distinguish at least one plausible violation independently of implementation details. Changed logic MUST receive mutation testing. Each surviving or uncovered mutant MUST be resolved in exactly one of four ways: (1) a behavior test, derived from the requirements, that detects it through observable behavior, including the lane's selection of an existing one (CONV-204); (2) an `equivalent` disposition (CONV-201); (3) a `killed-out-of-lane` disposition, when only a test that cannot run under mutation instrumentation observes it or, for a removed call that ends the JVM, only a test that runs the program in its own process (CONV-201, CONV-202); or (4) removal of the mutated code, when the mutant shows that code has no observable effect. Tests are derived from requirements; they MUST NOT be written to cover lines or kill mutants for their own sake (CONV-202). A test that detects a mutant only by inspecting private state, internal call counts or other implementation details that no requirement specifies MUST NOT count as resolution (1). Bug fixes MUST include the postmortem template, regression and lesson required by CONTRIBUTING.

### CONV-104 — Traceability rollout

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [CONTRIBUTING.md](../CONTRIBUTING.md); [VERIFICATION.md](../docs/VERIFICATION.md); [spec_trace.py](tools/spec_trace.py)
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) (a fixture for each failure, annotation discovery, default-lane versus opt-in evidence, selection by requirement).
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** CONV-401 to CONV-406 refine this requirement: `spec_trace.py` and its report-only CI job exist. Annotating the rest of the suite remains follow-up work, listed by the report.

The traceability tool MUST report unmapped MUSTs, unknown or retired test IDs, stale generated mappings, skipped-only evidence, duplicate IDs and dangling citations. `@Verifies` MUST name the requirement and evidence kind. Initial rollout MUST be report-only; making checks blocking requires the staged adoption described below, without silently waiving old gaps.

### CONV-105 — Compatibility and versioning

- **Level:** MUST
- **Status:** proposed
- **Since:** 1.0
- **Code:** [NATIVE-embedded-c-api.md](../spec/NATIVE-embedded-c-api.md); [CONTRIBUTING.md](../CONTRIBUTING.md)
- **Verified by:** No existing test mapped. **Planned:** SpecChangeCompatibilityTest and release review: compare the frozen requirement corpus and API/format baselines, reject an unclassified incompatible change.
- **Evidence class:** doc-only (unverified automation); decided target has unverified implementation gaps
- **Gap/note:** This is pre-freeze specification work, not a declaration that the current development bytes or every public class are already frozen.

Spec 1.0 MUST accompany product 1.0.0. A frozen requirement change that removes a guarantee or rejects previously valid use MUST be classified as breaking and require a major release; additive compatible behavior is minor and editorial repair is patch. Each behavioral change MUST update its requirement and CHANGELOG in the same change.

### CONV-106 — Documents cite code by symbol

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [doc_references.py](../.github/scripts/doc_references.py) `line_references`, `symbol_references`, `JavaMembers`; the `Specification traceability` job of [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [test_doc_references.py](../.github/scripts/tests/test_doc_references.py) `LineReferenceTest`, `SymbolReferenceTest`, `JavaMembersTest`, `MemberPropertyTest`, `FailClosedTest`, `WorkflowTest`
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Issue 1418. The check proves that a cited symbol exists, not that the sentence around it is true: a changed method keeps its name, and that stays with review. Symbols are checked for Java; for the other languages only the line number is refused. A phrase quoted after a citation is not searched for, and a number outside a code span that only continues an earlier citation is not seen.

A line number is wrong as soon as somebody edits the file above it, and nothing says so. A symbol
moves with its code, and a check can see that it is gone.

1. **Documents.** The rule covers every Markdown document at the root of the repository, below
   `docs/`, `spec/` and `changelog.d/`. Fenced code blocks are not covered: they hold program text
   and output as they were. Markdown below `bundles/` and `.github/` is not covered: it holds
   measurement evidence and mutation records that name the exact revision they were taken on.
2. **No line numbers.** A document MUST NOT cite source code by line. Refused are: a line or a range
   of lines after the name of a source file or an alias (clause 3) of one; a code span that holds
   nothing but such a number, when the last file the document named before it is a source file (a
   link to a section of a document names no file); and a code span that gives a member a line number.
   The one exception is a link that names a full commit ID, because the file behind it cannot change.
   The C++ headers (`.hpp`) of the HOT reference implementation are not code of this repository.

   ```text
   Trie.java:12    Trie.java:12-34    Trie.java:L12    Trie.java#L12    Trie.java, lines 12-34
   `:12-34`        `splitIndirect:228`
   ```
3. **Symbols.** The form is `path/File.java#member`, in a code span. The path is relative to the
   repository, or starts with an alias the document defines in a table row of a code-span alias and
   a code-span path, or is the end of exactly one tracked path. The member is a type, method,
   constructor, field, constant, enum constant or record component that this file declares, the body
   of an enum constant included. A
   parenthesised list of parameter types picks an overload. A code span `#member` alone continues
   the last Java file the document named, and is not looked up when a code span in between names a
   member of anything else, as in `Trie#get`. The file and the member MUST exist, and an overload MUST
   have the listed parameter types. `File.java` stands for any file and is not looked up.
4. **Code that is gone.** The form of clause 3 claims that the symbol exists now. A document about
   an earlier state MUST name removed code without it, as `HOTTrieWriter.addEntryWithPDep`.
5. **Verdict.** The check runs on every pull request and every push to `main`, blocks, and has no
   list of exceptions. It exits 1 and names the document, the line and the citation of every fault,
   and exits 2 when it cannot read a document or a cited source.

### CONV-107 — Links between documents lead somewhere

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [doc_references.py](../.github/scripts/doc_references.py) `dead_links`; the `Specification traceability` job of [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [test_doc_references.py](../.github/scripts/tests/test_doc_references.py) `LinkTest`, `WorkflowTest`
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** CONV-402 already reports such links in `spec/` without blocking. This requirement covers the documents of CONV-106 and blocks. Links to the web are not followed.

In the documents of CONV-106, an inline link to a file or directory of the repository MUST name one
that exists, and its fragment MUST name a heading or an explicit anchor of that Markdown document. A
fragment file ([convention](../changelog.d/README.md)) is read as part of the document it is
collected into: its links are relative to that document, and its anchors count as anchors of it. The
verdict is that of CONV-106 clause 5.

### CONV-108 — The documented optimizer pipeline is the one that is built

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [SirixOptimizer.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/SirixOptimizer.java); [cost-based-optimizer-design.md](../docs/cost-based-optimizer-design.md#stage-inventory)
- **Verified by:** [OptimizerStageInventoryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/optimizer/OptimizerStageInventoryTest.java)
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Issue 1419. The test compares names, order, shedding and the join budget. That the purpose column is true stays with review.

The optimizer document MUST hold one table of the stages that a default `SirixOptimizer` runs, in
the order in which it runs them, numbered from 1 without a gap. The table MUST name every stage of
the built pipeline, those of the query library included, and no other. It MUST say of each stage
whether the join budget can skip it, and the document MUST state the default of that budget. A
change that adds, removes, renames or moves a stage, or changes the budget, therefore changes the
table in the same pull request.

### CONV-201 — Mutation disposition record

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `parse_dispositions`, `entry_problems`, `evidence_problems`; [mutation-dispositions.toml](../.github/mutation-dispositions.toml)
- **Verified by:** [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `DispositionRecordTest` (both kinds, every missing/unknown/empty/mistyped field, pattern characters per identity field, duplicates, unknown kinds, justification floor, counterfactual evidence form, malformed documents).
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** The identity fields are PIT 1.25.5 `mutations.xml` elements; across 170 saved Sirix PIT reports (40,054 mutants) the six-field identity had no collision, dropping the instruction indexes caused 23,853 collisions and replacing them by the line number 4,640, and 399 of 512 identities shared by two revisions of one change kept their identity while their line moved. The boundary exception to the cost rule is judged in review (CONV-203); the reporter validates the justification's form, not its cost argument.

A disposition MUST be an entry in the repository file `.github/mutation-dispositions.toml`, a TOML document whose only top-level key is `mutant`, an array of tables; an absent file MUST mean no entries. Each entry MUST have exactly the fields its kind requires, each non-empty; an unknown, missing, empty or mistyped field MUST make the whole file invalid.

| Field | Content | Kinds |
|---|---|---|
| `class` | `<mutatedClass>`: the JVM binary name, e.g. `io.sirix.Foo$Bar` | both (identity) |
| `method` | `<mutatedMethod>`, e.g. `put`, `<init>`, `lambda$put$0` | both (identity) |
| `descriptor` | `<methodDescription>`: the JVM method descriptor | both (identity) |
| `mutator` | `<mutator>`: PIT's fully qualified mutator id | both (identity) |
| `indexes` | the integers of `<indexes>`, in report order: PIT's instruction ordinals within the method | both (identity) |
| `description` | `<description>`, compared as exact text | both (identity) |
| `kind` | `equivalent` or `killed-out-of-lane` | both |
| `checked_at` | full 40- or 64-hex commit ID whose PIT report the author inspected | both |
| `justification` | the argument the kind requires (below) | both |
| `test` | the detecting test as `<binary test class name>#<method name>` | `killed-out-of-lane` |
| `evidence` | the counterfactual record (below) | `killed-out-of-lane` |

The six identity fields form the mutant's identity, PIT's own mutation identifier (class, method, descriptor, instruction indexes, mutator) plus its description. An entry MUST match a mutant only when all six are equal as exact strings and integer lists. Fields MUST NOT be interpreted as patterns. A value not well formed for its field MUST make the file invalid: `class` and `mutator` MUST be dot-separated Java identifiers (`$` allowed), `method` a JVM unqualified method name (`<init>`, `<clinit>` or a name without `.`, `;`, `[`, `/`, `<`, `>`), `descriptor` a JVM method descriptor, and `indexes` non-negative integers; a glob, regular-expression or wildcard character (`*`, `?`, `[`, `]`, `{`, `}`, `|`, `\`) MUST make the file invalid in every identity field except where the descriptor grammar requires `[` for an array type. Line numbers MUST NOT be part of the identity, so an entry survives edits that only move the mutant's line; an edit of the same method that changes the mutant's instruction ordinal or description makes the entry stale (CONV-202). Two entries with the same identity MUST make the file invalid. `checked_at` records evidence provenance only; the reporter MUST validate its form, not its ancestry, because merge strategies may make it unreachable.

**`equivalent`.** `justification` MUST argue, from the specification, the public contract or a documented invariant, that no observable behavior differs between the original and the mutated program for any input the contract admits. Observable behavior includes results, errors, persisted state, and cost: allocation, work and latency. A mutant that changes only cost is therefore never equivalent, with one narrow exception: a mutant that produces the same result and differs only at a single boundary input, by at most one extra constant-time step, MAY be recorded as `equivalent` when its justification states exactly that. Every other cost-only mutant MUST be detected by an allocation, work-budget or latency test, in the lane where that test can run, or else dispositioned as `killed-out-of-lane`; a cost that no test bounds MUST receive a budget (CONV-301) or its code MUST be removed. A justification MUST NOT argue from test difficulty or test selection. A mutant that a deterministic test detects, including a test the lane did not select, is not equivalent: it is a selection miss, resolved through CONV-204 or a focused rerun, never by an entry.

**`killed-out-of-lane`.** This kind is reserved for a mutant whose only observable effect is checked by a test that cannot run under PIT instrumentation, such as a clean-JVM allocation budget or a latency gate. It also serves the one exception of CONV-202, a *process-ending mutant*: the effect of a removed call that ends the JVM is the exit status or the end of the program, which only a test that runs the program in its own process observes, and that test is then the named one. `test` MUST name that test, and `justification` MUST state which bounded effect the mutant changes and why the test cannot run in the lane. `evidence` MUST be a table with exactly these fields: `patch`, a unified diff that injects exactly this mutant into existing source files in place (each old and new header MUST name the same repository path; creation, deletion, rename, copy, binary and file-mode operations MUST be rejected, including header-only Git sections); `command`, the argument list that runs the test in its own clean process; `baseline_exit`, the exit status of that command on the unmodified sources, which MUST be 0; `injected_exit`, its exit status with the patch applied, which MUST be non-zero; `failure`, the failing assertion's output excerpt; and `sources`, the repository path and SHA-256 of every file the patch touches, taken before injection and verified identical after the patch was reversed. The reporter MUST validate the form of this record; the evidence is produced by the local counterfactual helper (CONV-203), and review judges whether `patch` is the exact mutant.

Both kinds' justifications are checked by a floor: the reporter MUST reject a justification shorter than 60 characters after whitespace normalization or containing, case-insensitively, `hard to test`, `difficult to test`, `untestable`, `not testable` or the words `TODO`, `TBD` or `FIXME`; review (CONV-203) judges the argument. A mutant that shows the mutated code has no observable effect at all MUST be resolved by removing that code (CONV-103 resolution (4)), not by an entry.

### CONV-202 — PR mutation verdict with dispositions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `judge_entry`, `judge_dispositions`, `apply_dispositions`, `is_clean`, `read_stream`, `resolve_empty_scope`, `read_class`; [StreamingResultListener.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/StreamingResultListener.java), [StreamingCompletionAgent.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/StreamingCompletionAgent.java), [CompletionOrderAnalysis.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/CompletionOrderAnalysis.java); [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `VerdictTest` (end-to-end `run` over fixture reports, class images and files: both kinds reported apart, NO_COVERAGE and other statuses never dispositioned, line-shifted and near-miss identities, unconfirmed/contradicted/superseded/stale/not-judged/inactive entries, re-confirmation by changed method only, invalid files, incomplete runs) and `MergeBaseFileTest`; `ProcessEndingCallTest` (an uncovered removed call to `System.exit`, `Runtime.exit` or `Runtime.halt` is accepted with a `killed-out-of-lane` entry and reported with its named test; refused for another removed call, another mutator on the same line, the `equivalent` kind, a missing test or missing evidence and a justification that only claims the exception; re-confirmation, incomplete runs and the local checker judge it like a survivor); `CensusVerdictTest` (a census identity judges an entry without supplying a status, a censused changed-line mutant fails the run, an incomplete generated set judges no staleness) and `GeneratedCensusVerdictTest` (an existing or new entry for a mutant the compiler-generated filter removed is stale and names its shape, an entry the filter kept is judged as before, a generated record outside the table fails the run and the local checker alike) and `PartialResultTest` (a module killed by its deadline reports every class the stream recorded, stays incomplete and proves no complete generated set; unfinished-run survivors authorize neither disposition kind, while completed-report acceptance and rule 4 remain intact) and `CompletionEvidenceTest` (each named rejecting fact crossed with all six completion judgements, valid controls, rule 4 and checker parity) and `EmptyScopeTest` (a census-explained empty report is complete and clean; an unexplained, failed or killed one stays incomplete); [StreamingResultListenerTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/StreamingResultListenerTest.java) (one PIT-shaped element per mutant, flushed per analysed class, escaping that keeps one record per line); [StreamingDeadlineTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/StreamingDeadlineTest.java) (real PIT preserves later completed units behind a blocked leading unit; completed runs emit all expected mutants once and retain ordinary XML output); `ClassReaderTest`; reader differential against `javap` on 300 compiled core classes recorded in the PR.
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Extends the existing [blocking criterion](../docs/VERIFICATION.md#blocking-criterion-the-prs-own-lines), whose changed-line attribution, incomplete-analysis rules and use of PIT's `detected` attribute (`TIMED_OUT`, `MEMORY_ERROR` and `RUN_ERROR` count as detected) are unchanged. Applies to the PR lane only; the weekly curated core PIT task and the scheduled full-scope report (CONV-206) read no dispositions for a verdict. The lane no longer samples: CONV-205 restricts generation to the changed lines and forbids a per-class limit, which retires the caveat that a reported count below a limit might still be a sample, and makes every changed-line count a complete measurement. What the restriction removes is still listed by identity in the census, so an entry keeps a cheap existence proof, but no status: an entry on an unchanged line can therefore be shown non-stale and can be re-identified after a refactor, while whether its mutant still survives is answered by a focused local run or the scheduled report. PIT applies its own equivalence filters (`FILTER`) after the restriction, so a census identity may name a mutant a full run would never report; that makes census-based staleness verdicts conservative, never falsely stale. Re-confirmation by changed method (rule 2) is unchanged.

Tests MUST NOT be written to cover lines or to kill mutants for their own sake. A surviving or uncovered mutant is a signal about the specification and its behavior tests, resolved as CONV-103 lists. In particular a changed line that no selected test executes (`NO_COVERAGE`) MUST be resolved by exactly one of: (1) the specified behavior that needs this code receives a behavior test derived from its requirement, not aimed at the line, which then covers it; (2) the code has no specified behavior and is removed; (3) existing behavior tests do cover it but the lane did not select them, and a CONV-204 association makes the lane run them. A `NO_COVERAGE` mutant MUST NOT be dispositioned by either kind, because a mutant that never executed has shown nothing.

There is exactly one exception. A *process-ending mutant* is a mutant whose `mutator` is `org.pitest.mutationtest.engine.gregor.mutators.VoidMethodCallMutator` and whose `description` is exactly `removed call to java/lang/System::exit`, `removed call to java/lang/Runtime::exit` or `removed call to java/lang/Runtime::halt`; Kotlin's `exitProcess` is one only where the compiler turned it into one of these calls. No test inside the JVM under analysis can execute such a call and still report, so the lane cannot measure its coverage; a test that runs the program in its own process can observe it. A `NO_COVERAGE` process-ending mutant MAY therefore be matched by a `killed-out-of-lane` entry with everything CONV-201 demands of that kind: the named test, the patch, the command, a `baseline_exit` of 0 and a non-zero `injected_exit`. Wherever this requirement admits or judges a `SURVIVED` mutant for a `killed-out-of-lane` entry, it MUST treat such a mutant alike. The reporter MUST decide the exception from the reported mutator and description alone, never from the entry's justification or test. An `equivalent` entry, every other mutator, every other description and every other undetected status MUST stay refused.

Definitions for one lane run. A *changed-line mutant* is a reported mutant attributed to a line the PR changed, as defined by the existing blocking criterion. Its *status* is that of its first result, or of its second where CONV-208 requires one; a mutant that is not confirmed has an undetected status that no entry disposes of. A method is *changed* when a line of its compiled line-number table is a changed line of its source. An entry is *added* when the dispositions file at the merge base of the PR's base and checked-out revisions contains no entry equal to it in every field, and *pre-existing* otherwise; an added entry is a *re-confirmation* when the merge-base file holds an entry with the same identity, and *new* otherwise. If the merge-base file is absent or invalid, every entry MUST be treated as new. A *mutated class* is a class in the `targetClasses` of a module whose run completed. The *restriction census* of such a module lists, by identity, the mutants its changed-line restriction removed before analysis (CONV-205); a census identity carries no status, because its mutant was generated and never run. A mutated class's *generated set* is what its report and its census list together, and it is *complete* only when the run applied no per-class mutant limit to that class. Statuses a module preserved after its deadline killed it belong to its report; they prove no generated set complete. A mutant that CONV-205's compiler-generated filter removed is not a reported mutant: its census lists it, and no rule of this requirement judges it. An entry that matches such a mutant disposes of nothing. The reporter MUST judge it stale and name the mutant's shape, and the entry MUST be deleted.

Completion-based judgements MUST share one named evidence decision. Its rejection facts MUST include an unfinished module, an unreadable report, an unreadable census, malformed census records, changed-line census violations, missing required artifacts, a per-class mutant limit, and a deciding result that is not confirmed (CONV-208). Any such fact MUST withhold added-entry acceptance, both dispositioned counts, generated-set staleness, empty-scope eligibility, and status provenance for rule 1. Rejected evidence MUST retain its named reasons in artifacts and entry actions; rule 4 MUST continue to use every preserved status. The lane, local checker and full-scope staleness advisory MUST use that same decision.

The run MUST be clean only if the existing blocking criterion's completeness conditions hold, the dispositions file is valid (CONV-201), and every one of the following holds:

1. Every changed-line mutant is detected, or has status `SURVIVED` and is matched by an added entry, or is a `NO_COVERAGE` process-ending mutant matched by an added `killed-out-of-lane` entry. Every other changed-line `NO_COVERAGE` mutant MUST fail even when matched, and so MUST every other undetected status.
2. No pre-existing entry belongs to a changed method. Such an entry MUST fail as *needs re-confirmation*: the author re-reviews the argument (and, for `killed-out-of-lane`, re-runs the counterfactual) and updates the entry, at least its `checked_at`. Entries of methods the PR did not change MUST NOT need re-confirmation, whatever else changed in their file.
3. Every new entry matches a mutant this run generated: a `SURVIVED` mutant of its report, a `NO_COVERAGE` process-ending mutant of its report when the entry is `killed-out-of-lane`, or an identity of its census. A new entry that matches none of these, and any added entry that matches a reported undetected mutant it may not dispose of, MUST fail as *unconfirmed*; matches to reported detected mutants follow rule 4. Since only changed sources are mutated, entries cannot be added for code outside the PR's changed files; an added entry whose only match is a census identity MUST be reported as *not judged* without failing, because the run measured no status for it, which lets an author re-identify an entry after a refactor (CONV-203), and the summary MUST mark such matches as censused off the diff.
4. No `equivalent` entry matches a `KILLED` mutant: it MUST fail as *contradicted*, because a detecting test refutes the claim. No `killed-out-of-lane` entry matches a detected mutant: it MUST fail as *superseded*, because an in-lane test now detects it. An `equivalent` entry matching `TIMED_OUT`, `MEMORY_ERROR` or `RUN_ERROR` MUST be reported, not failed, because those statuses can arise from timing or infrastructure.
5. No entry is *stale*. An entry MUST be stale when its class is absent from every module's compiled main classes, its method name and descriptor are absent from that class, or, for `killed-out-of-lane`, its test class is no longer declared in any module's test sources, all checked for every entry in every run; or when its class is a mutated class whose generated set is complete and neither a reported mutant nor a census identity of that class matches it.

A re-confirmation that matches no mutant of a class whose generated set is incomplete or that this run did not mutate MUST be reported as *not judged*, without failing, and so MUST a pre-existing entry in such a class. A pre-existing entry of an unchanged method that matches a reported mutant with a non-dispositionable undetected status MUST be reported as *inactive*, without failing. An entry whose only match is a census identity MUST be reported as not judged and MUST NOT change the outcome, whether it is added or pre-existing. Under CONV-205's scope every reported mutant lies on a changed line and therefore in a changed method, so a pre-existing entry that matches a reported `SURVIVED` mutant is a rule 2 re-confirmation rather than an advisory disposition; the scheduled full-scope report (CONV-206) is where an unchanged-line survivor is measured again.

The job summary and `results.json` MUST keep the two kinds apart and list, per module: the changed-line mutants killed, otherwise detected, dispositioned as equivalent, dispositioned as killed out of lane (with the named test) and failing; each dispositioned mutant with its matching entry's `checked_at` and justification (the summary MAY truncate the justification; `results.json` MUST NOT); each failing mutant with its reason (no entry, not dispositionable status); and every entry in a failing or reported state (needs re-confirmation, unconfirmed, contradicted, superseded, stale, not judged, detected-other) with its identity, its position in the file and the action that resolves it, naming the local helper command for stale and re-confirmation states. The summary and `results.json` MUST also state, per module, how many mutants the restriction removed and where the report on those mutants lives (CONV-206), and MUST NOT present a census count as a mutation score. A census record the reporter refuses MUST be reported with the reason it was refused, naming the field at fault, because the restriction wrote that record and a defect in it has to be findable; the reported reasons MAY be bounded, and the bound MUST then say how many it left out. Validation errors MUST name the entry's position in the file and the violated rule. All file-derived text MUST be escaped as existing summary text is.

An empty report MUST satisfy CONV-205's empty-scope evidence rules before the run can be complete. An eligible run MUST report zero changed-line mutants and no disposition claim. A run that failed or was killed MUST stay incomplete.

A module whose analysis its deadline killed MUST report every mutant status recorded before the kill. The lane MUST take those statuses from a result stream the analysis flushes as each analysed class completes, not from an end-of-run report, and MUST still report the module as incomplete. When that stream cannot be read, the module MUST keep the state its deadline gave it and MUST report, beside it, why nothing was recovered. Preserved statuses MUST be used by the status rules (rule 4) and the summary, and MUST NOT make an incomplete module clean, satisfy rule 1, or prove a generated set complete. An added entry matched only by a preserved `SURVIVED` status MUST be reported as *not judged*, with its unfinished-run provenance stated, and MUST NOT contribute to either dispositioned count. This applies to statuses recovered from the stream or read from XML after a failed or timed-out run.

### CONV-203 — Disposition review, abuse limits and refactoring

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `format_dispositions`, `build_parser`, `check_dispositions`, `remap_dispositions`, `counterfactual`; [VERIFICATION.md](../docs/VERIFICATION.md#reviewed-dispositions)
- **Verified by:** [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `ReviewTest` (summary counts and full added claims, escaping, CI commands without disposition input, removal monotone over every subset), `RefactorHelperTest`, `CounterfactualTest`. Review acceptance for the reviewer obligation; the PR records disposition churn measured on a sample refactor.
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Precedents compared: PIT `excludedMethods`/`excludedClasses`/`avoidCallsTo` and its `@Generated`/`@DoNotMutate` filter remove whole methods or classes before mutation, invisibly in results; Stryker's `// Stryker disable next-line <mutators>: <reason>` comments keep an optional reason in the diff but cover a source line and a mutator list, not one mutant; mutmut's and cosmic-ray's `# pragma: no mutate` cover whole lines, and cosmic-ray's operator filter covers operators by regular expression. This requirement keeps their visibility in review and rejects their breadth: exact per-mutant identity, a mandatory reason, re-confirmation when the method changes, and no numeric cap or label, for the reasons stated in the requirement.

Dispositions are expected to be rare: behavior, budget and latency tests detect most mutants, and an entry records a reviewed exception, not a way to finish a PR. A disposition MUST apply to one mutant identity; class-, method-, mutator-, line- or file-wide waivers MUST NOT exist in the file, the reporter or the workflow. CONV-205's compiler-generated instruction filter is not a waiver. It is closed to the listed shapes, pinned to the compiler release, and lists every mutant it removes. Dispositions MUST come only from the dispositions file of the checked-out revision and of the merge base; the reporter MUST NOT accept dispositions or a relaxation of CONV-202 from command-line flags, environment variables, PR labels, comments or artifacts. The job summary MUST open its disposition section with the number of added and removed entries and MUST list every added entry with its kind, identity and full justification, so a reviewer sees each claim beside the diff. A reviewer approving a PR that adds or changes entries MUST check each justification against CONV-201's standard. No per-PR numeric cap and no approval label applies: a cap would push authors toward line-targeted tests that CONV-202 forbids, and a label would need a re-run on every label event. Removing an entry MUST always be permitted; it can only withdraw dispositions and MUST NOT turn any undetected changed-line mutant from failing into accepted.

A pure refactor MUST stay cheap. The reporter MUST offer local helpers that CI never runs: a read-only *check* that, given a PIT report, the compiled classes and optionally a restriction census (CONV-205), lists stale, re-confirmation, unconfirmed and superseded entries with the action for each, applying the same census rules as the lane's verdict so a local judgement of a lane report matches it; a read-only *remap* that, for each stale entry, proposes candidate identities from the report with the same mutator and description, preferring the same method with other instruction indexes, then a renamed method of the same class, then a method of the same name and descriptor in another class, and prints every eligible candidate once in tier order, labelling each with its tier and whether its instruction indexes match, for the author to review without writing the file; a lane report offers candidates only on the PR's own lines, so an author remapping an entry whose mutant lies elsewhere MUST be able to supply a report from a run without the restriction (CONV-205) and MUST be told, when a candidate came from a census rather than a report, that no status was measured for it; and a *counterfactual* runner that hashes the touched sources, checks that the test passes on them, applies the injection patch, runs the test in its own process, reverses the patch, verifies the hashes and prints the `evidence` table, refusing to print one when the baseline fails, the injected run passes or a hash differs. No helper output MUST be applied to the dispositions file automatically.

Malformed, unreadable or changed-line-violating census evidence MUST appear in the checker output and fail its exit status, and MUST NOT prove a generated set complete. Classes represented only by valid census identities MUST be included in the checker's judged scope. The local evidence loader MUST recover each report and census file's module completion and sampling provenance from the lane artifact's existing `results.json`, using the fixed module-relative artifact paths. XML presence alone MUST NOT imply completion. Missing, malformed, ambiguous or unassociated completion metadata MUST withhold acceptance and generated-set completeness; an unfinished or unknown report MUST make the check fail while preserving rule 4 judgments. A completed module's evidence MUST NOT confer completion on another module's report. Target-class membership and generated-set completeness MUST be loaded together from the module's recorded `targets`, including targets with no emitted mutant; neither XML nor census identities alone define the selected target set. The loader MUST represent each module's supplied report and census, the validity and completeness of each read, module completion, and recorded census failures together. Both artifact collections MUST be resolved against the working directory before deduplication and module grouping, so path spelling cannot change acceptance, staleness or evidence completeness. One generated-set loading predicate MUST require every nonempty component of a completed restricted run to be supplied and valid; completion metadata alone MUST NOT make omitted identities absent. A missing census path in a helper is not supplied, unlike the lane's known empty census after deleting prior output before execution. A producer-recorded zero count MAY attest that a component has no missing identities. Report-only and census-only incomplete input MUST withhold acceptance and absence-based staleness; an unmatched existing or re-confirmed entry is then not judged rather than stale, without failing merely for missing evidence. Recorded census failures MUST still fail the check when the census itself is not supplied. Sampling MUST withhold every completion-based judgement, including acceptance and staleness based on absence.

### CONV-204 — Lane test associations

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `parse_associations`, `load_associations`, `test_scope`, `partition_of`, `format_test_scope`; [mutation-test-associations.toml](../.github/mutation-test-associations.toml); [pr-mutation.gradle](../gradle/pr-mutation.gradle) (Keycloak started around REST's PIT task, excluded tags); [gradle.yml](../.github/workflows/gradle.yml) (`MutationTestingRest`)
- **Verified by:** [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `AssociationTest`, `PartitionTest` (each module analysed by exactly one job, each entry judged by exactly one job, an entry of a class no module compiles judged by the skipping job); [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) release-contract selection tests read the repository file; `TestScopeContractTest` (the excluded tags reach Gradle and the result alike, REST never asks for offline tests only, the summary names excluded tags and the started service).
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Generalizes the reporter's hard-coded `CONTRACT_TESTS`, which the file replaces. Selecting tests by measured coverage of the changed classes would remove the need for associations but needs a per-test coverage map inside the lane's budget (issue 1411); it is recorded follow-up work. A test excluded from PIT's baseline by the Gradle configuration (isolated allocation suites, soak, random property tests and benchmark-tagged timing methods) does not run even when associated; its effects are resolved through CONV-201's `killed-out-of-lane` kind. Until this amendment the lane ran only `offline`-tagged REST tests (`includedGroups = ['offline']` in `gradle/pr-mutation.gradle`). On PR 1552 the offline-only REST analysis used 16 min 16 s and the core module 11 min 51 s of the shared 40-minute deadline. Keycloak-backed tests also need the container to start and take longer per mutant, so the REST analysis may get a job and deadline of its own.

The repository file `.github/mutation-test-associations.toml` MUST state which existing behavior tests the lane must run for a changed class, and nothing more. Its only top-level key MUST be `association`, an array of tables with exactly the fields `class`, the binary name of a top-level main class declared by a source the lane can select, and `tests`, a non-empty list of binary names of top-level test classes declared in the same module. Names MUST be exact; a pattern character, an unknown or missing field, a duplicate `class`, a class with no declaring main source, or a test not declared in that module MUST make the file invalid, and an invalid file MUST make the run not clean with a message naming the entry and the rule. Ownership MUST follow the declared package and top-level Java/Kotlin types, including Kotlin file facades for top-level functions or properties (the default `<File>Kt`, or the file's `JvmName`), independently of source filenames and directories. Class literals and other member references MUST NOT count as declarations or hide subsequent declarations. When a source is selected, the tests associated with every top-level binary class it declares MUST be added to its candidate tests and mark it resolved even if no name-based rule matched; they MUST count toward that source's candidate limit as other candidates do; the union across sources MUST NOT be truncated.

**Tests that need a service.** A behaviour test that needs a service started by the repository's own test fixture MUST be selectable by the same rules as any other test, and the lane MUST analyse that module with the service running. For `sirix-rest-api` the service is the Keycloak container of the module's Docker Compose test fixture. Before the module's analysis, the lane MUST start it and MUST select the module's Keycloak-backed tests together with its `offline` tests. It MUST stop the container afterwards. A tag that marks a test as needing Keycloak MUST NOT exclude it from the lane. Code reachable only through a Keycloak-protected route MUST NOT be exempted, dispositioned or filtered because of that dependency; its `NO_COVERAGE` mutants are resolved as CONV-202 lists. No tag of the module is excluded beyond the baseline exclusions that hold for every module (this requirement's note), and the summary MUST name every excluded tag.
The module's analysis MAY run in a job of its own with its own deadline. Coverage MUST still be collected once per module per run or part (CONV-205, CONV-207), and that job's verdict MUST be part of the PR's mutation verdict. Each part MUST use the complete module test selection, including associations of sources whose lines belong to other parts.

### CONV-205 — PR mutation lane mutant scope

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ChangedLineInterceptor.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/ChangedLineInterceptor.java), [ChangedLineInterceptorFactory.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/ChangedLineInterceptorFactory.java), [ChangedLineMap.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/ChangedLineMap.java), [RestrictionCensus.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/RestrictionCensus.java), [KotlinGeneratedInterceptor.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/KotlinGeneratedInterceptor.java), [KotlinGeneratedShape.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/KotlinGeneratedShape.java), [KotlinGeneratedInterceptorFactory.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/KotlinGeneratedInterceptorFactory.java), [LaneAgent.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/LaneAgent.java), [FrameOperationLimit.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/FrameOperationLimit.java), [UninstrumentedClasses.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/UninstrumentedClasses.java); [pr-mutation.gradle](../gradle/pr-mutation.gradle); [pr_mutation.py](../.github/scripts/pr_mutation.py) `write_changed_lines`, `java_tokens`, `is_comment_only`, `comment_only_sources`, `built_bundles`, `select_sources`, `format_not_built`, `prepare_analysis`, `read_census`, `read_generated`, `attach_generated`, `format_generated`, `uninstrumented_classes`, `refuse_uninstrumented`
- **Verified by:** [ChangedLineInterceptorTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/ChangedLineInterceptorTest.java) (every changed-line mutant kept and every other removed, for a source the map does not list and for lines between, before and after the mapped ones; a map the feature cannot read fails the analysis instead of filtering; the declared interceptor type sorts before the type the installed release gives `CLASSLIMIT`, and no `FILTER` of a compound pipeline ever sees an off-diff mutant; the installed PIT release's feature parser reads comma-separated parameters while the feature still declares only `file`; census contents, deduplication across passes and durability per class) and [ChangedLineMapTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/ChangedLineMapTest.java) (lookup by package and file name; absent, wrongly headed, empty, short, duplicate and non-positive records rejected); [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `CensusVerdictTest`; [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) `LaneCommandTest` (map written and passed, census requested, no per-class limit, a single-use daemon with a bounded heap, one PIT invocation per module); `SelectionTest` (single-pass selection equals the former partition union, preserving individual source limits); `ReportingTest` (real single-use descendant termination during startup and analysis, before artifacts and later modules; models Gradle process topology without launching Gradle); [CompletionOrderAnalysisTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/CompletionOrderAnalysisTest.java) (interrupted waits propagate failure with cancellation still observable); [LaneAgentTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/LaneAgentTest.java) (the agent started in the test's JVM: what the changed classes of PIT then do, and the refusal to start when one of them is not changed); [FrameOperationLimitTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/FrameOperationLimitTest.java) (real PIT, in the lane's release and in the one the tooling compiles against, measures a generated class above PIT's own limit with the lane's agent and not without it; a class PIT cannot instrument is recorded although the test replaced the error stream; another form of PIT's classes is refused); [test_pr_mutation_uninstrumented.py](../.github/scripts/tests/test_pr_mutation_uninstrumented.py) (the class named and the run failed from the agent's record, undivided, divided and after a deadline; recorded failures survive lost artifacts; other classes keep their statuses; an empty record permits uncovered statuses and a missing record withholds all statuses and judgments); [KotlinGeneratedInterceptorTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/KotlinGeneratedInterceptorTest.java) (fixture sources compiled by the pinned Kotlin release and mutated by PIT's own engine: every shape removed, each control kept, no mutant of a class compiled from Java removed, one census record per removed mutant with its shape, the filter sorted after the restriction, the feature refusing a missing census path); [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) `GeneratedCensusTest` (the lane asks for the census and a focused rerun does not; counts per shape; an absent census removes nothing; a record outside the table or a malformed one fails the run; the summary claims no score); [test_pr_mutation_comment_only.py](../.github/scripts/tests/test_pr_mutation_comment_only.py) (real Git histories: comment, white-space, line-terminator and escape-spelling edits select nothing, every token and token-boundary edit and every undecidable or Kotlin source stays selected, generated token sequences with fixed seeds, the other sources' targets and tests unchanged, the listing in `selection.json`, `results.json` and the lane summary, the scheduled report still mutating such a source, unchanged re-confirmation with no remap hint for an unmutated class); [test_pr_mutation_not_built.py](../.github/scripts/tests/test_pr_mutation_not_built.py) (real Git histories: a source of a bundle `settings.gradle` does not include, or includes only in a comment, is listed in `selection.json`, `results.json` and the lane and scheduled summaries and analyses nothing, beside a built module that is analysed unchanged, already in the results of a run killed between modules; a built bundle the module table does not name, in every tested spelling of its project directory, and a missing, non-UTF-8 or bundle-less `settings.gradle`, fail selection; a bundle whose name is only part of a built name is not built).
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** Sources outside the build: before this clause a pull request touching `bundles/sirix-gui` or `bundles/sirix-distributed`, which `settings.gradle` does not include, failed the job with "Unknown module for changed source", a red check for the lane's own fault. Replaces per-class sampling as the lane's cost control, measured on [PR 1353](https://github.com/sirixdb/sirix/pull/1353): 1,098 of 1,132 test-case executions served mutants that could not change the verdict, and three `SURVIVED` return-value mutants on the unchanged `commit()` default methods of `io.sirix.api.NodeTrx` and `io.sirix.api.xml.XmlNodeTrx` took 959 of them. Ordering is asserted against the installed PIT release because PIT documents no interceptor contract: 1.30.2 still sorts a compound pipeline by `InterceptorType` ordinal and runs `CLASSLIMIT` as a `FILTER`. The interceptor test pins that this release reads comma-separated feature parameters; the census still follows from the map, and the feature still declares only `file`. Removing the limit removes the lane's only bound on mutant count; the bound is now the diff itself, and a diff whose changed-line mutants still exceed the budget reports incomplete analysis rather than a silently narrowed scope. The commercial `+git(scope[line])` add-on provides the same restriction under a licence and is not used. Measured on PR 1552 (run 47611207777): 66 of the REST module's 123 undetected changed-line mutants have these shapes (K1 53, K2 3, K3 6, K4 4), and none of the core module's do. PIT 1.30.2 already filters javac's equivalents (`ImplicitNullCheckFilter`, `InlinedFinallyBlockFilter`, `TryWithResourcesFilter`). Its own Kotlin filter (`FKOTLIN`) removes only `.kt` mutants with no line number, so it reaches none of these shapes. A commercial Kotlin plugin that filters them exists; it is not used, for the same licence reason as `+git`. Decided by the maintainer on 2026-12-06 (PR 1552, survivors in the REST module's diff handlers): log-only calls leave the mutation domain under a narrow named shape (L1) with a census, instead of log-capture tests or deleting the log lines. The L1 filter is not yet implemented. Comment-only sources: on [PR 1352](https://github.com/sirixdb/sirix/pull/1352) a comment-only edit of `ScaleBenchMain` added 23 benchmark tests to the query analysis (21 to 44 patterns), which then exceeded its 941 s share. A comment edited on a code line made that line a changed line, so its mutants were judged; they no longer are when no token of the file changed, because such an edit cannot introduce a surviving mutant.

The PR mutation lane MUST generate mutants only on the lines the PR changed. For every module it analyses, the lane MUST supply that module's changed-line map, as the blocking criterion defines it, to a mutant restriction on PIT's tool classpath. The restriction MUST keep a generated mutant exactly when the map lists its source file together with its line, and MUST remove every other mutant of the analysed classes, including every mutant of a source file the map does not list. A map that is absent, empty, unreadable or malformed MUST fail the analysis: keeping the whole mutant set would spend the budget on mutants no verdict reads, and keeping none would prove nothing while reporting success.

The restriction MUST be applied before any per-class mutant sampling, and a test MUST assert that ordering against the PIT release the lane pins rather than inferring it from documentation. The lane MUST NOT apply a per-class mutant limit at all, so every mutant it generates on a changed line is analysed and a changed-line count is a complete measurement rather than a sample. A focused local rerun MUST disable the restriction by omitting the changed-line map and obtain every mutant of the same classes, including those on unchanged lines; no second override control applies.

For every mutant it removes, the restriction MUST record that mutant's identity (CONV-201) together with its mutated class, source file and line, and MUST record nothing else; that record is the run's restriction census. Where the census is written MUST follow from the changed-line map the lane supplied, not from a second configuration value, and the reporter MUST read it from there: reporter and interceptor then share one path, so they cannot disagree about where the existence evidence lives. PIT 1.30.2's feature parser reads comma-separated parameters (pinned by ChangedLineInterceptorTest), but a configured census path is still not used. The verdict MUST derive each census entry's attribution from its own changed-line index and MUST fail the run when an entry lies on a changed line, so that a defect in the restriction cannot silently drop a judged mutant. A census entry MUST NOT be reported or counted as a mutant status, and a census count MUST NOT be presented as a mutation score.

**Comment-only sources.** A changed `.java` source is *comment-only* when its text at the merge base of the PR's base and checked-out revisions and its text in the checked-out tree have the same sequence of tokens: the two texts differ, if at all, only in comments, in white space and line terminators between tokens, and in the spelling of a character as a Unicode escape (Java Language Specification, chapter 3). White space inside a string literal, a character literal or a text block belongs to its token. A comment-only source changes no statement of the program, so the lane MUST NOT mutate its classes, and it MUST NOT contribute a test to the selection. A module whose changed sources are all comment-only MUST NOT be analysed. Adding a comment-only source to a PR MUST leave the target classes and tests selected for its other sources unchanged.

The lane MUST treat every other changed source as changed code, and so MUST NOT call a source comment-only when any token was added, removed, altered or reordered, however small the edit. Whenever token equality is not established, the source is changed code: when it has no regular file at its own path at the merge base (an added, renamed or copied source), when either text is not valid UTF-8, when either text ends inside a comment or a literal, or when it is not a `.java` file. Kotlin sources are always changed code, because a line terminator can end a Kotlin statement.

A comment-only source MUST stay visible: the selection manifest MUST keep its changed lines, and the lane's summary and `results.json` MUST list it per module with its number of changed lines, apart from the changed-line counts of the analysed sources and never as a mutant count or a score. The summary MAY stop listing after a fixed number when it says how many it left out; `results.json` MUST NOT. Excluding it MUST NOT change how CONV-202 judges a dispositions entry of its classes by changed method, and MUST NOT make such an entry's action claim that its mutant is gone or direct the author to remap or delete it: under CONV-202 rule 5 only a class this run mutated can show a mutant absent. This exclusion is the pull-request lane's alone; the scheduled full-scope report (CONV-206) mutates every source its window changed.

**Sources outside the build.** A changed main source under `bundles/<directory>/` is *not built* when `<directory>` is not named in the lane's module table and no project of the repository's `settings.gradle` has `bundles/<directory>` as its project directory. The lane MUST take the built bundle directories from `settings.gradle` itself, ignoring its comments, and MUST NOT keep a second list of built or unbuilt bundles. Gradle accepts many spellings of a project directory, among them `file('bundles/x')`, `new File(settingsDir, 'bundles/x')`, `setProjectDir(...)` and `include 'bundles:x'` without an assignment. The lane MUST therefore count a directory as built whenever its name occurs in the file as a whole name, whatever the spelling: a mention that builds nothing then fails selection, and no spelling hides built code. `settings.gradle` MUST spell the directory name of every project it builds under `bundles/` and MUST NOT compute it, because the lane reads the file and does not run it. A not-built source is never compiled, so the lane MUST NOT mutate it, MUST NOT select a test for it and MUST NOT fail because of it. The selection manifest, the lane's summary and `results.json` MUST list its repository path as not built and not mutated, never as a mutant count or a score; the summary MAY stop listing after a fixed number when it says how many it left out, and MUST NOT say that no main source changed when it lists one. A changed main source of a bundle that `settings.gradle` builds but the module table does not name MUST still fail selection with a message naming its path, because leaving it out would leave built code unmeasured without a word. A `settings.gradle` that cannot be read, is not valid UTF-8 or names no directory under `bundles/` MUST fail selection whenever a changed main source lies outside the module table, rather than count that source as not built. The scheduled full-scope report (CONV-206) applies the same rule and lists the same paths.

**Compiler-generated Kotlin instructions.** The lane MUST exclude from its mutation domain the mutants of the following instruction shapes, and only these. The Kotlin compiler emits them as null-safety and coroutine machinery, not as an expression of the program's behaviour:

| Shape | Instruction | Mutant removed |
|---|---|---|
| K1 null-check intrinsic | a call to `kotlin.jvm.internal.Intrinsics.checkNotNull`, `checkNotNullParameter` or `checkNotNullExpressionValue`, any overload | the call removed |
| K2 state-machine entry | the `kotlin.ResultKt.throwOnFailure` call that begins case 0 of a coroutine state machine's label switch | the call removed |
| K3 suspension check | the reference comparison of a suspending call's result with the `COROUTINE_SUSPENDED` marker | the comparison negated |
| K4 Unit bridge return | an `ARETURN` whose operand is `kotlin.Unit.INSTANCE`, loaded by the instruction before it | the returned value replaced |

A mutant MUST be removed only when its class's `SourceFile` attribute names a `.kt` file and every instruction index of its identity (CONV-201) lies on one listed shape. Every other mutant MUST be kept. This includes mutants in an inlined library body whose effect the source states, such as the close call of `use` or the unlock of `withLock`. The `!!` operator compiles to the same call as the compiler's own K1 checks and is removed with them; its mutant changes only where a null that the asserted contract excludes fails. The filter MUST run after the changed-line restriction, and it MUST record each mutant it removes in a census of its own, beside the restriction census, giving the mutant's identity, line and shape. The reporter MUST list that census per module and per shape. It MUST NOT count those mutants as detected or present them as a mutation score. It MUST fail the run when a census record names no listed shape or lies in a class not compiled from Kotlin. The shapes are pinned to the Kotlin compiler release the build uses. A test MUST compile fixture sources with that release and assert two things: every shape is removed, and a control for each neighbouring source construct is kept (an explicit `if (x == null)` check, a lambda that returns an object, a `use` close, a `throwOnFailure` after a resumption). A shape not listed stays in the domain until this table is amended.

**Logging calls.** The lane MUST also exclude from its mutation domain the mutant that removes a call to a logging method, and only that mutant: a call to `trace`, `debug`, `info`, `warn` or `error`, any overload, of `org.slf4j.Logger` or of `io.sirix.utils.LogWrapper`, which only forwards to it (shape L1). The arguments are still evaluated, so the mutant's only effect is a missing log line; a requirement that does specify log output, such as TXN-904's exhaustion warning or NATIVE-508's single ERROR line, is verified by its own check rather than by this lane. Mutants of the arguments' own computation, of the logger's construction and of an `is…Enabled` test are kept. The filter MUST record each mutant it removes in its census with shape L1, under the same rules as the Kotlin shapes above, and it applies to classes compiled from Java and from Kotlin alike. A logging method of any other type stays in the domain until this paragraph names it.

A zero-exit run MAY resolve an empty changed-line scope only when its report is absent, zero-byte, or well-formed XML with zero mutation elements, and either its fully readable census is non-empty or its controller log proves that PIT completed with zero mutations. The log MUST contain either exactly one final generated-mutation statistic with a count of zero, or no final statistic and both the zero-mutation pre-scan and the message that coverage and analysis were skipped because no mutations were found. Malformed or unreadable report data MUST remain an error even when the census or log explains an empty scope. Recovery MUST decode stream and census records independently so a torn UTF-8 tail preserves earlier complete records; unreadable census records MUST retain their refusal reasons.

A PR mutation job consuming the Build job's compiled output MUST use matching compiler inputs, including Error Prone configuration, and restore the producer's project-local task history alongside those outputs. The scheduled job MAY compile its own output without consuming that cache.

Test selection for one invocation MUST equal the union of the per-source selections of the sources that are not comment-only, preserving named, related and package resolution, the package fallback limit and the per-source candidate limit with its over-limit marking. No limit MUST truncate that union. Each Gradle invocation MUST use `--no-daemon` and the daemon heap limit in [CONV-207](#conv-207--a-mutation-analysis-divided-over-jobs), so its single-use daemon belongs to that launcher. On a deadline, the executor MUST terminate the launcher's process group and detached descendants and wait for termination before reading artifacts or starting another module. Daemon reuse MUST NOT be enabled: it breaks that ownership during startup. One invocation per module and reuse of Build outputs with matching compiler inputs MUST remain intact.

Completed mutation analysis units MUST reach the result stream without waiting for earlier submitted units. A deadline that interrupts an unfinished unit MUST preserve the statuses of later units that already finished, without duplicating records or marking the module complete.
If the completion adapter's wait is interrupted, it MUST propagate failure with the calling thread's interrupt status restored; a failed analysis unit MUST propagate failure without marking the run complete.

Every PIT process of the lane MUST allow at least 100,000,000,000 operations for the stack map frames of one method, and MUST NOT start when that limit does not take effect. When PIT cannot instrument a class that has code on a changed line, the module MUST be reported as *not measured*, with the class and PIT's reason, and MUST fail. The statuses PIT gives the mutants of such a class MUST NOT be reported or judged. The lane agent's record MUST be the sole witness of instrumentation failures. Each PIT process MUST create that record, even when empty. An absent, unreadable or malformed record MUST leave the module or part *not measured* and withhold all its statuses and completion judgments; an interrupted or failed run MUST retain its timeout or error state. Recorded class failures and completion rejections MUST survive rereading a part even when the original record is lost.

Coverage MUST be collected at most once per module per run, or per part of a divided run (CONV-207): the lane MUST NOT execute one module's test scope for more than one mutation scope in the same run. Apart from leaving out comment-only and not-built sources, nothing in this requirement changes mutators, test selection, time limits or thread count; CONV-207 defines part-specific target classes, and the restriction MUST NOT be used to remove a mutant for any other reason than its line.

### CONV-206 — Scheduled full-scope mutation report

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [verification.yml](../.github/workflows/verification.yml); [pr_mutation.py](../.github/scripts/pr_mutation.py) `full_scope`, `window_base`
- **Verified by:** [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) `FullScopeTest` (no changed-line restriction, census or per-class limit in the command; the window base is the last first-parent commit before the window in a real repository, including merged topic histories, and a window nothing predates is rejected; no verdict in `results.json`; an incomplete module says so and still returns zero; the debt list is not cut short; stale entries advisory, an invalid file judging none); workflow review acceptance that [verification.yml](../.github/workflows/verification.yml) has no pull-request trigger.
- **Evidence class:** code+test (mapped tests not yet passed in a default CI lane for this baseline)
- **Gap/note:** The window is the report's own parameter, so a class nothing touched within it is absent from the report; that is a narrower claim than "all pre-existing debt" and the report states its window. The weekly curated `:sirix-core:pitest` task is a different measurement (three correctness-critical classes, mutation score of their own suites) and is unchanged by this requirement. No scheduled result exists for this baseline, so the evidence class stays code+test.

The report on mutants outside the PR's own lines MUST be produced by a scheduled full-scope run rather than by the PR lane. That run MUST be reachable only from a schedule or a manual dispatch, MUST NOT run for a pull request, and MUST NOT decide the outcome of any branch or pull request. It MUST mutate its selected sources with the changed-line restriction disabled and with no per-class mutant limit, and MUST report, per class, all mutants of those sources that no test detected, including those on lines changed within the window, so the pre-existing test debt the PR lane no longer measures stays visible and attributable to one run.

Its window base MUST be the last commit before the cutoff on the checked-out branch's first-parent history, so sources merged into that branch within the window remain in scope. Its scope MUST be derived from the repository rather than from a hand-maintained list, by the PR lane's own source and test selection rules applied to the sources the default branch changed within a window the run states in its report. Its time budget MUST be its own; it MUST NOT consume the PR lane's budget, and the PR lane's limits MUST NOT be raised on its behalf.

The scheduled run MUST NOT read the dispositions file for a verdict. It MAY report, as advisory information only, entries that its complete generated set proves stale under CONV-202 rule 5 — a judgement the PR lane's restricted scope cannot make. A run that did not complete MUST report itself incomplete and MUST NOT be read as a complete debt report.

### CONV-207 — A mutation analysis divided over jobs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `divide`, `slices`, `line_weight`, `run_part`, `read_part`, `judge`; [gradle.yml](../.github/workflows/gradle.yml) (`Build`, `MutationParts`, `MutationTesting`, `MutationTestingRest`); [pr-mutation.gradle](../gradle/pr-mutation.gradle)
- **Verified by:** [test_pr_mutation_parts.py](../.github/scripts/tests/test_pr_mutation_parts.py) `DivisionTest`, `DivisionPropertyTest` (against a plain model: every line in exactly one part, sizes, determinism; with weights: a partition, no empty part, no part further above its size than its last line counts as), `PartRunTest`, `JudgePartsTest` (the divided verdict equals the undivided one; a missing, doubled, foreign or incomplete part is never clean); [pr_mutation_build_contract.py](../.github/scripts/tests/pr_mutation_build_contract.py) `PitMemoryContractTest`
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** Issue 1411. A PR lane job has 40 minutes for PIT. Over 184 measured runs the slowest core analyses took 36 minutes for 570 changed lines and used the whole budget for 842, while others judged 1,490 lines in 22 minutes: the cost of a line varies by a factor of about five. 400 lines per part keep the slowest measured rate at about 26 minutes. A mutant of `sirix-rest-api` costs about 20 seconds, because its tests send HTTP requests: in run 52842410395 of [PR 1742](https://github.com/sirixdb/sirix/pull/1742), 675 changed lines in two parts, one part needed 37 of its 40 minutes for 116 mutants and the other judged 97 and ran out. 200 lines keep the slower of the two rates below 30 minutes, coverage included. Coverage is collected again in every part; that is the price of the division, and a change of 400 lines or fewer (200 for REST) does not pay it. A single-module change above 51,200 lines (25,600 for REST), or a mixture of modules requiring more than 128 parts, gets larger parts and may run out of its budget; it is then reported incomplete. The 128-part ceiling per lane permits both lanes to share a single matrix of at most 256 jobs, the most a matrix takes. On the first run with parts of their own classes (pull request 1740, 43 parts) the coverage took 720 to 950 seconds of the 2,400 in the parts that were cut off (1, 19 and 32) and up to 1,198 in the others, which finished in 1,015 to 1,839 seconds; a part of the core lane therefore has 4,800 seconds. With 4,800 seconds (run 52895205535 of the same pull request, 43 parts of 397 lines) six parts still ran out, 19, 20, 31, 37, 38 and 42, after 871 to 1,128 seconds of coverage, and the complete parts judged their lines in 86 to 3,167 seconds behind the coverage: the cost of a line differs by a factor of forty and more between sources. It is highest where nearly every test covers the source, or where a mutant makes a loop run until the time of a test is over; part 38 judged 76 mutants in its 3,929 seconds. The sources that filled the first five of them (`HOTLeafBody`, `KeyValueLeafPage`, `NodeHistoryJoiner`, `NodeHistoryLanes`, `OverflowReferences`, `PageFragmentKeyImpl`, `PageKind`) and `VersioningType`, which every read of a page goes through and which had a third of part 42, therefore count 8 for a line, so that a part holds 50 of their lines. The sources of the parts that took more than 2,700 seconds behind the coverage (`ChangeLogStorage`, `AbstractHOTIndexReader`, `AbstractHOTIndexWriter`, `HOTLeafBodyWriter`, `HOTLeafPage`, `SegmentXxh3`, `TextFileChecksum`, `ReferenceBlock`, `BitUnpackSimd`, `HeapBits`), `NodeHistoryEncoder` and `JsonReplayEarlierStates`, the other large source of part 42, count 2. That makes 97 parts for that pull request, 96 of them of the core, which is why the ceiling is 128 and no longer 64. The weights come from this one run and are corrected by the times of later ones: a part should end in about 40 minutes. A weight does not shorten a part whose mutants hang: PIT ends the test process of such a mutant, and the next process first runs every test of every test class that covers one of its mutants, because the JUnit 5 plugin finds the tests of a class by running it (PIT 1.30.2 from its command line on line 5053 of `KeyValueLeafPage` with one test class: each of two such mutants was reported after 10 to 11 seconds, and the process after it needed 24 to 35 seconds before its next mutant; with two test classes the pass took about as long as their coverage, 78 seconds). Where nearly every test class covers the lines, a pass is about as long as the coverage. In run 52947180602 (98 parts) part 62, lines 5053 to 5085 of that source, had four such mutants 763 to 792 seconds apart and ended after 4,137 seconds; part 61, lines 5003 to 5052, has five, 36 that a direct test detects and one equivalent, and ran out of 4,800 seconds after four of them. It needs about 6,100 seconds at that runner's speed, and the coverage of the same tests took 690 to 1,216 seconds over the parts of the run. A finer division would pay the coverage and the first pass again in every further part (23 parts more for a weight of 32), so a part of the core lane has 9,000 seconds instead. In run 53187761701 (102 parts) part 22 ran out of those 9,000 seconds all the same: lines 10198 to 10394 of `AbstractHOTIndexWriter`, the comparison of the children an insert kept, which runs at every insert that makes a node. No test judged those lines directly then, 47 of their 104 mutants survived the tests which cover them, and each survivor cost a pass of all those tests. Against seven test classes which judge them directly the same lines took 13 minutes on a laptop, coverage included (114 mutants, 105 killed). The time of such a part is a matter of its tests first; the source nevertheless counts 8 from now on, like the other sources nearly every test of their package covers, so that a part holds 50 of its lines and a part without direct tests is cut off after fewer of them.

The lane MUST use at most `B` changed lines per analysis whenever the module-aware division fits
128 parts. `B` is 200 for a job that analyses `sirix-rest-api` and 400 for every other job. For a
single module this accommodates up to 25,600 and 51,200 changed lines. A line of a source that the
lane lists as costly counts as several lines, its **weight**, a whole number above one; every other
line counts as one. `B`, the sizes of the parts and the rules below are in lines counted so. For
each mutation job (CONV-204) the lane divides the changed lines that job analyses into **parts**:

1. A job with at most `B` lines has one part and runs it itself; no further job starts.
2. Otherwise the number of parts is at least the number of lines divided by `B`, rounded up. A module with more than
   `B` lines is divided by itself into contiguous slices of its lines in source and line order, so
   the parts of one module differ by at most one line, or by less than twice the largest weight where
   lines count as several, and a source crosses a part boundary only when its lines cross that
   boundary. A slice ends with the line that reaches its share, so it may pass `B` by less than the
   weight of that line; no slice is empty, however much a line counts as. Modules with at most `B`
   lines are packed together, whole, up to `B` lines a part.
3. A job has at most 128 parts. When rule 2 needs more, `B` is raised to the smallest number of lines that fits 128 parts,
   and the summary MUST say how many lines a part holds.

The division MUST depend on the selection alone, so every job that computes it gets the same parts.
Every changed line MUST be in exactly one part; the judge MUST check that partition against the
selection. A part MUST select exactly the compiled classes attributed by CONV-205 to its sources
with assigned lines, including nested classes and Kotlin file facades. A selected source with
no new-side lines MUST be assigned once, to the first part of its module, to retain its census
and disposition evidence. Every part MUST select the same tests for a module as an undivided
run (CONV-204), so a mutant meets the same tests whichever part it is in. The judge MUST
independently derive and check each part’s target scope. A part has the time budget of an undivided
run, 40 minutes; a part of the core lane has 150 minutes, because it collects the coverage of the whole
test selection again before it judges its first mutant, and because a mutant that hangs ends PIT's test
process, whose successor runs every test class that covers its mutants once before it judges the next.
The PR PIT controller MUST have a 4 GiB heap for the part’s selected coverage baseline, with
a single-use Gradle daemon capped at 2 GiB and at most two 3 GiB minion heaps, each with a
1 GiB direct-memory limit. An exhausted controller or failed minion MUST leave incomplete evidence.

The verdict MUST be given once, by the job that carries the mutation check's name, over the reports
of all parts, and MUST be the one an undivided run gives for the same statuses. That job MUST NOT
be clean when a part is missing, was made for another selection, revision or division, appears twice
or did not complete. A disposition entry MUST be judged once, against all parts together. A mutant
that a part's census removed because its line belongs to another part is judged where it was
measured; a mutant on a changed line that every part targeting its class removed MUST fail the
run (CONV-205). Compare identities within each module. PIT may filter an equivalent mutant after the restriction,
so its presence in only the other parts' censuses does not establish that every part removed it.
If a part has assigned lines for a module yet reports neither a measured mutant nor a
compiler-generated one, the judge MUST require evidence that PIT completed with zero mutations.
CONV-205 owns the required zero-mutation completion evidence, including when every mutant was
filtered as equivalent.
The judge MUST compare the recorded report count against the report it reads again. A missing,
contradictory or incomplete completion record or an unexplained lost report MUST fail the run and name the part.
The judge compares each part with the effective analysis scope derived from its own selection:
targets, tests, unmapped sources and their resolution, restriction flag, excluded tags, services
and mutants per class. A difference makes the evidence unusable.

### CONV-208 — A mutation result that decides is confirmed alone

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `write_entry_kinds`, `read_confirmations`, `confirm_alone`; [LoneConfirmation.java](../tools/pit-changed-lines/src/main/java/io/sirix/pit/LoneConfirmation.java); [pr-mutation.gradle](../gradle/pr-mutation.gradle)
- **Verified by:** [test_pr_mutation_confirmation.py](../.github/scripts/tests/test_pr_mutation_confirmation.py) `ConfirmationTest`; [LoneConfirmationTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/LoneConfirmationTest.java) (the pinned PIT release on a fixture whose test fails only after another mutant ran in the same JVM)
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** PIT runs every mutant of a class one after another in one test JVM, and the tests in the order of their measured time, which differs from run to run. What a test leaves in the process under one mutant (the encoder of a thread, pooled pages, caches) is there for the next one. Two mutants without an effect changed their result between two runs over the same code: `AbstractHOTIndexWriter.tryBranchIncremental` [1560] was `KILLED` in run 53233188844 and `SURVIVED` in run 53269627532, `NodeHistoryEncoder.addRuns` [47] the other way round.

A *deciding result* is the first result of a mutant on a changed line (CONV-202) that is either

1. `SURVIVED`, when no entry of the dispositions file has the mutant's identity (CONV-201), or
2. `KILLED`, when an `equivalent` entry has it.

The lane MUST run the mutant of every deciding result exactly once more, *alone*: in a test JVM that is started for it and runs no other mutant, with the tests that cover it. It MUST do so within the same analysis and its time budget, without collecting the coverage again (CONV-205). Only the second result counts, in every count and every rule of CONV-202. Every other mutant MUST keep its first result and MUST NOT run again. An invalid dispositions file holds no entry here, as in CONV-201.

Only `KILLED` and `SURVIVED` confirm. When the second result is missing, because the time ran out, the process failed or its record was lost, or when it has any other status, the mutant is *not confirmed*. `TIMED_OUT`, `MEMORY_ERROR` and `RUN_ERROR` count as detected in a first result; here they say nothing, because the same mutant ran to its end before. A mutant that is not confirmed MUST NOT count as detected or as dispositioned. Its module, or its part (CONV-207), MUST end in an error that names it and is never clean.

The artifact MUST hold both results: the first in PIT's report, which is not changed, and the second in a file of its own. `results.json` and the summary MUST list, for every mutant that was to run alone, its first and its second result, each with the test that killed it. The job that judges the parts of a divided analysis MUST read both again and come to the same result as the part.

**What the lane cannot see.** A mutant that is `KILLED` only by what an earlier mutant left behind, and that has no `equivalent` entry, is not a deciding result and still counts as killed. The same holds for one whose first result is `TIMED_OUT` only because the machine was busy. The lane looks for neither, and a clean run does not prove that there is none. Measured on 2027-01-02 on four classes, 1,717 mutants, each once in an ordinary run and once alone (numbers and method in [VERIFICATION.md](../docs/VERIFICATION.md#what-the-lane-cannot-see)): of 1,538 first results `KILLED` one was wrong, and its mutant has an entry; of 32 first results `TIMED_OUT` one was wrong, and its mutant has an entry too.

The scheduled full-scope report (CONV-206) and a focused local rerun run no mutant twice; their results are first results.

### CONV-209 — A refused download is repeated before the analysis fails

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [pr_mutation.py](../.github/scripts/pr_mutation.py) `execute_pit`, `download_refused`
- **Verified by:** [test_pr_mutation_confirmation.py](../.github/scripts/tests/test_pr_mutation_confirmation.py) `RefusedDownloadTest`
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** The jobs restore Gradle's dependency cache read-only, from a job of the default branch that resolves no PIT, so each part of a divided analysis fetches PIT itself: 115 parts at once in run 53269627532, two of which (19 and 47) failed within 80 seconds. Gradle 9.9.4 itself asks for a refused file three times within about three seconds, for 429 and 503 alike (measured against a local repository), and then fails the build; that is too short for a limit on a hundred jobs. What an attempt has fetched stays in that cache, so a repetition asks only for the rest.

When the build of an analysis fails because a repository answers a download with HTTP 429 or a 5xx status, and PIT has not started, the lane MUST repeat it after a pause. The pauses MUST grow, MUST NOT add up to more than 10 minutes, and count into the time budget of the analysis; a pause that does not fit into what is left of it MUST NOT be taken. Any other failure, and every failure after PIT has started, MUST fail at once. An analysis that still fails after the last repetition MUST be reported as an error, never as a pass. The log of every attempt MUST stay in the artifact, and `results.json` MUST say how often a download was refused.

### CONV-301 — Official work budgets

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [README.md](../bundles/sirix-core/src/test/java/io/sirix/budget/README.md); [VERIFICATION.md](../docs/VERIFICATION.md)
- **Verified by:** Inventory: [test_work_budget_block.py](../.github/scripts/tests/test_work_budget_block.py) (every class that captures engine work is run by the *Work budgets* block or by an isolated allocation task, every selector of the block runs a class, every such class is in the catalogue). Lifecycle refinement: [LifecycleWorkBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/LifecycleWorkBudgetTest.java), [LifecycleLockAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/LifecycleLockAllocationBudgetTest.java) (local execution).
- **Evidence class:** code+local-test inventory check; code+local-test lifecycle refinement (not final-head CI acceptance)
- **Gap/note:** The official classification is decided. The check sees a class that uses the shared capture; one that counts work with means of its own is found by review only. The exact inventory of the classes outside the budget packages is below.

Existing deterministic work-bound assertions, including those outside the current Work budgets command block, MUST be treated as official performance requirements. A bound MUST NOT be widened merely to pass a regression, and a wall-clock assertion MUST NOT replace it. Read, load and query changes MUST run the applicable work budgets and allocation checks. Every test class that captures engine work with the shared `WorkCapture` MUST be run by the *Work budgets* command block of `docs/VERIFICATION.md` or by an isolated allocation task, except a self-test of a counting instrument; each MUST have a row in the catalogue, and the block MUST name the classes listed below.

Lifecycle budget refinement (campaign round 097, TXN-503/504/802): on FILE_CHANNEL JSON and XML
resources with hashing, path summaries and diff storage disabled, an empty KEEP_OPEN,
KEEP_OPEN_ASYNC_FLUSH or KEEP_OPEN_ASYNC_COMMIT commit (including awaiting its publication)
after loading a flat 16- or 4,096-value document MUST perform 1–2 data-file forces and at most
16 document-record visits, including nested cursor/storage delegations. The allowance is four
root/cursor initialization operations with up to four delegated visits each; it has no term in
document size or retained revisions. The commit MUST publish the next revision and preserve
every value. Closing that clean writer, its session, or its database (with eight additional
readers, while a peer handle/session retains the storage pool) MUST add zero data-file
forces and at most 16 document-record visits per owned writer;
closing it again MUST add zero record visits and forces. All owned readers and writers MUST
be closed; reopening MUST return the committed document. A root traversal of the same
fixture MUST record nonzero work. Cached cursor self-moves and direct document storage
reads MUST each have a nonzero control on both the document counter and the preserved
all-index total, so one connected seam cannot hide a disconnected one.
The document counter excludes name-dictionary and other index-record visits. These bounds
exclude final storage-pool shutdown (which has its own safety flush), optional indexing,
hashing, diff generation and callback delivery,
whose work has separate contracts; they include lifecycle ownership/fencing work.

The uncontended transaction execution lock used by commit/close MUST allocate zero bytes
for acquire/release and close-admission checking after warmup. This allocation check runs in
the existing clean allocation JVM when thread allocation accounting is supported; unsupported
VMs explicitly skip it. Neither budget asserts elapsed time. Verification:
`LifecycleWorkBudgetTest` and `LifecycleLockAllocationBudgetTest`; local execution and
counterfactuals are qualified in [the mutation notes](../docs/lifecycle-mutation-accounting.md).

### CONV-302 — Timed acceptance verdict

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [timed_gate.py](../bundles/sirix-query/bench/common/timed_gate.py) `difference_and_threshold`, `classify`, `stop_states`, `judge`, `allocation_median`, `collect_allocation`; [bench_ledger.py](../bundles/sirix-query/bench/common/bench_ledger.py) `stop`, `judge`, `_jvm_flag`, `_allocation_per_operation`, `_jmh_row`; [cold-rounds.sh](../bundles/sirix-query/bench/clickbench/cold-rounds.sh) for `SIRIX_BENCH_TIER=gate`; [DEVELOPMENT.md](../docs/DEVELOPMENT.md#the-benchmark-protocol).
- **Verified by:** [test_timed_gate.py](../bundles/sirix-query/bench/common/test_timed_gate.py) `ThresholdTest`, `VerdictTest`, `AAControlTest`, `StopRuleTest`, `BoundaryTest`, `JudgeTest`, `OtherRowsTest`, `AllocationTest`, `ReportTextTest`, `CommandLineTest`; [test_bench_ledger.py](../bundles/sirix-query/bench/common/test_bench_ledger.py) `RunDirectoryTest`, `ImporterTest`; [test_kit_recording.py](../bundles/sirix-query/bench/common/test_kit_recording.py) `ClickBenchColdRoundsTest`.
- **Evidence class:** code+test (local execution, historical mutation results and pending remeasurement recorded in [MUTATION_DISPOSITIONS.md](../bundles/sirix-query/bench/common/MUTATION_DISPOSITIONS.md); the `Benchmark protocol tooling` CI job arrives with the same change and has not reported for this baseline)
- **Gap/note:** Replaces the fixed bar (paired point estimate at most +1%, lower 95% bound at most 0), which failed identical code in about 81% of ten-pair runs of a twelve-benchmark gate (A/A control of 2026-11-23: `main` against itself, 17 accepted pairs, kept as the fixture of `AAControlTest`). Decided by the maintainer on 2026-11-23, with the floor at 4%. No CI job runs a timed comparison: the rule binds whoever drives one, and the analysis refuses a gate run that did not end at its stop point. Of the kits only the ClickBench cold rounds apply the stop rule themselves; other drivers call `bench_ledger.py stop`. Pair admission on outside load is the driver's and is recorded, not checked. A threshold learned from ledger history, as an outlier fence over a benchmark's earlier paired differences, is a later refinement and is not specified here.

**Input.** A timed comparison judges each benchmark its plan names from the accepted pairs of one
run. Pair *i* holds one baseline measurement *aᵢ* and one candidate measurement *bᵢ*, each from its
own fresh process, in the alternating order the plan states. A pair is accepted or rejected by the
plan's admission rule, on evidence of outside load and never on its measurements. A measurement
that is not finite or not greater than zero, a pair that lacks an arm, a pair number that occurs
twice for one benchmark, or two arms that do not hold the same benchmarks MUST make the analysis
fail with a message naming the benchmark and the pair; it MUST NOT produce a verdict from the rest.

**Difference and threshold.** With *n* accepted pairs let *rᵢ* = ln(*bᵢ* / *aᵢ*). The paired
difference MUST be *d* = (1/*n*) Σ *rᵢ*. The noise threshold *T* MUST be computed from the residuals
*eᵢ* = (*rᵢ* − *d*) · √(*n* / (*n* − 1)): for each of the 2ⁿ sign assignments *s* ∈ {−1, +1}ⁿ let
*v*(*s*) = |Σ *sᵢ eᵢ*| / *n*; with the 2ⁿ values in ascending order, *T* is the value at 1-based
rank ⌈0.99 · 2ⁿ⌉. An assignment is one way of swapping the two arm labels within the pairs, so *T*
is the size the paired difference reaches in 1% of relabelings by spread alone. *T* MUST NOT change
when every *bᵢ*, or every *aᵢ*, is multiplied by the same positive constant. Reports state *d* and
*T* in percent as 100 · (eˣ − 1) for a log ratio *x*.

**Verdict.** With the floor *F* = ln 1.04, a benchmark MUST receive exactly one verdict:
`regression` when *d* > *F* and *d* > *T*; `improvement` when −*d* > *F* and −*d* > *T*; otherwise
`unstable` when *T* > *F*; otherwise `unchanged`. A verdict MUST NOT be computed from fewer than 10
or more than 20 accepted pairs.

**Stop rule.** A benchmark has met its stop condition when it has at least *N₀* accepted pairs and
*T* ≤ ln 1.03, or when it has 20 accepted pairs. *N₀* is 10 unless the plan, before the run, states
a larger value of at most 20. A run MUST end at the first point at which every judged benchmark has
met its stop condition; when the plan measures its benchmarks together, a benchmark that has met
the condition keeps running until the last one has, and never past 20 accepted pairs. The decision
to continue or stop MUST depend on pair counts and thresholds only. Verdicts MUST be computed once,
after the run has ended, from all accepted pairs, and a run that ended at any other point MUST NOT
receive one. A pair MUST NOT be added after a verdict has been computed, and a rejected pair MUST
NOT be admitted later. A control run, whose purpose is to measure the gate itself — an A/A run of
one build against itself is one — MAY follow a pair count that its plan fixes in place of the stop
rule; its verdicts are computed the same way and are not acceptance evidence for a change.

**Outcome.** A comparison MUST fail when any judged benchmark's verdict is `regression` or its
allocation check fails. An `unstable` verdict MUST be reported as not judged: it MUST NOT fail the
comparison, and it MUST NOT be reported or counted as showing no regression. It MUST be answered by
an issue against the benchmark, named where the comparison is reported, and MUST NOT be answered by
changing the floor, the stop precision or the pair limits, or by leaving the benchmark out of that
run's report. A plan MAY leave a benchmark out before the run, stating why.

**Allocation.** The allocation rule is unchanged. Allocation per operation MUST be measured for
each arm in at least one fresh process that contributes no timed measurement, so that no timed
process carries the allocation profiler. An arm's figure is the median over its allocation
processes, without rounding. The delta is the candidate's median minus the baseline's median,
rounded to the nearest whole byte, ties to the even byte. The check passes when that delta is at
most zero. If allocation legs were measured for a judged series, each arm MUST retain at least one
accepted allocation leg; otherwise judgment MUST be refused. A series with no allocation legs has
no allocation check. Allocation has no threshold and no `unstable` verdict.

An allocation leg MUST count the allocation as the code writes it:
escape analysis disabled (`-XX:-DoEscapeAnalysis`), the Graal JIT disabled
(`-XX:-UseJVMCICompiler`), a collector that never collects (`-XX:+UseEpsilonGC`), and a fixed
number of operations per measured iteration (JMH single-shot mode with a batch size).
Its figure per operation is the iteration's allocation divided by the batch size. The figure is
therefore an upper bound of what a production process allocates, not the
share that escape analysis happens to remove in one process: whether C2 scalar-replaces an object is
decided per compilation, and a collecting run adds allocation that follows GC timing. On GraalVM,
the Graal compiler ignores `-XX:-DoEscapeAnalysis` and keeps partial escape analysis, so the leg
forces C2. The last occurrence of each boolean `-XX` flag MUST determine its effective value,
as in the JVM. A leg measured otherwise MUST be refused.

For fresh-process reproducibility, round the leg's per-operation figure to the nearest whole byte,
ties to the even byte. This figure MUST be identical in every process of the same code.
The batch MUST be large enough to keep one-time
residual allocation far below half a byte per operation. Importer checks alone do not establish
fresh-process equality; the measured sub-byte residual is recorded in the
[compiler follow-up evidence](../bundles/sirix-query/bench/common/MUTATION_DISPOSITIONS.md#compiler-follow-up-root-cause-and-verification).

### CONV-303 — Results ledger and conditions record

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [bench_ledger.py](../bundles/sirix-query/bench/common/bench_ledger.py) `capture_environment`, `fingerprint_fields`, `fingerprint`, `parse_runner`, `class_conditions_id`, `parse_conditions`, `validate_row`, `append_rows`, `begin`, `record`, `commit`, `jmh_rows`; `bench_run_begin` in [bench-common.sh](../bundles/sirix-query/bench/common/bench-common.sh); [cold-rounds.sh](../bundles/sirix-query/bench/clickbench/cold-rounds.sh); [run-benchmark.sh](../bundles/sirix-query/bench/jsonbench/run-benchmark.sh); [CONDITIONS.md](../docs/bench/CONDITIONS.md).
- **Verified by:** [test_bench_ledger.py](../bundles/sirix-query/bench/common/test_bench_ledger.py) `EnvironmentCaptureTest`, `CaptureDetailTest`, `RuntimeVersionTest`, `FingerprintTest`, `RunnerTest`, `CpuLegTest`, `ConditionsRecordTest`, `ConditionsDetailTest`, `RowSchemaTest`, `RowDetailTest`, `LedgerFileTest`, `LedgerFileDetailTest`, `RunDirectoryTest`, `ImporterTest`, `ImporterDetailTest`, `CommandLineTest`, `CommandLineDetailTest`; [test_kit_recording.py](../bundles/sirix-query/bench/common/test_kit_recording.py) `JsonBenchKitTest`, `ClickBenchColdRoundsTest`.
- **Evidence class:** code+test (local execution, historical mutation results and pending remeasurement recorded in [MUTATION_DISPOSITIONS.md](../bundles/sirix-query/bench/common/MUTATION_DISPOSITIONS.md); the `Benchmark protocol tooling` CI job arrives with the same change and has not reported for this baseline)
- **Gap/note:** The ClickBench cold rounds and the JSONBench runner record by themselves; the JMH module and the bitemporal kit do not, and their drivers call `bench_ledger.py`. The capture reads Linux sources; on another system each probe is recorded as unavailable. A kit does not know the runtime of an arm it launches through Gradle or of an ahead-of-time image and records it as unavailable unless the driver states it. The evidence a `continues` entry names is judged in review, not by the tool. The ledger of a dedicated measuring machine is local to it and is not committed; a pull request cites the rows it relies on. The nightly tier's ledger (CONV-304) is the one exception: the nightly workflows append to `ledger.jsonl` on the `nightly-data` branch, so that its history outlives any workflow artifact; no one else writes to that branch. A hosted runner cannot be found in the conditions record before it has run once: the first night on a new class of runner (a new CPU model, a new runner label) starts that class's own baseline by the automatic class rule below, and no maintainer edit is needed for it; only an incomplete fingerprint is refused.

**Ledger.** Every timed run under the benchmark protocol — a per-change gate, a control such as an
A/A run, a nightly run — MUST append its rows to the results ledger, the file `SIRIX_BENCH_LEDGER`
names, before it reports a verdict and whatever the verdict is; a run that was rejected or aborted
MUST still record the processes it measured. Every successfully opened ledger run MUST record its
run row at exit, including a run that measured no processes. Refusal before the run is opened MUST
NOT append a run row. A figure the timer reports as zero is below its resolution: it is not a
measurement and is not recorded, and the kit names it. The ledger is UTF-8
JSON Lines, one object per line.
A writer MUST only append and MUST NOT rewrite or remove a line. Retrying a commit MUST NOT
duplicate a run, measurement or verdict already in the ledger. A matching row identity with
different contents MUST refuse the whole append. A run MUST NOT be rejected after any of its
measurements has reached the ledger, even if its recording marker is absent.
A ClickBench hot figure requires every later try of that process to succeed; a failed (null) try
MUST withhold both that query's hot figure and the suite hot total, without discarding cold figures.
A reader MUST ignore a field it does not know and MUST reject a row whose `schema` it does not know.
Without `SIRIX_BENCH_LEDGER` a kit still runs and still captures its environment, and its numbers
are not protocol results.

Every row carries `schema` (integer, 1), `kind` and `run`. `run` is the run's identifier: its UTC
start as `YYYYMMDDTHHMMSSZ`, a hyphen and 8 lowercase hexadecimal digits.

| `kind` | Field | Type | Content |
|---|---|---|---|
| `run`, one per run, written first | `started_at` | string | UTC start, RFC 3339 |
| | `tier` | string | `gate`, `control` or `nightly` |
| | `night` | string | `nightly` only: the night's real UTC calendar date, exactly `YYYY-MM-DD`; impossible dates and alternate spellings MUST be refused on creation, append and read |
| | `kit` | string | the kit that ran, such as `clickbench-cold`, `jsonbench` or `jmh` |
| | `plan` | object | a paired run: `floor`, `stop_precision`, `quantile`, `min_pairs`, `max_pairs` and `benchmarks`, the names of the judged benchmarks, or null for every benchmark the run measures; a single-arm run: `min_processes` and `benchmarks` |
| | `arms` | object | per arm (`baseline` and `candidate`, or `head`): `commit` (40 hexadecimal digits), `dirty` (boolean), `binary` (`jvm`, `native` or `native-pgo`), `runtime` (the runtime's version line) |
| | `conditions` | string | id of the conditions entry in force |
| | `runner` | object, optional | the class of machine the run measured on: `kind` (`dedicated` or `hosted`), `provider`, `label` and, optionally, `image` (the provider's image version, recorded and not fingerprinted). A run that names no runner ran on a dedicated machine |
| | `fingerprint` | string | 64 lowercase hexadecimal digits, defined below |
| | `environment` | object | the environment capture, defined below |
| `measurement`, one per fresh process and metric | `benchmark` | string | name, stable within the kit |
| | `params` | object | string to string; includes dataset identity (`tier` for JSONBench, caller-stated `dataset` for ClickBench cold rounds) |
| | `metric`, `unit` | string | such as `cold_seconds` and `s`, `ns_per_op` and `ns/op`, `cpu_ns_per_op` (process CPU time per operation) and `ns/op`, `alloc_bytes_per_op` and `B/op` |
| | `arm` | string | `baseline`, `candidate` or `head` |
| | `pair`, `position` | integer or null | 1-based pair and the arm's place in it, 1 or 2; null in an unpaired tier |
| | `process` | integer | 1-based ordinal of the fresh process within its arm and benchmark |
| | `value` | number | finite; greater than zero for a time |
| | `samples` | object, optional | `count`, `min`, `max` when the value summarises several tries of one process |
| | `counters` | object, optional | the route counters the kit printed, name to number |
| | `accepted` | boolean | false when the admission rule rejected the pair or process, or the run as a whole was rejected, for instance because its answers were wrong |
| | `reject_reason` | string | present exactly when `accepted` is false |
| `verdict`, one per judged benchmark of a `gate` or `control` run | `benchmark`, `params`, `metric`, `unit` | | as above |
| | `pairs` | integer | accepted pairs the verdict used |
| | `difference`, `threshold` | number | *d* and *T* of CONV-302, as natural-log ratios |
| | `verdict` | string | `regression`, `improvement`, `unstable` or `unchanged` |
| | `allocation` | object or null | `baseline_bytes`, `candidate_bytes` (whole bytes for display), `delta_bytes` (the rounded median delta) and `pass` (boolean, delta at most zero); null when the plan measures no allocation |

**Environment capture.** Before its first timed process a run MUST write `environment.json` into
its output directory and embed the same object in its `run` row. The capture MUST hold: the capture
time; kernel release; operating-system name and version; machine architecture; firmware vendor,
version and date and the product name; CPU model, sockets, cores, threads and the `lscpu` output;
for every cpufreq policy its driver, governor, minimum and maximum frequency and
energy-performance preference; the turbo or boost setting; the powercap limits; the
`cpupower frequency-info` output; the `sensors` output; total memory; the CPUs the run is allowed
to use; the version output of every JDK or GraalVM an arm runs on; and the type of the filesystem
that holds the benchmark data. A probe whose source is missing or unreadable MUST be recorded as
unavailable with the reason; it MUST NOT be omitted, guessed or copied from an earlier run.
The data filesystem MUST be unavailable when the data path cannot be fully resolved, including
a missing target or a symbolic-link loop in any component; valid links use the target's mount.
The capture MUST NOT hold a host name, a user name, a serial number or a path below a home directory,
because conditions are published.
Runtime version text MUST exclude JVM environment-option announcements for `JAVA_TOOL_OPTIONS`,
`_JAVA_OPTIONS` and `JDK_JAVA_OPTIONS`, including announcements prefixed by `NOTE:`. This applies
both to probed output and supplied runtime text, in the capture and the arm's version line. If only
announcements remain, the runtime MUST be unavailable with a reason that does not repeat the options.
Version probes MUST remove these three variables from their own environment without changing timed
arm environments. Announcements include newline-separated continuation text, which MUST be discarded
until a runtime version line resumes the output.

**Fingerprint.** The fingerprint is the SHA-256, in lowercase hexadecimal, of the canonical JSON
(UTF-8, keys sorted, no insignificant whitespace) of an object holding exactly: kernel release,
operating-system name and version, architecture, firmware version, product name, CPU model,
logical CPU count, the sorted set of cpufreq drivers, the sorted set of governors, the turbo or
boost setting and total memory in whole GiB. Readings that vary within one condition —
temperatures, current frequencies, powercap limits the platform moves by itself, times — are
captured and not fingerprinted. Runtimes are recorded per arm and are not fingerprinted, because a
comparison may set two runtimes against each other.

A run whose `runner` has kind `hosted` is a virtual machine of a provider, whose kernel, operating
system point release, firmware and frequency readings change with every image the provider rolls out
while the class of machine stays what it was. Its fingerprint is therefore the SHA-256 of the
canonical JSON of an object holding exactly: `runner_kind` (`hosted`), the runner's provider and
label, the architecture, the CPU model, the logical CPU count and the total memory in whole GiB. The
image is recorded in the run's `runner` and is not fingerprinted; a level change on the night an
image changed is then visible as one instead of splitting the series. A different CPU model is a
different condition, because CPU time is not comparable across processors. A run whose `runner` is
absent or `dedicated` is fingerprinted as above.

**Conditions record.** `docs/bench/CONDITIONS.md` MUST hold one dated entry for every change of
the measurement environment: machine, firmware, kernel or operating system, frequency policy,
power cap, default runtime, load control, or the benchmark set. Entries are appended in date order;
an entry MUST NOT be edited afterwards except by a dated correction. An entry's heading is
`## YYYY-MM-DD — <id> (new baseline)` or `## YYYY-MM-DD — <id> (continues)`, where `<id>` consists
of lowercase letters, digits and hyphens, and its body is a table with the rows Machine, CPU,
Memory, Storage, Firmware, Kernel and OS, Frequency policy, Runtimes, Load control, Benchmark set,
Changed, Comparable with and Fingerprint. A `new baseline` entry starts a condition under a new
id, even when the fingerprint is unchanged. A `continues` entry MUST refer to an id started by an
earlier entry and keeps that id; its Changed row MUST say what changed, and its Comparable with row
MUST name the control run in the ledger that shows results stayed comparable. A run that writes to
the ledger MUST find the latest entry containing its fingerprint and record that entry's id as its
`conditions`; when no entry holds the fingerprint, the run MUST refuse to start its timed processes,
naming the fingerprint and the fields that differ from the
previous run in the ledger, except for a hosted runner as the next paragraph says. Rows that carry
different conditions ids MUST NOT be compared with each other, in a trend window or in a learned
threshold, with one exception: the machine-independent metrics of hosted runs, which CONV-304 pools
over the CPU classes of one runner pool.

**Automatic class baseline.** A hosted runner's *CPU class* is its fingerprint: provider, label,
architecture, CPU model, logical CPU count and memory in whole GiB. A run whose `runner` is
`hosted` and whose fingerprint no entry holds MUST NOT refuse when every one of those fields is
known; it starts that class's baseline by itself and records, as its `conditions`, the id
`<provider>-<label>-<cpu model>-<n>cpu-<m>gib-<first 8 digits of the fingerprint>`, each name
lowercased, with every run of other characters replaced by one hyphen (for the Intel Xeon Platinum
8370C of 2026-11-28: `github-ubuntu-24-04-intel-r-xeon-r-platinum-8370c-cpu-2-80ghz-4cpu-16gib-c0157fed`). The id is a function of the fingerprint
alone, so every later run on that class derives the same id and continues the same series, and no
file is edited for it. The run's `environment` and `fingerprint` are the record of what the class is;
no `CONDITIONS.md` entry is written by a run. A maintainer MAY describe a class by an entry whose id
is the id the run derived and whose Fingerprint row holds the fingerprint: it names the same
condition and keeps the series. An entry that holds the fingerprint under another id starts a new
condition under that id, and nothing recorded under the derived id is compared with it. The
existing entries stay valid and win over a derived id. The rule gives no run the right to compare
a time with another class: a CPU-time or wall-clock figure is compared only with earlier nights of the
same conditions id (CONV-304), with Apache Otava's change points computed per series and so per class,
and a change of CPU class on a day is a new series of those metrics that has no history, not a change
in an old one. A machine-independent metric (CONV-304: allocation per operation and the engine's work
counters) does not depend on the CPU model; its hosted series is pooled over every class of the runner
pool and keeps its history when GitHub hands out another class. The pooling is computed when the
ledger is read; a recorded row keeps the conditions id it was written with and is never rewritten.
A class has no state of its own for a time until it has the recorded nights CONV-304 requires. A run still
MUST refuse to start when its `runner` is `dedicated` or absent, or when a field of the hosted
class is unavailable (a CPU model that could not be read, a logical CPU count of zero, a memory
size that is not a number): a class built from an incomplete fingerprint would merge unlike
machines.

### CONV-304 — Nightly trend tier

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [bench_trend.py](../bundles/sirix-query/bench/common/bench_trend.py) `nightly_series`, `series_conditions`, `is_machine_independent`, `is_pooled`, `state_of`, `is_informational`, `report`; the nightly recorder and publisher in [bench/nightly](../bundles/sirix-query/bench/nightly/README.md): `nightly_run.py` `run_night`, `nightly_analysis.py` `analyse`, `actionable`, `series_labels`, `nightly_window.py` `verdict`, `scheduled_night`, `publish_context`, `nightly_publish.py` `merge_pending`, `publication_needed`, `dispatch_site`, `download-pending.sh`, `nightly_issues.py` `open_issues`, `nightly_dashboard.py` `is_shown`, `parse_manifest`, `assign`, `value_bounds`, `class_chart_svg` and its manifest `dashboard.json`; the workflows [nightly-bench.yml](../.github/workflows/nightly-bench.yml) and [nightly-publish.yml](../.github/workflows/nightly-publish.yml); [DEVELOPMENT.md](../docs/DEVELOPMENT.md#the-nightly-tier).
- **Verified by:** [test_bench_trend.py](../bundles/sirix-query/bench/common/test_bench_trend.py) `QuartileTest`, `StateTest`, `SeriesTest`, `ReportTest`, `ZeroLevelTest`, `HostedRunnerTest`, `PooledSeriesTest` (on the recorded ledger of 2026-12-06); in [bench/nightly](../bundles/sirix-query/bench/nightly): `test_nightly_run.py` (`HotFixtureLifetimeTest` for recorder-owned trial storage), `test_nightly_analysis.py` (`CpuClassTest`, `ChangeTest`, `LabelTest`), `test_nightly_window.py` (`NightTest`; `WorkflowScheduleTest`, the publication path against the window on every day of three years with every start delay up to 20 hours), `test_nightly_publish.py` (`PendingNightTest` on the recorded artifacts of the two deferred nights, `PublicationDecisionTest` on interrupted publication and stale dashboards, `SiteDispatchTest`), `test_nightly_issues.py`, `test_nightly_dashboard.py` (including `DashboardLabelTest` for label and anchor compatibility, `ManifestTest` and `WorkloadTest` for the workload page and the shipped manifest).
- **Evidence class:** code+test (local execution on constructed histories, historical mutation results and pending remeasurement recorded in [MUTATION_DISPOSITIONS.md](../bundles/sirix-query/bench/common/MUTATION_DISPOSITIONS.md); the `Benchmark protocol tooling` CI job arrives with the same change and has not reported for this baseline)
- **Gap/note:** A scheduled workflow now runs the nightly on GitHub-hosted runners (stage 1): CPU time and allocation per operation of a curated JMH set, judged here; wall-clock time recorded as information. No night had been recorded when this text was written, so the constants below have not met real nightly data; they are to be re-examined, in a change of their own, once the first window of nights exists. Wall-clock time on a dedicated benchmark machine (stage 2) is not scheduled by this requirement: it will be a second runner kind and its own conditions. Apache Otava runs beside the rule and is advisory; adopting it as the judge needs a decision recorded here and is not made. The workflow has not yet run on `main`, so the CPU-time noise of a hosted runner against the 2% bound is unmeasured. Decided by the maintainer on 2026-11-26: a hosted runner is fingerprinted by its class (CONV-303), not by its kernel or image. Decided by the maintainer on 2026-11-28: each CPU class of the hosted pool is a series of its own (CONV-303 automatic class baseline); the dashboard draws the classes separately and never joins them. Decided by the maintainer on 2026-12-06, superseding the 2026-11-28 decision for allocation: the first nights (2026-11-28 to 2026-12-06) drew three CPU classes in six published nights, so no per-class series could reach its window for weeks, and on one CPU model (AMD EPYC 7763, three nights) the night-to-night spread of CPU time was 0.5-20 % (median 2.5 %, 12 of 24 series above 2 %) and about that of wall-clock time; allocation was identical on all three classes (spread at most 2 % for 18 of 22 series over all six nights). On a hosted runner the machine-independent metrics are therefore judged, pooled over the CPU classes, and CPU time is informational per class; hosted wall-clock time is no longer drawn. GitHub starts the scheduled run 5 to 20 hours late (observed 2026-11-28 to 2026-12-06), so the schedule cannot keep a run out of the window; the Window paragraph keeps the guard in code and requires that a deferred night is not lost. Two nights, 2026-11-30 and 2026-12-01, were deferred and are recovered from their artifacts by the same mechanism while those artifacts last (until 2026-12-30). The engine's work counters are named here as machine-independent but no nightly records one yet. Changed on 2026-12-09 with the stage-1c benchmark set (CONV-305): a night needs 10 accepted processes, not 20. The 20 were chosen for a CPU-time judgement that a hosted runner cannot support; the judged allocation figure is exact (its process-to-process spread was 0.0-0.3 % for the settled series of the first nights), so the second ten bought nothing for it, and halving them pays for the added entries within the same budget. The change needs the maintainer's confirmation before it is merged.

**Run.** A nightly run measures one arm, `head`: the default branch's build at that night's commit,
with at least 10 accepted fresh processes for every benchmark, under the machine rules of the
benchmark protocol. It records tier `nightly` and its `night` in the ledger (CONV-303).

A nightly run on a hosted runner (CONV-303 `runner`) cannot have the quiet machine those rules ask
for, and records it: its judged figures are the *machine-independent* ones, which neither a neighbour
nor the CPU model moves: the allocation per operation measured as CONV-302 defines it
(`alloc_bytes_per_op`; a query leg's, under the same JVM conditions, as CONV-305 defines it) and every engine work counter recorded per operation (a metric named
`work_<counter>_per_op`). The process CPU time per operation (`cpu_ns_per_op`) and the wall-clock time
are recorded beside them and are informational. One night is one run: a second run with accepted
measurements for the same night is refused before it measures. A scheduled run's night is the UTC
date after the cron firing it belongs to, however late the run starts, so that a run that starts many
hours late and the next firing's run never claim one night; a manually dispatched run's night is the
UTC date it starts on.

**Fixture lifetime.** For a HOT in-memory read invocation the nightly recorder MUST own a
new private temporary directory until the JVM exits and remove it before accepting a result, also
on a nonzero exit or execution failure. It MUST refuse to start the invocation if its private
directory cannot be represented as a single JMH JVM argument. The fixture MUST reject an explicitly
owned directory unless it is absolute and exists as a directory. It MUST close its handles during
trial teardown and may leave this recorder-owned directory to the recorder only on successful
teardown. A failed setup and a trial without an explicitly recorder-owned directory retain
immediate fixture cleanup.
This prevents JMH's allocation snapshots (which include the final trial teardown) from counting
disposal of the database as work per lookup, without dropping any measurement iteration or changing
the allocation calculation.

**Series and level.** A series is the set of accepted measurements that share conditions id, kit,
benchmark, params, metric, binary kind, runtime and runner kind. For a machine-independent metric of a
hosted run the conditions id in this key is the runner pool's, `pooled-<provider>-<label>` (lowercased,
every run of other characters one hyphen, as CONV-303 names a class), so the series holds the nights of
every CPU class of that pool; the run's own conditions id stays in the ledger and is shown per night.
A night's level *L* in a series is the median
of that night's accepted values. A night with fewer than 10 of them is not a recorded night of that
series (a night recorded with more, such as the 20 the tier asked for until 2026-12-09, is recorded), and two runs with accepted measurements for one night and series MUST make the analysis
fail, naming both.

**Drift.** For night *t* with at least 14 earlier recorded nights, the window is the 14 most recent
of them. The baseline *B* is the median level of the 7 oldest nights of the window, and the drift
is *D* = ln(*Lₜ* / *B*). The series' own noise is taken from the window: with *cₖ* the absolute log
ratio of the levels of two adjacent nights of the window (13 values) and *Q₁*, *Q₃* their quartiles
by linear interpolation between order statistics, the fence is *Φ* = *Q₃* + 1.5 · (*Q₃* − *Q₁*). With
the bound *G* = ln 1.02, night *t* exceeds upward when *D* > *G* and *D* > *Φ*, and downward when
−*D* > *G* and −*D* > *Φ*. An allocation figure can be zero. When any level used for a night's
judgement, those of the window and the night's own, is zero, every one of those levels is increased
by one before any logarithm is taken, so that a path that starts to allocate is a finite, large drift.

**State.** Every series MUST receive exactly one state per night: `insufficient-history` with fewer
than 14 earlier recorded nights; `drift` when the night exceeds upward and the previous recorded
night, judged on its own window, exceeded upward too; `unconfirmed` when the night exceeds upward
and the previous one did not; `faster` and `faster-unconfirmed` for the same two cases downward;
otherwise `unstable` when *Φ* > *G*; otherwise `steady`. A change is therefore unconfirmed until the
next night repeats it.

**Report.** For every series whose state is not `steady` the report MUST give the state, *D* and
*Φ* in percent, the night's commit and, for `drift` and `faster`, the night and commit before the
first night of the unbroken run of exceeding nights. A CPU-time or wall-clock series of a hosted
runner is analysed per CPU class and listed like the others and marked informational; it MUST NOT make
the report alarm or open an issue. The dashboard MUST show a hosted runner's judged series first, one
per benchmark and metric over all CPU classes, then its CPU time per CPU class marked informational, and
MUST NOT draw a hosted wall-clock series; `analysis.json` keeps every series. The tier MUST NOT pass or fail a change.
The default report date MUST be the latest `night` of a nightly run row, selected before filtering
usable measurements. If the requested or default night has no recorded series, the report MUST
name that night and exit with error status 2 rather than select an earlier night. A series with
earlier recorded nights and none on a night being reported MUST be listed as `not measured`.
`drift` MUST be answered by an investigation recorded in an issue; `unstable` obliges the fixture
work CONV-302 requires and MUST NOT be answered by changing *G*, the window or the fence.

**Second opinion and issues.** The tier MAY run Apache Otava over the same series of nightly levels
and report its change points beside the states above. Otava is advisory: this rule is the judge, and
when the two disagree both answers MUST be reported, a change only Otava finds being labelled so. A
change point whose size is below *G* is not reported. An issue is opened automatically for an upward
change of a judged series that is confirmed, by `drift` or by Otava with two recorded nights at the
new level, and that is recent; there MUST be at most one issue for one change of one series, an
existing issue, open or closed, covering a change placed within a week of it, and an issue MUST link
the commit range between the last night at the old level and the first at the new one and MUST
state both answers. Issues MUST NOT be opened from a fork or from any run other than a scheduled or
dispatched run of the default branch.

**Labels.** A series is identified by its full name, `Class.method{name=value,…}` with every parameter
the ledger records, sorted by name; the ledger, the series identifier, the marker an issue carries,
the page's anchors and `analysis.json` keep that identity unchanged. The dashboard MUST name a series
by its *label* instead, so that fixed configuration does not bury the benchmark. Regression issues
keep their existing title and body format:

- the label is the recorded benchmark name, `Class.method`, followed by `{name=value,…}`
  of the parameters whose value is not the same in every parameter set of that method in the
  analysis, sorted by name. A parameter that only some sets record counts as differing and is shown
  only where it is recorded. A method with a single parameter set has no braces;
- labels MUST be unique: two parameter sets of one method differ in a shown parameter;
- a label depends only on the series of the analysis, not on their order, so the same ledger renders
  the same text; a label MAY change when a series with another parameter value is added, as the
  identity does not;
- wherever the label differs from the full name, the full name MUST stay available beside it (a
  tooltip or a detail row on the page), and the label MUST NOT replace it
  in `analysis.json`.

**Dashboard.** The page is organised by workload. The manifest `dashboard.json` lists the groups and,
for each workload, its group, a title, the unit of one operation, the metrics it is judged by and the
JMH method (and any parameters) whose series it claims; a series is claimed by the first workload in
manifest order that names its method and whose parameters it records with the same values. A workload
whose series have no recorded night MUST be shown as pending, by its title and benchmark name, and not
as an empty chart, so that a benchmark added to the set appears with its first night. A shown series
that no workload claims MUST still be shown, under its label, in a group of its own; a manifest that is
not valid (an unknown group, a repeated id, a field of the wrong type) MUST make the page fail to render
rather than drop a series. A group MAY be collapsed and MAY limit the metrics it draws. A hosted
runner's CPU-time series of one benchmark, one per CPU class, share one chart with one colour per
class and no line joining two classes. The visible value range of a chart spans at least 10 % of its
midpoint, so that a change smaller than that is never drawn as a cliff. A link within the page MUST
land on an element of it: a listed change of a metric its group does not draw links to the card of its
workload. The page runs no script and requests nothing from another site; it MAY load the stylesheet,
images and icon of the site that serves it, by root-relative paths, so that it looks like the rest of
that site.

**Window.** Nothing public MUST be committed, pushed, deployed or opened by the nightly tier between
04:00 and 17:30 Europe/Berlin on Monday to Friday, local time, whatever the offset from UTC. GitHub
may start a scheduled run many hours late (5 to 20 hours have been observed), so the schedule cannot
keep a run out of that window: the code that pushes, deploys or opens MUST itself refuse inside it,
and when it could not finish before it opens. A night whose publication is refused MUST NOT be lost:
its rows MUST be kept where the next run finds them, every later run MUST merge them into the ledger
it records into and publishes, by appending whole runs only, and a run MUST try to publish them at
least every six hours. Scheduled attempts can be independently delayed or dropped; the deferred
publisher schedules an attempt every hour, not just every six hours. It MUST check the window before
doing the publication work, and again at the public actions. A refused publication MUST be shown on
the run as a warning that names the deferral, not as a plain success.

The night's date MUST be derived from the workflow run's creation instant and daily cron, not from
the instant after checkout, compilation, store loading or artifact gathering. A scheduled run names
the UTC date after the last daily firing at or before creation; a manual dispatch names its UTC
creation date (CONV-303). A retry MUST consider the dashboard stale if it has no SHA-256 digest of
the exact ledger to publish, or that digest differs, even if no new runs were gathered: pushing the ledger
does not prove the dashboard was pushed. An empty ledger needs no dashboard. An explicit deferred
publication dispatch MAY regenerate a current dashboard to retry the site deployment without measuring.
After the dashboard is published, the run MUST ask the site that serves it to deploy it. The
deployment uses a short-lived installation token of the sirix-bot GitHub App, minted only after
publication and scoped to the website repository with Actions write permission. It MUST NOT use
a personal access token. Without either of the App credentials it MUST name the missing setup
and MUST NOT fail.

### CONV-305 — Nightly benchmark set and the document-read benchmark

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [benchmarks.json](../bundles/sirix-query/bench/nightly/benchmarks.json); [nightly_run.py](../bundles/sirix-query/bench/nightly/nightly_run.py) `parse_manifest`, `timed_command`, `allocation_command`, `run_query_legs`, `run_night`; [nightly_queries.py](../bundles/sirix-query/bench/nightly/nightly_queries.py) `parse_entry`, `command`, `read_probe`, `rows`, `check_answers`, `corpus`, `prepare` and the references in [references/](../bundles/sirix-query/bench/nightly/references/README.md); [QueryTryProbe.java](../bundles/sirix-query/src/main/java/io/sirix/query/bench/QueryTryProbe.java) and the `--probe` option of `JsonBenchRunMain` and `ClickBenchRunMain`; [JsonDocumentReadBenchmark.java](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/JsonDocumentReadBenchmark.java); [HotIndexReadBenchmark.java](../bundles/sirix-benchmarks/src/jmh/java/io/sirix/benchmark/HotIndexReadBenchmark.java).
- **Verified by:** [test_nightly_run.py](../bundles/sirix-query/bench/nightly/test_nightly_run.py) `ManifestTest` (the shipped set parses, names each series once, opts out of allocation only where it says and puts every entry in a group, the component micro-benchmarks in `storage-components`); [test_nightly_dashboard.py](../bundles/sirix-query/bench/nightly/test_nightly_dashboard.py) `test_every_entry_of_the_nightly_set_names_the_group_of_the_workload_that_claims_it`; the setup checks of `JsonDocumentReadBenchmark` and `HotIndexReadBenchmark`, which refuse a fixture of the wrong shape; `:sirix-benchmarks:verifyNightlyReadBenchmarks` (`NightlyReadBenchmarksSmoke`), which runs the read methods added on 2026-12-09 once each on small fixtures. No automated test runs a JMH benchmark; each entry is run once in a short smoke mode when it is added. Query legs: [test_nightly_queries.py](../bundles/sirix-query/bench/nightly/test_nightly_queries.py) (`EntryTest`, `CommandTest`, `ProbeTest`, `RowsTest`, `AnswerTest` against the committed references with the kits' own differentials, `PrepareTest`); [test_nightly_run.py](../bundles/sirix-query/bench/nightly/test_nightly_run.py) `QueryLegTest` (both legs in every process, a wrong answer recorded rejected, a failed leg, a missing store, the budget); [QueryTryProbeTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/bench/QueryTryProbeTest.java); `JsonBenchRunMainProbeTest` and `ClickBenchRunMainProbeTest` (one probe line per try of each selected query on a small store, none for a failed try, no file without `--probe`). No automated test runs a query leg against a loaded store of the nightly's size; the legs were run against the stores the workflow loads when they were added.
- **Evidence class:** code-only (the smoke run of each added entry is recorded in its pull request)
- **Gap/note:** Extended on 2026-12-09 (stage 1d of the nightly redesign) with the query legs below, at the maintainer's request for point reads, range reads, query results of JSONBench and ClickBench and insert speed on the dashboard (2026-12-06). The JSONBench references were computed with DuckDB 1.5.2 from the pinned cleaned corpus, not with ClickHouse, whose 26.7 build the kit's own differential uses; the ClickBench references with the kit's `duckdb_reference.py` (DuckDB 1.5.2) from `ClickBenchGenerateMain`'s file of the same 1,000,000 rows and seed; SirixDB's answers equalled both when they were committed, and no LIMIT query of the set has a tie at its boundary. Measured on 2026-12-09 on four cores of a workstation, two to three fresh processes each, the last try's allocation repeated within 0.7 % for every query except ClickBench Q12 (top 10 search phrases, 0.03-6 %), Q23 (0.004-1.7 %) and Q15 (up to 1 %), whose parallel partial aggregates follow the scheduling of the query threads; with the default compiler and escape analysis on, JSONBench Q2 differed by a factor of two between processes, which is why the allocation leg measures as CONV-302 does. The night's length with the legs on a hosted runner is measured by a dispatched run before merge (its pull request). Extended on 2026-12-09 (stage 1c of the nightly redesign): the entries are grouped by workload, the child and following axis scans, the HOT index-read benchmark and the existing commit, time-travel, diff, point-read and typed-CAS benchmarks were added, and the recorder's budget was raised from 130 to 220 minutes for them. The insert-and-commit entries keep their allocation batch of 20: their allocation differs by about 10 % between fresh processes, and a batch of 200 did not narrow that (four processes each, 2026-12-09), so the spread is not the batch's. Adding them found that `VersionedDocWorkloadBenchmark.w4FieldHistoryAxis` left open every transaction its temporal axis handed it and failed at its fourteenth call; it now closes each, and `NightlyReadBenchmarksSmoke` runs it 16 times in one trial ([postmortem](../docs/postmortems/2026-12-09-field-history-benchmark-open-transactions.md)). Whether the component micro-benchmarks stay on the dashboard is open; until it is decided they keep running, marked by their group. Added on 2026-11-28 at the maintainer's request: the HOT point lookup, hot-key lookup and lower-bound seek, the HOT writer's append-and-commit shot, the three JSON inserts with commit, the Chicago import and the document-read benchmark below. None of them has history: each forms new series per CPU class (CONV-303) and is `insufficient-history` until it has the recorded nights CONV-304 requires. The nightly HOT writer series runs about a second of shots per iteration, far below the 120 warm-up shots its gate needs to reach the put path's compiled plateau, so it is a trend figure of its own and not comparable with a gate figure. The per-node cursor cost work that the document-read benchmark measures (192 ns per move when it was specified) is follow-up work and is not specified here.

**The set.** The curated set is the file `benchmarks.json`: its JMH entries and its query legs (below).
An entry names one JMH method
(`Class.method`) and MUST pin every parameter of its state that declares more than one value, so
that one entry is exactly one series per metric. An entry MUST name its `group`, the workload the
dashboard shows it under, one of `point-reads`, `range-reads`, `index`, `writes`,
`time-travel`, `diff` and `storage-components`; the recorder refuses a set with an entry without one
or with another value. Each is a group of the dashboard manifest (`dashboard.json`, CONV-304), and an
entry's group MUST be the group of the workload that claims its series there. `storage-components` holds the micro-benchmarks of single storage components
(codecs, variable-length integers, page serialisation, reference merges, bitmap and HOT inner-page
lookups, the string dictionary), whose allocation is judged like any other series. The group is
presentation only: it is not part of a series' identity, and moving an entry to another group
continues its series. The recorder runs every entry in two modes, and an
entry's operation MUST mean the same work in both: average time with iterations of
`iteration_seconds` (the CPU and wall-clock legs) and single-shot batches of `batch` calls (the
allocation leg, CONV-302). A call MUST therefore leave the state valid for the next call of the same
iteration; work that must be undone between two calls belongs to an invocation-level fixture, not an
iteration-level one. The CPU leg counts the process's CPU time over the whole iteration, so the CPU
figure of an entry with an invocation-level fixture includes that fixture's work while its wall-clock
figure does not; the entry's comment MUST say so. A fixture MUST be generated in setup or read from a
file of the repository, named by a plain parameter value or a default the benchmark resolves itself.

**Budget.** One process of the whole set, every timed and allocation leg, MUST fit a tenth of the
recorder's time budget (`--budget-seconds` of the workflow): the recorder stops a night whose first
process would not. A change that adds entries MUST state the estimated length of one process with
them and the measured length before them. In the allocation leg nothing is collected, so everything
a process allocates, setup included, MUST fit `allocation_heap`.

**New and changed entries.** An added entry starts new series and is judged only after CONV-304's
recorded nights; a change of an entry's parameters or of what one operation means starts new series
too, and the old series is listed as `not measured`. Neither MUST be presented as a regression or
an improvement of the old series.

**The document-read benchmark.** `JsonDocumentReadBenchmark` measures what reading a stored JSON
document through a read-only cursor costs when every page is resident, so that it isolates the cursor
from I/O.

- *Fixture.* One generated document, a top-level array of `records` objects (parameter, default
  10 000). Record *i* (from 0) has, in this order, `id` (the number *i*), `name` (the string
  `name-`*i*), `active` (`true` when *i* is even), `score` (the number *i*/4 as a decimal), `tags`
  (an array of the strings `t`(*i* mod 17) and `t`(*i* mod 29)) and `address` (an object of `city`, the
  string `c`(*i* mod 101), and `zip`, the number *i* mod 100 000). A field is stored as one named
  node that carries its key and its value, so a record is 11 nodes (the object, its six fields, the
  two strings of `tags` and the two fields of `address`) and the document has 2 + 11 · `records`
  nodes with the document root and the array. It is committed as revision 1 of a
  resource with the default resource configuration and read through one read-only transaction on
  that revision, opened once per trial.
- *Setup.* Setup MUST refuse to measure, with an exception that names the cause, when `records` is
  below 2, when a full descendant scan does not count 2 + 11 · `records` nodes, when a node key
  the scan collected does not resolve with `moveTo`, when the document root's child is not the
  array, when a child axis of the array does not return `records` nodes, or when a following axis of
  the object of record ⌊`records`/2⌋ does not return 11 · (`records` − 1 − ⌊`records`/2⌋) nodes. That scan and one `moveTo` of every key leave
  every page of the revision resident before the first iteration.
- *Operations.* Each method's operation is one cursor move; none allocates by design.
  - `moveToNodeKey`: one `moveTo` of the next node key from all keys of the document except the
    document root, in an order shuffled once with a fixed seed, cycling.
  - `firstChildRightSiblingWalk`: one successful move of a pre-order walk that uses only
    `moveToFirstChild`, `moveToRightSibling` and `moveToParent`. Unless it has just moved up, the walk
    moves to the first child when the node has one; otherwise to the right sibling when there is one;
    otherwise to the parent. On reaching the document root by moving up it starts again from there.
  - `descendantScan`: one node returned by a descendant axis started at the document root, which does
    not return the root; at the end of the document the same axis is reset to the document root.
  - `childAxisScan`: one node returned by a child axis started at the array, so one record object in
    document order; after the last record the same axis is reset to the array.
  - `followingAxisScan`: one node returned by a following axis started at the object of record
    ⌊`records`/2⌋, so one node of the records after it in document order; at the end of the document
    the same axis is reset to that object.
- *Nightly entry.* `records` = 10 000, an allocation batch of 100 000 operations.

**The HOT index-read benchmark.** `HotIndexReadBenchmark` measures what reading a HOT secondary
index costs when every page is resident: a range scan, a path scan and a point lookup, each through
the reader a query uses for that index and its lookup cache.

- *Fixture.* The repository's `bundles/sirix-core/src/test/resources/json/movies.json` (the system
  property `sirix.bench.corpus` names another file), stored as revision 1 of a resource with the
  default resource configuration. Revision 2 adds the one index the measured method reads: for
  `casRangeScan` a CAS index of string values on the path `/[]/title`, for `pathIndexScan` a PATH
  index on `/[]/title`, for `nameIndexPointGet` a NAME index of every name. It is read through one
  read-only transaction on revision 2, opened once per trial. `scanKeys` (parameter, default 1 000)
  is the number of keys one range scan reads.
- *Setup.* Setup MUST refuse to measure, with an exception that names the cause, when `scanKeys` is
  below 1 or the corpus is not a file; for `casRangeScan`, when the index holds fewer than `scanKeys`
  keys, or when a scan from its lowest key or from the highest key that leaves `scanKeys` keys does
  not return `scanKeys` keys in strictly ascending order, starting at that key, each with a non-empty
  posting; for `pathIndexScan`, when the index does not hold exactly one key or its posting is empty
  or names a node whose path node key is not that key; for `nameIndexPointGet`, when the index is
  empty or a stored name's lookup returns no posting. These reads leave every key the method uses
  resident before the first iteration.
- *Operations.*
  - `casRangeScan`: one range scan: an inclusive lower-bound seek for the next start key, from the
    stored keys that leave at least `scanKeys` keys from themselves up, in an order shuffled once with
    a fixed seed, cycling; then `scanKeys` keys read in ascending order with the size of each posting.
  - `pathIndexScan`: one lookup of the path's posting by its key, then every node key of the posting
    in ascending order.
  - `nameIndexPointGet`: one lookup of the next name of the stored names, shuffled once with a fixed
    seed, cycling, with the exact-name residual of a NAME lookup.
- *Nightly entries.* One per method, in group `index`.

**Query legs.** The set's `queries` list holds whole-query workloads, each one leg of one kit's runner
(`kit` `jsonbench`, `JsonBenchRunMain`, or `clickbench`, `ClickBenchRunMain`) over one stored dataset.
A leg names its `benchmark` (the name the ledger records for each of its queries, such as
`JsonBench.query`), the dataset's identity as `params` (plain values; not `query` or `threads`), the
`source` it is loaded from (a JSONBench corpus tier whose cleaned corpus has a pinned SHA-256, or
ClickBench's `generate:ROWS:SEED`), the directory of its reference answers under `references/`, its
`queries` (distinct indexes of the kit: 1-5 for JSONBench, 0-42 for ClickBench), `tries` (at least 2),
the runner's query `threads` and the `heap` of a query process. Its group MUST be `queries`, which no
JMH entry may name; no leg may share its benchmark name with a JMH entry or another leg of the same
params. The recorder refuses a set that breaks any of these before it measures.

- *Series.* One series per query and metric: the leg's benchmark with its params, `query` (`q1`… for
  JSONBench, the zero-based two-digit `q00`… for ClickBench) and `threads`. One operation is one
  execution of the query, its result serialised in full.
- *Stores.* Before the night, `nightly_queries.py prepare` loads one store per kit into a fresh
  directory with the kit's loader: JSONBench from the cleaned corpus of its tier, which is used from
  the cache when its SHA-256 is the pinned one, otherwise fetched and cleaned with the kit's scripts and
  refused when its checksum still differs; ClickBench from its generator. A store that cannot be
  prepared is named, the other kits' stores are still loaded, and the night is recorded without the
  legs of that kit.
- *Legs.* In every process of the night, after the JMH entries, each query leg runs twice, each time
  in a fresh JVM that runs every query of the leg `tries` times in a row and writes, through
  `--probe`, one line per try, on disk when the try ends, with its wall-clock time, its process CPU time (the C library's
  `CLOCK_PROCESS_CPUTIME_ID` in nanoseconds where it exists, the platform MXBean otherwise) and the
  bytes all threads allocated on the heap, read before and after the try with the allocation
  counter read inside the two clocks. The *timed leg* runs with the runtime's defaults and records
  `cpu_ns_per_op` and `ns_per_op`, each the smallest of the later tries (all but the first), with the
  count, minimum and maximum of those tries; both are informational on a hosted runner (CONV-304).
  The *allocation leg* measures as CONV-302 asks of an allocation leg (escape analysis off, HotSpot
  C2, a collector that never collects, so everything the process allocates MUST fit the leg's heap)
  and records `alloc_bytes_per_op`, the bytes of the last try, when the pages and compiled methods the
  query needs exist already; it is judged like every allocation figure. A query whose tries did not
  all run records nothing for that leg, and a time of zero is below the clock's resolution and is not
  recorded; an allocation of zero bytes is.
- *Answers.* Each leg writes every query's answer of its last try, and each answer MUST be compared
  with the committed reference by the kit's own differential (`compare-results.py`), which accepts
  exactly the row orders SQL leaves free. A query whose answer is missing or differs has its rows of
  that leg and process recorded with `accepted` false and the reason, so that its series is short of
  its processes that night and the recorder ends with status 4. A reference that is missing refuses
  the check.
- *Failures.* A leg whose store is missing, whose runner exits with an error or whose probe is not
  well-formed records nothing for that process and is named among the night's failures; the JMH
  entries and the other legs are recorded all the same.
- *Budget.* The legs are part of the process the Budget paragraph times.
- *Nightly entries.* JSONBench Q1-Q5 on the 1M-event Bluesky tier (`tier` `1m`) and ClickBench Q0,
  Q2, Q4, Q7, Q12, Q15, Q20, Q23, Q29 and Q36 on 1,000,000 synthetic rows (`dataset`
  `synthetic-1m-seed42`, source `generate:1000000:42`), each with 5 tries, 4 query threads and a
  4 GB heap, in group `queries`.

### CONV-306 — Exact-zero allocation budgets

- **Level:** MUST
- **Status:** enforced
- **Since:** 1.0
- **Code:** [ZeroAllocationBudget.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ZeroAllocationBudget.java)
  `assertAllocatesNothing`, `assertZeroInBothWindows`, `checkLane`, `drainTopTier`, `hasTopTierCompiler`, `plant`,
  `counter`; the lanes [sirix-core/build.gradle](../bundles/sirix-core/build.gradle)
  `zeroAllocationBudgetTest`, `topTierAllocationBudgetTest`, `hotLeafNarrowVectorAllocationTest` and
  [sirix-query/build.gradle](../bundles/sirix-query/build.gradle) `zeroAllocationBudgetTest`,
  `bitemporalLoaderAllocationTest`
- **Verified by:** [ZeroAllocationBudgetTest.java](../bundles/sirix-core/src/test/java/io/sirix/budget/ZeroAllocationBudgetTest.java):
  `topTierDetectionRejectsDefaultAndUntieredJvms` and `theNoTopTierLaneIsTheOneThisSuiteRunsIn`
  (clauses 1 and 2), `readinessRequiresSuccessfulNormalEntryCompilationAndAQuiescentRound` (clause 1),
  `anAllocationFreePathPassesAtBothSizesWithItsControls` (clauses 3 and 4),
  `oneByteInAnySingleMeasuredWindowFailsTheBudget` (clause 3), `aControlThatPlantsNothingOrTooMuchIsRejected`
  and `aControlThatAllocatesMoreThanItsOneObjectIsRejected` (clause 5),
  `theBudgetRequiresZeroInBothWindowsAndAcceptsNoAllowance` (clause 6); and, for the paths
  themselves, every suite of the inventory below, each of which carries the clauses by measuring on
  that instrument.
- **Evidence class:** code+test
- **Gap/note:** Added on 2026-12-04 for one suite from a diagnosed failure: a cross-platform lane
  measured 1,360 bytes in one window of a path that allocates nothing
  ([write-up](../docs/postmortems/2026-12-loader-budget-compile-request-strings.md)). Extended to every
  exact-zero budget on 2026-12-05. Two kinds of budget stay outside it, because they are not exact
  zeros: a budget with a tolerance or a slope (CONV-302's allocation legs, a bound in bytes), and a
  budget that compares one arm with another.

An **exact-zero allocation budget** is a test that requires a measured window of a path to read
exactly zero bytes on a thread's allocated-bytes counter. Every one of them in this repository MUST
be measured through `ZeroAllocationBudget`, which is where clauses 3 to 6 live; a suite states its
path, its two sizes and its lane, and inherits the rest. This is a contract about the compiled,
steady-state hot path. Cold or not-yet-intrinsified code may allocate: a `findEntry` call through
the incubator Vector API fallback allocates eight objects (256 bytes) before its vector operations
are intrinsified. That pre-existing fallback has no non-allocating form before the top tier; cold
execution is outside this exact-zero requirement and this measurement change.

The mechanism the lanes exist for: before HotSpot queues a C2 or JVMCI compilation, the thread that
requests it resolves every string constant of the class that declares the method, which allocates a
`String` and its array for each constant not yet interned. That request is made when a counter
overflows, under thresholds that rise with the length of the compile queue, so without a lane its
position among the measured windows follows compiler load and timing.

1. **The JVM is a lane the suite names, and the suite checks it.** A budget MUST declare one of two
   lanes and MUST fail, and MUST NOT skip or fall back to another measurement, in a JVM that is not
   that lane.
   - *No top tier* — the default. The measuring JVM runs with its top compilation tier disabled
     (HotSpot: tiered compilation on and `-XX:TieredStopAtLevel` at most 3; the lanes use 1). The
     counter then reads allocation as the code writes it, without the share that escape analysis
     removes in one compilation and not in the next; compilation removes allocation from a path and
     adds none to it, so that figure bounds every tier from above. And no compile request reaches the string-constant
     resolution, because C1 requests skip it.
   - *Drained top tier* — only for a path whose zero, or whose sibling budget measured in the same
     JVM, holds only in top-tier code, such as one whose vectors or whose scalar replacement the top
     tier provides. The JVM MUST keep tiered compilation and a top tier, and MUST compile in the
     requesting call (`-Xbatch`). Before opening the first window, warm-up MUST observe completed
     top-tier compilation of the measured path through the platform's compilation events and a
     subsequent whole warm-up round with no further top-tier compilation. Warm-up exercises both
     allocating control modes and the counter's status-query path without reading allocated bytes.
     Readiness MUST NOT be inferred from scaled compilation thresholds. Total warm-up work MUST
     have an upper bound; reaching it without establishing compilation and quiescence MUST fail,
     naming the missing precondition. No measured window may be discarded, retried or remeasured.
2. **Why a top tier needs a reason.** A budget MUST NOT use the drained lane to admit allocation the
   no-top-tier lane would count. Each suite that uses it says, in its own documentation, which of its
   figures holds only in top-tier code.
3. **Declared warm-up, then every window counts.** The suite MUST first run the measured helper, with
   no counter read, for the whole warm-up its lane requires, and MUST then assert every window it
   measures. The drained lane MUST also initialize the allocation counter's status-query path before
   the first measured window, as part of the observed warm-up and without reading allocated bytes,
   so the counter itself cannot request its first top-tier compilation inside a window. It MUST NOT measure a window whose figure no
   assertion reads.
4. **Two sizes.** The path MUST be measured at N and at 2N operations, in at least one pair, and
   every window MUST read zero.
5. **Controls on the same instrument.** In the same JVM and through the same helper, one escaping
   object allocated once in a whole 2N window MUST read as a non-zero figure no larger than one
   minimal object (16 bytes) and MUST fail the budget's assertion; one escaping object per operation
   MUST read at least N bytes more at 2N than at N. A measured window MUST plant nothing, and a
   control MUST plant exactly what it is asked for. The single-object control is also each suite's
   standing proof that it still catches a planted allocation, and one minimal object is smaller than
   a one-byte array.
6. **No allowance.** The bound is zero in every window and on every platform lane. A window MUST NOT
   be measured again after it failed, no figure may be selected from several measurements of the same
   window, and a non-zero figure MUST NOT be accepted because it is equal in both sizes.

#### Inventory of exact-zero allocation budgets

| Suite | Path | Lane |
|---|---|---|
| `sirix-core` `ZeroAllocationBudgetTest` | the instrument itself | no top tier |
| `sirix-core` `DiffReadWorkObservationAllocationTest` | unobserved diff cursor position accounting | no top tier |
| `sirix-core` `DiffReadWireAllocationBudgetTest` | output of unescaped and escaped UTF-8 diff values | no top tier |
| `sirix-core` `CommitTimestampProbeAllocationBudgetTest` | instant to epoch-microsecond conversion | no top tier |
| `sirix-core` `OwnHashAllocationBudgetTest` | own hash of a bound XML element, text, comment and processing instruction | no top tier |
| `sirix-core` `RuntimeRequirementsAllocationBudgetTest` | JVM option check after the first | no top tier |
| `sirix-core` `XmlHashFoldAllocationBudgetTest` | XML rolling import fold and inverse carry on writable records | no top tier |
| `sirix-core` `InlineSlotCopyAllocationBudgetTest` | inline slot copy with an empty reference lookup | no top tier |
| `sirix-core` `ReferenceBlockWriteAllocationBudgetTest` (FMT-228) | write of the reference block of a full and a bitmap body | no top tier |
| `sirix-core` `LifecycleLockAllocationBudgetTest` | uncontended lifecycle admission | no top tier |
| `sirix-core` `ValidTimeTimestampAllocationBudgetTest` | the production `parseNullable` path | no top tier |
| `sirix-core` `ValidTimeSplitAllocationBudgetTest` | reading the stored bounds of a record and planning its valid-time split | no top tier |
| `sirix-core` `CompactImageAllocationBudgetTest` (MEM step 3) | warm pool lease, release and decode | no top tier |
| `sirix-core` `PressureReliefAllocationBudgetTest` | relieving a byte shortfall from the record-page cache, and from the two fragment caches, inside a clock revolution that has already started | no top tier |
| `sirix-core` `ScratchLeaseTest` | a warm scratch borrow | no top tier |
| `sirix-core` `JsonDiffSidecarIdentityAllocationBudgetTest` | the sidecar incarnation-id check | no top tier |
| `sirix-core` `JavaLz4BlockDecoderAllocationTest` | decoding on a sized scratch | no top tier |
| `sirix-core` `ProjectionIntegerFormsAllocationTest` | decoding an integer projection lane into a slab and summing it from its segment, in each of its forms | no top tier |
| `sirix-core` `ChangeLogLookupAllocationBudgetTest` | looking up the flags of a record in the change log, found and not found, inside and outside the first part of a block | no top tier |
| `sirix-core` `HOTInsertComparisonAllocationBudgetTest` (FMT-311) | the comparison of what a HOT insert made with the part it replaces, before its pages enter the transaction log | no top tier |
| `sirix-core` `NarrowSubsetSearchAllocationTest` (CONV-310) | the search over the partial keys of an indirect HOT page on a processor without 256-bit vectors | no top tier |
| `sirix-core` `FrameReuseAllocationBudgetTest` | an optimistic read | drained top tier: the class's reuse budgets are bounded by handles the top tier scalar-replaces |
| `sirix-core` `HOTCommitAllocationBudgetTest` | session workspace acquisition, clean-root and resident-dirty normalization, spine metadata propagation, a refused fold | drained top tier: the class's fold and publication budgets hold only in top-tier code |
| `sirix-core` `HOTLeafLookupAllocationTest` | prepared cached lookups | drained top tier: the lookup's vectors exist only in top-tier code |
| `sirix-core` `HOTNodeLookupAllocationTest` (CONV-310) | the routing of a key through an indirect HOT page, for one, two and four bytes per partial key, with and without a gather of key bytes | drained top tier: the search's vectors exist only in top-tier code |
| `sirix-core` `HOTLeafCodecAllocationTest` | the leaf writer and the cached leaf lookup | drained top tier: the class's other bounds are those of the former slot form, counted in top-tier code |
| `sirix-query` `StoredDateTimeAllocationBudgetTest` | the fixed-layout primitive parse, a repeated stored field cast | no top tier |
| `sirix-query` `RootArrayGateAllocationBudgetTest` | the repeated shape checks of compared fields and of a live writer's root | no top tier |
| `sirix-query` `BitemporalLoaderBudgetTest` | canonical event parsing, the interval replacement/read/write cycle | no top tier |

### CONV-307 — Evidence manifest and its freshness check

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [evidence_manifest.py](../.github/scripts/evidence_manifest.py) `load_manifest`, `validate_entry`, `neutral_path`, `comment_free_tokens`, `freshness`, `changed_manifests`, `ledger_mismatch`, `rerun_entry`, `record_command`, `record_ledger`, `check`; the `Evidence manifest` job of [gradle.yml](../.github/workflows/gradle.yml).
- **Verified by:** [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py) `ManifestFormatTest`, `FreshnessTest`, `NeutralChangeTest`, `CommentOnlyTest`, `ScopeTest`, `LedgerEntryTest`, `RerunTest`, `RecordTest`, `FailClosedTest`, `OutputTest`, `CommandLineTest`.
- **Evidence class:** code+test (local execution; mutation results in [MUTATION_DISPOSITIONS_EVIDENCE.md](../.github/scripts/tests/MUTATION_DISPOSITIONS_EVIDENCE.md); the CI job arrives with the same change and has not reported for this baseline)
- **Gap/note:** Added on 2026-12-05. Evidence that is not a CI check - a timed gate's ledger rows (CONV-302, CONV-303), a locally run scoped mutation re-proof, a clean-JVM allocation run, a command listed under *Validation* - was bound to the change only by the prose that cited it, and a commit pushed after the evidence (an automated fix, a rebase, a review fix) could change what had been measured without anyone noticing. A pull request without a manifest passes the check: carrying one is not yet required, and requiring it is a later decision. The check proves the evidence was produced on the tree that merges, or on one that differs from it only in text no build reads; it does not prove the evidence is adequate, which stays with the spec tests, the PR mutation lane and the budgets. A ledger row is compared with its entry only where the ledger is readable; CI has no ledger and compares by commit alone. Cheap commands are re-run only by `check --rerun` on the operator's machine; the CI job does not execute commands from the manifest.

**The manifest.** A pull request MAY carry evidence manifests: UTF-8 JSON files under
`.github/evidence/` named `[a-z0-9][a-z0-9._-]*\.json`, not made of digits only. A manifest is an
object with `schema` (the integer 1) and `entries`, a non-empty list. Every entry is an object with
`id` (a name matching `[a-z0-9][a-z0-9._-]*`, unique in its manifest), `kind` and `commit`: the
full 40-digit lowercase hexadecimal ID of the commit the evidence was produced on. The kinds:

| `kind` | Further fields | Meaning |
|---|---|---|
| `command` | `argv` (non-empty list of strings), `exit` (integer), `rerun` (boolean) | a command run at `commit` from the repository root, with the exit status it returned; `rerun` marks it cheap enough to run again |
| `ledger` | `run` (a CONV-303 run ID), `arm` (`baseline`, `candidate` or `head`) | a timed run of the results ledger whose `arm` measured `commit`; never run by the check |
| `fail-before` | the fields of CONV-308 | a regression test's fail-before proof |

An entry MUST NOT carry a field its kind does not name, so a misspelt field cannot pass unread.
A manifest stays in the repository after merge as the record of what the change relied on.

**Freshness.** The check judges a manifest against a *head* commit: the head of the pull request,
never a merge of it with its target. An entry is **fresh** when its `commit` is the head, or when
every path that `git diff --no-renames <commit> <head>` names is *neutral*; otherwise it is
**stale**, and the check MUST fail, naming each path that is not neutral. A path is neutral when:

1. it lies under `.github/evidence/`, `docs/` or `changelog.d/`; or
2. it ends in `.md` and no component of it is `src`; or
3. it ends in `.java` or `.py`, exists at both commits as a regular file with the same mode, and
   its token sequence with comments and whitespace removed is equal at both commits.

For rule 3, Java comments are `//` line comments and `/* */` block comments outside string,
character and text-block literals; Python comments are what the standard tokenizer reports as
comments, and a docstring is not a comment. In Java, whitespace or a comment between two operator
characters is kept as one separator, because it decides whether they form one operator (`- -`
against `--`). A removed Java comment that holds a Unicode escape
(`\u`) MUST make the file not neutral, because such an escape can end a comment and so change the
program. A file that cannot be tokenized is not neutral. Nothing else is neutral: a build script,
a test resource or a Kotlin file changed after the evidence makes it stale, even when the change
looks harmless.

**Scope.** In a pull request the check reads the manifests the change adds or modifies between the
merge base of the base commit and the head; a manifest that is already on the target branch is
history and is not judged again, and a pull request with none passes, saying so. A manifest named
on the command line is judged whatever the range.

**Ledger rows.** When a results ledger is named (`--ledger`, or `SIRIX_BENCH_LEDGER`; where it may lie is CONV-309), a `ledger`
entry MUST match a `run` row of that ledger with the same run ID whose arm `arm` records the entry's
`commit` and `dirty: false`; a missing row or a different commit fails the check. Without a ledger
the entry is judged by its commit alone, and the output says that the row was not read. Every
line of the ledger MUST be a JSON object, blank lines included, or the check fails closed; a run
row whose `arms` is not an object has no arm.

**Re-running.** `check --rerun` additionally runs every `command` entry whose `rerun` is true, at
the head, from the repository root, with no shell, and MUST fail when the exit status differs from
the recorded one. It MUST refuse to run in a working tree that differs from the head in any tracked
or untracked file outside `.github/evidence/`. It never runs a `ledger` entry and never a command
whose `rerun` is false; those are compared by commit only, so the check never repeats timed work.

**Recording.** `record` runs a command in a clean working tree (the same cleanliness rule) and writes
its entry, with the head as `commit` and the exit status it returned; `record-ledger` writes a
`ledger` entry and, when a ledger is named, checks it as above before writing. An entry whose `id` is
already in the manifest is replaced, so evidence is re-recorded rather than accumulated. A manifest
is written as JSON indented by two spaces with a final newline, so a change to it reviews line by
line.

**Fail closed.** A manifest that is not valid UTF-8 JSON or not in the shape above, an unknown
`schema` or `kind`, a duplicate `id`, a commit that is not in the clone, a head or base commit that
is not a full lowercase commit ID, and a git invocation that fails each exit 2 with a message naming
the manifest and the cause, never 0. A stale entry, a re-run whose status differs, a ledger mismatch
and a `fail-before` entry that does not prove (CONV-308) exit 1. Every judged entry is reported as
`<manifest>:<id>: <verdict>` and every failure also as a GitHub annotation on the manifest.

### CONV-308 — Mechanical fail-before proof

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [fail_before.py](../.github/scripts/fail_before.py) `parse_test`, `project_directories`, `test_source_changes`, `gradle_command`, `read_results`, `classify`, `prove`; [evidence_manifest.py](../.github/scripts/evidence_manifest.py) `fail_before_holds`.
- **Verified by:** [test_fail_before.py](../.github/scripts/tests/test_fail_before.py) `TestSelectionTest`, `TestSourcesTest`, `ProofTest`, `OutcomeTest`, `CheckoutRestoreTest`, `LimiterTest`, `FailClosedTest`, `CommandLineTest`; [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py) `FailBeforeEntryTest`.
- **Evidence class:** code+test (local execution against a fixture repository with a stand-in Gradle wrapper; mutation results in [MUTATION_DISPOSITIONS_EVIDENCE.md](../.github/scripts/tests/MUTATION_DISPOSITIONS_EVIDENCE.md))
- **Gap/note:** Added on 2026-12-05. [DEVELOPMENT.md](../docs/DEVELOPMENT.md#2-tests-are-derived-from-the-requirements-not-from-the-code) requires a bug fix's regression test to fail on `main` first; until now that run was attested in prose only. The proof applies every test source the change touches, so a regression test that shares its source set with a new feature's test, which does not compile without the feature, cannot be proven this way; such a change records the failing run as before. The script runs in the operator's checkout, not in CI, because it needs the build's JDK and a full Gradle run per arm.

**Input.** The script takes a base commit (the target branch, as a ref or ID, in the forms CONV-309 allows) and one or more named
regression tests. A test is a Gradle test task path `:<project>:<task>` and a test filter (the
`--tests` syntax: a class, a method, or a pattern with `*`). The project MUST be one that
`settings.gradle` includes. The task name MUST end in `test` or `Test`, and neither the project nor
the task may contain `bench`, `jmh`, `perf` or `timed` in any case: the proof runs no timed work.

**The two arms.** With *B* the merge base of the base commit and the head:

1. **Head.** Each test runs at the head. It *passes* when its task exits 0 and its results report at
   least one test case that ran (not skipped) and no failure or error.
2. **Base with the head's tests.** The working tree is set to *B*, and then every test source the
   change touches between *B* and the head is taken from the head: added and modified files are
   written as the head has them, and deleted ones are removed. A test source is a path with the
   component pair `src/test`. Nothing else of the head is applied. Each test runs again; it *fails
   before* when its results report at least one failed or errored test case.

The base arm runs only for the tests that pass at the head; a test that does not pass there is not
proven whatever the base would do, and its base fields stay empty.

A run that leaves no results - a compile failure, a filter that matches no test, a task the base
does not have - neither passes nor fails before: it is `no-result`, and an exit status alone MUST
NOT count as a failure, because a build that does not compile observes no bug. A test is **proven**
only when it passes at the head and fails before. The results are the JUnit XML files of the task's
default results directory, which the script empties before each run so that no earlier run is read.

**The working tree.** The script MUST refuse to start in a working tree that differs from the head
in any tracked or untracked file outside `.github/evidence/`, and when *B* is the head or the change
touches no test source. It MUST restore the head - the same branch when it started on one - when it
returns, whether the arms succeeded, failed or were interrupted by an exception, and the manifest it
writes MUST reflect the arms' results even though the base arm replaced the working tree. When a
restore is impossible (the process is killed), the head is recoverable with `git checkout -f` of the
starting branch, which the script prints before it moves the tree.

**Limits.** The arms run one Gradle invocation at a time, never in parallel, with `--no-daemon`, the
test JVM heap given by `--heap` (default 2g) and the Gradle JVM at 2g, and `--rerun` on the test task
so an up-to-date check cannot skip it. When `SIRIX_BUILD_LIMITER` is set it is split like a shell
word list and prefixed to every Gradle invocation, so a machine's build limiter (a memory gate or a
slot lock) decides when each run starts. `SIRIX_BENCH_LEDGER` and `SIRIX_BENCH_TIER` are removed
from the environment of every run.

**Output.** For each test the script writes a `fail-before` entry (CONV-307) into the manifest it is
given, with `commit` the head, `base` *B*, `task`, `filter`, and for each arm its exit status
(`head_exit`, `base_exit`), its result counts (`head_tests`, `head_failed`, `head_skipped`,
`base_tests`, `base_failed`) - an exit status or count is `null` for an arm that did not run or left
no results - and `verdict`: `no-result` when the head arm left no results, `fails-at-head` when it
did not pass, `no-result` when the base arm left none, `passes-before` when nothing failed there,
and `proven` otherwise, in that order. It
exits 0 when every test is proven, 1 otherwise, and 2 on refused input. The freshness check treats a
`fail-before` entry whose `verdict` is not `proven`, or whose counts contradict its verdict, or whose
`base` is not an ancestor of its `commit`, as a failure.

### CONV-309 — Command-line input of the evidence scripts

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [evidence_manifest.py](../.github/scripts/evidence_manifest.py) `require_commit`, `require_revision`, `confined`, `ledger_roots`, `load_manifest`, `manifest_target`, `load_ledger`, and every git invocation; [fail_before.py](../.github/scripts/fail_before.py) `heap_size`, `prove`.
- **Verified by:** [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py) `ConfinementTest`, `RecordTest`, `FailClosedTest`; [test_fail_before.py](../.github/scripts/tests/test_fail_before.py) `FailClosedTest`, `LimiterTest`.
- **Evidence class:** code+test (local execution; mutation results in [MUTATION_DISPOSITIONS_EVIDENCE.md](../.github/scripts/tests/MUTATION_DISPOSITIONS_EVIDENCE.md))
- **Gap/note:** Added on 2026-12-05. The scripts of CONV-307 and CONV-308 are run by contributors and by automated agents, whose arguments are untrusted text: nothing from the command line may reach git as an option or name a file outside the places the evidence belongs. `git checkout` takes no `--end-of-options`; the script passes it only commit IDs that git itself printed, peeled.

Values from the command line or from a manifest reach git and the file system only in these forms;
anything else exits 2 naming the option and the value, before git runs.

1. **Revisions.** `--base-sha`, `--head`, `--commit` and every commit of a manifest MUST be full
   40-character lowercase hexadecimal commit IDs. `fail_before.py --base` MUST be a hexadecimal
   object name of 4 to 40 lowercase digits, or a ref name that starts with a letter or digit, holds
   only letters, digits, `.`, `_`, `/` and `-`, and holds no `..`, `//`, `/.`, no component ending
   in `.lock`, and no final `/` or `.`; so no revision can begin with `-` or carry revision syntax
   (`@{`, `~`, `^`, `:`).
2. **Options end.** Every git invocation that accepts `--end-of-options` MUST pass it before the
   first revision, and `--` before the first path.
3. **Manifests.** A manifest named on the command line MUST resolve, with every symbolic link and
   `..` resolved first, to a path inside the repository root; a manifest that `record`,
   `record-ledger` or `fail_before.py` writes MUST resolve inside `.github/evidence/` as well.
4. **Ledgers.** A results ledger (`--ledger` or `SIRIX_BENCH_LEDGER`) MUST resolve, with every
   symbolic link and `..` resolved first, inside the repository root or inside the ledger state
   directory `$XDG_STATE_HOME/sirix-bench/`; when `XDG_STATE_HOME` is unset or not an absolute
   path, `$HOME/.local/state` stands for it. A path is inside a directory only when the directory
   is a whole-component prefix of it: `sirix-bench-other/` is not inside `sirix-bench/`.
5. **Heap.** `--heap` MUST be a positive decimal number of ASCII digits followed by `m` or `g`; the
   value passed to Gradle is rebuilt from that number and unit.

### CONV-310 — Kernels with a pinned vector width

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [NativeVectors.java](../bundles/sirix-core/src/main/java/io/sirix/utils/NativeVectors.java) `WIDTH_256`;
  [SparsePartialKeys.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/SparsePartialKeys.java)
  `searchBytes`, `searchShorts`, `searchInts`;
  [NarrowSubsetSearch.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/NarrowSubsetSearch.java) `search`;
  [HOTIndirectPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTIndirectPage.java)
  `gatherFitsInVector`;
  [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java) `SIMD_256_SUPPORTED`;
  [pinned_vectors.py](../.github/scripts/pinned_vectors.py)
- **Verified by:** [HOTNodeLookupAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTNodeLookupAllocationTest.java)
  and [HOTLeafLookupAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafLookupAllocationTest.java)
  (clause 3, in the lanes `topTierAllocationBudgetTest` and `hotLeafNarrowVectorAllocationTest`);
  [NarrowSubsetSearchAllocationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/NarrowSubsetSearchAllocationTest.java)
  (clause 3, in the lane `zeroAllocationBudgetTest`);
  [HOTGatherPublicationTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTGatherPublicationTest.java)
  (clause 1 for the gather);
  [SubsetSearchPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/SubsetSearchPropertyTest.java)
  and [HOTNodeRoutingPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTNodeRoutingPropertyTest.java)
  (clause 2, in `test` and in `hotNarrowVectorEquivalenceTest`);
  [NativeVectorsTest.java](../bundles/sirix-core/src/test/java/io/sirix/utils/NativeVectorsTest.java) (clause 1);
  [test_pinned_vectors.py](../.github/scripts/tests/test_pinned_vectors.py) (clauses 1 and 4)
- **Evidence class:** code+test
- **Gap/note:** Added on 2026-12-25 from a measured failure: with 16-byte vectors a lookup allocated
  304 bytes for each indirect HOT page it passed
  ([write-up](../docs/postmortems/2026-12-25-hot-node-vector-width.md)). Partial for this reason: on a
  processor with 256-bit vectors, HotSpot's C2 may leave the method that assembles a gathered word as a
  call and pass it the vector as an object (64 bytes per lookup), as it did before this requirement. It
  does so for a node whose discriminative bits lie in nine or more key bytes. For a node of more than
  eight discriminative bits in fewer key bytes it depends on what the JVM compiled earlier. The machine
  code of that path was left as it is, so clause 3 is kept there for nodes of at most eight
  discriminative bits only. A second note, on the reach of clause 2: it holds for the gather over
  every extraction layout a writer builds, and not over a layout no writer builds. An extraction
  mask bit in a chunk lane that no extraction byte fills is read as the key byte at the load
  window's first position by the vector form and as zero by the scalar one, so such a page would
  route a key by the width of the processor. `createFoldedNode` and `HOTBulkBuilder` set mask bits
  below the extraction count only, and the page reader accepts the masks of a stored page without
  checking them, so only a page assembled by hand through the multi-mask factories, or a corrupt
  one, can carry such a bit.

A **pinned species** has a width that the source fixes, such as `ByteVector.SPECIES_256`. It reports
the same number of lanes on every machine. Where the processor's vectors are narrower, the Vector API
runs it in Java code that allocates several objects per operation.

1. **The processor decides.** A kernel MUST run a pinned species only on a processor whose preferred
   species is at least as wide. The decision MUST be a static final constant taken from the preferred
   species (`NativeVectors`), so the compiler removes the form that is not used. The lane count or the
   size of a pinned species MUST NOT take part in it, because it is a constant.
2. **One answer.** Every form of a kernel MUST return the same result for every input.
3. **No allocation on either side.** A warmed-up HOT lookup MUST allocate nothing in its kernels, at the
   processor's normal width and with 16-byte vectors. It is measured as an exact-zero budget (CONV-306)
   in a JVM of each width. The search that a processor without the pinned width runs MUST allocate
   nothing in any compiler tier, the first call included, so it uses no vector objects.
4. **The sources are checked.** The repository checks MUST refuse a main source that pins a species
   without naming the shared decision, and a comparison of a pinned species' size with a constant.
   `pinned_vectors.py` states the check as VEC-101 to VEC-105.

### CONV-401 — Requirement references

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Verifies.java](../bundles/sirix-core/src/test/java/io/sirix/spec/Verifies.java); [spec_trace.py](tools/spec_trace.py) `scan_references`, `scan_jvm_tests`, `scan_python_tests`, `tests_of`, `marked`
- **Verified by:** [VerifiesTest.java](../bundles/sirix-core/src/test/java/io/sirix/spec/VerifiesTest.java); [test_spec_trace.py](tools/tests/test_spec_trace.py) `ReferenceTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `ReferencePropertyTest`
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). A handful of tests carry the annotation; annotating the rest of the suite is the backlog CONV-404 waives. The planned-test marks `@MemPlanned`, `@CountPlanned`, `@QryPlanned`, `@PlannedCoreDiffRead` and the jqwik forms `@MemPlannedProperty` and `@QryPlannedProperty` name requirements too but are not references: a planned test is no evidence (CONV-102).

A test names the requirements it verifies, and code names the requirements it implements, in these
forms and no others:

| Where | Form |
|---|---|
| Java or Kotlin test type or test method | `@Verifies("<ID>")`, optionally `@Verifies(value = "<ID>", kind = "<kind>")` |
| Python test class or test method | a comment line `# @Verifies("<ID>")` directly above it, among its decorators and other comments |
| Java, Kotlin or Python source | `spec: <ID>` or `spec: <ID>, <ID>` inside a comment |

`<ID>` is a CONV-101 requirement ID: uppercase letters, `-`, three digits. `@Verifies` MUST be
retained at run time, MUST be repeatable, and MUST apply to test types and methods only. One
annotation names one requirement, as a string literal; a test of several requirements repeats it.
`kind` is the evidence kind, one lowercase word, `test` when absent. On a type, the annotation
covers every test the type declares, its nested types and its supertypes included; on a method,
that method. A reference MUST carry a test: an annotation on a method that is no test or that no
type encloses, or on a type that covers none, MUST be reported as malformed, because an element no
lane ever executes is no evidence. What counts as a test is read as CONV-403 reads a condition, so
an annotation of the repository that carries `@Test` marks a test. Python inheritance is not
resolved, so a Python class carries a reference through the tests it declares or nests. An
annotation in a comment or a string literal is not a reference. An annotation whose arguments are
not in the form above MUST be reported as malformed, never skipped.

### CONV-402 — Traceability report

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [spec_trace.py](tools/spec_trace.py) `parse_chapter`, `parse_retired`, `document_findings`, `reference_findings`, `touched_requirements`, `format_report`, `check`; the `Specification traceability` job of [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `AcceptanceTest`, `ChapterTest`, `FindingTest`, `TouchedTest`, `FailClosedTest`, `CommandLineTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `ChapterPropertyTest`
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). The report reads sources and configuration, never test results, so it cannot promote a requirement to `enforced`; attributing passing results stays with CONV-102. It judges files and headings a document links, not a symbol the text names beside a link.

`spec_trace.py check` reads every chapter, `RETIRED.md`, the references of CONV-401, the lanes of
CONV-403 and the waivers of CONV-404, and writes one report. A chapter is a file
`spec/<CHAPTER>-<name>.md` that holds at least one requirement heading. Every chapter is read,
whatever its adoption status. The report MUST name, one line each:

1. **Unmapped:** every requirement of level MUST that no `@Verifies` names, with its chapter and,
   when waived, the waiver's issue. None may be summarised away by a count.
2. **Partial:** every requirement whose tests all run in opt-in lanes only, or in no lane, with the
   reason per test (CONV-403). Such a requirement MUST NOT be reported as verified in a default
   lane, nor as `enforced`.
3. **Defects**, each with its file and line:
   - a reference, in a test or in code, to an ID that no chapter defines, or that is retired, or
     that is malformed;
   - a requirement ID defined twice, or defined and retired; a requirement heading that is not
     `<CHAPTER>-NNN — <title>` with its own file's chapter; a missing CONV-101 field; a level that
     is not MUST, SHOULD or MAY; a status that the status table below does not list;
   - a document of `spec/` that links a file or a heading that does not exist, or a Markdown
     document of the repository that cites an ID with a chapter's prefix that is neither defined nor
     retired;
   - a row of a chapter's *Traceability* table whose status contradicts the requirement's own, or
     whose ID the chapter does not define. A row may refer to the requirement (`See requirement`)
     instead of repeating its status;
   - a requirement with status `enforced` that no test in a default lane verifies;
   - an invalid, unnecessary or added waiver (CONV-404).
4. **Touched requirements**, when a base commit is given: for every file the change adds, modifies,
   renames or deletes between the merge base and the working tree, each requirement whose *Code*
   field links the file or its directory, that the file names (CONV-401), or whose own text the
   change edits, with the requirement's full normative text and the reason it is listed. When the
   text does not fit the job summary, the summary MUST say how many requirements it leaves out; the
   report file holds all of them.

`check` exits 1 when the report holds a defect. An unmapped or partial requirement alone does not
change the exit status unless `--blocking` is given (CONV-405). A file it cannot parse - a workflow
or waiver file that is not valid YAML, a workflow shell line that starts Gradle but cannot be
split, a base that is not a full commit ID of the clone - exits 2 naming the file and the cause:
an unreadable input MUST NOT be read as an empty one. The order of the report depends on its input
only, not on the file system or the time.

### CONV-403 — Lane classification of a mapped test

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [spec_trace.py](tools/spec_trace.py) `read_lanes`, `read_build_script`, `classify_test`
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `AcceptanceTest`, `LaneTest`, `BuildScriptTest`, `GateTest`
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). The classification is static. It does not see an assumption that is neither a system property nor an environment variable, one behind a helper method, a test that returns early instead of aborting (the bitemporal soak does), a test selection that a build script computes, or a workflow's path filter. Of an assumption it reads a closed list of spellings — `Boolean.getBoolean(p)`, `Boolean.parseBoolean(get(p, d))`, `"x".equals(get(p))` and `get(p, d).equals("x")` with their `IgnoreCase` forms, and `get(p) == null` or `!= null`, each alone, negated with `!`, or joined to others by a top-level `&&`, where `get` is `System.getProperty` or `System.getenv`. The access must stand at the top level of the condition — in no bracket but the one its own spelling opens, and with no `||` and no conditional `?` beside it there — and the assumption's message is no part of that condition, except that a message which itself reads a property or a variable is refused like any other unread spelling, so the test counts as not run. Every other spelling, a bracketed group, a parenthesised negation and a `||` mixed into an `&&` chain among them, is refused with its text rather than guessed, and the test counts as not run, because a guess can read the assumption inverted. An `excludeTags` behind a `hasProperty` guard that is written without a block is not tied to that guard and counts as excluded unconditionally; no branch written without a block is read, and the next block that follows it is taken for its body. A `systemProperty` inside an `if` or an `else` block of a task's configuration, and one whose value the build computes, leaves that property undecided, also where an earlier configuration of the task or of the project supplied a value, because the static reading does not decide the branch. An undecided property decides no condition in either direction: a test that needs it and a test that needs its absence both count as not run, until a later unconditional call or the lane's own `-D` decides the value. A `systemProperty` or an `excludeTags` whose first argument is no literal names nothing the reading can use and is skipped altogether, as the other selection filters already are: that property stays absent rather than undecided, so an assumption that it is absent still reads as running. The selection filters — `includeTestsMatching`, `include`, `exclude`, `includeTags` and `dependsOn` — are read inside such a block as outside one, as is a `systemProperty` whose branch encloses the task's whole configuration. A `tasks.withType(Test).configureEach` block is read like a `test` block, in the order of the script and for every test task of the projects it reaches, while every other `configureEach` on `tasks` that can reach one — `tasks.configureEach`, and a `matching` before or behind `withType(Test)` — is beyond the reading: every `systemProperty` in it leaves its property undecided, a test filter or a tag in it leaves the selection of those tasks undecided, so no test of theirs counts as run, and a `dependsOn` in it is not read at all; a `configureEach` of another task type or of another container, `configurations` and `sourceSets` among them, configures no test. Every other form of a task configuration is not read either and can be labelled wrongly in either direction: a branch whose condition itself opens a block, where that closure's brace is taken for the branch's, so a call in the branch's body keeps the value it would have outside and an `excludeTags` there loses its guard — no condition of that shape encloses a call the tool reads today; and a task configured through a closure's parameter, as the arena-policy and LZ4 ownership tasks of `sirix-core` are, whose calls are read for no task at all. A change that brings a form the reading does not cover into a task's configuration extends the reading with a test. Of an `if` only a comparison `github.event_name == '<event>'` is read; every other condition — `!=` on the same value, a job output, an input, a repository variable — counts as unconditional, so the step, job or called workflow it guards is read as a default lane although runs that the condition excludes, a pull request from a fork among them, never execute its tests. Whether a test ran and passed is CONV-102's result attribution.

A mapped test is in exactly one class:

| Class | Meaning |
|---|---|
| `default-lane` | some default lane runs it |
| `opt-in` | no default lane runs it, and some other lane does |
| `not-run` | no lane runs it |

A **lane** is a job of `.github/workflows/` that runs tests: a Gradle test task named on a
`gradlew` command line, or reached from a named task through the build scripts' `dependsOn`, less
the tasks `-x` names; or a `unittest discover` command over a directory. A lane is a **default**
lane when its workflow is triggered by pull requests or by pushes to a branch other than a release
branch (`release/…`), and neither the job nor the step is restricted to other events; or when a
default lane calls its workflow. Every other lane (scheduled, dispatched, release-only) is
**opt-in**. A matrix job is one lane per combination; a list of the matrix that is computed at run
time adds no combination, so no test counts as run because of it.

A lane runs a JUnit test only when all of the following hold; otherwise the reason is reported:

1. the module's test task selects it: by `includeTestsMatching`, `--tests`, included tags, and not
   by a path `exclude` or an excluded tag. Tags count when declared on the method, on an enclosing
   type or on a supertype;
2. it is not disabled: `@Disabled`, `@Ignore` or `@DisabledOnOs` for every system the lane uses;
3. its conditions hold: a condition on a system property or environment variable
   (`@EnabledIfSystemProperty`, `@EnabledIfEnvironmentVariable`, their `Disabled` forms, and
   `assumeTrue` or `assumeFalse` over a property or variable in the test or in a set-up method of
   its type) holds only when the lane's command, its environment or the build script's own default
   supplies the value. A property the JVM itself defines is not a condition;
4. no condition is left that a static reading cannot decide (`@EnabledIf`, `@DisabledIf`, an
   `ExecutionCondition` of the repository). Such a test is `not-run` until it carries none, because
   a test that may be skipped is not evidence.

Conditions are inherited from the enclosing types, the supertypes and the annotations that carry
them. A test annotation and a set-up annotation are read the same way: an annotation of the
repository that carries `@Test` or `@BeforeEach` makes the element it marks one. A Python test is run by the lane that discovers its file, unless a `skip` decorator covers it.
An annotation on a type is in the best class any of its tests is in.

### CONV-404 — Waivers for unmapped requirements

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [waivers.yml](waivers.yml); [spec_trace.py](tools/spec_trace.py) `parse_waivers`, `waiver_findings`; [CODEOWNERS](../.github/CODEOWNERS)
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `WaiverTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `WaiverPropertyTest`
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). The file starts empty with `backlog: open`; entering the backlog is the step before CONV-405's switch.

`spec/waivers.yml` names the MUSTs that are known to have no mapped test. It has exactly the keys
`schema` (the integer 1), `backlog` (`open` or `closed`) and `waivers`, a list of entries with
exactly the fields `id` and `issue`: the requirement, and the full URL of the issue of this
repository that will close the gap. An ID MUST occur once, MUST name a defined requirement of level
MUST, and MUST still be unmapped: the change that maps a waived requirement deletes its waiver.

**The file may only shrink.** With `backlog: closed` on the base, a change MUST NOT add an ID.
While it is `open`, entries may be added, so that the backlog can be entered; the change that enters
the last of it sets `closed`. `closed` MUST NOT go back to `open`, and the file MUST NOT be
deleted once it exists. A new requirement therefore arrives with its test, not with a waiver.
A waiver is a visible debt, not evidence: the report lists each waived requirement as unmapped.
`.github/CODEOWNERS` MUST cover `spec/`, so a change to the file or to a requirement asks its owner
for review.

### CONV-405 — Report-only rollout and the switch to blocking

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** the `Specification traceability` job of [gradle.yml](../.github/workflows/gradle.yml); [spec_trace.py](tools/spec_trace.py) `check`
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `BlockingTest`, `WorkflowTest`
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). Setting the variable is the maintainer's decision and not part of that issue.

The job runs for every pull request and every push to `main`. It MUST be report-only: a failing
check is visible as a failed step and as annotations, and does not fail the job, unless the
repository variable `SPEC_TRACE_BLOCKING` is `true`. That one variable is the switch. When it is
set, the job fails with the check, and the check runs with `--blocking`, under which it also exits 1
for every unmapped MUST without a waiver and while `backlog` is `open`.

The switch MAY be set only when all of these hold:

1. every MUST that is still unmapped is in `spec/waivers.yml`, each with the issue that closes it;
2. `waivers.yml` on `main` says `backlog: closed`;
3. `python3 spec/tools/spec_trace.py check --blocking` exits 0 on `main`;
4. the maintainer has decided it, recorded in the changelog of this specification.

A partial requirement does not block: its tests exist, and which lane they belong in is a cost
decision (the crash harnesses run weekly and before a release). It stays in the report.

### CONV-406 — Requirement-derived test selection

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [spec_trace.py](tools/spec_trace.py) `requirement_tests`; [pr_mutation.py](../.github/scripts/pr_mutation.py) `add_requirement_tests`; the mutation jobs of [gradle.yml](../.github/workflows/gradle.yml)
- **Verified by:** [test_spec_trace.py](tools/tests/test_spec_trace.py) `SelectionTest`, `WorkflowTest`; [test_pr_mutation_requirements.py](../.github/scripts/tests/test_pr_mutation_requirements.py) `RequirementTestsTest`, `ExcludedSourceTest` (a real Git history whose pull request changes a built source, a comment-only source and a source of a bundle outside the build, with one requirement test derived for each: the lane's Gradle command line runs the built source's derived test and neither other)
- **Evidence class:** code+test (local execution; the CI job arrives with the same change)
- **Gap/note:** Added on 2026-12-22 (issue 1359). It changes which tests the lane runs and nothing about which mutants the lane makes (CONV-205). A requirement's test in another module is not selected, because the lane analyses one module at a time (CONV-204).

For every main source a pull request changes, the PR mutation lane MUST also run the tests that
verify the source's requirements: those whose *Code* field links the source, and those the source
names (CONV-401). A test is derived only when the standard `test` task of the source's own module
runs it without a further condition (CONV-403), because the lane reproduces that task; a test that
would be skipped there proves nothing about a mutant. A changed main source that CONV-205 keeps
out of the lane's mutation — a source of a bundle the build does not include, or one whose changes
are only comments and white space — selects no test here either, because the lane mutates none of
its classes and so has no mutant for such a test to judge.

Derived tests join the source's candidates exactly as CONV-204's associations do: they count toward
the source's candidate limit, resolve a source no name-based rule matched, and never replace a
name-based match; a union above the limit leaves the source unresolved and marked over-limit. The
selection MUST be written before the analysis as `requirement-tests.json` in the lane's output
directory, an object from top-level main class to its sorted test classes, so the artifact shows
what was derived. A lane without the file derives nothing: the step that writes it MUST NOT fail or
stop its lane, because the traceability check, not the mutation lane, owns the inputs it refuses
(CONV-405). A file in another shape MUST fail the run.

### CONV-501 — The jobs a pull request runs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ci_scope.py](../.github/scripts/ci_scope.py) `JOBS`, `decide`, `affected_by`, `read_modules`; [gradle.yml](../.github/workflows/gradle.yml) (`Build`)
- **Verified by:** [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `RuleTest`, `RulePropertyTest`, `ReadersTest`, `RepositoryTest` (every job of the workflow is in the table with its check names, its condition and the modules its Gradle commands name)
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** Replayed over the last 250 commits of `main`, the rule leaves out a job in 52 of them; a change to `sirix-core` runs everything, because everything depends on it. Reading outside a module is recognised in its text: a source that never goes above its own directory and builds the path from parts it computes is not seen. No such source is known. When `main` moved between the push and the run, GitHub's merge revision holds those commits too and their files count as changed, so more jobs run than needed, never fewer.

A job of [gradle.yml](../.github/workflows/gradle.yml) MUST NOT start for a pull request when no
changed file can affect its result. One rule decides, for every job, from the files that differ
between the merge base and the checked-out revision:

1. A file in the directory of a module that `settings.gradle` includes **affects** the jobs that
   test that module or one that depends on it, directly or not. The dependencies are read from the
   build scripts.
2. A file outside the modules also affects the jobs that test a module whose sources or build script
   name that file, or a directory above it, as a path outside the module. A script that a job runs
   directly or sources as part of its smoke test also affects that job, including the REST release
   smoke test and the Native Image executable check.
3. Otherwise a **text** file (documentation, specification chapters, changelog fragments, images,
   evidence manifests) affects no test, mutation or analysis job, and a file of the **repository's
   own tooling** (its scripts, their tests, the workflows other than `gradle.yml`) affects the
   analysis job, and the mutation jobs when they read it. Both kinds are closed lists in the script.
4. Every other file affects **every** job: build scripts, `gradle/`, this workflow, the actions it
   uses, the rule's own script, and any path the lists do not name.

The jobs that judge the pull request as a whole always run: compilation, sign-off, changelog, private text,
evidence, frozen format corpus, traceability and the Python and benchmark tooling tests. An empty list of changed files,
and every event other than a pull request, runs every eligible job. Event restrictions, the Sonar
eligibility condition and the presence of divided mutation work still apply. When the rule cannot be evaluated the run
MUST fail; it MUST NOT leave a job out. A new job or a new module test MUST be entered in the
rule's table; a test compares the table with the workflow.

### CONV-502 — Left out, passed and not judged are different results

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [ci_scope.py](../.github/scripts/ci_scope.py) `judge`, `format_verdict`; [gradle.yml](../.github/workflows/gradle.yml) (`Verdict`)
- **Verified by:** [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `VerdictTest`, `RepositoryTest`, `RetryEvidenceTest`; [test_ci_jobs_fetch.py](../.github/scripts/tests/test_ci_jobs_fetch.py) `FetchJobsTest`
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** GitHub reports `skipped` both for a job its condition left out and for a job whose prerequisite failed, counts either as satisfied when the check is required, and shows a matrix job that was left out once, under its name before the matrix is filled in. `DCO sign-off` is the one required check of `main`; whether `CI verdict` joins it is the maintainer's decision. The merge script is not in this repository.

Every check name that a pull request had before the rule of CONV-501 MUST keep its name when it
runs. A job that is left out MUST appear with the conclusion `skipped`, never as a passed job that
did nothing.

The last job of the workflow, `CI verdict`, MUST run whatever the others did, unless the whole run
is cancelled; the verdict is then cancelled too, and a cancelled check satisfies no requirement. It
compares the plan of CONV-501 with GitHub's result for every job and gives each check, by its full name, exactly one
state: **passed**, **left out** with the rule's reason, **failed**, or **not judged** (a job that was
planned and was cancelled or skipped, for example because its prerequisite failed). It MUST fail
when a check failed or was not judged, except a job whose failure is advisory (CONV-202), which it
names as such. A job that is allowed to fail MUST report the outcome of its check itself, because GitHub
may show its failure to later jobs as a success. Without a plan every job counts as planned. The states MUST be in the job summary and,
machine-readable, in the `ci-verdict` artifact.

For a rerun, each matrix check uses its latest applicable job record across attempts of the same
workflow run, retaining successful siblings that were not rerun. Two records for the same check
and attempt are duplicate evidence. Retried producers replace their uniquely named verdict and
mutation-part artifacts so that consumers receive the current evidence.
Only declared check names contribute individual evidence. Skipped, unexpanded matrix names
are not checks and may repeat; they must not prevent a verdict. A missing declared check still
remains not judged when planned, even if an unexpanded record exists.

The verdict MUST fetch all attempts in small pages, retrying only transient server errors,
rate limits and timeouts with increasing pauses and bounded attempts per page within the job's
time limit. A retry MUST resume the failed page. Before judging, the fetched job count MUST
match the API's `total_count`, which MUST agree across pages. Missing pages or exhausted
retries MUST fail the verdict.

### CONV-503 — A new push ends the older run of its pull request

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** `concurrency` of the workflows in [.github/workflows](../.github/workflows)
- **Verified by:** [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `SupersededRunTest`
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** 22 of the 85 completed pull-request runs among the last 100 were outdated when they ended and used 1,781 runner minutes after the newer push. Until this change `native-library-smoke.yml`, `native-library.yml` and the Sonar job cancelled older runs on `main`.

In every workflow that a pull request starts, a new push to the pull request MUST cancel the runs of
its older revisions, and MUST NOT cancel a run of another pull request or another workflow. A run
for any other event (a push to `main` or a release branch, a tag, a schedule, a dispatch) MUST NOT
be cancelled or replaced while waiting by another run because of this rule. A workflow that no pull request starts
MUST NOT cancel its runs because a newer one exists.

### CONV-504 — What each platform runs

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [gradle.yml](../.github/workflows/gradle.yml) (`TestCore`, `TestPlatformsCore`, `TestPlatformsQuery`, `TestPlatformsMacOS`); [build.gradle](../bundles/sirix-core/build.gradle) (`coreTestLane`)
- **Verified by:** [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `PlatformTest`; `:sirix-core:verifyCoreTestLanes` and the task lists recorded in [CI_CORE_HEADROOM.md](../docs/CI_CORE_HEADROOM.md)
- **Evidence class:** code+test (local execution; the CI jobs arrive with the same change)
- **Gap/note:** In 300 measured runs every failure macOS found was in a test of its `core-non-index` job, where the storage, file and crash tests are; `core-index` and `query` found none, waited 47 and 55 minutes at the median, and found no runner at all in about half of the last 100 runs. Linux ARM found no failure of its own either, but a download failure hid its results in 28 of the last 100 runs, so it keeps its jobs.

Linux x86 runs every test of every module. Windows and Linux ARM run every module's tests except the
suites tagged heavy, on every pull request the rule of CONV-501 lets them start for. macOS runs
`core-non-index` and the isolated test tasks on a pull request; its `core-index` and query tests
run for every push to `main`, for release branches and nightly.

Before running the tests, the build MUST check the compiled `sirix-core` test classes against both
partitions. A missing class, a class selected twice or an empty lane MUST fail the check. The
partition applies before the exclusions common to all lanes, including classes run in isolated tasks.

On Linux x86 the four lanes are `hot-property`, `remaining-index`, `storage` and `non-index`. The
first two divide the index tree. Outside it, `storage` includes the package trees on one list and
`non-index` takes everything else. Each job keeps its 35-minute limit. When coverage is requested,
all four MUST supply test results and execution data. The other platforms keep the two complementary
filters `index` and `non-index`, with the heavy tests excluded. The `index` filter includes the
`io.sirix.index`, `io.sirix.axis`, `io.sirix.diff` and `io.sirix.settings` package trees;
`non-index` takes the complement. The compiled-class check MUST independently verify this ownership
for every class, including nested classes and descendant packages, and reject a wrong owner even
when the partition remains disjoint and complete. All four trees run on every eligible pull request on Linux x86,
Linux arm64 and Windows, and on macOS for `main`, release branches and nightly.

The isolated test tasks of `sirix-core`, which the partition by `coreTestLane` does not cover, MUST
run in exactly one `sirix-core` job of each platform, the `non-index` one, and MUST run when no
lane is named.

## Status and terminology (CONV-101, CONV-102)

| Status | Meaning |
|---|---|
| enforced | implemented, mapped deterministic default-lane test passed for the assessed baseline |
| partial | some behavior or evidence exists; coverage, lane or execution evidence is incomplete |
| gap | implemented behavior with no adequate mapped behavioral test |
| designed | decided behavior with an implementation mismatch or in-flight implementation |
| proposed | specified follow-up capability not implemented here |
| open | intent or contract detail awaits a decision; alternatives are recorded explicitly |

Evidence classes are `code+test`, `code-only`, and `doc-only (unverified)`.
Source inspection establishes what code and assertions say; it does not establish a test pass.
`implementation-defined` means documented in CONF; `unspecified` promises no behavior.
`Draft` means awaiting chapter adoption; `Adopted` means binding; `Frozen` adds compatibility protection.
Paths are repository-relative, with symbols rather than drifting line numbers (CONV-106).

Trace rollout: report-only before 1.0; then unknown IDs, stale mappings, ID hygiene and dead
citations become blocking, and unmapped MUSTs block new requirements. Passing-result evidence,
test weakening and code/spec co-change checks become blocking only after annotation coverage.
`spec_trace.py` implements the check, still report-only. CONV-405 states when it may block, and
CONV-404 what a waiver is.

## Official budget inventory (CONV-301)

These eight production-work assertions are official budgets although they stand outside the budget
packages. The *Work budgets* block names each of them (the self-tests of the counting instruments,
`SortedViewReadProbeTest` and `CoreDiffReadOracleTest`, are not counted).
Each row refines CONV-301 and maps directly to executable assertions; bounds apply to
that suite's stated fixture, not to arbitrary datasets.

| Suite | Independent work bound / observable failure |
|---|---|
| [WriterCatalogueHandoffTest](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/WriterCatalogueHandoffTest.java):assertSuccessorWork | successor writes 1 catalogue only for changed membership, otherwise 0; 0 catalogue listings; 1–2 data forces; clean successor close adds 0 forces |
| [ProjectionOpenRowGroupTailTest](../bundles/sirix-core/src/test/java/io/sirix/index/projection/ProjectionOpenRowGroupTailTest.java):memoHitsSkipBasePayloadsAndColdRoutesSkipDictionaryHashes | masked directory defers exactly 1 open tail and reads 0 tail bodies; ordinary BODY chain stays one batch with groups−1 members and 0 point reads |
| [RecordKeySetPredicateTest](../bundles/sirix-core/src/test/java/io/sirix/index/projection/RecordKeySetPredicateTest.java):denseSourceMapsOnceAcrossAThousandLeaves | 1,000,000 rows across 1,000 leaves require at most 1,001,000 key-set advances, with every member retained |
| [TemporalAggregateBoundPresenceTest](../bundles/sirix-query/src/test/java/io/sirix/query/TemporalAggregateBoundPresenceTest.java) | exactly one live group head per binding, 0 projection BODY segments, 0 valid-time interval references, same result as the independent query oracle |
| [BitemporalTemporalAggregateTimestampTest](../bundles/sirix-query/src/test/java/io/sirix/query/bench/bitemporal/BitemporalTemporalAggregateTimestampTest.java) | Q6/Q7/Q8/Q11 decode exactly two declared group heads per binding, 0 projection BODY segments, 0 valid-time interval references, oracle parity |
| [ValidTimeContainerMoveQueryTest](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeContainerMoveQueryTest.java):assertArrayScope | 0 posting-reference enumeration; empty membership uses 1 lookup and 0–1 evidence visits, present membership 2 lookups and 1–2 visits, exact expected node keys |
| [ValidTimeAdmissionTest](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/temporal/ValidTimeAdmissionTest.java) | 0 posting chunks for a warmed proof of an immutable cohort, at least 1 after a change, a revert or another point; exact expected identifiers |
| [BucketedSideReuseInterleavingTest](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/translator/BucketedSideReuseInterleavingTest.java) | 0 bucketed sides built by a reader whose side another reader published between its two lookups |

A test checks that a class of this kind is not added without its selector. Existing budgets remain
official as well; no bound is weakened here.

The normal Work budgets selector also includes this cold-open discovery budget:

| Suite | Independent work bound / observable failure |
|---|---|
| [FormatDiscoveryWorkBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/FormatDiscoveryWorkBudgetTest.java) | During one cold normal open on FILE_CHANNEL or MEMORY_MAPPED, format discovery reads at most 17 revision records and 17 framed envelopes: the latest root and the FMT-106 16-entry window. Bytes are bounded by two FMT-102 64-byte identities, one FMT-107 4096-byte beacon, 17 32-byte records and the persisted framed sizes of those 17 roots. Scalar fixture roots are additionally capped at 512 payload bytes. The bound applies at 20 and 80 committed revisions; injected duplicate real discovery must fail each bound. This counts discovery only, excluding subsequent storage metadata preload, and makes no latency claim. Direct validation of a complete 16-record window must issue exactly one directory read on both persistent backends; two real validations are the excess-work positive control for this separate call-count bound. |

TXN-311's conditional write check is bounded by its target:
[ConditionalWritePreconditionBudgetTest](../bundles/sirix-core/src/test/java/io/sirix/budget/ConditionalWritePreconditionBudgetTest.java)
asserts a constant number of record visits for a record-sized target, for each insertion point and
for the resource target, and visits proportional to the head-revision subtree size for a subtree
target, in a resource with 1,000 siblings and 32 revisions, so no term in resource size, revision
count or token age is admitted.

## Deferred work

No new choice is needed to preserve the adopted process. Repository-wide annotation migration,
entering the backlog of unmapped MUSTs in `waivers.yml` and attributing passing results (CONV-102)
remain required follow-up work.

## Traceability

| Requirement | Existing or planned verification | Status |
|---|---|---|
| CONV-101 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `ChapterTest`, `FindingTest`. | partial |
| CONV-102 | No existing test mapped. **Planned:** SpecTraceEvidenceTest: reject an enforced mapping with no passing JUnit result; accept it only with a default-lane result for the same baseline. | proposed |
| CONV-103 | No existing test mapped. **Planned:** Review acceptance: requirement-to-test-to-change mapping, PIT artifact with survivor dispositions; for docs-only changes, links, IDs, traceability and evidence audit instead of artificial application tests. | proposed |
| CONV-104 | [test_spec_trace.py](tools/tests/test_spec_trace.py): see CONV-401 to CONV-406. | partial |
| CONV-105 | No existing test mapped. **Planned:** SpecChangeCompatibilityTest and release review: compare the frozen requirement corpus and API/format baselines, reject an unclassified incompatible change. | proposed |
| CONV-106 | [test_doc_references.py](../.github/scripts/tests/test_doc_references.py) `LineReferenceTest`, `SymbolReferenceTest`, `JavaMembersTest`, `MemberPropertyTest`, `FailClosedTest`, `WorkflowTest`. | partial |
| CONV-107 | [test_doc_references.py](../.github/scripts/tests/test_doc_references.py) `LinkTest`, `WorkflowTest`. | partial |
| CONV-108 | [OptimizerStageInventoryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/optimizer/OptimizerStageInventoryTest.java). | partial |
| CONV-201 | [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `DispositionRecordTest`. | partial |
| CONV-202 | [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `VerdictTest`, `MergeBaseFileTest`, `CensusVerdictTest`, `PartialResultTest`, `ClassReaderTest`. | partial |
| CONV-203 | [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `ReviewTest`, `RefactorHelperTest`, `CounterfactualTest`; review acceptance; sample-refactor churn in the PR. | partial |
| CONV-204 | [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `AssociationTest`; release-contract selection tests in test_pr_mutation.py. | partial |
| CONV-205 | [ChangedLineInterceptorTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/ChangedLineInterceptorTest.java); [FrameOperationLimitTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/FrameOperationLimitTest.java); [test_pr_mutation_uninstrumented.py](../.github/scripts/tests/test_pr_mutation_uninstrumented.py); [test_pr_mutation_dispositions.py](../.github/scripts/tests/test_pr_mutation_dispositions.py) `CensusVerdictTest`; [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) command construction. | partial |
| CONV-206 | [test_pr_mutation.py](../.github/scripts/tests/test_pr_mutation.py) `FullScopeTest`; workflow review acceptance. | partial |
| CONV-207 | [test_pr_mutation_parts.py](../.github/scripts/tests/test_pr_mutation_parts.py) `DivisionTest`, `DivisionPropertyTest`, `PartRunTest`, `JudgePartsTest`. | partial |
| CONV-208 | [test_pr_mutation_confirmation.py](../.github/scripts/tests/test_pr_mutation_confirmation.py) `ConfirmationTest`; [LoneConfirmationTest.java](../tools/pit-changed-lines/src/test/java/io/sirix/pit/LoneConfirmationTest.java). | partial |
| CONV-209 | [test_pr_mutation_confirmation.py](../.github/scripts/tests/test_pr_mutation_confirmation.py) `RefusedDownloadTest`. | partial |
| CONV-301 | [test_work_budget_block.py](../.github/scripts/tests/test_work_budget_block.py) checks the inventory; LifecycleWorkBudgetTest and LifecycleLockAllocationBudgetTest locally verify the lifecycle refinement. | partial |
| CONV-302 | [test_timed_gate.py](../bundles/sirix-query/bench/common/test_timed_gate.py): pinned thresholds, scale invariance, the 2026-11-23 A/A control, shifted arms, the stop rule, allocation and the error cases; [test_bench_ledger.py](../bundles/sirix-query/bench/common/test_bench_ledger.py): allocation legs refused unless measured with escape analysis off, the Graal JIT disabled (HotSpot C2), a non-collecting collector and a fixed batch, and their figure per operation; [test_kit_recording.py](../bundles/sirix-query/bench/common/test_kit_recording.py) `ClickBenchColdRoundsTest`. | partial |
| CONV-303 | [test_bench_ledger.py](../bundles/sirix-query/bench/common/test_bench_ledger.py): capture, fingerprint, hosted runner class (`RunnerTest`), CPU leg (`CpuLegTest`), conditions record, row schema, append-only file, run directory, importers; [test_kit_recording.py](../bundles/sirix-query/bench/common/test_kit_recording.py). | partial |
| CONV-304 | [test_bench_trend.py](../bundles/sirix-query/bench/common/test_bench_trend.py): steady, step, slow drift, unconfirmed outlier, speedup, unstable series, short history, conditions boundary, report, zero levels, hosted informational series, hosted allocation pooled over CPU classes (on the recorded ledger); [bench/nightly](../bundles/sirix-query/bench/nightly/README.md) tests: recorder, analysis and merge of the two detectors, window and schedule with start delays up to 20 hours, night naming, deferred nights merged from recorded artifacts, site dispatch, publisher, issues, dashboard. | partial |
| CONV-305 | [test_nightly_run.py](../bundles/sirix-query/bench/nightly/test_nightly_run.py) `ManifestTest`; the setup checks of the document-read and HOT index-read benchmarks; `:sirix-benchmarks:verifyNightlyReadBenchmarks`; a smoke run of each added entry, recorded in its pull request. | partial |
| CONV-306 | [Exact-zero allocation budget evidence mapping](#conv-306--exact-zero-allocation-budgets), and the inventory of suites measured on that instrument. | enforced |
| CONV-307 | [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py): manifest format, freshness, neutral paths, comment-only changes, scope, ledger entries, re-running, recording, fail-closed input and output. | partial |
| CONV-308 | [test_fail_before.py](../.github/scripts/tests/test_fail_before.py): test selection, test sources, the two arms against a fixture repository with a stand-in Gradle wrapper, outcomes, restoring the checkout, the build limiter and fail-closed input; [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py) `FailBeforeEntryTest`. | partial |
| CONV-309 | [test_evidence_manifest.py](../.github/scripts/tests/test_evidence_manifest.py) `ConfinementTest`: manifest and ledger roots on each side of each boundary (inside, outside, symbolic-link and `..` escapes, `XDG_STATE_HOME` set, unset and relative), revisions accepted and refused; [test_fail_before.py](../.github/scripts/tests/test_fail_before.py): a refused `--base` and `--heap`. | partial |
| CONV-310 | `HOTNodeLookupAllocationTest` and `HOTLeafLookupAllocationTest` at both vector widths; `NarrowSubsetSearchAllocationTest` without a top tier; `SubsetSearchPropertyTest` and `HOTNodeRoutingPropertyTest` against a plain reference; `NativeVectorsTest`; [test_pinned_vectors.py](../.github/scripts/tests/test_pinned_vectors.py): sources, decision, guards, result, fail-closed input and the sources of this repository. | partial |
| CONV-401 | [VerifiesTest.java](../bundles/sirix-core/src/test/java/io/sirix/spec/VerifiesTest.java); [test_spec_trace.py](tools/tests/test_spec_trace.py) `ReferenceTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `ReferencePropertyTest`. | partial |
| CONV-402 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `AcceptanceTest` (the fixture repository's three gaps), `ChapterTest`, `FindingTest`, `TouchedTest`, `FailClosedTest`, `CommandLineTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `ChapterPropertyTest`. | partial |
| CONV-403 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `AcceptanceTest`, `LaneTest`, `BuildScriptTest`, `GateTest`. | partial |
| CONV-404 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `WaiverTest`; [test_spec_trace_properties.py](tools/tests/test_spec_trace_properties.py) `WaiverPropertyTest`. | partial |
| CONV-405 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `BlockingTest`, `WorkflowTest`. | partial |
| CONV-406 | [test_spec_trace.py](tools/tests/test_spec_trace.py) `SelectionTest`, `WorkflowTest`; [test_pr_mutation_requirements.py](../.github/scripts/tests/test_pr_mutation_requirements.py) `RequirementTestsTest`, `ExcludedSourceTest`. | partial |
| CONV-501 | [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `RuleTest`, `RulePropertyTest`, `ReadersTest`, `RepositoryTest`. | partial |
| CONV-502 | [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `VerdictTest`, `RepositoryTest`, `RetryEvidenceTest`; [test_ci_jobs_fetch.py](../.github/scripts/tests/test_ci_jobs_fetch.py) `FetchJobsTest`. | partial |
| CONV-503 | [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `SupersededRunTest`. | partial |
| CONV-504 | [test_ci_scope.py](../.github/scripts/tests/test_ci_scope.py) `PlatformTest`. | partial |
