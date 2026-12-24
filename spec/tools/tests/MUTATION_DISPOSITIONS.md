# Mutation dispositions of the specification traceability tool (mutmut)

Self-mutation record for [`spec_trace.py`](../spec_trace.py) (CONV-401 to CONV-406), kept by the
rules of the Java lane
([CONV-103](../../CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../CONV-conventions.md#conv-201--mutation-disposition-record)): every surviving
mutant is killed by a behaviour test, removed with code that had no observable effect, or listed
below with its reason. No test was written to kill a mutant. Each round's survivors were read as a
question about unasserted behaviour, and the answer was a test derived from the requirement or from
the documented rules of GitHub Actions, Gradle, JUnit and the languages the tool reads.

Run: mutmut 3.8.1 against `spec_trace.py` (blob `cb393212f2f8b9cbb527cd56f7f3ae77aceedfc4`), with
`tests/trace_fixture.py` (blob `e512cd7da799ab2bccf31f4029008fea5ee4a7fb`),
`tests/test_spec_trace.py` (blob `62a929817a15da671259d9b6922423bceb90d7c3`) and
`tests/test_spec_trace_properties.py` (blob `589a3fcbd691785099119ec5673bb96c7a18110d`).
Totals: **4350 mutants, 4093 killed, 15 timeouts, 9 stopped by the memory cap, 233 survived**, 0
without a covering test. The full run used this `spec_trace.py`; its survivors were then judged
again after tests were added, and an added test cannot revive a killed mutant. The blob IDs identify
the revision measured; `git hash-object` on a file checks it against this record. Mutant names are
mutmut's and are valid for that blob only.

Changed after that measurement, not measured again: `ANNOTATION` with the `ANNOTATION_START` it
now composes and `JvmSource.attach_annotations`, which searches with it; `scan_jvm_tests` and
`scan_references`, which pass the parsed sources into it; `JvmSources.tests_of` and
`PythonSource.is_test`, which decide whether a mark carries a test; and `Classifier.classify`,
whose branch for a mapping without a test became unreachable and was removed. In the tests,
`RepositoryTest` is gone, `ReferenceTest` and `ReferencePropertyTest` have the cases of the carrier
rule, and `GateTest` lost the two that asserted a lane class for a mark carrying no test. A second
round replaced `has_annotation` and `is_test_method` with `JvmSources.marked`, which the set-up
selection of `JvmSources.tags_and_conditions` and all three branches of `JvmSources.tests_of` now
ask, so that an annotation of the repository carrying `@Test` or `@BeforeEach` counts; `GateTest`
and `ReferenceTest` have its cases, and `WorkflowTest` one more assertion. A third round gave
`document_findings`, `scan_references` and `JvmSources.__init__` one shared `FIXTURES` prefix, so
that a document of `spec/tools/` outside the fixtures is link-checked and a fixture type is no
supertype and no annotation of the repository; `FindingTest` and `ReferenceTest` have its cases,
and no entry below sits in `document_findings` or `JvmSources.__init__`. A fourth round made a
method outside a type carry no test, which left the `runner[1] is not None` fallback of
`Classifier.traits` unreachable and removed it, and kept `requirement_tests` from deriving a name
the mutation lane's top-level-class contract refuses; `ReferenceTest` and `SelectionTest` have its
cases.

Those four rounds were then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`1ce7129a5b6b7402b87c45ead8310864676a16d8`), restricted by mutant name to the functions they
changed, made **507 mutants, 501 killed, 1 timeout, 5 survived**. Four survivors are entries
already listed below, renumbered for that blob: `x_scan_references__mutmut_45` (listed as 48),
`xǁJvmSourcesǁtags_and_conditions__mutmut_28`, and `x_requirement_tests__mutmut_55` and
`__mutmut_59` (listed as 54 and 58). The fifth, `xǁPythonSourceǁis_test__mutmut_19`, asks
`part is not element`, which lets a Python class that merely stands beside a test carry a
reference; CONV-401 refuses that, and
`ReferenceTest.test_a_python_helper_beside_a_test_carries_no_reference` now asserts it. The
suite without that test leaves the mutant alive and detects it with the test, both measured on
this blob. The run's one timeout is not identified here. The two `Classifier.traits` entries
listed below disposition a fallback this change removed, so no later run can report them.

`JvmSources.tests_of` changed once more after that run: it walks the supertypes of the annotated
type only, through the new `JvmSources.ancestry`, which `lineage` still seeds from the whole
chain for `tags_and_conditions`, so a `@Verifies` on a nested type no longer counts the tests
an enclosing type inherits; `ReferenceTest` has its cases. `BuildScript.guard` then answered with
no property instead of raising `IndexError` when the `hasProperty` argument is no literal, which
leaves the guarded exclusion unconditional and the tagged test unselected;
`BuildScriptTest.test_an_exclusion_behind_a_guard_that_names_no_property` has its case.

A last change turned the reading of an assumption around. `assumed_setting` used to guess the
polarity from the characters next to the access, which read `!"true".equals(get(p))` and then
`!(Boolean.getBoolean(p))` exactly inverted, each spelling found one review later. It now asks the
new `assumed_shape` for one of the spellings CONV-403 lists — `Boolean.getBoolean(p)`,
`Boolean.parseBoolean(get(p, d))`, a comparison with a literal on either side with its
`IgnoreCase` form, and `get(p) == null` or `!= null`, each alone, negated, or joined by a
top-level `&&` — and refuses every other one with its text, so that a test whose assumption the
tool cannot read counts as not run instead of being labelled in either direction.
`GateTest.test_an_assumption_whose_spelling_is_not_read` has the refusals and
`test_what_an_assumption_requires_of_the_value` the spellings, the `IgnoreCase` folding among
them. The negation count of the `== null` branch went with the guess: no spelling can negate the
access there, because `!` does not apply to the value it yields (CONV-103 resolution 4).

Those changes were then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`5e9a881dff250552de52c55c91e3395cee5226c6`) with `tests/test_spec_trace.py` (blob
`1d8b3c08d5fcfc005dab18161fd08a953f5668f6`), restricted by mutant name to `assumed_setting`,
`assumed_shape`, `assumption_conditions` and `BuildScript.guard`, made **205 mutants, 198 killed,
0 timeouts, 7 survived**. An earlier run of the same scope left 20 survivors; 13 of them asked
what the tool makes of a comparison whose literal is not already lower case, which
`test_what_an_assumption_requires_of_the_value` now answers for both positions and both
`equals` forms, and one asked what becomes of a wrapper the list does not name, which
`test_an_assumption_whose_spelling_is_not_read` answers with `Boolean.valueOf`. Of the seven that
remain, `x_assumed_shape__mutmut_63` folds the case of a value in the `== null` branch, where no
expected value is compared, so nothing can see it. The other six are the
`xǁBuildScriptǁguard` entries listed below; the measurement of `JvmSources.ancestry`,
`lineage` and `tests_of` in the round before this one stands, and the rest of the record with it.

One more change decided where a listed spelling may stand. `assumed_setting` read one wherever its
characters stood, so `ready || other && Boolean.getBoolean(p)` was read as a requirement of the
property, which reports a test that `ready` alone can skip as run, and
`!(ready && "true".equals(get(p)) && other)` was read inverted, because the `&&` the spelling
anchors on lies inside the negated group. The new `assumption_nesting` answers how many brackets of
the condition enclose the access and whether a `||` or a conditional `?` stands at the condition's
top level, and `assumed_shape` reads a spelling only where no bracket but the one it opens itself
encloses the access; every other arrangement is refused with its text.
`GateTest.test_an_assumption_whose_spelling_is_not_read` has the refusals and the new
`test_an_assumption_a_bracket_or_a_message_still_states` the arrangements that stay read.

That change was then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`f016868d62d65a7e77260192dfcfcaee2d2233cd`) with `tests/test_spec_trace.py` (blob
`ac867b5f957ef45f12ab66bea2358a645bb4fa25`), restricted by mutant name to `assumed_setting`,
`assumed_shape`, `assumption_nesting`, `assumption_conditions` and `BuildScript.guard`, made
**262 mutants, 249 killed, 2 timeouts, 1 stopped by the memory cap, 10 survived**. The three that
do not terminate step the walk backwards or to a fixed index, so it never passes the condition,
and the one that also collects characters grows until the cap ends it. Of the ten survivors, six
are the `xǁBuildScriptǁguard` entries listed below, and `x_assumed_shape__mutmut_72` is the
`== null` entry of the round before, renumbered for this blob. The other three are of
`assumption_nesting`: `__mutmut_3` widens `<` to `<=` where the offset of a bracket closing is
compared with the first letter of the access, which is never the same character; `__mutmut_15`
lets the walk read the assumption's own closing bracket, which opens nothing, is no comma and
begins no operator; `__mutmut_8` raises to `1` the `0` that stands for no bracket at an offset,
and both lie before every access, which begins inside `assumeTrue(`. An earlier shape of the
helper, a walk that entered the brackets around the access, left eight survivors of its own; the
helper now reads the enclosure from `source.closing` without a walk and searches the condition's
collected top-level text, where a step of two can no longer see a `||` at all. Two of those
survivors asked what an assumption makes of a computed message and of a call in its condition,
and `test_an_assumption_a_bracket_or_a_message_still_states` answers both.

A later change asked where in a build script a value is supplied. `BuildScript.apply` read every
`systemProperty` of a task's configuration as an unconditional default, so the
`if (System.getProperty('hot.soak.run') == 'true') { systemProperty 'hot.soak.run', 'true' }` of
`sirix-core` gave `hot.soak.run` to every lane, and the soak test that assumes it counted as run in
a default lane although no workflow sets it. A call inside an `if` or an `else` block now records
no value, which `Module.defaults` drops, while a later unconditional call still supplies its own,
because Gradle applies a task's configuration in order;
`GateTest.test_a_default_a_branch_of_the_build_script_decides` has the cases. The search for an
enclosing block that `guard` already did moved into `BuildScript.blocks`, which both readers ask —
`guard` for the `hasProperty` of an exclusion, the property loop for any branch.

That change was then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`973496276ebc4221f76e6f8de17bc46368075b47`) with `tests/test_spec_trace.py` (blob
`cbce9194e3ba7a8f121a12918cfa12d238658109`), restricted by mutant name to `BuildScript.apply`,
`BuildScript.blocks`, `BuildScript.guard` and `property_default`, made **140 mutants, 133 killed,
0 timeouts, 7 survived**. All seven are entries listed below: `xǁBuildScriptǁapply__mutmut_6`,
whose function and number this change leaves alone, and the six of `BuildScript.guard`, which the
move renames to `BuildScript.blocks` and renumbers; their reasons are rewritten to hold for a
`systemProperty` as they did for an `excludeTags`. `guard` and `property_default` have no survivor
of their own, and no other entry below sits in these four functions.

That round left two holes in the same rule, which the next one closed. `BuildScript.blocks` was a
generator of the text before a branch's brace, and the property loop asked `any()` of it, so a
Groovy `} else{` yielded `''` and counted as no branch at all; `Module.defaults` dropped a `None`
instead of the key, so a branch could not undecide a value that the root script's `subprojects`
block or the standard `test` task had already supplied. The helper is now `BuildScript.block`,
which answers with the first enclosing block or with `None`, so the property loop asks whether
there is one rather than what it says, and `defaults` removes the key a later configuration leaves
undecided, while a later unconditional call supplies it again.
`GateTest.test_a_default_a_branch_of_the_build_script_decides` has the `else{` spelling and
`test_a_branch_undecides_a_default_another_configuration_set` the two configurations.

Those changes were then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`2778ccee75142647f3a7076ddee79fa027fa7f40`) with `tests/test_spec_trace.py` (blob
`2b3a7b3745363515a5812c4c571ebeb4c4a380e6`), restricted by mutant name to `BuildScript.apply`,
`BuildScript.block`, `BuildScript.guard` and `Module.defaults`, made **122 mutants, 114 killed,
0 timeouts, 8 survived**. Seven are the entries listed below, whose `BuildScript.blocks` rows this
change renames to `BuildScript.block` with the brace they now name; their numbers and reasons
stand. The eighth, `xǁBuildScriptǁguard__mutmut_10`, writes `XXXX` for the `''` that stands in for
a branch the guard does not find, and `quoted` reads no literal out of either, because neither
holds a quote. `Module.defaults` has no survivor of its own.

Both of those rounds marked an undecided property by dropping its key, and an absent key is how a
property nobody sets looks, so every condition that wants the property absent held for one the
build leaves open: `assumeTrue(System.getProperty(p) == null)` and a `@DisabledIfSystemProperty`
on the same property counted as run in a default lane although a branch of the build script may
set it. `BuildScript.apply` now records `UNDECIDED` for a call in a branch and for a value the
build computes, `Module.defaults` keeps the key, and `Condition.holds` answers `False` for an
undecided value before any shape of a condition reads it, so unknown counts as not run in either
direction, while a later unconditional call and the lane's own `-D` decide the value again.
`GateTest.test_an_undecided_default_decides_no_condition` has its cases.

That change was then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`eaefbfc2b4984980f291e66b22d5aa588109492b`) with `tests/test_spec_trace.py` (blob
`74d0509a0118bea8eaf3786a62f6def656d36984`), restricted by mutant name to `BuildScript.apply`,
`Module.defaults` and `Condition.holds`, made **106 mutants, 105 killed, 0 timeouts, 1 survived**.
The survivor is `xǁBuildScriptǁapply__mutmut_6`, the entry listed below, whose line, number and
reason this change leaves alone. `Module.defaults` and `Condition.holds` have no survivor of their
own, and the measurement of `BuildScript.block` and `BuildScript.guard` in the round before this
one stands, because neither of them changed.

A form of task configuration that this repository's own build uses was read as none at all.
`find_configurations` looked for a bare word before the brace, so nothing inside a
`tasks.withType(Test).configureEach` block was read, and the properties it supplies — the root
script's `sirix.counts.workDiag` for every module, `sirix.projectVersion` in `sirix-rest-api` —
were missing rather than undecided, which is how a property nobody sets looks, so a condition
that wants one of them absent held. `CONFIGURATION` now matches a `configureEach` on `tasks` too,
and the new `BuildScript.configure_each` reads a `withType(Test)` one like a `test` block, for
every test task of the script; any other chain that can reach a test task is beyond the reading,
so what it supplies is undecided and a selection filter in it sets `TestTask.selection_undecided`,
which `Module.selects` refuses. A `configureEach` of another task type or of another container
configures no test, as `configurations.matching { … }.configureEach` in `sirix-query` does not.
`GateTest.test_every_test_task_takes_a_configure_each_of_its_type`,
`test_a_configure_each_the_tool_cannot_resolve` and
`test_a_configure_each_that_reaches_no_test_task` have its cases.

That change was then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`c0a98c88b47f5ff9ba6dba54338a1bd21ee8db9f`) with `tests/test_spec_trace.py` (blob
`114222743c6881006588f6b890920e7660fd194d`), restricted by mutant name to
`BuildScript.find_configurations`, `BuildScript.configure`, `BuildScript.configure_each`,
`BuildScript.apply`, `Module.defaults` and `Module.selects`, made **234 mutants, 233 killed,
0 timeouts, 1 survived**. The survivor is `xǁBuildScriptǁapply__mutmut_6`, the entry listed below,
whose line, number and reason this change leaves alone; the other five functions have no survivor
of their own. An earlier run of the same scope left three more, all of the one line that reads the
selection of a block beyond the reading: two asked what it makes of an `include`, an `exclude` and
an `includeTags`, where only two of the five filters were asserted, and
`test_a_configure_each_the_tool_cannot_resolve` now asserts every one of them with a filter that
selects the test where it is read; the third took the accumulating `|=` of the flag for a plain
assignment, and the line is now an `if` that sets it, which no second block can take back.

One more reading took the first literal of a call for what the call names, wherever that literal
stood. `property_default` read the
`.each { k -> systemProperty k, System.getProperty(k, "false") }` that forwards `sirix-core`'s
three structural-column switches as a property named `false`: the three stayed absent, which is
how a property nobody sets looks, so a test assuming one of them absent read as running although
every fork of that task sets it, while a key no JVM holds stood undecided. `property_default` and
the `excludeTags` reader now take the literal-start test that `values` already applied to the four
other selection filters, which `LITERAL_FIRST` holds once for all three. The computed names stay
unseen, as CONV-403's Gap/note now says.
`GateTest.test_a_system_property_whose_name_the_build_computes` and
`BuildScriptTest.test_a_tag_whose_name_the_build_computes` have its cases.

That change was then measured: a scoped mutmut 3.8.1 run against `spec_trace.py` (blob
`9b9ed8415730cbcd7eb2547d32a30060ac76c11f`) with `tests/test_spec_trace.py` (blob
`bd3b618fb33b0a89c7a047c7728aeeff3509fa42`), restricted by mutant name to `property_default` and
`BuildScript.apply`, made **111 mutants, 110 killed, 0 timeouts, 1 survived**. The survivor is
`xǁBuildScriptǁapply__mutmut_6`, the entry listed below, whose line, number and reason this change
leaves alone; `property_default` has no survivor of its own. Only the docstring of
`property_default` changed after that measurement, and mutmut makes no mutant of a triple-quoted
string (3.8.1, `mutmut/mutation/mutators.py`, `operator_string` returns without one for a string
that starts with three quotes), so the blob above stays the measured revision and the result stands.

Reproduce: copy `spec_trace.py` and `tests/` into a scratch project whose `setup.cfg` reads

```ini
[mutmut]
source_paths = spec_trace.py
pytest_add_cli_args_test_selection = tests/
also_copy =
    tests/
pytest_add_cli_args =
    -k
    not WorkflowTest and not code_owners and not ProgramTest
```

In the copy, let `trace_fixture.py` import `spec_trace` by name, so that the instrumented module is
the one under test, and in the property tests use 40 examples and suppress Hypothesis' health
checks, which refuse mutmut's changed executor. `SelectionTest` reads `pr_mutation.py` through
`PR_MUTATION`, two directories above `spec_trace.py`, so put a copy of it there for the scratch
project and for mutmut's `mutants/` copy beside it. Run the run inside a memory-capped scope, never
unbounded, because mutants of the lexer loop forever while they append to a list:

```bash
systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0 -p OOMPolicy=continue \
  nice -n 19 mutmut run --max-children 6
```

The deselected tests read this repository's own files, which the scratch project does not hold, or
start the tool as a program, which mutmut's instrumented copy cannot be.

## Rounds: what the survivors asked

The first run was stopped at 3,393 of 4,378 mutants with 616 survivors, the second ended with 404,
the third with 310, the fourth with 259, and the last judgement leaves 233. What they led to:

- **Behaviour now asserted.** Among others: a malformed heading or a companion document does not
  hide what follows it; a requirement ends at any heading of its depth and keeps its last line; an
  empty comment, a comment directly before code and a string that ends in a backslash do not
  swallow code; a matrix `include` extends a fitting job and otherwise starts its own; `runs-on` and
  `env` take matrix values; tags and paths of several blocks add up; a task held in a variable can
  be configured through it; an exclusion behind a project property stays conditional when other
  blocks follow; a type's own and inherited tests are judged together, in one file or in two; a
  method answers for itself only; annotations and touched requirements never replace the report.
- **Removed as having no observable effect** (CONV-103 resolution 4): a build invocation that the
  selection of tests assembled and only its operating system was read; a guard its only caller had
  already applied; a branch for Python methods that the general case covers; a second replacement
  character in the lexer; and the removal of `*` from headings that the next expression removes.

No mutation round found a wrong verdict of the tool; the property tests found one, a nested requirement read
as part of the one above it, which is fixed and asserted.

## Timeouts and mutants stopped by the memory cap: 24

Each turns a loop's progress into a step that never reaches the end, so the program does not
terminate; those that also collect results grow until the cap ends them.

- Timeout: `x_skip_string__mutmut_18`, `x_skip_string__mutmut_38`, `x_skip_template__mutmut_33`, `xǁJvmSourceǁtype_body__mutmut_18`, `xǁJvmSourceǁtype_body__mutmut_19`, `xǁJvmSourceǁannotation_at__mutmut_1`, `xǁJvmSourceǁannotation_at__mutmut_5`, `xǁJvmSourceǁannotation_at__mutmut_6`, `xǁJvmSourceǁattach_annotations__mutmut_7`, `xǁJvmSourceǁannotation_run__mutmut_7`, `xǁPythonSourceǁadd__mutmut_24`, `xǁBuildScriptǁstatement_end__mutmut_15`, `xǁBuildScriptǁstatement_end__mutmut_16`, `x_read_lanes__mutmut_16`, `xǁJvmSourcesǁannotations__mutmut_8`.
- Memory cap: `x_skip_string__mutmut_17`, `x_skip_lexeme__mutmut_5`, `x_skip_lexeme__mutmut_7`, `x_skip_lexeme__mutmut_10`, `x_skip_lexeme__mutmut_18`, `x_skip_lexeme__mutmut_20`, `x_skip_lexeme__mutmut_29`, `x_lex__mutmut_9`, `x_lex__mutmut_16`.

One mutant is killed or not by chance: `xǁModuleǁclosure__mutmut_7` turns `continue` into `break` in a
walk over a set of tasks, so what it loses depends on Python's hash seed. With seeds 0 to 7,
`BuildScriptTest` failed for four and passed for four.

## Survivors: 231

The run measured 233. The two `assumption_conditions` entries that stood here are gone: the
closed-list round above made a refused assumption answer with `source.plain[start:end]`, which the
tests read, so a `None` passed for either bound now shows and the scoped run of that round reports
neither mutant. A reason that names a mutant no run reports is worse than no entry.

### Help text and messages: 53

The mutant changes only the wording, letter case or separator of a help text, an error message or a line of the report. Each test asserts the parts a reader acts on (file, line, rule, ID, cause), not the whole sentence.

| Mutant | Original | Mutated |
|---|---|---|
| `x_git__mutmut_22` | `raise TraceError(f"git {' '.join(arguments)} failed: "` | `raise TraceError(f"git {'XX XX'.join(arguments)} failed: "` |
| `x_read_specification__mutmut_46` | `raise TraceError('no chapter of spec/ holds a requirement')` | `raise TraceError('XXno chapter of spec/ holds a requirementXX')` |
| `x_read_workflow__mutmut_4` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'the workflow')` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, None)` |
| `x_read_workflow__mutmut_14` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'the workflow')` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'XXthe workflowXX')` |
| `x_read_workflow__mutmut_15` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'the workflow')` | `document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'THE WORKFLOW')` |
| `x_read_workflow__mutmut_19` | `jobs = mapping_of(document.get('jobs'), path, 'jobs')` | `jobs = mapping_of(document.get('jobs'), path, None)` |
| `x_read_workflow__mutmut_26` | `jobs = mapping_of(document.get('jobs'), path, 'jobs')` | `jobs = mapping_of(document.get('jobs'), path, 'XXjobsXX')` |
| `x_read_workflow__mutmut_27` | `jobs = mapping_of(document.get('jobs'), path, 'jobs')` | `jobs = mapping_of(document.get('jobs'), path, 'JOBS')` |
| `x_read_workflow__mutmut_34` | `return ({name: mapping_of(job, path, f'job {name}') for name, job in jobs.items()},` | `return ({name: mapping_of(job, path, None) for name, job in jobs.items()},` |
| `x_describe_partial__mutmut_2` | `return '; '.join(f"{test['name']}: {test['class']}: {test['reason']}" for test in record['tests'])` | `return 'XX; XX'.join(f"{test['name']}: {test['class']}: {test['reason']}" for test in record['tests'])` |
| `x_format_report__mutmut_74` | `text += '\n## Requirements this change touches\n\n'` | `text += 'XX\n## Requirements this change touches\n\nXX'` |
| `x_format_report__mutmut_75` | `text += '\n## Requirements this change touches\n\n'` | `text += '\n## requirements this change touches\n\n'` |
| `x_format_report__mutmut_76` | `text += '\n## Requirements this change touches\n\n'` | `text += '\n## REQUIREMENTS THIS CHANGE TOUCHES\n\n'` |
| `x_format_report__mutmut_105` | `f"{record['coverage']})</summary>", '',` | `f"{record['coverage']})</summary>", 'XXXX',` |
| `x_format_report__mutmut_107` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` | `*('XX- XX' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` |
| `x_format_report__mutmut_115` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), 'XXXX',` |
| `x_format_report__mutmut_118` | `record['text'], '', '</details>', '', ''])` | `record['text'], 'XXXX', '</details>', '', ''])` |
| `x_format_report__mutmut_119` | `record['text'], '', '</details>', '', ''])` | `record['text'], '', 'XX</details>XX', '', ''])` |
| `x_format_report__mutmut_121` | `record['text'], '', '</details>', '', ''])` | `record['text'], '', '</details>', 'XXXX', ''])` |
| `x_format_report__mutmut_135` | `'report.md in the job artifact holds all of them.\n')` | `'XXreport.md in the job artifact holds all of them.\nXX')` |
| `x_format_report__mutmut_136` | `'report.md in the job artifact holds all of them.\n')` | `'REPORT.MD IN THE JOB ARTIFACT HOLDS ALL OF THEM.\n')` |
| `x_select__mutmut_21` | `print(f"{name}: {', '.join(tests)}")` | `print(f"{name}: {'XX, XX'.join(tests)}")` |
| `x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=__doc__,` | `parser = argparse.ArgumentParser(description=None,` |
| `x_main__mutmut_4` | `parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)` | `parser = argparse.ArgumentParser(formatter_class=argparse.RawDescriptionHelpFormatter)` |
| `x_main__mutmut_5` | `formatter_class=argparse.RawDescriptionHelpFormatter)` | `)` |
| `x_main__mutmut_16` | `checking = commands.add_parser('check', help='report the traceability of the specification')` | `checking = commands.add_parser('check', help=None)` |
| `x_main__mutmut_18` | `checking = commands.add_parser('check', help='report the traceability of the specification')` | `checking = commands.add_parser('check', )` |
| `x_main__mutmut_21` | `checking = commands.add_parser('check', help='report the traceability of the specification')` | `checking = commands.add_parser('check', help='XXreport the traceability of the specificationXX')` |
| `x_main__mutmut_22` | `checking = commands.add_parser('check', help='report the traceability of the specification')` | `checking = commands.add_parser('check', help='REPORT THE TRACEABILITY OF THE SPECIFICATION')` |
| `x_main__mutmut_24` | `checking.add_argument('--base-sha', help='judge the change since this full commit ID')` | `checking.add_argument('--base-sha', help=None)` |
| `x_main__mutmut_26` | `checking.add_argument('--base-sha', help='judge the change since this full commit ID')` | `checking.add_argument('--base-sha', )` |
| `x_main__mutmut_29` | `checking.add_argument('--base-sha', help='judge the change since this full commit ID')` | `checking.add_argument('--base-sha', help='XXjudge the change since this full commit IDXX')` |
| `x_main__mutmut_30` | `checking.add_argument('--base-sha', help='judge the change since this full commit ID')` | `checking.add_argument('--base-sha', help='judge the change since this full commit id')` |
| `x_main__mutmut_31` | `checking.add_argument('--base-sha', help='judge the change since this full commit ID')` | `checking.add_argument('--base-sha', help='JUDGE THE CHANGE SINCE THIS FULL COMMIT ID')` |
| `x_main__mutmut_34` | `help='also fail on an unmapped MUST without a waiver')` | `help=None)` |
| `x_main__mutmut_37` | `help='also fail on an unmapped MUST without a waiver')` | `)` |
| `x_main__mutmut_42` | `help='also fail on an unmapped MUST without a waiver')` | `help='XXalso fail on an unmapped MUST without a waiverXX')` |
| `x_main__mutmut_43` | `help='also fail on an unmapped MUST without a waiver')` | `help='also fail on an unmapped must without a waiver')` |
| `x_main__mutmut_44` | `help='also fail on an unmapped MUST without a waiver')` | `help='ALSO FAIL ON AN UNMAPPED MUST WITHOUT A WAIVER')` |
| `x_main__mutmut_47` | `checking.add_argument('--output', type=Path, help='directory for report.json and the summaries')` | `checking.add_argument('--output', type=Path, help=None)` |
| `x_main__mutmut_50` | `checking.add_argument('--output', type=Path, help='directory for report.json and the summaries')` | `checking.add_argument('--output', type=Path, )` |
| `x_main__mutmut_53` | `checking.add_argument('--output', type=Path, help='directory for report.json and the summaries')` | `checking.add_argument('--output', type=Path, help='XXdirectory for report.json and the summariesXX')` |
| `x_main__mutmut_54` | `checking.add_argument('--output', type=Path, help='directory for report.json and the summaries')` | `checking.add_argument('--output', type=Path, help='DIRECTORY FOR REPORT.JSON AND THE SUMMARIES')` |
| `x_main__mutmut_57` | `checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')` | `checking.add_argument('--annotate', action='store_true', help=None)` |
| `x_main__mutmut_60` | `checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')` | `checking.add_argument('--annotate', action='store_true', )` |
| `x_main__mutmut_65` | `checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')` | `checking.add_argument('--annotate', action='store_true', help='XXprint GitHub annotationsXX')` |
| `x_main__mutmut_66` | `checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')` | `checking.add_argument('--annotate', action='store_true', help='print github annotations')` |
| `x_main__mutmut_67` | `checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')` | `checking.add_argument('--annotate', action='store_true', help='PRINT GITHUB ANNOTATIONS')` |
| `x_main__mutmut_70` | `selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')` | `selecting = commands.add_parser('select', help=None)` |
| `x_main__mutmut_72` | `selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')` | `selecting = commands.add_parser('select', )` |
| `x_main__mutmut_75` | `selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')` | `selecting = commands.add_parser('select', help='XXderive tests for the PR mutation laneXX')` |
| `x_main__mutmut_76` | `selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')` | `selecting = commands.add_parser('select', help='derive tests for the pr mutation lane')` |
| `x_main__mutmut_77` | `selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')` | `selecting = commands.add_parser('select', help='DERIVE TESTS FOR THE PR MUTATION LANE')` |

### Shape of the JSON files: 12

The mutant changes only the indentation of a JSON file; its readers parse it.

| Mutant | Original | Mutated |
|---|---|---|
| `x_check__mutmut_27` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding=None)` |
| `x_check__mutmut_29` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', )` |
| `x_check__mutmut_35` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, indent=None) + '\n', encoding='utf-8')` |
| `x_check__mutmut_37` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, ) + '\n', encoding='utf-8')` |
| `x_check__mutmut_38` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, indent=3) + '\n', encoding='utf-8')` |
| `x_check__mutmut_41` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')` | `(output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='UTF-8')` |
| `x_select__mutmut_7` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding=None)` |
| `x_select__mutmut_9` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, indent=2) + '\n', )` |
| `x_select__mutmut_12` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, indent=None) + '\n', encoding='utf-8')` |
| `x_select__mutmut_14` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, ) + '\n', encoding='utf-8')` |
| `x_select__mutmut_15` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, indent=3) + '\n', encoding='utf-8')` |
| `x_select__mutmut_18` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')` | `output.write_text(json.dumps(selected, indent=2) + '\n', encoding='UTF-8')` |

### Text encodings: 16

`None`, `UTF-8` and an omitted encoding all mean UTF-8 on the platforms the tool runs on, and the error handler of a decode is reached only by bytes that are not UTF-8.

| Mutant | Original | Mutated |
|---|---|---|
| `x_git__mutmut_26` | `+ completed.stderr.decode('utf-8', 'replace').strip())` | `+ completed.stderr.decode('utf-8', ).strip())` |
| `x_git__mutmut_28` | `+ completed.stderr.decode('utf-8', 'replace').strip())` | `+ completed.stderr.decode('UTF-8', 'replace').strip())` |
| `x_git__mutmut_29` | `+ completed.stderr.decode('utf-8', 'replace').strip())` | `+ completed.stderr.decode('utf-8', 'XXreplaceXX').strip())` |
| `x_git__mutmut_30` | `+ completed.stderr.decode('utf-8', 'replace').strip())` | `+ completed.stderr.decode('utf-8', 'REPLACE').strip())` |
| `x_git__mutmut_34` | `return completed.stdout.decode('utf-8', 'surrogateescape')` | `return completed.stdout.decode('utf-8', )` |
| `x_git__mutmut_36` | `return completed.stdout.decode('utf-8', 'surrogateescape')` | `return completed.stdout.decode('UTF-8', 'surrogateescape')` |
| `x_git__mutmut_37` | `return completed.stdout.decode('utf-8', 'surrogateescape')` | `return completed.stdout.decode('utf-8', 'XXsurrogateescapeXX')` |
| `x_git__mutmut_38` | `return completed.stdout.decode('utf-8', 'surrogateescape')` | `return completed.stdout.decode('utf-8', 'SURROGATEESCAPE')` |
| `xǁRepositoryǁread__mutmut_3` | `self.texts[path] = (self.root / path).read_text(encoding='utf-8')` | `self.texts[path] = (self.root / path).read_text(encoding=None)` |
| `xǁRepositoryǁread__mutmut_6` | `self.texts[path] = (self.root / path).read_text(encoding='utf-8')` | `self.texts[path] = (self.root / path).read_text(encoding='UTF-8')` |
| `x_check__mutmut_43` | `(output / 'report.md').write_text(format_report(report), encoding='utf-8')` | `(output / 'report.md').write_text(format_report(report), encoding=None)` |
| `x_check__mutmut_45` | `(output / 'report.md').write_text(format_report(report), encoding='utf-8')` | `(output / 'report.md').write_text(format_report(report), )` |
| `x_check__mutmut_51` | `(output / 'report.md').write_text(format_report(report), encoding='utf-8')` | `(output / 'report.md').write_text(format_report(report), encoding='UTF-8')` |
| `x_check__mutmut_53` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding='utf-8')` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding=None)` |
| `x_check__mutmut_55` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding='utf-8')` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), )` |
| `x_check__mutmut_64` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding='utf-8')` | `(output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding='UTF-8')` |

### Git arguments that guard against an option-like value: 10

A base is a full hexadecimal commit ID before Git sees it, and the paths follow a revision, so no value can be read as an option or as a revision. The guards stay as defence in depth. `check=None` and an omitted `check` mean `False`.

| Mutant | Original | Mutated |
|---|---|---|
| `x_git__mutmut_4` | `capture_output=True, check=False)` | `capture_output=True, check=None)` |
| `x_git__mutmut_7` | `capture_output=True, check=False)` | `capture_output=True, )` |
| `x_merge_base__mutmut_11` | `return git(root, 'merge-base', '--end-of-options', base, 'HEAD').strip()` | `return git(root, 'merge-base', base, 'HEAD').strip()` |
| `xǁRepositoryǁread_at__mutmut_11` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, '--', path):` | `if not git(self.root, 'ls-tree', '--end-of-options', commit, '--', path):` |
| `xǁRepositoryǁread_at__mutmut_12` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, '--', path):` | `if not git(self.root, 'ls-tree', '--name-only', commit, '--', path):` |
| `xǁRepositoryǁread_at__mutmut_14` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, '--', path):` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, path):` |
| `xǁRepositoryǁread_at__mutmut_22` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, '--', path):` | `if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, 'XX--XX', path):` |
| `xǁRepositoryǁread_at__mutmut_29` | `return git(self.root, 'show', '--end-of-options', f'{commit}:{path}')` | `return git(self.root, 'show', f'{commit}:{path}')` |
| `xǁRepositoryǁchanged__mutmut_13` | `'--end-of-options', commit, '--'), *self.untracked])` | `commit, '--'), *self.untracked])` |
| `xǁRepositoryǁchanged__mutmut_15` | `'--end-of-options', commit, '--'), *self.untracked])` | `'--end-of-options', commit, ), *self.untracked])` |

### Absent values: 44

The value that stands in for an absent field, argument or file is replaced by another one that matches no ID, name, pattern or setting either, so the same thing is found: nothing.

| Mutant | Original | Mutated |
|---|---|---|
| `xǁRepositoryǁ__init____mutmut_32` | `self.directories = {''}` | `self.directories = {'XXXX'}` |
| `xǁRequirementǁcode_paths__mutmut_8` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', '')))` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', None)))` |
| `xǁRequirementǁcode_paths__mutmut_10` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', '')))` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', )))` |
| `xǁRequirementǁcode_paths__mutmut_14` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', '')))` | `links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', 'XXXX')))` |
| `x_link_problems__mutmut_22` | `` for target in LINK.findall(re.sub(r'(`+).+?\1', '', line))) `` | `` for target in LINK.findall(re.sub(r'(`+).+?\1', 'XXXX', line))) `` |
| `x_decorator_name__mutmut_8` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', '')` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', None)` |
| `x_decorator_name__mutmut_11` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', '')` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', )` |
| `x_decorator_name__mutmut_14` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', '')` | `return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', 'XXXX')` |
| `xǁBuildScriptǁfind_tasks__mutmut_21` | `text = re.sub(r'\$\{[^}]*\}\|\$\w+', '*', name[1] or name[2] or '')` | `text = re.sub(r'\$\{[^}]*\}\|\$\w+', '*', name[1] or name[2] or 'XXXX')` |
| `x_read_build_script__mutmut_6` | `return BuildScript(repository.read(path) if path in repository.files else '')` | `return BuildScript(repository.read(path) if path in repository.files else 'XXXX')` |
| `x_read_modules__mutmut_15` | `if 'settings.gradle' in repository.files else '')` | `if 'settings.gradle' in repository.files else 'XXXX')` |
| `x_runs_by_default__mutmut_4` | `triggers = dict.fromkeys(triggers, '')` | `triggers = dict.fromkeys(triggers, None)` |
| `x_runs_by_default__mutmut_6` | `triggers = dict.fromkeys(triggers, '')` | `triggers = dict.fromkeys(triggers, )` |
| `x_runs_by_default__mutmut_7` | `triggers = dict.fromkeys(triggers, '')` | `triggers = dict.fromkeys(triggers, 'XXXX')` |
| `x_allows_default_events__mutmut_9` | `events = re.findall(r"github\.event_name\s*==\s*'(\w+)'", condition or '')` | `events = re.findall(r"github\.event_name\s*==\s*'(\w+)'", condition or 'XXXX')` |
| `x_substitute__mutmut_22` | `return current if path and isinstance(current, str) else ''` | `return current if path and isinstance(current, str) else 'XXXX'` |
| `x_parse_gradle__mutmut_41` | `run.excluded.append(task_path(next(arguments, '')))` | `run.excluded.append(task_path(next(arguments, None)))` |
| `x_parse_gradle__mutmut_43` | `run.excluded.append(task_path(next(arguments, '')))` | `run.excluded.append(task_path(next(arguments, )))` |
| `x_parse_gradle__mutmut_44` | `run.excluded.append(task_path(next(arguments, '')))` | `run.excluded.append(task_path(next(arguments, 'XXXX')))` |
| `x_parse_gradle__mutmut_50` | `run.tests.append(next(arguments, ''))` | `run.tests.append(next(arguments, None))` |
| `x_parse_gradle__mutmut_52` | `run.tests.append(next(arguments, ''))` | `run.tests.append(next(arguments, ))` |
| `x_parse_gradle__mutmut_53` | `run.tests.append(next(arguments, ''))` | `run.tests.append(next(arguments, 'XXXX'))` |
| `x_read_step__mutmut_8` | `runner = substitute(str(job.get('runs-on', '')), combination)` | `runner = substitute(str(job.get('runs-on', None)), combination)` |
| `x_read_step__mutmut_10` | `runner = substitute(str(job.get('runs-on', '')), combination)` | `runner = substitute(str(job.get('runs-on', )), combination)` |
| `x_read_step__mutmut_13` | `runner = substitute(str(job.get('runs-on', '')), combination)` | `runner = substitute(str(job.get('runs-on', 'XXXX')), combination)` |
| `x_read_step__mutmut_39` | `for command in shell_commands(substitute(step.get('run', ''), combination), path):` | `for command in shell_commands(substitute(step.get('run', None), combination), path):` |
| `x_read_step__mutmut_41` | `for command in shell_commands(substitute(step.get('run', ''), combination), path):` | `for command in shell_commands(substitute(step.get('run', ), combination), path):` |
| `x_read_step__mutmut_44` | `for command in shell_commands(substitute(step.get('run', ''), combination), path):` | `for command in shell_commands(substitute(step.get('run', 'XXXX'), combination), path):` |
| `x_annotation_condition__mutmut_3` | `name, arguments = annotation.name, annotation.arguments or ''` | `name, arguments = annotation.name, annotation.arguments or 'XXXX'` |
| `xǁJvmSourcesǁtags_and_conditions__mutmut_28` | `tags.update(re.findall(STRING, annotation.arguments or ''))` | `tags.update(re.findall(STRING, annotation.arguments or 'XXXX'))` |
| `xǁJvmSourcesǁadds_condition__mutmut_8` | `for name in re.findall(r'([\w$]+)(?:\.class\b\|::class\b)', annotation.arguments or ''):` | `for name in re.findall(r'([\w$]+)(?:\.class\b\|::class\b)', annotation.arguments or 'XXXX'):` |
| `xǁClassifierǁtraits__mutmut_34` | `name = runner[0].binary_name(runner[1]) if runner[1] is not None else ''` | `name = runner[0].binary_name(runner[1]) if runner[1] is not None else 'XXXX'` |
| `xǁClassifierǁrefusal__mutmut_5` | `return ''` | `return 'XXXX'` |
| `x_parse_waivers__mutmut_17` | `return Waivers(), [('', 'needs exactly the keys schema, backlog and waivers')]` | `return Waivers(), [('XXXX', 'needs exactly the keys schema, backlog and waivers')]` |
| `x_parse_waivers__mutmut_31` | `problems.append(('', 'schema must be 1'))` | `problems.append(('XXXX', 'schema must be 1'))` |
| `x_parse_waivers__mutmut_42` | `problems.append(('', 'backlog must be open or closed'))` | `problems.append(('XXXX', 'backlog must be open or closed'))` |
| `x_parse_waivers__mutmut_54` | `return waivers, problems + [('', 'waivers must be a list')]` | `return waivers, problems + [('XXXX', 'waivers must be a list')]` |
| `x_parse_waivers__mutmut_67` | `problems.append(('', f'an entry needs exactly the fields id and issue: {entry!r}'))` | `problems.append(('XXXX', f'an entry needs exactly the fields id and issue: {entry!r}'))` |
| `x_waiver_findings__mutmut_29` | `offset = text.find(name) if name else 0` | `offset = text.find(name) if (name) or True else 0` |
| `x_waiver_findings__mutmut_31` | `offset = text.find(name) if name else 0` | `offset = text.rfind(name) if name else 0` |
| `x_waiver_findings__mutmut_32` | `offset = text.find(name) if name else 0` | `offset = text.find(name) if name else 1` |
| `x_waiver_findings__mutmut_49` | `return Defect(WAIVERS_FILE, line_of(text, max(offset, 0)), rule, message)` | `return Defect(WAIVERS_FILE, line_of(text, max(offset, 1)), rule, message)` |
| `x_edited_requirements__mutmut_13` | `former = parse_chapter(path, repository.read_at(commit, path) or '')[0]` | `former = parse_chapter(path, repository.read_at(commit, path) or 'XXXX')[0]` |
| `x_requirement_tests__mutmut_58` | `tests = sorted({Candidate(mapping.source.binary_name(mapping.element), '').top_level` | `tests = sorted({Candidate(mapping.source.binary_name(mapping.element), 'XXXX').top_level` |

### Character sets that also hold an X: 13

`strip`, `in` and `punctuation_chars` take a set of characters. The mutated set also holds `X`, which does not occur at that place in a source, a table or a command this tool reads.

| Mutant | Original | Mutated |
|---|---|---|
| `x_parse_chapter__mutmut_54` | `fields, body = split_fields('\n'.join(lines[number:end - 1]).strip('\n'))` | `fields, body = split_fields('\n'.join(lines[number:end - 1]).strip('XX\nXX'))` |
| `x_table_rows__mutmut_21` | `yield number, [cell.strip() for cell in line.strip().strip('\|').split('\|')]` | `yield number, [cell.strip() for cell in line.strip().strip('XX\|XX').split('\|')]` |
| `x_pairs__mutmut_9` | `if match[0] in '({[':` | `if match[0] in 'XX({[XX':` |
| `xǁJvmSourceǁfind_types__mutmut_13` | `` name = self.text[match.start(1):match.end(1)].strip('`') `` | `` name = self.text[match.start(1):match.end(1)].strip('XX`XX') `` |
| `xǁJvmSourceǁtype_body__mutmut_6` | `if character in '([':` | `if character in 'XX([XX':` |
| `xǁJvmSourceǁtype_body__mutmut_10` | `elif character in ';}' or (self.kotlin and character == '\n'` | `elif character in 'XX;}XX' or (self.kotlin and character == '\n'` |
| `xǁJvmSourceǁname_at__mutmut_6` | `` return self.text[match.start(1):match.end(1)].strip('`') `` | `` return self.text[match.start(1):match.end(1)].strip('XX`XX') `` |
| `xǁBuildScriptǁstatement_end__mutmut_4` | `if character in '({[':` | `if character in 'XX({[XX':` |
| `x_split_commands__mutmut_9` | `lexer = shlex.shlex(line, posix=True, punctuation_chars=';&\|')` | `lexer = shlex.shlex(line, posix=True, punctuation_chars='XX;&\|XX')` |
| `x_split_commands__mutmut_26` | `groups = itertools.groupby(tokens, key=lambda token: bool(token) and set(token) <= set(';&\|'))` | `groups = itertools.groupby(tokens, key=lambda token: bool(token) and set(token) <= set('XX;&\|XX'))` |
| `x_task_path__mutmut_8` | `return module.strip(':') if separator else None, task` | `return module.strip('XX:XX') if separator else None, task` |
| `x_github_annotation__mutmut_16` | `return (f"::error file={escape(defect['file'], '%:,' + chr(13) + chr(10))},"` | `return (f"::error file={escape(defect['file'], 'XX%:,XX' + chr(13) + chr(10))},"` |
| `x_github_annotation__mutmut_33` | `+ escape(defect['message'], '%' + chr(13) + chr(10)))` | `+ escape(defect['message'], 'XX%XX' + chr(13) + chr(10)))` |

### Bounds: 33

Each reason stands beside its mutant.

| Mutant | Original | Mutated | Reason |
|---|---|---|---|
| `x_line_of__mutmut_3` | `return text.count('\n', 0, offset) + 1` | `return text.count('\n', None, offset) + 1` | `None` as the start of `count` is 0. |
| `x_first_word__mutmut_6` | `return re.split(r'[\s,;.(]', value.strip(), maxsplit=1)[0]` | `return re.split(r'[\s,;.(]', value.strip(), )[0]` | Only the first part of the split is read. |
| `x_first_word__mutmut_9` | `return re.split(r'[\s,;.(]', value.strip(), maxsplit=1)[0]` | `return re.split(r'[\s,;.(]', value.strip(), maxsplit=2)[0]` | Only the first part of the split is read. |
| `x_parse_chapter__mutmut_46` | `if depth <= level or REQUIREMENT_LIKE.match(other_title)), len(lines) + 1)` | `if depth <= level or REQUIREMENT_LIKE.match(other_title)), len(lines) + 2)` | The end of the last requirement is cut to the end of the file by the slice. |
| `x_skip_template__mutmut_3` | `while index < len(text):` | `while index <= len(text):` | At the end of the text no lexeme and no brace is left to read. |
| `x_skip_lexeme__mutmut_12` | `return len(text) if end < 0 else end` | `return len(text) if end <= 0 else end` | The search starts inside the comment, so its result is never 0. |
| `x_skip_lexeme__mutmut_13` | `return len(text) if end < 0 else end` | `return len(text) if end < 1 else end` | The search starts inside the comment, so its result is never 0. |
| `x_skip_lexeme__mutmut_27` | `return len(text) if end < 0 else end + 2` | `return len(text) if end <= 0 else end + 2` | The search starts inside the comment, so its result is never 0. |
| `x_skip_lexeme__mutmut_28` | `return len(text) if end < 0 else end + 2` | `return len(text) if end < 1 else end + 2` | The search starts inside the comment, so its result is never 0. |
| `x_lex__mutmut_44` | `closed = len(body) >= 2 * size and body.endswith(opening)` | `closed = len(body) > 2 * size and body.endswith(opening)` | Whether an empty literal keeps its closing quote in `code` is not read: the contents of literals are read from `plain`. |
| `x_lex__mutmut_45` | `closed = len(body) >= 2 * size and body.endswith(opening)` | `closed = len(body) >= 2 / size and body.endswith(opening)` | Whether an empty literal keeps its closing quote in `code` is not read: the contents of literals are read from `plain`. |
| `x_lex__mutmut_46` | `closed = len(body) >= 2 * size and body.endswith(opening)` | `closed = len(body) >= 3 * size and body.endswith(opening)` | Whether an empty literal keeps its closing quote in `code` is not read: the contents of literals are read from `plain`. |
| `xǁJvmSourceǁtype_body__mutmut_1` | `while index < len(self.code):` | `while index <= len(self.code):` | At the end of the code there is no body left to find. |
| `xǁJvmSourceǁenclosing__mutmut_3` | `around = [element for element in self.types if element.body[0] < offset < element.body[1]]` | `around = [element for element in self.types if element.body[0] <= offset < element.body[1]]` | No declaration starts on the brace that opens or closes a type. |
| `xǁJvmSourceǁenclosing__mutmut_4` | `around = [element for element in self.types if element.body[0] < offset < element.body[1]]` | `around = [element for element in self.types if element.body[0] < offset <= element.body[1]]` | No declaration starts on the brace that opens or closes a type. |
| `xǁJvmSourceǁannotation_at__mutmut_28` | `return Annotation(match[1], self.plain[start + 1:end], index), end + 1` | `return Annotation(match[1], self.plain[start + 1:end], index), end + 2` | The skipped character is a blank or the `@` of a mark that the scan of all marks reads anyway. |
| `xǁJvmSourceǁmethod_at__mutmut_48` | `line_end = len(self.code) if line_end < 0 else line_end` | `line_end = len(self.code) if line_end <= 0 else line_end` | The line break is searched behind a parameter list, so its offset is never 0. |
| `xǁJvmSourceǁmethod_at__mutmut_49` | `line_end = len(self.code) if line_end < 0 else line_end` | `line_end = len(self.code) if line_end < 1 else line_end` | The line break is searched behind a parameter list, so its offset is never 0. |
| `xǁJvmSourceǁmethod_at__mutmut_52` | `if not body or body.start() > line_end:` | `if not body or body.start() >= line_end:` | The body starts with a brace or a semicolon, never with the line break itself. |
| `xǁReferencesǁadd_tags__mutmut_12` | `where = line + comment.count('\n', 0, match.start())` | `where = line + comment.count('\n', None, match.start())` | `None` as the start of `count` is 0. |
| `xǁReferencesǁadd_tags__mutmut_18` | `where = line + comment.count('\n', 0, match.start())` | `where = line + comment.count('\n', 1, match.start())` | A comment never begins with a line break. |
| `xǁBuildScriptǁ__init____mutmut_31` | `self.code.find('(', offset), end) + 1))` | `self.code.find('(', offset), None) + 1))` | The pattern that found the task ends in its parenthesis, so the fallback is never used. |
| `xǁBuildScriptǁ__init____mutmut_33` | `self.code.find('(', offset), end) + 1))` | `self.code.find('(', offset), ) + 1))` | The pattern that found the task ends in its parenthesis, so the fallback is never used. |
| `xǁBuildScriptǁfind_variables__mutmut_15` | `names = [name for offset, name, _ in tasks if match.end() <= offset < end]` | `names = [name for offset, name, _ in tasks if match.end() <= offset <= end]` | No task call starts where the statement ends. |
| `xǁBuildScriptǁstatement_end__mutmut_1` | `while index < len(self.code):` | `while index <= len(self.code):` | At the end of the script there is no character left to read. |
| `xǁBuildScriptǁapply__mutmut_6` | `for match in re.compile(rf'(?<![\w.]){name}\b').finditer(self.code, start, end):` | `for match in re.compile(rf'(?<![\w.]){name}\b').finditer(self.code, start, ):` | A call behind the block has an empty argument range, because its end is cut to the end of the block. |
| `xǁBuildScriptǁblock__mutmut_6` | `for match in opening.finditer(self.code, start, offset):` | `for match in opening.finditer(self.code, start, ):` | A branch that opens behind the call cannot enclose it, because its brace stands behind it too. |
| `xǁBuildScriptǁblock__mutmut_14` | `if brace < offset < self.closing.get(brace, 0):` | `if brace <= offset < self.closing.get(brace, 0):` | The call never starts on a brace. |
| `xǁBuildScriptǁblock__mutmut_15` | `if brace < offset < self.closing.get(brace, 0):` | `if brace < offset <= self.closing.get(brace, 0):` | The call never starts on a brace. |
| `xǁBuildScriptǁblock__mutmut_17` | `if brace < offset < self.closing.get(brace, 0):` | `if brace < offset < self.closing.get(brace, None):` | The fallback is read when no brace follows the branch at all, and the mutant then fails on an `if` written without a block. CONV-403 does not read such a branch, and no case asserts a class for one, because the class the tool gives it is not the one Gradle gives. |
| `xǁBuildScriptǁblock__mutmut_19` | `if brace < offset < self.closing.get(brace, 0):` | `if brace < offset < self.closing.get(brace, ):` | The fallback is read when no brace follows the branch at all, and the mutant then fails on an `if` written without a block. CONV-403 does not read such a branch, and no case asserts a class for one, because the class the tool gives it is not the one Gradle gives. |
| `xǁBuildScriptǁblock__mutmut_20` | `if brace < offset < self.closing.get(brace, 0):` | `if brace < offset < self.closing.get(brace, 1):` | The fallback is read when no brace follows the branch at all, and no call then lies between `-1` and `1`. |
| `x_format_report__mutmut_127` | `if limit is not None and size > limit:` | `if limit is not None and size >= limit:` | Differs only for a summary of exactly the limit, which is itself below what GitHub accepts. |

### Redundant narrowing: 25

Each reason stands beside its mutant.

| Mutant | Original | Mutated | Reason |
|---|---|---|---|
| `x_parse_chapter__mutmut_49` | `fields, body = split_fields('\n'.join(lines[number:end - 1]).strip('\n'))` | `fields, body = split_fields('\n'.join(lines[number:end - 1]).strip(None))` | Drops blank space around the text of a requirement, which Markdown ignores there. |
| `x_table_rows__mutmut_1` | `inside = False` | `inside = None` | Every document begins with a heading, which sets the flag before the first table row. |
| `x_table_rows__mutmut_2` | `inside = False` | `inside = True` | Every document begins with a heading, which sets the flag before the first table row. |
| `x_skip_lexeme__mutmut_32` | `` if opening == '`': `` | `` if opening == 'XX`XX': `` | A name in backquotes read as a string ends at the same backquote; it can hold neither a backslash nor a line break. |
| `x_lex__mutmut_1` | `def lex(text, templates=False):` | `def lex(text, templates=True):` | Every caller passes the argument. |
| `xǁJvmSourceǁsupertypes__mutmut_29` | `listed = re.split(r'\bwhere\b', listed)[0]` | `listed = re.split(r'XX\bwhere\bXX', listed)[0]` | A `where` clause adds the name of a type parameter, which no file declares as a type. |
| `xǁJvmSourceǁsupertypes__mutmut_30` | `listed = re.split(r'\bwhere\b', listed)[0]` | `listed = re.split(r'\bWHERE\b', listed)[0]` | A `where` clause adds the name of a type parameter, which no file declares as a type. |
| `xǁBuildScriptǁ__init____mutmut_3` | `lexed = lex(text, templates=True)` | `lexed = lex(text, templates=None)` | Without templates, a string that holds quotes inside `${...}` splits at them and exposes plain words and unpaired brackets; the words name no task or selection, and pairing ignores the brackets. |
| `xǁBuildScriptǁ__init____mutmut_5` | `lexed = lex(text, templates=True)` | `lexed = lex(text, )` | Without templates, a string that holds quotes inside `${...}` splits at them and exposes plain words and unpaired brackets; the words name no task or selection, and pairing ignores the brackets. |
| `xǁBuildScriptǁ__init____mutmut_6` | `lexed = lex(text, templates=True)` | `lexed = lex(text, templates=False)` | Without templates, a string that holds quotes inside `${...}` splits at them and exposes plain words and unpaired brackets; the words name no task or selection, and pairing ignores the brackets. |
| `xǁCandidateǁmatches__mutmut_3` | `names \|= {name.rpartition('.')[2] for name in names}` | `names = {name.rpartition('.')[2] for name in names}` | The branch runs only for a capitalized pattern, which cannot match a name that begins with a package. |
| `x_read_modules__mutmut_5` | `settings = (lex(repository.read('settings.gradle'), templates=True).plain` | `settings = (lex(repository.read('settings.gradle'), templates=None).plain` | Module names and directories in `settings.gradle` are plain literals. |
| `x_read_modules__mutmut_7` | `settings = (lex(repository.read('settings.gradle'), templates=True).plain` | `settings = (lex(repository.read('settings.gradle'), ).plain` | Module names and directories in `settings.gradle` are plain literals. |
| `x_read_modules__mutmut_11` | `settings = (lex(repository.read('settings.gradle'), templates=True).plain` | `settings = (lex(repository.read('settings.gradle'), templates=False).plain` | Module names and directories in `settings.gradle` are plain literals. |
| `x_read_modules__mutmut_55` | `for name in re.findall(r"['\"]:([\w-]+)['\"]", ' '.join(` | `for name in re.findall(r"['\"]:([\w-]+)['\"]", 'XX XX'.join(` | The words between two include statements are not read. |
| `x_matrix_combinations__mutmut_13` | `if name not in ('include', 'exclude') and isinstance(values, list)}` | `if name not in ('include', 'XXexcludeXX') and isinstance(values, list)}` | `include` or `exclude` read as one more axis repeats the same jobs with a value no command names. |
| `x_matrix_combinations__mutmut_14` | `if name not in ('include', 'exclude') and isinstance(values, list)}` | `if name not in ('include', 'EXCLUDE') and isinstance(values, list)}` | `include` or `exclude` read as one more axis repeats the same jobs with a value no command names. |
| `x_split_commands__mutmut_24` | `groups = itertools.groupby(tokens, key=lambda token: bool(token) and set(token) <= set(';&\|'))` | `groups = itertools.groupby(tokens, key=lambda token: bool(token) and set(token) < set(';&\|'))` | No operator consists of all three characters. |
| `x_parse_gradle__mutmut_74` | `elif not argument.startswith('-'):` | `elif not argument.startswith('XX-XX'):` | An option read as a task names no task of any module. |
| `xǁClassifierǁclassify_test__mutmut_23` | `for lane in sorted(self.lanes, key=lambda lane: not lane.default)` | `for lane in sorted(self.lanes, key=lambda lane: lane.default)` | Default lanes come first only so that the search can stop early; the verdict does not depend on the order. |
| `xǁClassifierǁruns_in_standard_task__mutmut_11` | `fork = Fork(module.defaults('test'), {}, 'LINUX')` | `fork = Fork(module.defaults('XXtestXX'), {}, 'LINUX')` | Every task inherits the defaults of the standard `test` task, so an unknown task has the same ones. |
| `xǁClassifierǁruns_in_standard_task__mutmut_12` | `fork = Fork(module.defaults('test'), {}, 'LINUX')` | `fork = Fork(module.defaults('TEST'), {}, 'LINUX')` | Every task inherits the defaults of the standard `test` task, so an unknown task has the same ones. |
| `x_requirement_tests__mutmut_54` | `tests = sorted({Candidate(mapping.source.binary_name(mapping.element), '').top_level` | `tests = sorted({Candidate(mapping.source.binary_name(mapping.element), None).top_level` | The method name is not part of the class name read here. |
| `xǁRequirementǁcode_paths__mutmut_22` | `if link and ':' not in link}` | `if link or ':' not in link}` | An empty target or a URL becomes a path that no changed file has. |
| `xǁRequirementǁcode_paths__mutmut_23` | `if link and ':' not in link}` | `if link and 'XX:XX' not in link}` | An empty target or a URL becomes a path that no changed file has. |

### Values nobody reads: 12

The changed value is only a key, a flag or a placeholder: the keys of an ordered set, a module name, or a position that is not read for this kind of element.

| Mutant | Original | Mutated |
|---|---|---|
| `xǁJvmSourceǁmethod_at__mutmut_77` | `return Element('method', self.name_at(name), index, body=(parameters_end, parameters_end))` | `return Element('method', self.name_at(name), index, )` |
| `xǁPythonSourceǁadd__mutmut_10` | `element = Element(kind, name, node.lineno, annotations=decorators, owner=owner)` | `element = Element(kind, name, None, annotations=decorators, owner=owner)` |
| `x_touched_requirements__mutmut_13` | `reasons[name][f'{path} changed; {reason}'] = True` | `reasons[name][f'{path} changed; {reason}'] = None` |
| `x_touched_requirements__mutmut_14` | `reasons[name][f'{path} changed; {reason}'] = True` | `reasons[name][f'{path} changed; {reason}'] = False` |
| `x_touched_requirements__mutmut_18` | `reasons[mapping.requirement][f'{path} changed; {mapping.name} verifies it'] = True` | `reasons[mapping.requirement][f'{path} changed; {mapping.name} verifies it'] = None` |
| `x_touched_requirements__mutmut_19` | `reasons[mapping.requirement][f'{path} changed; {mapping.name} verifies it'] = True` | `reasons[mapping.requirement][f'{path} changed; {mapping.name} verifies it'] = False` |
| `x_touched_requirements__mutmut_28` | `reasons[name][f'its text changed in {path}'] = True` | `reasons[name][f'its text changed in {path}'] = None` |
| `x_touched_requirements__mutmut_29` | `reasons[name][f'its text changed in {path}'] = True` | `reasons[name][f'its text changed in {path}'] = False` |
| `x_load_pr_mutation__mutmut_6` | `spec = importlib.util.spec_from_file_location('pr_mutation', PR_MUTATION)` | `spec = importlib.util.spec_from_file_location('XXpr_mutationXX', PR_MUTATION)` |
| `x_load_pr_mutation__mutmut_7` | `spec = importlib.util.spec_from_file_location('pr_mutation', PR_MUTATION)` | `spec = importlib.util.spec_from_file_location('PR_MUTATION', PR_MUTATION)` |
| `x_main__mutmut_95` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])` | `command.add_argument('--root', type=None, default=Path(__file__).resolve().parents[2])` |
| `x_main__mutmut_98` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])` | `command.add_argument('--root', default=Path(__file__).resolve().parents[2])` |

### Killed outside the lane: 3

Only `ProgramTest` observes where the installed program looks for its repository. It is deselected under mutmut, whose instrumented copy cannot start by itself; run by hand against each of these mutants it fails.

| Mutant | Original | Mutated |
|---|---|---|
| `x_main__mutmut_96` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])` | `command.add_argument('--root', type=Path, default=None)` |
| `x_main__mutmut_99` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])` | `command.add_argument('--root', type=Path, )` |
| `x_main__mutmut_103` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])` | `command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[3])` |

### HTML quoting: 4

Quotation marks need no escaping in the text of an HTML element, and both forms render alike.

| Mutant | Original | Mutated |
|---|---|---|
| `x_format_report__mutmut_57` | `lines += ['- ' + html.escape(entry, quote=False) for entry in entries] or ['None.']` | `lines += ['- ' + html.escape(entry, quote=None) for entry in entries] or ['None.']` |
| `x_format_report__mutmut_109` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` | `*('- ' + html.escape(reason, quote=None) for reason in entry['reasons']), '',` |
| `x_format_report__mutmut_111` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` | `*('- ' + html.escape(reason, ) for reason in entry['reasons']), '',` |
| `x_format_report__mutmut_112` | `*('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',` | `*('- ' + html.escape(reason, quote=True) for reason in entry['reasons']), '',` |

### Sources that do not compile or do not occur: 6

The two versions differ only for a source its own compiler refuses (an unterminated string or comment, a declaration cut off by the end of the file, an annotation of the test source set in a main source) or for one that holds no JUnit test (a test function outside every type).

| Mutant | Original | Mutated |
|---|---|---|
| `x_skip_string__mutmut_35` | `elif text[index] == '\n' and len(quote) == 1:` | `elif text[index] == 'XX\nXX' and len(quote) == 1:` |
| `x_skip_string__mutmut_37` | `elif text[index] == '\n' and len(quote) == 1:` | `elif text[index] == '\n' and len(quote) == 2:` |
| `xǁClassifierǁtraits__mutmut_28` | `name = runner[0].binary_name(runner[1]) if runner[1] is not None else ''` | `name = runner[0].binary_name(runner[1]) if (runner[1] is not None) or True else ''` |
| `x_skip_lexeme__mutmut_25` | `return len(text) if end < 0 else end + 2` | `return len(text) if (end < 0) and False else end + 2` |
| `xǁJvmSourceǁmethod_at__mutmut_46` | `line_end = len(self.code) if line_end < 0 else line_end` | `line_end = len(self.code) if (line_end < 0) and False else line_end` |
| `x_scan_references__mutmut_48` | `if verifies and is_jvm_test(path):` | `if verifies or is_jvm_test(path):` |
