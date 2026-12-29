# Bug: startup admission was not exercised in mutation JVMs

- Symptom: the changed-source PIT jobs rejected runtime admission checks in core, MCP and REST;
  Sonar rejected the new first-program workflow's action dependency.
- Trigger: run changed-source mutation testing for JAPI-115 and analyze the first-program job.
- Root cause: subprocess tests load original classes rather than PIT's instrumented definitions.
  Removing an admission check therefore left those tests green. The new job also used a mutable
  action tag despite the existing pinned revision in the same workflow.
- Why tests missed it: fresh-JVM tests establish the real missing-option diagnostic, but cannot
  establish propagation of that environment verdict through the instrumented entry points.
- Regression tests: RuntimeAdmissionTest in core and REST, and
  McpMissingJvmOptionTest.runtimeRefusalPrecedesTransportAndStorageStartup. These inject a refused
  runtime verdict and assert the JAPI-115 public error and absence of storage effects. Core checks
  both document types, both open overloads, repeated calls and global buffers. Existing subprocess
  tests remain the independent oracle for the real JVM verdict and successful startup.
- Lesson: [startup admission evidence](../lessons.d/startup-admission-ci.md). Use the existing
  immutable action revision when adding another job that uses the same action.
- Verification: 12 targeted startup tests passed across core, MCP and REST. Focused changed-line
  PIT runs killed all five previously undetected check removals: Databases creation, opening and
  global buffers, MCP main and REST start. REST used the offline test selection without Keycloak.
  The private-text gate's 92 tests passed, and the gate accepted the committed diff plus the current
  PR title/body; the reported metadata violation was already absent. Parsing the workflow job
  confirmed that its Gradle setup action uses the existing full commit revision.

## Follow-up: CI suite order and sibling ID rounding

The next full CI run exposed two assumptions missed by isolated runs. The global-buffer refusal
assertion ran after another suite had initialized the manager; its runtime check lived inside the
initialization branch. Admission now checks the cached runtime verdict before either buffer state,
and the regression explicitly warms the manager before injecting refusal.

ARM's generated JSON-history case reached a refined right sibling ID. Between `1.17.13` and
`1.17.16.17`, midpoint rounding chose even division 14 and rounded down to 13, duplicating the
left bound. Rounding up instead selects the available odd division 15. For a gap greater than two,
that upward step always stays below the right bound. All insertion and move paths, in JSON and XML,
use the shared `SirixDeweyID.newBetween` routine. No traversal or storage handling is needed.
The deterministic `repeatedArrayValuesKeepDeweyOrder` example uses the shrunk CI input and failed
before the fix. It checks document content, replay and historical graphs after cold reopening.
`SirixDeweyIDRelationsTest` also checks strict ordering and parent preservation across structural,
attribute, namespace and record prefixes. The lesson fragment lacked its required `kind: note`
front matter; the real collector rejected it before the fix.

Local follow-up verification: fragment validation and all 63 collector tests passed; the targeted
startup, sibling-ID, JSON-history and replay work-budget suites passed. The runtime-check
zero-allocation fork passed. Focused PIT testing of the two changed production lines killed all
three generated mutants, with none uncovered. Formatting and `git diff --check` passed. Windows
and ARM execution remain for the outer CI runner.
