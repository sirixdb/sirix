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
