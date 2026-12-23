# Bug: The libsirix checker reported a check that could not run as a verdict

- Fix / issue: libsirix shared build ([#1438](https://github.com/sirixdb/sirix/issues/1438)),
  [NATIVE-502 to NATIVE-507](../../spec/NATIVE-embedded-c-api.md#25-shared-library-build-artifact).
  Five instances, all found in review of the new checker before merge; nothing merged or released
  was affected.
- Symptom: the checker has three endings — 0 every check passed, 1 a requirement is violated, 2 the
  check could not run — and each instance returned the wrong one.
  (a) A host without `strace` or `timeout` was reported as `FAIL NATIVE-504/507 loader clients:
  dlopen client exited 127`: a tooling gap printed as a requirement failure.
  (b) An unreadable input ended in a traceback and exit 1, the status reserved for a violation, and
  the workflow's pin step stayed green when `check_library.py pin` failed, because the exit status
  of a command substitution inside `echo` is discarded; the step then handed `setup-graalvm` an
  empty version. The step no longer composes shell: `pin --github-output "$GITHUB_OUTPUT"` writes
  the step output itself, so the step's ending is the checker's.
  (c) `verify` without `--probe-directory` ran no NATIVE-507 check at all and still printed
  `PASS: NativeLibraryArtifact` and exited 0.
  (d) A manifest section of the wrong JSON type, and a dependencies file that is not a list of
  records, ended in a traceback with exit 1, or later in exit 2 with a reason that named no input.
  (e) A host whose `strace` is installed but cannot ptrace was reported as `FAIL NATIVE-504/507
  loader clients: dlopen client exited 1: no verdict line` and `FAIL NATIVE-507 engine probe`: the
  fix for (a) resolved the tools and so closed the absent tool, but the tool's own failure to trace
  still reached the verdict as the run's exit status and an empty trace.
- Trigger: respectively a `PATH` without the trace tools; `--needed` pointing at a missing file;
  omitting `--probe-directory`; a manifest holding `"toolchain": []` or `"dependencies": null`, and
  a dependencies file holding `["x"]`; an unprivileged container or `kernel.yama.ptrace_scope=2`.
- Root cause: the exit-status contract was written down in the module docstring and in LIBRARY.md,
  but never implemented as a contract. Each ending was decided at the site that happened to notice
  the problem — one helper resolved its tools through `env` and let the inner exec status become a
  verdict, one read raised a bare `OSError`, one check was wrapped in `if`, several inputs were
  consumed field by field without a type ever being checked, and one ending was recomposed in shell
  by the caller. Nothing owned the question "which ending is this", so each new input, helper or
  caller was free to invent a fourth answer.
- Why tests missed it: every test asserted what a check decides about a good or a deliberately
  broken artifact. None asserted how the run ends when a check cannot run or does not run, so the
  three endings were never enumerated anywhere executable, and a missing check was indistinguishable
  in the output from a check that passed. The workflow's own pin step was never executed by a test
  at all, so the shell that discarded its ending could not be caught by one either.
- Regression test: `CommandLineTest` now enumerates the endings through the command line.
  `test_a_missing_trace_tool_cannot_run_the_check_and_is_not_a_violation` runs with a `PATH` lacking
  each tool; `test_a_check_that_cannot_run_exits_two` covers every unreadable input;
  `test_a_verify_without_the_probe_options_is_a_usage_error` and
  `test_a_manifest_section_of_the_wrong_type_is_a_violation_not_a_traceback` cover (c) and (d);
  `test_a_malformed_dependencies_file_cannot_be_verified` and
  `test_a_malformed_dependencies_file_writes_no_manifest` cover the dependencies file in both
  subcommands; `test_an_unexpected_internal_error_is_reported_as_could_not_run` covers the
  last-resort ending; `test_a_trace_tool_that_cannot_trace_is_not_a_violation` runs the check with
  a stand-in `strace` that prints a `ptrace` diagnostic, exits 1 and writes no trace, and covers
  (e). For (b)'s step output,
  `test_the_pin_command_writes_the_one_pin_as_a_step_output` and
  `test_a_pin_the_workflows_disagree_on_writes_no_step_output` run the command the workflow runs and
  read the file `setup-graalvm` would read. Each fails before its fix and passes after. Command:
  `python3 -m unittest discover -s tests/native -p 'test_*.py'`.
- Lesson: [A checker's endings are a contract of their own](../LESSONS.md#lessons-from-failures).
  Enumerate them and test each one through the command line, or the tool will answer a question it
  could not answer.
