# Crash recovery could go untested on a green build

- [Issue #1381](https://github.com/sirixdb/sirix/issues/1381) covers TXN-302 and TXN-303.
- **Symptom.** The verification map grouped crash recovery with the bitemporal soak.
  The scheduled soak selected only its own test. No workflow enabled the crash harnesses.
- **Trigger.** Run the [durability checklist](../VERIFICATION.md#durability-release-checklist)
  commands without `-Dsirix.crash.run=true`. Gradle succeeds with all 24 cases skipped.
- **Root cause.** JUnit assumptions keep process kills and power-loss simulations out of
  normal runs. A successful test task alone cannot establish that an opt-in case ran.
- **Why tests missed it.** Nothing checked the handoff from workflow inputs to executed
  cases. The release workflow had no dependency on crash-test evidence.
- **Regression.** The report checker rejects the skipped run above. Restoring the property
  executes all three harnesses. Run `python3 -B -m unittest discover -s .github/scripts/tests -p test_durability.py`
  to exercise missing, partial and unsuccessful evidence and the workflow wiring.
- **[Lesson](../LESSONS.md).** Check the executed cases of every opt-in release gate.
