---
kind: note
---
# State each refusal in a short test of its own

Give every refusal and every exit of a changed method a short test that asserts it directly, in the test class named after the changed class. Long scenarios that pass through the same line can hide that nothing depends on it, and a mutation run then needs thousands of tests to find out. Bound every wait for an asynchronous event, and let the test fail with the missing event named. See [the postmortem](postmortems/2026-12-timed-commit-mutation-wait.md).
