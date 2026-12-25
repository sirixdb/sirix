---
kind: row
---
| Two workflows and the Sonar job grouped their runs by `github.ref` with `cancel-in-progress: true`. On a pull request that ends an outdated run; on `main` it ended the check of a commit that was already merged, and a cancelled run looks like noise, not like a missing result. | Write a concurrency group for the event it is meant for: cancel only when the event is `pull_request`, and give every other run a group of its own. A test reads the group of every workflow, so a new one cannot bring the fault back. | [Checks of merged commits cancelled on main](postmortems/2026-12-25-ci-cancelled-runs-on-main.md), `SupersededRunTest` |
