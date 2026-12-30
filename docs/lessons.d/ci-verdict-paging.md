---
kind: row
---
| CI verdict failed before judging repeated job attempts because a large GitHub API response returned HTTP 502; a shell-text assertion could not prove the workflow requested evidence. | Fetch bounded pages, retry transient errors per page within the job budget, and reconcile the reported total before judging. Verify workflow wiring through executed command arguments. | [Verdict paging postmortem](postmortems/2026-12-30-ci-verdict-paging.md). |
