---
kind: row
---
| A test that captured stderr also captured a warning from another test's leftover object, which a garbage collection finalized during the capture. | Collect garbage before redirecting a process-wide stream, and close what a test raises or opens (an `HTTPError` warns on Python 3.14 when finalized unclosed). | [Captured output and stray finalizers](postmortems/2026-12-captured-output-and-stray-finalizers.md), `OutputTest` |
