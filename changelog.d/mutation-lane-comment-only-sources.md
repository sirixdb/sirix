---
section: Fixed
---
- **Comment edits no longer widen the pull-request mutation run.** A Java source whose changes are
  only comments and white space is not mutated and selects no tests in that lane. The job summary
  lists it. The scheduled full-scope report still mutates it.
