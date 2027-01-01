---
kind: row
---
| A test expected the fresh state of a buffer that lives as long as its thread. It passed once per JVM, failed on every reuse, and so "detected" most mutants of its class in the mutation lane. | Give a test of thread-owned state a thread of its own. When a mutant with an `equivalent` disposition is reported as detected, look at the test that detected it before trusting the report. | [Thread state write-up](postmortems/revision-list-codec-test-thread-state.md), `RevisionListCodecTest` |
