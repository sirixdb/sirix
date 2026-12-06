---
kind: note
---
# Compare primitive and ordinary numeric reads in every representation

A packed page and a `NodeKind` byte stream can encode the same numeric value with
different type tags. Verify integral boundary constants and nonintegral values in
heap, lazy and page-bound forms before relying on an unboxed accessor. The oracle
is the supplied value and its type, with ordinary decoding checked independently.
See the [numeric-tag postmortem](postmortems/2026-12-diff-read-lazy-number-tags.md).
