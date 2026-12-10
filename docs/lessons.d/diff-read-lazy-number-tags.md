---
kind: note
---
# Compare primitive and ordinary numeric reads in every representation

A packed page and a `NodeKind` byte stream can encode the same value differently; for
numbers that divergence is retired, and one tag table and body serve every encoding
([FMT-219](../spec/FMT-disk-format.md#fmt-219--number-type-tags)). The readers of those
bytes still differ, so verify integral boundary constants and nonintegral values in
heap, lazy and page-bound forms before relying on an unboxed accessor. The oracle
is the supplied value and its type, with ordinary decoding checked independently.
See the [numeric-tag postmortem](postmortems/2026-12-diff-read-lazy-number-tags.md).
