---
section: Fixed
---
- **A corrupt compressed overflow payload is refused instead of decoded from reusable scratch.**
  Every payload codec now bounds reads by the frame's declared stored length rather than by the
  reusable array holding it. Token validation and reservations sized by decoded lengths follow
  [FMT-216](spec/FMT-disk-format.md#fmt-216--projection-overflow-envelope-and-codecs), so neither a
  garbled length nor two agreeing lengths with an invalid token stream can drive a large
  reservation from a tiny record.
  Previously a projection or ordinary overflow page whose frame asked for more bytes than it carried
  decoded successfully and published bytes left in the decode scratch by an earlier payload, and a
  frame declaring a gibibyte in both headers reserved it before the decoder could refuse.
  Payloads fitting the fixed decode scratch are verified during decoding, avoiding a separate
  token scan. The bounds-checked native LZ77 entry point retains the fast loop; platforms without
  the bundled library give the identical refusals from the Java decoder.
