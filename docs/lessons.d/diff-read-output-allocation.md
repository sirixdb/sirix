---
kind: note
---
- Audit the complete serialization pipeline, including the HTTP buffer. A direct byte writer
  followed by a growing byte stream, a cloned byte array and another HTTP-buffer copy spends
  three times the marginal wire bytes. Write chunks directly to the final response buffer and
  test the marginal allocation of an extra emitted record.
  ([Postmortem](postmortems/2026-12-diff-read-output-allocation.md))
