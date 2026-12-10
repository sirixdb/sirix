---
kind: row
---
| A validation scan ran ahead of a decoder that enforces the same bounds, so every valid overflow payload was walked twice and short cold reads lost 2 to 11 %. | Read "verify before reserving" as a rule about the first reservation: decode with bounds into scratch no stored length sizes, allocate afterwards, and keep a pre-scan only where that scratch cannot hold the payload. Give every read path that gains a pass a work budget counting it. | [Overflow token scan double walk](postmortems/2026-12-02-overflow-token-scan-double-walk.md), `OverflowPayloadDecodeWorkBudgetTest` |
