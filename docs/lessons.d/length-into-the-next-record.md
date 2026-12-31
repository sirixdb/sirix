---
kind: row
---
| A stored length in a record was not compared, or only with the end of the page. A wrong one gave a value with bytes of the next record at its end, without a message. | The bound of a length is the end of the smallest thing that holds it: the record, not the page. Test with one byte more than fits, not only with extreme values, and read again after a refusal: state set before the check answers the second read. | [Into the next record](postmortems/2026-12-31-length-into-the-next-record.md), `RecordLengthsInPageConformanceTest` |
