---
kind: row
---
| `XmlValidTimeBoundReaderAllocationBudgetTest` failed on Windows by one byte per record in pull requests that did not touch it: it compared two averages that were rounded down, and it measured one resource completely before the other. | Compare the bytes of whole runs with an extra allocation of strictly less than RECORDS bytes, and alternate what is compared. Two equal rounded averages already allow a difference of up to RECORDS - 1 bytes, so the largest accepted difference does not grow; only the accident of where the rounding boundary lies is gone. | `XmlValidTimeBoundReaderAllocationBudgetTest` |
