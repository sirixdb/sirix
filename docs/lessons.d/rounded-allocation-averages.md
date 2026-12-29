---
kind: row
---
| `XmlValidTimeBoundReaderAllocationBudgetTest` failed on Windows by one byte per record in pull requests that did not touch it: it compared two averages that were rounded down, and it measured one resource completely before the other. | Compare the bytes of whole runs with a bound of less than one smallest object per record, and alternate what is compared. The bound is not wider: whatever a record allocates costs at least that object. | `XmlValidTimeBoundReaderAllocationBudgetTest` |
