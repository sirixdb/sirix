---
kind: row
---
| Sorting an XML field as a double with a limit was written and tested, but the scan refused double columns with an exception that was caught, so each query read the document after a wasted attempt. The tests asked only whether some way of the plan had answered. | A test that a fast way is taken has to name the way. A planted fault that no test notices can mean that the code never runs. | `XmlProjectionReaderTest`, `ProjectionColumnScanParityTest#aDoubleKeyIsSortedByItsValue` |
