---
kind: row
---
| A property test of `xn:diff` left out nodes beside the root element because one known fault refused them. Two more faults hid behind that exception: the diff ended at an unchanged first top-level node, and a script inserted a new root element before it deleted the old one. | Treat an input that a property test leaves out as untested, not as nearly covered. Name the issue at the exception, remove the exception in the change that closes the issue, and expect new findings. | [XML top-level nodes in diffs](postmortems/2026-12-xn-diff-top-level-nodes.md), `XmlDiffScriptPropertyTest`, `XmlTopLevelNodeDiffTest` |
