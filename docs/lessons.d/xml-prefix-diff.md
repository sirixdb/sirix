---
kind: row
---
| Stored prefix-only renames vanished from diff scripts because expanded-name equality ignored the prefix. | Use the diff contract's lexical name comparison at reporting and script boundaries; replay prefix-only element, attribute and namespace changes against literal expected documents. | [Prefix-only XML renames disappeared from diffs](postmortems/xml-prefix-diff.md), `XmlDiffScriptTest`, `XmlNamespacePrefixDiffTest` |
