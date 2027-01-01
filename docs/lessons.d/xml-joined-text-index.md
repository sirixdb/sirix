---
kind: row
---
| Removing the node between two texts joins them. The surviving text went through the public update, the other record was dropped at the storage writer, so its value stayed in the CAS index. | A record that ends as a side effect of an edit takes the same steps as one that is removed by name. Compare every index with one built anew after random edits, not only the document. | [Joined text in the index](postmortems/xml-joined-text-index.md), `XmlJoinedTextIndexTest`, `XmlTopLevelHistoryPropertyTest` |
