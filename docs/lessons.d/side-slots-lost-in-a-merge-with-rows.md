---
kind: row
---
| A merge of row pages with slotted ones went over the slots of the heap of a slotted fragment. What stands beside the heap of a full page, or for the label of a record that is in an overflow page, was not taken over, so the merged page had the record without it. | Ask a page for all the slots that it stores, not for those of one of its two places. When a second place for records exists, give the tests of each way to read or copy a page a record in it. | [Side slots lost in a merge with rows](postmortems/side-slots-lost-in-a-merge-with-rows.md), `RowFragmentMergePropertyTest` |
