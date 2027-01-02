# Bug: the projection index of an XML resource does not notice an element inside a field

- Fix / issue: case 19 of the [loss search](../../LOSS-SEARCH.md); TXN-914.
- Symptom: `<e><s>plain</s></e>` becomes `<e><s>plain<x/></s></e>`. The index still says that `s` is `plain`, in the row and in
  the sorted view, and does not say that it cannot hold the value. When `x` goes again, the row stays without its value.
- What is lost: nothing of the document. The index gives a wrong value to a program that reads it itself; no query reads the
  projection index of an XML resource.
- Trigger: an element or processing instruction inserted into, or removed from, an element that is a field. Comments, texts, moves
  and renames were right.
- Root cause: `ProjectionIndexChangeListener` drops a notification if the path class of the node is neither a record set, nor a
  field, nor above one. `/r/e/s/x` is below the field `/r/e/s`, and the value of an XML field depends on what stands there.
- Repair: a class directly below a field is registered for that field's column. Attributes and namespaces are not, and neither
  is what lies deeper, because both leave the value as it is. It is decided once for each path class.
- How it was found: the first histories with projection indexes and sorted views over XML, compared with the document.
- Since when: main has the same code.
- Why tests missed it: the tests of XML projections change texts, and insert and move whole records.
- Cost: none for other edits, see the counts below. An edit of a field's content now rewrites its row, as one of its text does.
- Stored bytes: unchanged.
- Regression test: `XmlFieldContentProjectionTest`, eleven changes; eight fail with the old rule, three are boundaries that
  were right (a comment, an element further down, a field whose class is new).
- Lesson: a filter needs the rule of what a value depends on ([lesson](../LESSONS.md), fragment `xml-projection-field-content`).

Instructions of the writing thread for 1,000 records of an XML resource with a projection index and a sorted view, each with a new
text in a field and a new element with text in an element that is none. The smaller of two intervals, in two runs:

| | Before | After |
| --- | --- | --- |
| First run | 788.9 million | 775.6 million |
| Second run | 773.8 million | 777.6 million |

The difference is smaller than that of two runs of the same code.
