# Bug: half a surrogate pair stored as a question mark

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: `setStringValue("\uD800")` committed and read back as `?`. The member names `"a\uD800"` and `"a?"` were two
  members of one name. Inserted strings, member names, every kind of load, commit messages, the author's name and index
  definitions behaved the same. A file that is not UTF-8 was loaded with U+FFFD in the place of its bytes.
- Trigger: any text with half a surrogate pair; for a load from a file or a stream, bytes that are not UTF-8.
- Root cause: `String.getBytes` and a `CharsetEncoder` with `CodingErrorAction.REPLACE` replace what UTF-8 cannot say
  and report nothing, and so does `new InputStreamReader(stream)` for the bytes. Every route into the store used one of
  them.
- Why tests missed it: the tests for Unicode used valid pairs, and one test fixed the replacement as the expected
  result, because two loaders should agree.
- Regression test: `HalfSurrogatePairTest` (every call and every loader), `IndexDefinitionTextTest`,
  `JsonFidelityPropertyTest`.
- Lesson: see [the lesson](../LESSONS.md). Two routes that agree can both be wrong.

## Cost, counted against `main`

Allocated bytes and instructions of one operation in a warm writer: `insertStringValueAsFirstChild` with the text
named, `insertObjectRecordAsFirstChild` with a value, `setStringValue`, and `getValue`. The allocation is a budget:
`TextEncodingAllocationBudgetTest`. The instructions were counted by single steps; between two runs of one build they
differ by up to a fifth, because the compiler decides differently, so each row compares two processes started together.

| Operation | Allocation, `main` | Allocation, now | Instructions, `main` | Instructions, now |
|---|---:|---:|---:|---:|
| insert, 2 ASCII chars | 112 B | 112 B | 12,535 | 12,428 |
| insert, 16 ASCII chars | 120 B | 120 B | 12,553 | 12,495 |
| insert, 100 ASCII chars | 208 B | 208 B | 12,606 | 12,604 |
| insert, 1,000 ASCII chars | 2,256 B | 2,256 B | 11,951 | 12,199 |
| insert, 15 Latin chars | 176 B | 176 B | 12,373 | 12,330 |
| insert, 990 Latin chars | 4,768 B | 4,768 B | 25,484 | 25,771 |
| insert, 8 Chinese chars | 128 B | 128 B | 12,369 | 12,328 |
| insert, 800 Chinese chars | 5,056 B | 5,056 B | 32,147 | 32,730 |
| insert a member, 16 ASCII chars | 136 B | 136 B | 27,652 | 27,700 |
| insert a member, 15 Latin chars | 192 B | 192 B | 27,952 | 27,998 |
| read, 16 ASCII chars | 56 B | 56 B | 1,314 | 1,313 |

A short text costs what it cost. A long one costs one search for `?` in its bytes, eight bytes at a time and
vectorised: about one instruction for four bytes. `String` knows whether it can hold a surrogate at all, but tells
only code that opens `java.lang`; with that option the search would be left out for Latin text. The price is a JVM
option that a program with the library has to set, so the search stays.

A load of 20,000 JSON objects, its commit and a commit of 100 inserts allocate the same bytes as on `main` when the
compiler's escape analysis is off (2,763,064 and 2,763,280 bytes for the commit), and the data files have the same
length. With it, a load of JSON allocates the same, a load of XML 3 to 7 % less, and the first commit after the load of
JSON 1 to 2 % more (30 to 60 KB of 2.7 MB): the compiler removes fewer short-lived objects of the code that writes the
pages, which did not change.
