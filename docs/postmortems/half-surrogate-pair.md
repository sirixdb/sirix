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

## Random histories

`io.sirix.fidelity.HistoryMain <first seed> <seeds> <steps>` compares a store with a model outside of it after every
commit and after reopening. A seed chooses the settings (versioning type, hashes, DeweyIDs, text compression and the
others) and the edits. `main` failed 24 of the JSON seeds 1 to 60. With the change none failed:

| Histories | Seeds, run while the faults were repaired | Seeds, run again after the merge of `main` |
|---|---|---|
| JSON (40 steps) | 1–100, 1000–1199, 2000–2199, 3000–3099, 4000–4059, 5000–5399, 10000–10059, 20000–20059 | 40000–40099, 50000–50099, 70000–70099 |
| XML (30 steps, `-Dxml=true`) | 1–100, 2000–2059, 3000–3099, 5000–5099, 10000–10179, 20000–20179 | 1–120, 30000–30119, 50000–50099, 70000–70099 |
| JSON imports (12 steps, `-Dimport=true`) | 1–60, 100000–100099, 200000–200099, 300000–300099 | 400000–400059, 500000–500059, 600000–600099 |

## Cost, counted against `main`

Allocated bytes and instructions of one operation in a warm writer: `insertStringValueAsFirstChild` with the text
named, `insertObjectRecordAsFirstChild` with a value, `setStringValue`, and `getValue`. The allocation is a budget:
`TextEncodingAllocationBudgetTest`. The instructions were counted by single steps; between two runs of one build they
differ by up to a fifth, because the compiler decides differently. Each number is the median of three runs, `main` and
the change started together each time.

| Operation | Allocation, `main` | Allocation, now | Instructions, `main` | Instructions, now |
|---|---:|---:|---:|---:|
| insert, 2 ASCII chars | 112 B | 112 B | 11,969 | 11,335 |
| insert, 16 ASCII chars | 120 B | 120 B | 11,987 | 11,403 |
| insert, 100 ASCII chars | 208 B | 208 B | 12,040 | 11,513 |
| insert, 1,000 ASCII chars | 2,256 B | 2,256 B | 11,868 | 11,611 |
| insert, 15 Latin chars | 176 B | 176 B | 12,000 | 11,243 |
| insert, 990 Latin chars | 4,768 B | 4,768 B | 25,384 | 25,207 |
| insert, 8 Chinese chars | 128 B | 128 B | 11,999 | 11,239 |
| insert, 800 Chinese chars | 5,056 B | 5,056 B | 32,060 | 32,145 |
| insert a member, 16 ASCII chars | 136 B | 136 B | 27,282 | 26,610 |
| insert a member, 15 Latin chars | 192 B | 192 B | 27,572 | 26,904 |
| read, 16 ASCII chars | 56 B | 56 B | 1,313 | 1,314 |

No text costs more than the runs differ by. What was added is one search for `?` in the bytes, eight at a time and
vectorised: about one instruction for four bytes, so a text of 800 Chinese chars (2,400 bytes) takes about 600 more in
runs that are compiled alike. `String` knows whether it can hold a surrogate at all, but tells
only code that opens `java.lang`; with that option the search would be left out for Latin text. The price is a JVM
option that a program with the library has to set, so the search stays.

A load of 20,000 JSON objects, its commit and a commit of 100 inserts allocate the same bytes as on `main` when the
compiler's escape analysis is off (2,763,064 and 2,763,280 bytes for the commit), and the data files have the same
length. With it, a load of JSON allocates the same, a load of XML 3 to 7 % less, and the first commit after the load of
JSON 1 to 2 % more (30 to 60 KB of 2.7 MB): the compiler removes fewer short-lived objects of the code that writes the
pages, which did not change.
