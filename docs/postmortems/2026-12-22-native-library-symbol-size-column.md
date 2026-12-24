# Bug: A large exported symbol was dropped from the libsirix symbol table check

- Fix / issue: libsirix shared build ([#1438](https://github.com/sirixdb/sirix/issues/1438)),
  [NATIVE-504](../../spec/NATIVE-embedded-c-api.md#native-504--exported-symbols-and-preview-identity).
  Found in review of the new target, before merge; no released artifact is affected.
- Symptom: `check_exports` reported PASS on a binary that exports a symbol NATIVE-504 forbids, and
  the NATIVE-506 manifest omitted that symbol from `artifact.exports`. Because `check_manifest`
  recomputes the export list with the same parser, the omission matched the manifest and no check
  objected. The forbidden class is exactly the one the requirement names: GraalVM's embedded-SBOM
  blob and image-heap data symbols, all far above the threshold below.
- Trigger: Any exported symbol whose `st_size` exceeds 99,999 bytes. A shared object built from
  `char oversized[200000] = {1};` reproduces it; `readelf --dyn-syms -W` prints the row as
  `6: 0000000000004020 0x30d40 OBJECT GLOBAL DEFAULT 19 oversized`.
- Root cause: binutils prints `st_size` through `print_vma(..., DEC_5)`, which falls back to
  hexadecimal once the value no longer fits five decimal digits. The parser required `\s+\d+\s+`
  for that column, so the row did not match. The loop's `if not match: continue` then discarded
  it. The broken invariant is not the number format: it is that a parser of tool output decided,
  row by row, that anything it did not recognise was not a row. Dropping a row of the table that
  defines the verdict makes the check fail open — the artifact looks compliant because the
  evidence of non-compliance was skipped.
- Why tests missed it: the data-symbol case built a four-byte object, and every fixture binary
  exports small functions, so no row ever reached the hexadecimal form. No test asserted the
  number of rows read, and no test fed the parser a row it could not read; a dropped row was
  indistinguishable from a symbol that was not there.
- Regression test: `ExportsTest.test_an_export_too_large_for_the_decimal_size_column_is_rejected`
  builds a real shared object with a 200,000-byte exported object and requires
  `check_exports` to report `unexpected export: oversized` and `artifact_facts` to list it; it
  fails before the fix (empty problem list, symbol absent from the manifest) and passes after.
  `test_a_symbol_table_row_that_cannot_be_read_stops_the_check` and
  `test_an_unnamed_row_other_than_entry_zero_stops_the_check` require a row the parser cannot read
  to end as could-not-run. Command: `python3 -m unittest discover -s tests/native -p 'test_*.py'`.
- Lesson: [A parser of tool output must fail on a row it cannot read](../LESSONS.md#lessons-from-failures).
  Skipping an unrecognised row turns a check into one that passes on the evidence it lost.
