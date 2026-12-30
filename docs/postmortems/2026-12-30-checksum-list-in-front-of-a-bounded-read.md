# Bug: a long checksum list made a bounded read read the whole page

- Fix / issue: branch `claude/sirixdb-fragment-checksums-vv5xgk`; the fault was made and repaired there and was in no other branch.
- Symptom: with verification switched off, a scan of a chain with restore window 32 read 26 of its 32 fragments as a whole in place of
  the front and the column table. The answers were right.
- Trigger: `verifyChecksumsOnRead(false)`, INCREMENTAL or SLIDING_SNAPSHOT, and a restore window of about 8 or more. With verification, the
  default, a page is read as a whole anyway.
- Root cause: FMT-249 puts up to 255 checksums between the envelope and the header of a page. `FileChannelReader` finds the column table from the
  first 256 bytes of a page. A header of about 200 bytes behind a long list does not end in them, and the reader then falls back to the whole
  page, by design without an error.
- Why tests missed it: the reads were counted with the default window of 3 and with verification. No test counted bounded reads with a
  long window.
- Regression test: `OlderFragmentChecksumsColumnReadTest.aLongListDoesNotMakeAScanReadTheRecords`; it fails before the repair with 26 pages
  read as a whole and passes after it. The first read is now as long as the window of the resource can make the list
  (`AbstractReader.regionProbeBytes`); up to window 5 it stays at 256 bytes.
- Lesson: [bytes in front of a page](../LESSONS.md); look for every read of a fixed length before a field of variable length is put in front of
  what it looks for, and count it at the longest field.
