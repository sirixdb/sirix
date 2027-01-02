# Bug: a flipped bit in a settings file changed query answers

- Fix / issue: finding S2 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [CONF-114](../../spec/CONF-configuration.md#conf-114--checksums-of-settings-files-and-index-catalogues).
- Symptom: after one flipped bit in `ressetting.obj` or in an index catalogue, queries gave wrong answers, or a
  resource opened with another restore window, valid-time path or identity. There was no message.
- Trigger: damage of a letter or digit inside a value, so that the file is still well-formed.
- Root cause: pages, headers and commit records each had a checksum, but the text files were
  thought of as configuration and not as part of the stored data. Their parsers find damage only where it breaks
  the syntax or an enumeration.
- Why tests missed it: the damage tests changed the page file and the revision file. No test flipped a bit in the
  text files until the audit did.
- Regression test: `TextFileChecksumConformanceTest` flips every bit and tries every shortened length of the
  three kinds of files.
- Lesson: every file a reader takes a decision from needs a checksum; see [LESSONS](../LESSONS.md).
