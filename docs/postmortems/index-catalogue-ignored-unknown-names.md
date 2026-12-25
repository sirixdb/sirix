# Bug: an index definition was read without the parts the reader did not know

- Fix / issue: finding S3 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [CONF-115](../../spec/CONF-configuration.md#conf-115--the-names-of-an-index-catalogue) and an amendment of
  [CONF-103](../../spec/CONF-configuration.md#conf-103--database-settings).
- Symptom: a catalogue with a misspelled or unknown attribute opened, and the index was used with the meaning that
  was left. `dbsetting.obj` accepted any name for its members when assertions were off, as they are for users.
- Trigger: an attribute such as `validTimeFormatX`, an element this release does not have, or `unique="yes"`.
- Root cause: the reader asked for the names it wanted and never looked at the rest, and a missing name
  became a default. The settings parser used `assert` for a check of stored data.
- Why tests missed it: tests run with assertions, and no test gave a catalogue a name that does not exist.
- Regression test: `IndexCatalogueFormConformanceTest` changes every part of a hand-made catalogue, and
  `DatabaseSettingsFormConformanceTest` every member of a hand-made settings file.
- Lesson: a reader of stored data refuses what it does not know; see [LESSONS](../LESSONS.md).
