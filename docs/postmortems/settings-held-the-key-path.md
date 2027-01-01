# Bug: an encrypted database that was moved did not open

- Fix / issue: findings M3 and S10 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#m3-settings-that-name-code-and-places); repaired by
  [CONF-113](../../spec/CONF-configuration.md#conf-113--settings-name-formats-not-code-or-places).
- Symptom: after an encrypted database was moved to another directory, or a backup of it restored there, opening a
  resource failed with `No file for encryption key found`, although the key had moved with it.
- Trigger: create a resource with an `Encryptor` for its own directory, move the database directory, open it.
- Root cause: the settings stored what the Java object held, not what the format means: the class name of each
  handler and the absolute path the `Encryptor` was constructed with. The one case where a directory is renamed
  by the product, a published replacement, had a special rule in the reader; a move by the user had none.
- Why tests missed it: no test moved an encrypted store. The backup tests used stores without encryption.
- Regression test: `SettingsFormatNamesConformanceTest` moves an encrypted database and restores a backup of one,
  with the first directory out of reach. Before the change both cases end in the error above.
- Lesson: a file describes the store, not the objects of the process; see [LESSONS](../LESSONS.md).
