---
section: Changed
---
- **A program needs one JVM option instead of twelve: `--add-modules=jdk.incubator.vector`.**
  `--enable-native-access=ALL-UNNAMED` stays recommended; it removes a warning. The other ten were
  not used by any code. If the option is missing, the first call that creates or opens a database
  throws `SirixUsageException` with the exact option and where to add it, and leaves no directory
  behind; the REST server and the MCP server do not start. Before, the program ended with `NoClassDefFoundError`
  inside a page class ([guide](docs/operations.md#2-jvm-options),
  [write-up](docs/postmortems/library-used-from-an-outside-program.md)).
