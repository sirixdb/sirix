---
kind: row
---
| Settings stored the class name of a handler and the absolute path its object was built with, so a moved encrypted database lost its key, and renaming a class would have made every store unreadable. | Persist a fixed name for what the bytes are, never a class name or a place the file already lies in. Test each kind of store after a move, with the old directory out of reach. | [Key path in settings](postmortems/settings-held-the-key-path.md), `SettingsFormatNamesConformanceTest` |
