---
kind: row
---
| Five readers took the hash of a name for its key in the dictionary, so two names with one hash were mixed up. | Get a key from `StorageEngineReader.keyForName(name, kind)`, never from `hashCode`, and put `Aa` and `BB` into every test about names. | [Names compared by hash](postmortems/names-compared-by-hash.md), `CollidingXmlNamesTest` |
