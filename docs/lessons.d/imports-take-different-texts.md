---
kind: row
---
| One input, several readers: the parallel JSON import stored malformed texts that the ordinary load refused, and lost a second document without an error. Its tests compared the routes for valid input only. | Where several routes read one format, compare what they refuse as well as what they store, with an oracle written from the grammar and not from one of them. Cut the input at every byte. A fast reader that leaves a check to another part needs a test that the other part makes it; so does a library: the non-blocking parser of Jackson 2 takes `{"a":}`. | [Imports take different texts](postmortems/imports-take-different-texts.md), `JsonImportRoutesPropertyTest` |
