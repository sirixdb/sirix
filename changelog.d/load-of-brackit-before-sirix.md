---
section: Fixed
---
- `jn:load` with three arguments works in a program that ran a plain Brackit query, or refused broken JSON with Brackit's
  parser, before its first Sirix query. Brackit's function of that name was called instead and refused the call with
  `XPTY0004`. The server, the shell and the command line were not affected.
