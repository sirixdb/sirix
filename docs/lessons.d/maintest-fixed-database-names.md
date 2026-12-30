---
kind: row
---
| A query-shell test stored into a fixed database name under the module build directory and never dropped it, so a second Gradle run without `clean` hit SIRIXDBF0006. | Isolate on-disk fixtures with `@TempDir` or unique names so a rerun without `clean` cannot see the previous run's store. | [MainTest leftover databases](postmortems/2026-12-maintest-fixed-database-names.md), `MainTest` |
