---
kind: row
---
| A check of each insert compared two references by page key, log key and checksum. The keys of the log begin at zero in each generation, so in a load that flushes while it runs two pages had one number, and a correct insert was refused. | Ask the type that owns an identity whether two are the same, and do not compare its parts at the place of use. Test such a comparison with the same number in two generations. | [A log key of another generation](postmortems/a-log-key-of-another-generation.md) |
| A test of a killed load expected that a timer of 20 ms had not fired before the load began. On a busy machine it had, and published a revision with nothing in it, as it may. | Where a timer runs, check what every revision holds and not how many there are. | `BulkLoadCrashTest` |
