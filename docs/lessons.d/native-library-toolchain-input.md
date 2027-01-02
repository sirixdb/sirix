---
kind: row
---
| A Gradle task found its GraalVM in `doFirst` and did not declare it. After a change of GraalVM it was up to date, and the checks passed on the old library. | Declare the tool that a task starts as an input of the task, by a file that identifies its version. | [Library kept from another GraalVM](postmortems/2027-01-native-library-kept-from-another-graalvm.md) |
