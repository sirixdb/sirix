---
kind: row
---
| The native server had the CLI's build-path defect and got the CLI's fix, but still shipped the paths of GraalVM's jars: a framework feature nobody uses had pulled the Java compiler, and with it module reading, into the image. | A known fix on a second artifact is a hypothesis: scan that artifact after it. Ask native-image why a type is reachable (`-H:AbortOnTypeReachable`) before changing an option. | [Native server write-up](postmortems/2026-12-25-native-server-build-host-paths.md), [`check_executable.py`](../tests/native/check_executable.py) |
