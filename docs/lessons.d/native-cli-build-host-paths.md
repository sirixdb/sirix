---
kind: row
---
| A native image initialized its logging framework at build time; the heap snapshot shipped the builder's jar paths. Moving it to run time would have printed the framework's set-up notes into command results. | Treat every build-time-initialized class as published data: scan the shipped bytes for the build host's directories, and pin standard output and log output before moving an initialization. | [Native CLI write-up](postmortems/2026-12-22-native-cli-build-host-paths.md), [`check_executable.py`](../tests/native/check_executable.py) |
