# Mutation dispositions of the release scripts

Self-mutation record for the scripts behind [OPS-101 to OPS-106](../../../spec/OPS-operations.md),
kept by the rules of the [sibling record](MUTATION_DISPOSITIONS_DCO_SIGNOFF.md): a survivor is
answered by a behaviour test derived from the requirement, by removing code without an observable
effect, or by a reason below. No test was written to kill a mutant.

## `maven_central.py` (mutmut 3.8.1)

Blobs: `maven_central.py` `1ac169936301fbfc5729b40ec0118b29b99ffdc0`, `tests/test_maven_central.py`
`ed154ed1c7989f430502bf5c146c4f4b90330553`. **129 mutants, 123 killed, 6 survived**, 0 timeouts.
The two blob IDs identify the exact revision measured; run `git hash-object` on either file to
check it against this record, and record a later run with its own blobs.

The first round, on an earlier revision, left 26 of 152: nothing asserted that each command
performs its own action on the portal, which is what the release workflow calls. `CommandTest`
now does. Two removals since then took their own survivors with them: the `await-validated`
command, because the Gradle plugin already waits for the portal's validation, and the path
`deployment-id` read the log from, which standard input replaced. The rows below are every
survivor of the run above.

| Survivors | Change | Reason |
|---|---|---|
| `__init__` 3 | text around "MAVEN_CENTRAL_TOKEN is not set" | equivalent for the contract: the message still names the variable, the status is 1 |
| `call` 9, 10 | letter case of the `Authorization` header name | equivalent: HTTP header names are case-insensitive and `urllib` rewrites the case |
| `call` 12, 14, 15 | 60 s request timeout changed or removed | not equivalent, not asserted: a test would have to wait it out. The job's `timeout-minutes` bounds the call as well, and a cancelled job publishes nothing |

Reproduce as described in the sibling record, with `source_paths = maven_central.py`.

## `package-native.sh`, `train-profile.sh`, `break-artifact.sh` (one check neutralised at a time)

mutmut does not read shell. Each check of the three scripts - every guard, the glibc ceiling and
the comparison that applies it, every `die`, and the break of each kind of target - was
neutralised on its own and `test_release_scripts.py` was run against the result:
**45 changes, 37 killed, 8 survived**, no timeouts.

Blobs: `package-native.sh` `dab625cc103ec2a3f0ec99cb3bee8269bc85bb3e`, `train-profile.sh`
`2007ffe6e6b7aa1ec105677b189fdde6eb07a48e`, `break-artifact.sh`
`cc02d7cb94fdbe88a575b89ffd386683b4c96c01`, `tests/test_release_scripts.py`
`47b6c601b9dbfe3951bb25c3f8d7e3a38067aad4`, `tests/test_release_smoke.py`
`46c7773960178faff49d164a0f8eeca3f5fa481a`, whose working command-line tool the break test uses.

The check of the processor's CRC32C instruction (OPS-101) came later. It was neutralised in two ways,
skipped and with its status ignored, against `package-native.sh`
`f207b1ff243c548f4c65023305c95d6d663566ab` and `tests/test_release_scripts.py`
`9e0d66f3f6d0e8a2697547e0682ece71637965e7`: **2 changes, 2 killed**. The other 45 were not
run again on these blobs.

The first round left 19 of 45, and tests derived from OPS-101, OPS-102, OPS-103 and OPS-106 killed
11 of them: the glibc bound was asked of one answer for the whole archive instead of each file on
its own, so neither the program nor a bundled library was checked alone; no case compared a
version whose text order and version order differ (2.9 against the promised 2.34); a wrong call of
`train-profile.sh` or of `break-artifact.sh` was asked for "not 0" rather than for the documented
status, and nothing said that it leaves the artifact and the profiles as they are; a server that
ends while the training waits for it, and a binary with no workload, were not tested at all; and
the archive the break test broke was a program that failed the smoke test before the break as
well, so it could not show what the break did. That archive now holds the command-line tool of
`test_release_smoke.py`, which passes the whole smoke test before the break and fails its first
step after it. The tool carries padding past the 4096 bytes the break keeps, as a released binary
does, so that the break cuts code away instead of padding a shorter program out to that mark, and
the test reads the packed program back and asserts that it is a shorter prefix of the whole one.

| Survivor | Change | Reason |
|---|---|---|
| `package-native.sh` executable exists | the `-x` guard dropped | the `cp` after it fails with the same status and writes no archive; only the message differs |
| `package-native.sh` owner | `--owner=0 --group=0 --numeric-owner` dropped | no requirement decides who owns a file inside the archive, and an extraction by a user ignores it; kept so that the same build packs the same bytes |
| `train-profile.sh` cli time limit | `timeout 300` dropped | not equivalent, not asserted: a test would have to wait out 300 s. The job's `timeout-minutes` bounds the step as well, and a cancelled job publishes nothing |
| `train-profile.sh` free port | `\|\| die 'no free port'` dropped | the assignment itself fails the script under `set -e`, with the same status; only the message differs, and 12000 occupied ports cannot be arranged in a test |
| `train-profile.sh` server never answers | the 60 s start-up deadline dropped | not equivalent, not asserted: a test would have to wait it out. A server that ends instead of answering is caught by the check before it, which is tested |
| `train-profile.sh` temporary files removed | `rm -rf "$work"` dropped | no requirement decides it: the runner is discarded after the job, and a local run leaves one directory under `TMPDIR` |
| `break-artifact.sh` jar exists | the `-f` guard dropped | the `python3` after it fails on the same input with the same status and changes no jar |
| `break-artifact.sh` program exists | the `-f` guard dropped | the `truncate` after it fails with the same status and leaves the archive as it was |

Reproduce: in a copy of `tests/release`, replace one check at a time with one that always holds and
run `python3 -B -m unittest test_release_scripts` against the copy.

## `smoke.sh` (one check neutralised at a time)

mutmut does not read shell. Each check of the command-line, server and container flows - every
`fail`, every comparison, the time limit, the restart and the clean-up - was neutralised on its own
and `test_release_smoke.py` was run against the result: 34 mutants, 32 killed, 2 survived.

The run was made while the port search was still in `smoke.sh`. It has since moved to
`free-port.sh`, so that `train-profile.sh` uses the same one, and changed while moving: the
function used to call `fail` itself, which - running inside `port=$(free_port)` - ended only the
command substitution, and it now returns 1 while each caller reports the failure (`smoke.sh`
`fail`, `train-profile.sh` `die`). The survivor row below still reads correctly; the moved
function has not been mutated again.

The first round left 6 of 35. A count of timestamps could never fail after the exact comparison
before it and was removed; a server that hangs during a request, and the whole container flow, had
no test, and have one now.

| Survivor | Reason |
|---|---|
| `docker create` fails | the next command, `docker start` without a container, fails in its place; only the message differs |
| no free port in 50 attempts | needs 50 occupied random ports; without the message the server fails to bind and `start` fails |
