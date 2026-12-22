# Mutation dispositions of the release scripts

Self-mutation record for the scripts behind [OPS-104 and OPS-105](../../../spec/OPS-operations.md),
kept by the rules of the [sibling record](MUTATION_DISPOSITIONS_DCO_SIGNOFF.md): a survivor is
answered by a behaviour test derived from the requirement, by removing code without an observable
effect, or by a reason below. No test was written to kill a mutant.

## `maven_central.py` (mutmut 3.8.1)

Blobs: `maven_central.py` `1655ccfa99da4e07cba3f1f28252090e19cc2f71`, `tests/test_maven_central.py`
`d054a30349f698df4dacccee7bf2198f13c33e2f`. **155 mutants, 147 killed, 8 survived**, 0 timeouts.
The first round left 26 of 152: nothing asserted that each command performs its own action on the
portal, which is what the release workflow calls. `CommandTest` now does.

The run was made on those blobs. The `await-validated` command was removed afterwards - the Gradle
plugin already waits for the portal's validation - and with it the two survivors it owned, so the
rows below are what is left of that run. The remaining code is unchanged since it; a later run has
to be recorded with its own blobs.

| Survivors | Change | Reason |
|---|---|---|
| `__init__` 3 | text around "MAVEN_CENTRAL_TOKEN is not set" | equivalent for the contract: the message still names the variable, the status is 1 |
| `call` 9, 10 | letter case of the `Authorization` header name | equivalent: HTTP header names are case-insensitive and `urllib` rewrites the case |
| `call` 12, 14, 15 | 60 s request timeout changed or removed | not equivalent, not asserted: a test would have to wait it out. The job's `timeout-minutes` bounds the call as well, and a cancelled job publishes nothing |

Reproduce as described in the sibling record, with `source_paths = maven_central.py`.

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
