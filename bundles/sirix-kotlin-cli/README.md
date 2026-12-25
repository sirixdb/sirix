# SirixDB Kotlin CLI

The CLI opens local Sirix databases. Run `sirix-cli --help` for commands and
command-specific help for options. `restore` restores a database backup; it is
separate from reverting a resource revision.

See the [agent quickstart](../../docs/AGENT_QUICKSTART.md) for JVM and JSONiq
as-of reads, diffs, whole-resource revert and cold reopen, and the
[REST quickstart](../../docs/QUICKSTART.md) for the server workflow.

## Exit status

A command ends with 0 on success and 1 on a failure. It ends with 3 when the outcome of its commit
is unknown: a force of the commit failed, so the revision may or may not exist
([TXN-705](../../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
The command then prints the revision and its commit timestamp on standard error. Do not run it
again before `resource-history` shows whether that revision exists with that timestamp.
