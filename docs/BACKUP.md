# Backup & Restore

Persistent SirixDB resources use append-only files: a copy of the database directory taken
while no resource writer is active preserves their committed history. IN_MEMORY state is excluded
under [TXN-615](../spec/TXN-transactions-durability.md#txn-615--in-memory-state-lives-with-the-open-database).
The `io.sirix.backup.BackupManager` API automates this safely for a *live* database from within
its owning process. The `backup`/`restore` CLI verbs use the same API.
Sirix has no streaming or incremental backup tool.

To move a JSON database to an installation with another disk format, or to keep its history as text,
use [an export](EXPORT_IMPORT.md).

Backup and restore apply the strict [store feature policy](DISK_FORMAT.md#uberpage-store-feature-words)
before opening resources or creating a target, including hidden derived resources in the preflight.
Retirement tombstones are not resources and are ignored by that preflight.

Backup and restore are durable when they return successfully, under
[TXN-616](../spec/TXN-transactions-durability.md#txn-616--directory-entry-durability).
That requirement owns the file-content and directory-entry barriers, including existing empty
targets, and the strict `SirixIOException` failure contract for unsupported directory barriers.

## Backup (CLI)

```bash
sirix-cli --location /path/to/database backup /path/to/backup-dir
# verbose summary (per-resource revision + bytes):
sirix-cli -l /path/to/database backup /path/to/backup-dir -v
```

- The target directory must not exist yet (or be empty). On failure, cleanup attempts to remove
  the partial target and recreate the empty directory if it pre-existed. Cleanup is best effort:
  if filesystem cleanup itself fails, discard any remaining partial target before retrying.
- If the process is killed, nothing cleans up. What it leaves is refused as "not a SirixDB database
  directory", by a restore too: `dbsetting.obj` enters the target of a backup or restore last. Delete it.
- Works for JSON and XML databases (the type is read from `dbsetting.obj`).

### What a backup contains

Per backed-up resource, its whole directory: `data/sirix.data`, `data/sirix.revisions`,
`ressetting.obj`, `indexes/` and `update-operations/`, plus the database-level `dbsetting.obj` and
`keyselector/`.

It also contains each backed-up resource's hidden `<name>$derived` resource, when it has one. That
is a resource of its own holding the temporal-aggregate data the public resource listing hides; a
backup without it restores a database whose aggregate queries silently fall back to a full scan
([TXN-613](../spec/TXN-transactions-durability.md#txn-613--backups-include-derived-resources)).
`BackupSummary.derivedResources()` names them, and the CLI prints them (`Derived resources
(temporal aggregates): …`) even without `-v`.

Not contained: the IN_MEMORY resources named in `BackupSummary.notBackedUp()` (and their derived
state) under TXN-615, retirement tombstones, and the runtime files listed below.

### What it guarantees

- **One start snapshot** ([TXN-614](../spec/TXN-transactions-durability.md#txn-614--backup-start-snapshot-and-fail-fast-resource-drop)). The backup holds
  exactly the persistent resources that existed at one instant, its start, each with its history up to
  the revision that was current then (reported in the summary). At the start the backup holds the
  writer lock of every one of those resources (the semaphore `beginNodeTrx` uses, shared across every
  open handle in the JVM) just long enough to read their heads. Resources created and revisions
  committed later are not in the backup.
- **Writers continue during the copy.** Committed bytes never change and later commits only append, so
  the copy takes `sirix.data` and `sirix.revisions` up to the pinned revision without holding a writer
  lock. The beacons and the resource settings, which commits replace, are read at the start.
- **Dropping is refused, not waited for.** Until the backup ends, `removeResource` of a resource it
  pinned, a replacement of it (`beginResourceReplacement`) and `Databases.removeDatabase` fail at once
  with a "backup in progress" error and change nothing. Resources outside the snapshot, IN_MEMORY ones
  included, can be dropped. Overlapping backups of one database are allowed; each releases only its
  own pins.
- **Consistent derived resources.** A hidden derived resource is written by the database's own
  maintainer thread rather than by a caller's transaction, so its writer semaphore stays taken for
  that maintainer's lifetime and is useless as a copy barrier. At the start, while the source's writer
  is held, the backup takes the maintainer's *history lock* — the lock every derived publication,
  aggregate fold, summary fold and rewind takes — and pins the derived store's committed revision, so
  the derived copy never refers beyond the source copy. A derived store legitimately lags its source; the restored
  copy resumes from its own durable frontier (TXN-612) and catches up. A pending truncation rewind
  causes a refusal naming the derived resource. The durable frontier and mappings are checked against
  the copied source head during backup and restore; a later mapping is rejected.
- **Fresh derived verification.** Derived-store verification reads the copied bytes with private
  revision metadata and page caches. A failed copy can be retried at the cleaned target without
  reusing the previous copy's offsets, hashes, revision index or superblock validation. An existing
  nonempty store must have a committed beacon; intact revision-0 records and pages cannot substitute
  for missing beacons.
- **Live cache ownership.** Derived-store verification uses private caches without changing the live
  allocator pressure handler, during either successful or failed backup/restore.
- **Resource IDs.** The target metadata reserves every copied resource ID, including hidden siblings
  created or rebuilt after the initial database metadata copy.
- **Crash-recovered state.** Acquiring the writer locks at the start first runs the engine's leftover-commit
  recovery (stale `.commit` marker truncation), so the backup never captures a torn in-flight
  commit.
- **Full history.** SirixDB never rewrites old revisions, so the backup contains *all*
  revisions up to the start of the backup, per resource.
- **Every page kind.** The copy ends with the pinned revision root, and a commit writes that root
  last. So the symbol tables and dictionaries below the value page, the older page fragments with their
  checksums, and every index are in it. `BackupOfHistoriesTest` compares each restored revision with a
  model of what was written, for the four versioning types, JSON and XML, with commits during the copy.
- **Independence.** Commits made to the original after the start of the backup do not affect it.
- **Skipped resources.** `BackupSummary.notBackedUp()` lists the IN_MEMORY resources omitted
  under TXN-615. The CLI prints these names even without `-v`; their files and settings are
  excluded along with their derived state.
- Runtime files are skipped: the database `.lock` file, the per-resource intent-log
  (`log/`, including the `.commit` marker), atomic-write temporaries (`*.tmp*`) and the spill files of
  open writers and index builds.

### Caveats

- Invoke `BackupManager` within the running server for an online backup. Before using the
  standalone CLI, close the server's database handles: the CLI cannot open a database owned by
  another process. See the [database ownership rules](operations.md#10-known-limitations-and-operational-caveats).
- If another transaction holds a resource's writer lock when the backup starts, the backup **fails
  fast** (after the ~5 s lock-acquisition timeout). Retry when the writer is done, or use shorter
  transactions. While the backup starts it holds the writer locks it already has, so a new writer of
  such a resource waits until the start has ended.
- An interrupted backup defers the interrupt status until its writers, sessions and database handle
  are closed and partial-target cleanup has been attempted. It restores the caller's interrupt status
  at the outer boundary, including on failure; cancellation does not retain database ownership.
- If a derived resource's maintenance does not become quiescent within the same ~5 s, the backup is
  **refused** with a message naming that resource, rather than copying a store that is mid-build.
  Retry once its temporal-aggregate maintenance has caught up.
- `truncateTo` below a pinned revision is refused while the backup runs, with a
  `SirixRevisionInUseException` that names the backup's transaction
  ([TXN-404](../spec/TXN-transactions-durability.md#txn-404--explicit-truncate)). Repeat it once the
  backup has ended. Truncating to the pinned revision or above it is allowed.
- The backup keeps one session and one read-only transaction per resource open until it ends.
- The guarantees hold within the process that owns the database. Files changed behind its back by
  another program are not covered.

## Restore

```bash
sirix-cli --location /path/to/backup-dir restore /path/to/new-database
```

`--location` points at the **backup**; the positional argument is the directory the database is
restored to (must not exist yet or be empty). The restore:

1. validates the backup has the database directory structure,
2. copies it to the target, excluding runtime files and IN_MEMORY leftovers under TXN-615,
3. regenerates every restored resource's incarnation id before opening it, including copied
   hidden derived resources, while preserving history and last-revert metadata under
   [FMT-209](../spec/FMT-disk-format.md#fmt-209--conditional-write-resource-metadata), and invalidates
   copied diff caches under [FMT-218](../spec/FMT-disk-format.md#fmt-218--update-diff-sidecar-identity),
4. **verifies** the result. The hidden derived resources go first: a derived resource is internal and
   has no user session, so each one is opened through the tool storage path — strict feature
   compatibility, directory structure, the uber beacon, the revision-root page and the durable
   frontier/mapping metadata. Mappings beyond the copied source head are rejected. They are
   verified before the visible resources because opening a visible resource installs its derived
   maintainer, which rebuilds a derived store it cannot read — repairing exactly the damage this pass
   exists to report. Each visible resource is then opened with a read-only transaction at its most
   recent revision. Together this exercises superblock validation, beacon checksums, the checksummed
   revision slots and the page-checksum chain on the root page,
5. **reports** what it restored: `BackupSummary.resources()` for the visible resources and
   `BackupSummary.derivedResources()` for the hidden derived ones,
6. on failure applies the [best-effort target cleanup](#backup-cli) described above.

The restored database is fully independent of the original and can live at any path:
`dbsetting.obj` is re-bound to the actual directory on first open.

### Duplicate database-id re-keying

Every database carries a persisted id (used to key the global page caches). A restored copy
necessarily starts with the *same* id as its original. This is handled automatically: if both
directories are opened in the same JVM, the second one is transparently re-keyed to a fresh id
on open (its `dbsetting.obj` is rewritten, with a log message). A restored copy can therefore
run alongside its original without any manual step.

## Cold-copy alternative (stopped server)

If the SirixDB process is stopped (or the database is guaranteed to have no active writer), a
plain recursive copy preserves the committed history of its persistent resources:

```bash
cp -a /path/to/database /path/to/backup-dir     # or rsync -a
```

A cold copy includes the hidden `$derived` resources along with everything else, and may include
the runtime files the CLI skips (`.lock`, `log/.commit`, `*.tmp*`). `restore` accepts such copies
too and regenerates resource identities as described above. Opening the copied directory directly
preserves its copied incarnation ids; use `restore` to obtain fresh identities. Do **not** cold-copy
while a writer is active: a commit could interleave with the copy and leave the data/revisions pair
inconsistent; use `BackupManager` within the owning process for an online backup instead.

These copy commands do not establish the API's durable-on-return guarantee; use the backup API or
CLI when the completed copy must survive a power loss immediately.

Copying IN_MEMORY settings does not preserve their committed state; their lifetime and
leftover cleanup follow TXN-615.

Filesystem snapshots (LVM, ZFS) are safe only if the snapshot is atomic across all files of
the resource. ext4 + LVM is fine; per-file snapshots are not.

## Choices and their price

| Choice | The other way, and what it costs |
|---|---|
| Writers go on during the copy; the backup ends at the heads of its start. | Holding every writer lock for the whole copy would include nothing more, and every commit would wait for as long as the copy takes. |
| Dropping a pinned resource and truncating below a pin fail at once. | Waiting for the backup would hold the caller, and a server request with it, for the whole copy. Letting them through would lose revisions the backup promised. The price is that an idle or slow backup keeps both refused until it ends. |
| A killed backup or restore leaves a directory that is refused, and the caller deletes it. | Continuing one would need a journal in the target and a check of every byte already there. Starting again costs one full copy. |
| A restore opens the newest revision of each resource and does not read every page. | Reading every page would find damage of the backup medium at restore time, and would cost a full read of the database. Damage is found by the page checksums when a page is read. |
