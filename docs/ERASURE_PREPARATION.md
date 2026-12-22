# Erasure preparation: what node hashes remember

Status: **notes**, kept with the code. They record one decision taken for 1.0 and the consequence a
caller has to weigh. They are not legal advice.

SirixDB keeps every revision. That is the point of it, and it is also why removing a value is not a
matter of overwriting it in place: the value, or something derived from it, can survive in more than
one structure. This page covers one of those structures — the optional per-node subtree hash — and
states what is and is not settled.

## The decision

**Node hashes are off by default since 1.0.** A resource created without an explicit
`hashType(...)` uses `HashType.NONE`:

| Entry point | Default |
|---|---|
| `ResourceConfiguration.Builder` (Java API) | `NONE` (`ResourceConfiguration.DEFAULT_HASH_TYPE`) |
| `BasicJsonDBStore` / `BasicXmlDBStore`, `jn:store` / `xn:store` options | `NONE` (resolved from the same constant) |
| Kotlin CLI (`create-resource`, `create`) | `NONE` |
| REST (`?hashType=`) | `NONE` (unchanged — the REST server never defaulted to hashes) |

Hashing stays available as an explicit, per-resource choice: `hashType(HashType.ROLLING)`,
the `hashType` store option, `?hashType=ROLLING` on REST resource creation,
`--hash-type ROLLING` on the CLI create commands, or
`-Dsirix.hashType=ROLLING` to restore the old Java default for a whole JVM. The query stores
also accept the legacy `-DhashType` override, which takes precedence over `sirix.hashType` there.
REST still defaults to `NONE` unless its creation request explicitly supplies `hashType`.

POSTORDER is removed for 1.0, by the maintainer's decision of 2026-11-28: the supported kinds are
NONE and ROLLING. Every creation surface refuses any other value before it creates or changes
anything, and resource settings that carry one are refused on read
([CONF-111](../spec/CONF-configuration.md#conf-111--supported-hash-kinds)).

An **existing** resource with NONE or ROLLING is not affected and needs no migration. The hash kind
is persisted in the resource settings and read back on open, so a store created with rolling hashes keeps them and keeps
maintaining them.

## Why off is the default

A leaf's own hash is computed over its key, its parent's key, its kind, its left neighbour, its
field-name key and its **raw value**. With `ROLLING`, a container's *stored* hash is its own hash
plus 77081 times the sum of its children's hashes. So every ancestor up to the document root
carries a term that depends on the leaf's value, in every revision in which that value existed.

Everything in that computation except the value itself is known to whoever holds the store.
A guess can therefore be checked: rebuild the hash with a candidate value and compare. For a date of
birth, a postcode, a diagnosis code or a yes/no field, the candidate set is small enough to
enumerate. This was reproduced against the engine — five guesses to confirm a date of birth — during
the 1.0 erasure/format design review.

Hashes off is the only default under which a value removed from a store leaves no such confirmable
residue. It also removes the stored hash of every container record and the hash maintenance work on
every commit. For the current count behavior and the proposed independent choice, see
[Descendant counts](#descendant-counts).

**Stored versus derived.** What `HashType.NONE` removes is the *stored* hash. A container
(`ObjectNode`, `ArrayNode`, `ElementNode`) then reads back `0`. A leaf — a JSON string, number,
boolean or null, an XML text, comment, processing instruction or attribute — stores no hash in any
mode and *derives* it from its present fields on every read (`StringNode#getHash`), so `getHash()`
and `sdb:hash` can still answer non-zero there. That derivation is no residue: it is computed on
demand from the value the caller already holds, it is not persisted with `HashType.NONE`, and it
aggregates nothing. The oracle in the section above needs the *container's* stored aggregate, which
is exactly what is gone.

## Capabilities and trade-offs

Turning hashes **on** is a legitimate choice for a resource that holds no data anybody may ask you
to erase. It buys:

* `sdb:hash` as a subtree aggregate, and with it hash-based change detection across
  `jn:all-times`;
* the hash-optimized diff route, which can skip a subtree whose stored hash is unchanged.

A resource with hashes also stores descendant counts. A container's own hash covers its count, so
hashes cannot be kept without counts.

For the current REST precondition mechanism and its planned replacement, see the
[README](../README.md#bitemporal-queries).

## Descendant counts

Stored descendant counts do not depend on node hashes. A resource stores them when it is created
with `descendantCounts` true, which is the default, with or without hashes; created with
`descendantCounts` false it stores none, and a count read is refused instead of answered with 0.
Hashes still require counts. Choose the value at creation: `descendantCounts(false)` on the
resource builder, the `descendantCounts` store option, `?descendantCounts=false` on REST resource
creation, or `--descendant-counts false` on the CLI create commands. It cannot be changed
afterwards. The streaming-import part of the maintenance
([TXN-903 to TXN-905](../spec/TXN-transactions-durability.md#txn-903--close-time-computation-during-streaming-imports))
and the write-path measurement gate (TXN-908) are still to come.
The creation option and its default belong to
[CONF-110](../spec/CONF-configuration.md#conf-110--descendant-count-setting), the record layout to
[FMT-501](../spec/FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records), and the
counted-record definition and maintenance to
[TXN-901 to TXN-908](../spec/TXN-transactions-durability.md#txn-901--descendant-count-definition-and-exactness).
Reader behavior when counts are disabled belongs to
[JAPI-112](../spec/JAPI-java-api.md#japi-112--descendant-count-option-and-honest-refusal),
[REST-215](../spec/REST-api.md#rest-215--descendant-counts-in-serialized-metadata) and
[QRY-701](../spec/QRY-query-execution.md#qry-701--sdbdescendant-count-answers-or-refuses).

A count is computed from the shape of the tree alone, never from a value, so it gives no oracle for
confirming a guessed value. It is still a residue of a different kind: every ancestor of a removed
subtree records, in each revision in which the subtree existed, how many records it held. A future
eraser has to rewrite those ancestor counts as well as the records it removes.

Without hashes the diff compares nodes. The existing differential fixtures
(`JsonDiffHashEquivalenceTest`, `XmlDiffHashEquivalenceTest`) require byte-identical diffs
with and without hashing, and `DiffFactoryHashKindTest` checks that a hashless resource
refuses the hash shortcut. Those fixtures generate no move and no rename, which is how the hashed
diff came to miss a reorder ([write-up](postmortems/rolling-hash-position-blind-own-hashes.md));
`HashedDiffEditSequenceTest` and the hashed-diff reorder matrices cover those edits since, and
[TXN-909](../spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers) states what a
node's hash covers. An equal hash stays 64-bit, non-cryptographic evidence of equal content.

These hashes never were a security control: they are XXH3-64, recomputable by anyone. See the
[storage integrity limits](DISK_FORMAT.md#3-integrity) and the
[tamper-evident ledger proposal](TAMPER_EVIDENCE_PLAN.md).

## What this page does not settle

Hashes off removes one residue. It is not erasure, and the following are **not** implemented:

* **Blinded hashes** — a hash salted with a secret that is destroyed with the data, which would let
  a resource keep node hashes *and* be erasable. Not in 1.0.
* **An eraser** — removing a subtree from every revision by rewriting the pages that hold it.
* **Retention** — dropping whole old revisions and reclaiming their space.
* **Page-checksum residue** — a record page's parent stores the XXH3-64 of that page's bytes, which
  is the same kind of oracle for anyone able to reproduce the page. Record pages now carry random
  salts by default; destroying those salts during a future erasure is separate from disabling node
  hashes, and no eraser exists yet.
* **Other copies** — REST multipart uploads, backups and replicas are outside this page.
* **Descendant-count residue** — the ancestor counts described above. No eraser rewrites them yet.

Until those exist, the honest statement is: a value written to a SirixDB store stays recoverable from
that store's history. Choosing `HashType.NONE` means a *future* erasure of it will not be defeated by
the node hashes.
