# Retired specification IDs

No adopted requirement IDs have been retired. TXN sample IDs retain their subjects.
Future retirements record the ID, former subject, replacement (if any), version and
reason under CONV-101; an ID is never reused.

## Retired before adoption

These IDs were drafted for 1.0 and withdrawn before the chapter was adopted. They are never
reused.

| ID | Former subject | Replacement | Version | Reason |
|---|---|---|---|---|
| FMT-213 | grouped HOT key prefixes (kind-12 body-mode bit `0x08`) | none; the bit is unassigned (FMT-210) | 1.0 | Maintainer decision 2026-11-30, before the format freeze. The native+PGO gate measured cold reads and commits slower with the packed leaf writer. On the SH1 t1m workload, group prefixes saved 19 MB of a 2.2 GB index-leaf volume, so the read cost of reconstructing grouped keys on every probe was not worth keeping in the frozen reader. |
| FMT-212 | one-byte key and value lengths of HOT leaf slots (body-mode bits `0x01`, `0x02`) | FMT-233, FMT-234, FMT-235 | 1.0 | A HOT leaf has one layout. Lengths are span columns, which take no byte when they are equal. |
| FMT-214 | HOT posting frames of reference (body-mode bit `0x10`, posting tag `01`) | FMT-235 | 1.0 | Ordinals of a whole leaf share one packed column. On the value index of the SH1 t100k contracts the ordinary values take 32.70 MB, the frames would take 10.96 MB and the columns 8.34 MB. |
| FMT-215 | same-frame HOT value sharing (kind-12 body-mode bit `0x04`) | none; the bit is unassigned (FMT-210) | 1.0 | Maintainer decision 2026-11-30, as for FMT-213. Value aliases saved 55 MB on the same workload, mostly in CHANGE_LOG leaves. Every 1.0 reader would have had to resolve and validate aliases forever. |
| QRY-205 | reserved in the first draft of the QRY chapter for claiming `avg`, `min` and `max`; never specified | none; those aggregates are not claimed | 1.0 | The chapter reserves the ID and claims no such aggregate, so it is recorded here as unusable. |
| REST-218 | missing node-hash precondition (a non-root update or delete on a hash-enabled resource without `If-Match` answered 400) | [REST-204](REST-api.md#rest-204--conditional-write-token-preconditions), [REST-211](REST-api.md#rest-211--conditional-write-failure-response) | 1.0 | It was the interim contract of the node-hash mechanism and said so. The revision token replaced that mechanism in every hash mode: `If-Match` is optional unless the resource persists `requirePreconditions`, a missing required one answers 428 and a stale one 412. |

## Superseded wording, IDs retained

These IDs keep their subject and are not retired or reusable; only their mechanism changed
while both chapters are still drafts for adoption. The former wording is recorded so a reader
of an earlier draft can see what was replaced and why.

| ID | Subject | Superseded wording | Replaced by | Version | Reason |
|---|---|---|---|---|---|
| REST-204 | optimistic preconditions on update and delete | "Where hash preconditions apply, update/delete MUST accept If-Match and the legacy request ETag form, stripping surrounding quotes and comparing the numeric node hash under writer ownership. Malformed, missing or stale required values MUST return 400 without committing. For HashType.NONE no hash precondition is available." | REST-204 token wording; REST-211, REST-212, TXN-311 | 1.0 | node hashing defaults to NONE for 1.0 (CONF-104), so a bare-hash precondition protects nothing by default. The replacement is an opaque `<incarnation-hex>.<revision>` token with a cryptographically secure random 64-bit incarnation id (FMT-209), checked against per-record modification stamps; hashes are not used as preconditions in any hash mode, because a 64-bit non-cryptographic hash is evidence of equal content and not proof (TXN-311 rationale). Stale tokens now map to 412 and a missing required token to 428 |
| REST-205 | ETag output | "HEAD MUST return the selected node's hash in ETag when hashing is available, with no serialized body. GET ETag behavior MUST match the schema's selected single-revision cases; disabled hashing MUST NOT invent a concurrency token." | REST-205 token wording | 1.0 | the ETag combines the served revision with its resource incarnation id, so it has the same form in every hash mode and the empty-ETag case for HashType.NONE disappears; the node hash is no longer an entity tag at all |
| CONV-103 | specification before implementation | "Changed logic MUST receive mutation testing; each surviving or uncovered mutant needs either a stronger test or an explicit equivalent/unreachable justification." | CONV-103 four-resolution wording; CONV-201 to CONV-204 | 1.0 | a free-text justification in a PR could not be read by CI, so the PR mutation lane could only pass with every changed-line mutant detected. Equivalence is now a machine-checked per-mutant record; an "unreachable" mutant shows code without observable effect, which is removed rather than justified, and internal-peeking tests no longer count as resolution |
| FMT-210 | HOT leaf envelope | flags `0x04` (u16 slot directory) and `0x08` (body-mode byte with bits `0x01`, `0x02`, `0x10`); "Every 1.0 reader MUST read all defined modes of kinds 12 and 9, independent of writer policy. A reader that keeps a decoded leaf in its leaf page cache MUST admit it in mode zero" | FMT-210 envelope without modes; FMT-233 to FMT-236 | 1.0 | one layout per structure (FMT-404), and leaves are read as stored: expanding a packed leaf on cache admission made cold reads slower in the November gate |
| FMT-211 | HOT leaf framing | "The directory MUST contain one u16 LE offset per slot, in key order, relative to the first byte of the slot region", followed by slots of `[u16 length][suffix][u16 length][value]` and a physical slot-region length in the header | FMT-211 field table; sections of FMT-233 to FMT-235 | 1.0 | the directory and the two lengths took 11.0 of the 58.5 MB of the SH1 t100k value index |
| FMT-217 | HOT leaf writer policy | "The writer MUST emit every kind-12 frame in mode zero, full and sparse alike, with the u16 slot directory of FMT-211" | FMT-217 key-form rule | 1.0 | there is no mode left to choose |
