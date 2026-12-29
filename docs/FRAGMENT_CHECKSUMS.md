# Checksums of older page fragments

Status: built on a branch, not merged and not decided by a maintainer. The rules are
[FMT-228](../spec/FMT-disk-format.md#fmt-228--compact-reference-block) to FMT-230 and
[FMT-249](../spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum); this document says why
they hold, where each checksum comes from, what was counted and which choices are open. The proposal
came from a measurement of stores with 400 small commits.

## What changes

A page that changes is stored as a fragment, and a read needs up to *w* - 1 older fragments beside the
newest one, the *head* (w is the restore window). Until now the parent page named the key **and the
checksum** of every fragment of every child, and it is written again in every commit that changes one
child. The eight bytes of one checksum of one old fragment were stored again in each of these commits.

Now each checksum stands once.

```text
before   parent r9:  child A  key(r9) sum(r9)  key(r7) sum(r7)  key(r4) sum(r4)     child B ...
after    parent r9:  child A  key(r9) sum(r9)  key(r7)          key(r4)             child B ...
         page A r9:  kind V0 flags|0x40  2 sum(r7) sum(r4)  body
```

- The parent keeps the checksum of the head, and the keys and revisions of all fragments. A reader
  still knows every offset after reading the parent, so it asks for all fragments at once.
- The head keeps the checksums of its older fragments behind its envelope: one byte with their number,
  then eight bytes each, newest first. Envelope flag `0x40` says that they are there.
- Hash form 3 of a reference block says "a checksum for the head, none for older fragments". Form 1
  said "for both" and is refused.

A parent becomes smaller by 8 bytes for each older fragment of each child. A page with c older fragments
becomes larger by 1 + 8·c bytes.

## Why nothing that was detected is missed

Write *S(x)* for the checksum of the stored image of page *x*. The checksum covers every byte of the
image: envelope, checksum list and body.

1. *Head.* The parent has S(head), as before.
2. *Older fragment.* The head has S(older i). The list lies inside of the image that S(head) covers. A
   reader compares S(head) before it reads the list, so the S(older i) it takes from there is the one
   that was written, exactly as sure as the one it took from the parent before.
3. *Order.* Head first, then the older ones. All readers already did it in this order: the head decides
   whether older fragments are needed at all. No read waits for one more page. Only the comparison of an
   older fragment waits for the head, not its transfer.

So for a reader that starts at a parent:

| Damage | Detected by |
|---|---|
| a byte of the head, its checksum list included | S(head) in the parent |
| a byte of an older fragment | S(older i) in the head |
| the head replaced by an older version of the same page (*stale*), or by a valid page of another place (*swapped*) | S(head) in the parent |
| an older fragment replaced by a stale or a swapped page | S(older i) in the head |
| a fragment that another store or an earlier use of the same offset left there | the same two |
| a parent and a head that do not belong together, with a list that is missing, too short or too long | the comparison of the two numbers, named, and also with verification off |

**A page that is read alone.** Nobody could ever verify a page without the reference to it: its checksum
is not in the page. That stays. What changes is who can verify an *older* fragment. Before, it was the
parent of the head. Now it is the head, and so are three other places as before: when the fragment was
the head itself, a parent of that revision named it, and that parent is still in the file.

| Reader | Where its checksums come from |
|---|---|
| history of one record | each revision is opened by its own root; root, parents, head and older fragments are compared on the way down as in any read |
| page tools and a walk over the references of a store | the walk reaches a head through its parent and the older fragments through the list of the head; it has read the head before it needs them |
| a walk over the frames of the file, without references | nothing to compare with, as before. The page can be decoded: its list has its own length |
| backup | copies bytes and compares none, as before. A read of the copy compares as a read of the original |
| a column scan that takes the columns alone | reads the whole image when verification is on, and compares it; the list comes from that image |

**With verification switched off** nothing is compared, as before. The numbers of the two lists are.

## Where the checksums come from

One rule covers all cases. A writer that changes a page has read its head H through a reference R.

- If the new page names H as its first older fragment, its list is S(H), taken from R, followed by as many
  entries of the list of H as the new page names further fragments.
- If it names the fragment that H itself names (DIFFERENTIAL between two full pages), its list is that of H.
- If it names none, it has no list.

No checksum is ever computed from bytes that were read. A fragment that was damaged after it was written
can therefore not get a fresh checksum that makes the damage valid.

| Versioning type | Page kinds | What the new page names | List of the new page |
|---|---|---|---|
| FULL, every window | 1, 12, 21 | nothing | none |
| DIFFERENTIAL, w = 1 | 1, 12, 21 | nothing, each page is full | none |
| DIFFERENTIAL, w > 1, H is full | 1, 12, 21 | H | S(H) |
| DIFFERENTIAL, w > 1, H is a delta | 1, 12, 21 | the full page H names | the list of H, one entry |
| DIFFERENTIAL, the turn of a full page | 1, 12, 21 | nothing | none |
| INCREMENTAL, w = 1 | 1, 12, 21 | nothing | none |
| INCREMENTAL, record pages, w > 1 | 1, 21 | H and the first w - 2 of H; a full page too, which keeps its older entries (VER-305) | S(H), then the first w - 2 of H |
| INCREMENTAL, HOT leaves, w > 1 | 12 | the same until w - 1 are named; then a full page and nothing | the same; none |
| SLIDING_SNAPSHOT, w = 1 | 1, 12, 21 | nothing | none |
| SLIDING_SNAPSHOT, w > 1 | 1, 12, 21 | H and the first w - 2 of H. The oldest one falls out, what only it held is stored again | S(H), then the first w - 2 of H |
| every type, a window above 256 | 1, 12, 21 | at most 255 | at most 255 (VER-307) |

What can happen to a chain besides a commit:

| Event | Effect on the lists |
|---|---|
| *cut* by the window | the last entries are not taken over. The fragments that stay are the same as before |
| *restart* by a full page | the new page has no list; the next one starts with S(full page) |
| *split or merge* of a HOT leaf | the halves are new pages with all their entries: no older fragments, no list |
| an unchanged page in a commit that writes its parent | the new parent copies the reference: same key, same checksum, same keys of older fragments. The page is not written, its list stands |
| *flush before the commit* (a large transaction) | the page is written with the list of the committed chain. If the transaction changes it again, it reads its own page back as the head, takes the committed fragments through the list of that page, and builds the new list from them. The flushed version is in no list |
| *spill file* | the frame is copied into the data file byte for byte, its list with it |
| *revert* | the new revision starts from the root of the old one. The references of the old revision name the old heads, whose lists describe their chains. A page that is changed then gets S(old head) first |
| *truncation* | cuts the file behind a revision. Fragments point backward (TXN-617), so all fragments of a kept head are kept, and its list stays right. No list is written |
| *crash and recovery* | the same cut |
| *copy* of a store, backup, restore | bytes stay bytes. An export and import writes a new store |
| a cached page | keeps its list in memory with its frame. A page that is put together from several fragments for a writer keeps the list of its head |

## What it means for tamper evidence

[TAMPER_EVIDENCE_PLAN.md](TAMPER_EVIDENCE_PLAN.md) needs a hash that covers every byte a revision can
reach. The store is still such a graph: root, parents, head, and from the head to its older fragments. An
older fragment is one step further away from the root than before, and each step hashes the hash of the next
one. With a 32-byte digest instead of XXH3-64 the proof for a record needs the root, the parents, the
head and the older fragments it was put together from; these are the pages it needed before.

- The digest of a revision covers the older fragments of a page although the revision did not write them.
- Each digest of an older fragment would cost 32 bytes in each parent and each commit in the old form.
  It costs them once now.
- Hash form 2, reserved for the digest, then has to say the same as form 3: the head alone. The list of
  a page needs the wider entry as well. The `incompat` bit 3 of FMT-225 announces both.
- Erasing a fragment changes its digest. Before, all parents that named it had to be written again; now the
  one head that names it, and what stands above that head. The redirect page reserved in FMT-225 is not
  affected.

## Choices

A maintainer could decide each of these differently.

| Choice | Taken | Price of the other one |
|---|---|---|
| the number of checksums stands in the page | yes, one byte | without it, 1 byte less for each stored fragment, but no page with older fragments can be decoded without its parent: no page tool, no walk over frames, no probe of a header. A list that does not fit the reference would show only as a damaged body |
| hash form 3 and not 1 | 3 | reuse of 1 keeps one number free, but a store of the development form before this change would be read as damaged instead of refused by name |
| envelope flag `0x40` | the highest free one | `0x10` and `0x20` were free in all three kinds too. `0x04` is reserved for a second compression layer |
| the list of an older fragment | ignored | a reader could compare it with the list of the head, for the types that take entries over. It would find a writer's mistake and no damage that the checksum misses, and costs a comparison for each fragment |
| checksums of the older fragments behind an extension block | yes, block first | the other order saves nothing, and every reader of the shared envelope would have to know the flag |
