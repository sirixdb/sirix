------------------------------ MODULE Truncate ------------------------------
(* Truncation, revert and later commits of one writer against readers that open a revision, and the *)
(* caches of the process.                                                                           *)
(* Code: AbstractResourceSession (beginNodeReadOnlyTrx, assertAccess, setLastCommittedUberPage),     *)
(* NodeStorageEngineReader.loadRevRoot, RevisionRootPageCache.get, ShardedPageCache                  *)
(* (getOrLoadAndGuard), NodeStorageEngineWriter.truncateStorageToUnderCommitLock,                    *)
(* FileChannelWriter.truncateTo, AbstractNodeTrxImpl.revertTo, TruncationFence.                      *)
(* A revision has one root and one page. The content is the identity of the commit that wrote it.    *)
(* Page addresses are used again after a truncation: the page of revision r always lies at r.        *)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
  MaxRev, MaxAtt, MaxTrunc,
  Readers,        \* threads that open a revision, read it and close, again and again
  MaxOpens,
  UseAfterCut,    \* whether the caller commits through the same writer after a truncation (documented as forbidden)
  Fenced,         \* repair of finding 1: a truncation refuses open readers of what it removes and admits none meanwhile
  Keyed           \* repair of finding 1: cache keys hold the incarnation, and a truncation starts a new one

None == -1
Rev == 0..MaxRev
Inc == 0..MaxTrunc

VARIABLES
  wpc, head,
  file,       \* [Rev -> content | None]: what a read of the file returns
  hist,       \* [Rev -> content | None]: what the resource promises now
  inc,        \* incarnation of the resource
  rootC,      \* cache of revision roots by incarnation and revision number
  pageC,      \* cache of pages by incarnation and address
  base,       \* revision that the cursor of the writer stands on, and its content
  copied,     \* whether each revert so far copied what the resource promised
  built,      \* whether each commit so far continued the content that the resource promised
  target, att, nTrunc,
  r           \* [Readers -> [pc, rev, want, got, opens, inc, held, adm]]; held: registered as open

vars == <<wpc, head, file, hist, inc, rootC, pageC, base, copied, built, target, att, nTrunc, r>>
Closed == [pc |-> "closed", rev |-> 0, want |-> None, got |-> None, opens |-> 0, inc |-> 0, held |-> FALSE, adm |-> <<-1, FALSE>>]

Empty == [i \in Inc |-> [x \in Rev |-> None]]

Init ==
  /\ wpc = "run" /\ head = 0 /\ att = 0 /\ nTrunc = 0 /\ target = 0
  /\ file = [x \in Rev |-> IF x = 0 THEN 0 ELSE None] /\ hist = file
  /\ inc = 0 /\ rootC = Empty /\ pageC = Empty
  /\ base = [rev |-> 0, c |-> 0] /\ copied = TRUE /\ built = TRUE
  /\ r = [t \in Readers |-> Closed]

W == <<wpc, head, file, hist, inc, base, copied, built, target, att, nTrunc>>

-----------------------------------------------------------------------------
(* A reader: check of the revision, root through the cache, page through the cache.                  *)
\* TruncationFence.admission: another one with each attempt to truncate, and again when it ends.
Admission == <<nTrunc, wpc = "run">>
Blocked(x) == Fenced /\ wpc # "run" /\ x > target
Admit(t) ==
  /\ r[t].pc = "closed" /\ r[t].opens < MaxOpens
  /\ \E x \in 0..head : ~Blocked(x) /\ r' = [r EXCEPT ![t] = [pc |-> "root", rev |-> x, want |-> hist[x], got |-> None, opens |-> @.opens + 1,
                                                 inc |-> inc, held |-> ~Fenced, adm |-> Admission]]
  /\ UNCHANGED <<W, rootC, pageC>>
\* The open reader is entered in the map of its session and looks at the admission again; if that is another
\* one it closes itself and starts over.
Register(t) ==
  /\ Fenced /\ ~r[t].held /\ r[t].pc \in {"page", "open"}
  /\ r' = IF r[t].adm = Admission THEN [r EXCEPT ![t].held = TRUE] ELSE [r EXCEPT ![t].pc = "closed"]
  /\ UNCHANGED <<W, rootC, pageC>>
\* A hit, or a read of the file whose result enters the cache in a later step.
Root(t) ==
  /\ r[t].pc = "root"
  /\ LET x == r[t].rev  c == rootC[r[t].inc][r[t].rev] IN
     IF c # None THEN r' = [r EXCEPT ![t].pc = "page", ![t].got = c]
     ELSE IF file[x] = None THEN r' = [r EXCEPT ![t].pc = "error"]
     ELSE r' = [r EXCEPT ![t].pc = "rootput", ![t].got = file[x]]
  /\ UNCHANGED <<W, rootC, pageC>>
RootPut(t) ==
  /\ r[t].pc = "rootput" /\ rootC' = [rootC EXCEPT ![r[t].inc][r[t].rev] = r[t].got]
  /\ r' = [r EXCEPT ![t].pc = "page"] /\ UNCHANGED <<W, pageC>>
\* The root holds the address and the checksum of its page: other bytes from the file are refused, a
\* cached page is not checked again.
Page(t) ==
  /\ r[t].pc = "page"
  /\ LET x == r[t].rev  c == pageC[r[t].inc][r[t].rev] IN
     IF c # None THEN r' = [r EXCEPT ![t].pc = "open", ![t].got = c]
     ELSE IF file[x] = None \/ file[x] # r[t].got THEN r' = [r EXCEPT ![t].pc = "error"]
     ELSE r' = [r EXCEPT ![t].pc = "pageput"]
  /\ UNCHANGED <<W, rootC, pageC>>
PagePut(t) ==
  /\ r[t].pc = "pageput" /\ pageC' = [pageC EXCEPT ![r[t].inc][r[t].rev] = r[t].got]
  /\ r' = [r EXCEPT ![t].pc = "open"] /\ UNCHANGED <<W, rootC>>
Close(t) ==
  /\ r[t].pc \in {"open", "error"} /\ r' = [r EXCEPT ![t].pc = "closed", ![t].held = FALSE]
  /\ UNCHANGED <<W, rootC, pageC>>
\* Another thread closes the session while this one loads: nothing holds the revision, the load goes on.
SessionCloses(t) ==
  /\ r[t].held /\ r[t].pc \in {"root", "rootput", "page", "pageput"}
  /\ r' = [r EXCEPT ![t].held = FALSE, ![t].adm = <<-1, FALSE>>]
  /\ UNCHANGED <<W, rootC, pageC>>

(* The writer.                                                                                       *)
\* A commit that stores its difference reads the new revision through the caches and so fills them.
Commit ==
  /\ wpc = "run" /\ head < MaxRev /\ att < MaxAtt
  /\ att' = att + 1
  /\ file' = [file EXCEPT ![base.rev + 1] = att + 1] /\ hist' = [hist EXCEPT ![base.rev + 1] = att + 1]
  /\ head' = base.rev + 1 /\ base' = [rev |-> base.rev + 1, c |-> att + 1]
  /\ \/ UNCHANGED <<rootC, pageC>>
     \/ LET new == base.rev + 1
            root == IF rootC[inc][new] # None THEN rootC[inc][new] ELSE att + 1
            Fill(c) == [c EXCEPT ![inc][base.rev] = IF @ = None THEN base.c ELSE @]
        IN /\ rootC' = [Fill(rootC) EXCEPT ![inc][new] = root]
           \* The bytes in the file have to fit the root; the read fails otherwise and only the diff is missing.
           /\ pageC' = [Fill(pageC) EXCEPT ![inc][new] = IF @ = None /\ root = att + 1 THEN att + 1 ELSE @]
  \* The new page is the old one, as the cache has it, with the change.
  /\ built' = (built /\ (pageC[inc][base.rev] # None => pageC[inc][base.rev] = base.c))
  /\ UNCHANGED <<wpc, inc, copied, target, nTrunc, r>>
\* revertTo reads the older revision through the caches and writes it as a new one.
Revert ==
  /\ wpc = "run" /\ head > 0 /\ head < MaxRev /\ att < MaxAtt
  /\ \E x \in 0..(head - 1) :
       copied' = (copied /\ (IF pageC[inc][x] # None THEN pageC[inc][x] ELSE file[x]) = hist[x])
  /\ file' = [file EXCEPT ![head + 1] = att + 1] /\ hist' = [hist EXCEPT ![head + 1] = att + 1]
  /\ att' = att + 1 /\ head' = head + 1 /\ base' = [rev |-> head + 1, c |-> att + 1]
  /\ UNCHANGED <<wpc, inc, built, target, nTrunc, rootC, pageC, r>>
\* Other resources need the room.
Evict ==
  /\ wpc = "run" /\ rootC' = Empty /\ pageC' = Empty /\ UNCHANGED <<W, r>>
Conflict(x) == \E t \in Readers : r[t].held /\ r[t].rev > x
Truncates == wpc = "run" /\ head > 0 /\ nTrunc < MaxTrunc /\ (\E x \in 0..(head - 1) : target' = x) /\ nTrunc' = nTrunc + 1
\* beginRemoval: the admission is replaced first, the readers are looked at second.
TruncFence ==
  /\ Fenced /\ Truncates /\ wpc' = "check"
  /\ UNCHANGED <<head, file, hist, inc, base, copied, built, att, rootC, pageC, r>>
TruncRefused ==
  /\ wpc = "check" /\ Conflict(target) /\ wpc' = "run"
  /\ UNCHANGED <<head, file, hist, inc, base, copied, built, target, att, nTrunc, rootC, pageC, r>>
TruncBeacons ==
  /\ \/ ~Fenced /\ Truncates
     \/ wpc = "check" /\ ~Conflict(target) /\ UNCHANGED <<target, nTrunc>>
  /\ wpc' = "publish"
  /\ UNCHANGED <<head, file, hist, inc, base, copied, built, att, rootC, pageC, r>>
TruncPublish ==
  /\ wpc = "publish" /\ head' = target /\ wpc' = "cut"
  /\ hist' = [x \in Rev |-> IF x > target THEN None ELSE hist[x]]
  /\ UNCHANGED <<file, inc, base, copied, built, target, att, nTrunc, rootC, pageC, r>>
TruncCut ==
  /\ wpc = "cut" /\ file' = [x \in Rev |-> IF x > target THEN None ELSE file[x]] /\ wpc' = "clear"
  /\ UNCHANGED <<head, hist, inc, base, copied, built, target, att, nTrunc, rootC, pageC, r>>
TruncClear ==
  /\ wpc = "clear"
  /\ rootC' = Empty /\ pageC' = Empty
  /\ inc' = IF Keyed THEN inc + 1 ELSE inc
  /\ wpc' = "run"
  /\ base' = IF UseAfterCut THEN base ELSE [rev |-> target, c |-> file[target]]
  /\ UNCHANGED <<head, file, hist, copied, built, target, att, nTrunc, r>>

Writer == Commit \/ Revert \/ Evict \/ TruncFence \/ TruncRefused \/ TruncBeacons \/ TruncPublish \/ TruncCut \/ TruncClear
Reader(t) == Admit(t) \/ Register(t) \/ Root(t) \/ RootPut(t) \/ Page(t) \/ PagePut(t) \/ Close(t) \/ SessionCloses(t)
Next == Writer \/ \E t \in Readers : Reader(t)
Spec == Init /\ [][Next]_vars /\ WF_vars(TruncRefused \/ (wpc = "check" /\ TruncBeacons) \/ TruncPublish \/ TruncCut \/ TruncClear)
             /\ \A t \in Readers : WF_vars(Root(t) \/ RootPut(t) \/ Page(t) \/ PagePut(t) \/ Close(t))

-----------------------------------------------------------------------------
\* VER-101, TXN-201: a reader that got its revision reads what that revision held when it was admitted.
AnswerIsRight == \A t \in Readers : r[t].held /\ r[t].pc = "open" => r[t].got = r[t].want
\* TXN-201: an admitted reader of a revision that is still there does not fail.
KeptIsReadable == \A t \in Readers : r[t].pc = "error" /\ (r[t].held \/ r[t].adm = Admission) => hist[r[t].rev] # r[t].want
\* TXN-404, last sentence: nothing in memory answers for a revision under a freed number.
CachesAreCurrent ==
  wpc = "run" => \A x \in Rev : /\ rootC[inc][x] # None /\ x <= head => rootC[inc][x] = hist[x]
                                /\ pageC[inc][x] # None /\ x <= head => pageC[inc][x] = hist[x]
\* TXN-403: a revert copies the content of the revision that the caller named.
RevertCopies == copied
\* TXN-302, TXN-404: a commit stores the content that the resource shows, with its own change.
CommitBuilds == built
\* TXN-404, VER-101: a commit continues the history that the resource shows.
Continues == base.rev = head \/ wpc \notin {"run"}
\* TXN-404: with the fence no reader of a removed revision is left.
NoReaderAbove == Fenced => \A t \in Readers : r[t].held => r[t].rev <= head
Progress == \A t \in Readers : r[t].pc = "root" ~> r[t].pc = "closed"
=============================================================================
