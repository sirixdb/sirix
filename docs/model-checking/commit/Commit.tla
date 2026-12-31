------------------------------- MODULE Commit -------------------------------
(* One writer of one resource: explicit commit, crash, recovery, a failed force and explicit        *)
(* truncation, at the granularity of single writes and forces.                                      *)
(* Code: FileChannelWriter (writePageReference, stageTailLogEntry, writeUberPageReference,          *)
(* alignBeaconSlots, truncateTo), NodeStorageEngineWriter (commitWritePages, hardenCommit,          *)
(* truncateStorageToUnderCommitLock), AbstractResourceSession                                       *)
(* (truncateToLastSuccessfullyCommittedRevisionIfCommitLockFileExists).                             *)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
  MaxRev,       \* highest revision
  MaxAtt,       \* how many commit attempts; each has its own identity
  RingCap,      \* entries of the tail log
  MaxCrash,     \* power failures
  MaxFail,      \* failed forces and ordinary failures
  MaxTrunc,     \* explicit truncations
  MarkerLoss,   \* whether a power failure may lose the unforced directory entry of the marker
  TruncRepair,  \* the repair of findings 3 and 5: a truncation sets the marker and gives the frontier a second whole beacon
  RecordRepair  \* the repair of finding 4: recovery writes the records of the tail log again and forces them

Rev   == 0..MaxRev
Slot  == {"P", "S"}
Idx   == 0..(RingCap - 1)
Zero  == -1
Torn  == -2
NoEnt == <<-1, -1>>
None  == "none"
NoRing == [i \in Idx |-> NoEnt]

VARIABLES
  cache,        \* [pg, bc, pd, rc]: what a read sees (operating system cache)
  disk,         \* the same on the device
  dirty,        \* what is written and not yet forced
  marker,       \* [c, d]: log/.commit
  mem,          \* memory of the process: ring (staged: initialised), hd (durable records), pre (allocated slots), settled, need and rw (recovery; rw is the next record to write again)
  pc, rev, att, shadow, src, target,
  head,         \* published revision
  hist,         \* acknowledged content: hist[r+1] is the attempt that wrote revision r
  doubt,        \* what else may be found after a stop: "", "commit", "truncate"
  nAtt, nCrash, nFail, nTrunc

vars == <<cache, disk, dirty, marker, mem, pc, rev, att, shadow, src, target, head, hist, doubt,
          nAtt, nCrash, nFail, nTrunc>>
counters == <<nAtt, nCrash, nFail, nTrunc>>
op == <<rev, att, shadow, src, target>>

Files0 == [pg |-> [r \in Rev |-> IF r = 0 THEN 0 ELSE Zero],
           bc |-> [s \in Slot |-> 0],
           pd |-> [x \in Slot \X Idx |-> IF x[2] = 0 THEN <<0, 0>> ELSE NoEnt],
           rc |-> [r \in Rev |-> IF r = 0 THEN 0 ELSE Zero]]
Clean == [pg |-> {}, bc |-> {}, pd |-> {}, rc |-> {}]
Mem0 == [ring |-> NoRing, staged |-> FALSE, hd |-> -1, pre |-> MaxRev, settled |-> FALSE, need |-> FALSE, rw |-> 0, fr |-> -1]

Init ==
  /\ cache = Files0 /\ disk = Files0 /\ dirty = Clean
  /\ marker = [c |-> FALSE, d |-> FALSE]
  /\ mem = Mem0 /\ pc = "idle" /\ rev = 0 /\ att = 0 /\ shadow = FALSE /\ src = "P" /\ target = 0
  /\ head = 0 /\ hist = <<0>> /\ doubt = ""
  /\ nAtt = 0 /\ nCrash = 0 /\ nFail = 0 /\ nTrunc = 0

-----------------------------------------------------------------------------
(* Reading. AbstractReader.readCommittedUberPageReference: PRIMARY, and SECONDARY if it is torn.   *)
Named(f) == IF f.bc["P"] >= 0 THEN f.bc["P"] ELSE f.bc["S"]
Source(f, r) == IF f.bc["P"] = r THEN "P" ELSE IF f.bc["S"] = r THEN "S" ELSE None

(* FileChannelReader.getRevisionFileData: a record with a valid checksum, else the tail log.       *)
Salvage(f, r) ==
  LET i == r % RingCap
      hits == {s \in Slot : f.pd[<<s, i>>][1] = r}
  IN IF "P" \in hits THEN f.pd[<<"P", i>>][2] ELSE IF "S" \in hits THEN f.pd[<<"S", i>>][2] ELSE Zero
Record(f, r) == IF f.rc[r] >= 0 THEN f.rc[r] ELSE Salvage(f, r)
Readable(f, r) == r >= 0 /\ Record(f, r) >= 0 /\ f.pg[r] = Record(f, r)

-----------------------------------------------------------------------------
(* Writes and forces.                                                                              *)
WritePg(c, S, v) == [c EXCEPT !.pg = [r \in Rev |-> IF r \in S THEN v ELSE @[r]]]
WriteRc(c, S, v) == [c EXCEPT !.rc = [r \in Rev |-> IF r \in S THEN v ELSE @[r]]]

ForceData == /\ disk' = [disk EXCEPT !.pg = [r \in Rev |-> IF r \in dirty.pg THEN cache.pg[r] ELSE @[r]],
                                     !.bc = [s \in Slot |-> IF s \in dirty.bc THEN cache.bc[s] ELSE @[s]],
                                     !.pd = [x \in Slot \X Idx |-> IF x \in dirty.pd THEN cache.pd[x] ELSE @[x]]]
             /\ dirty' = [dirty EXCEPT !.pg = {}, !.bc = {}, !.pd = {}]
             /\ UNCHANGED cache
\* A force of sirix.revisions together with a write into it.
ForceRevs(c, d) == /\ cache' = c
                   /\ disk' = [disk EXCEPT !.rc = [r \in Rev |-> IF r \in d THEN c.rc[r] ELSE @[r]]]
                   /\ dirty' = [dirty EXCEPT !.rc = {}]

Go(next) == pc' = next

-----------------------------------------------------------------------------
(* Admission and recovery.                                                                          *)
RecoveryDue == marker.c \/ mem.need

\* requireCommitRecovery, then the read of the durable root.
RecoverStart ==
  /\ pc = "idle" /\ RecoveryDue
  /\ marker' = [marker EXCEPT !.c = TRUE]
  /\ rev' = Named(cache)
  /\ Readable(cache, Named(cache))
  /\ src' = Source(cache, Named(cache))
  /\ Go(IF mem.settled THEN (IF cache.bc["P"] = cache.bc["S"] THEN "rCutData" ELSE "rOther")
        ELSE IF RecordRepair THEN "rRecords" ELSE "rOther")
  /\ UNCHANGED <<cache, disk, dirty, mem, att, shadow, target, head, hist, doubt, counters>>

\* rewriteUnprovenRecords: a record may be readable although its force failed, and no later force covers
\* it. Each one that a tail log names is written again, then all are forced, before any beacon.
InRing(r) == \E x \in Slot \X Idx : cache.pd[x][1] = r
Unproven == {r \in mem.rw..rev : InRing(r)}
RecoverRecord ==
  /\ pc = "rRecords" /\ Unproven # {}
  /\ LET r == CHOOSE x \in Unproven : \A y \in Unproven : x <= y
     IN /\ cache' = WriteRc(cache, {r}, Record(cache, r)) /\ dirty' = [dirty EXCEPT !.rc = @ \cup {r}]
        /\ mem' = [mem EXCEPT !.rw = r + 1]
  /\ UNCHANGED <<pc, disk, marker, op, head, hist, doubt, counters>>
RecoverRecordsForce ==
  /\ pc = "rRecords" /\ Unproven = {} /\ mem.rw > 0 /\ ForceRevs(cache, dirty.rc) /\ Go("rOther")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>
\* A truncation leaves no tail log. It forced the records before its beacons, so nothing is forced here.
RecoverNoRecords ==
  /\ pc = "rRecords" /\ Unproven = {} /\ mem.rw = 0 /\ Go("rOther")
  /\ UNCHANGED <<cache, disk, dirty, marker, mem, op, head, hist, doubt, counters>>

Other(s) == IF s = "P" THEN "S" ELSE "P"
CopySlot(c, from, to) ==
  [c EXCEPT !.bc[to] = c.bc[from],
            !.pd = [x \in Slot \X Idx |-> IF x[1] = to THEN c.pd[<<from, x[2]>>] ELSE @[x]]]
SlotDirty(d, s) == [d EXCEPT !.bc = @ \cup {s}, !.pd = @ \cup ({s} \X Idx)]

\* alignBeaconSlots: the whole other slot first, forced, then the source again.
RecoverOther ==
  /\ pc = "rOther"
  /\ cache' = CopySlot(cache, src, Other(src)) /\ dirty' = SlotDirty(dirty, Other(src))
  /\ Go("rOtherForce")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
RecoverOtherForce ==
  /\ pc = "rOtherForce" /\ ForceData
  /\ Go(IF mem.settled THEN "rCutData" ELSE "rSource")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>
RecoverSource ==
  /\ pc = "rSource"
  /\ dirty' = SlotDirty(dirty, src) /\ Go("rSourceForce")
  /\ UNCHANGED <<cache, disk, marker, mem, op, head, hist, doubt, counters>>
RecoverSourceForce ==
  /\ pc = "rSourceForce" /\ ForceData /\ Go("rCutData")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>

Above(r) == {x \in Rev : x > r}
CutData(r, next) ==
  /\ cache' = WritePg(cache, Above(r), Zero) /\ dirty' = [dirty EXCEPT !.pg = @ \cup Above(r)]
  /\ Go(next)
CutRevs(r) ==
  /\ cache' = WriteRc(cache, Above(r), Zero) /\ dirty' = [dirty EXCEPT !.rc = @ \cup Above(r)]

RecoverCutData ==
  /\ pc = "rCutData" /\ CutData(rev, "rCutRevs")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
\* From here on the frontier is settled: its content is part of the history that must survive.
RecoverCutRevs ==
  /\ pc = "rCutRevs" /\ CutRevs(rev)
  /\ mem' = [mem EXCEPT !.ring = NoRing, !.staged = FALSE, !.hd = -1, !.pre = rev, !.settled = TRUE, !.need = FALSE, !.rw = 0, !.fr = -1]
  /\ head' = rev
  /\ hist' = [i \in 1..(rev + 1) |-> Record(cache, i - 1)]
  /\ doubt' = "" /\ Go("ready")
  /\ UNCHANGED <<disk, marker, op, counters>>

\* A writer that needs no recovery.
Admit ==
  /\ pc = "idle" /\ ~RecoveryDue /\ Go("ready")
  /\ UNCHANGED <<cache, disk, dirty, marker, mem, op, head, hist, doubt, counters>>

-----------------------------------------------------------------------------
(* Commit, phase 1: marker, frontier, pages, record, ring.                                          *)
Begin ==
  /\ pc = "ready" /\ head < MaxRev /\ nAtt < MaxAtt
  /\ rev' = head + 1 /\ att' = nAtt + 1 /\ nAtt' = nAtt + 1
  /\ marker' = [marker EXCEPT !.c = TRUE]
  /\ Go("cFrontier")
  /\ UNCHANGED <<cache, disk, dirty, mem, shadow, src, target, head, hist, doubt, nCrash, nFail, nTrunc>>

\* initFrontiersIfNeeded: adopt the handed-over frontier, or derive it and give it a durable twin.
Frontier ==
  /\ pc = "cFrontier"
  /\ LET last == Named(cache) IN
     IF mem.fr = last \/ cache.bc["P"] = cache.bc["S"]
     THEN Go("cPages") /\ UNCHANGED src
     ELSE Go("cAlign") /\ src' = Source(cache, last)
  /\ UNCHANGED <<cache, disk, dirty, marker, mem, rev, att, shadow, target, head, hist, doubt, counters>>
Align ==
  /\ pc = "cAlign"
  /\ cache' = CopySlot(cache, src, Other(src)) /\ dirty' = SlotDirty(dirty, Other(src))
  /\ Go("cAlignForce")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
AlignForce ==
  /\ pc = "cAlignForce" /\ ForceData /\ Go("cPages")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>

\* A large commit writes the first pages early, over whatever lay there. The root page is the last one,
\* and it goes out only after the record and the ring were staged.
EarlyPages ==
  /\ pc = "cPages"
  /\ \/ UNCHANGED <<cache, dirty>>
     \/ /\ cache' = WritePg(cache, {rev}, Torn) /\ dirty' = [dirty EXCEPT !.pg = @ \cup {rev}]
  /\ Go("cRecord")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
Pages ==
  /\ pc = "hPages"
  /\ cache' = WritePg(cache, {rev}, att) /\ dirty' = [dirty EXCEPT !.pg = @ \cup {rev}]
  /\ Go("hRing")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>

\* ensureRevisionsCapacity: zeros up to the new end, forced, before the record is written.
Extend ==
  /\ pc = "cRecord" /\ rev > mem.pre
  /\ ForceRevs(WriteRc(cache, Above(mem.pre), Zero), dirty.rc \cup Above(mem.pre))
  /\ mem' = [mem EXCEPT !.pre = MaxRev]
  /\ UNCHANGED <<pc, marker, op, head, hist, doubt, counters>>
WriteRecord ==
  /\ pc = "cRecord" /\ rev <= mem.pre
  /\ shadow' = (cache.rc[rev] >= 0)
  /\ cache' = WriteRc(cache, {rev}, att) /\ dirty' = [dirty EXCEPT !.rc = @ \cup {rev}]
  /\ Go(IF ~mem.staged THEN "cRingInit" ELSE "cStage")
  /\ UNCHANGED <<disk, marker, mem, rev, att, src, target, head, hist, doubt, counters>>

\* ensureTailLogInitialised: merge both slots, drop what is not older, heal lost records.
Merged(c, limit) ==
  [i \in Idx |->
     LET cand == {c.pd[<<s, i>>] : s \in Slot}
         ok == {e \in cand : e[1] >= 0 /\ e[1] <= limit}
         best == {e \in ok : \A f \in ok : f[1] <= e[1]}
     IN IF ok = {} THEN NoEnt
        ELSE IF c.pd[<<"P", i>>] \in best THEN c.pd[<<"P", i>>] ELSE c.pd[<<"S", i>>]]
RingInit ==
  /\ pc = "cRingInit"
  /\ LET ring == Merged(cache, rev - 1)
         lost == {ring[i][1] : i \in {j \in Idx : ring[j][1] >= 0 /\ cache.rc[ring[j][1]] < 0}}
         healed == [cache EXCEPT !.rc = [r \in Rev |-> IF r \in lost THEN ring[r % RingCap][2] ELSE @[r]]]
     IN /\ mem' = [mem EXCEPT !.ring = ring, !.staged = TRUE]
        /\ IF lost = {} THEN UNCHANGED <<cache, disk, dirty>> ELSE ForceRevs(healed, dirty.rc \cup lost)
  /\ Go("cStage")
  /\ UNCHANGED <<marker, op, head, hist, doubt, counters>>

Stage ==
  /\ pc = "cStage"
  /\ LET i == rev % RingCap
         e == mem.ring[i][1]
         evict == e >= 0 /\ e # rev /\ mem.hd < e
     IN /\ mem' = [mem EXCEPT !.ring[i] = <<rev, att>>, !.hd = IF evict THEN rev - 1 ELSE @]
        /\ IF evict THEN ForceRevs(cache, dirty.rc) ELSE UNCHANGED <<cache, disk, dirty>>
  /\ Go("hPages")
  /\ UNCHANGED <<marker, op, head, hist, doubt, counters>>

(* Phase 2: ring into the slots, barrier, beacons, one force.                                        *)
RingToSlots ==
  /\ pc = "hRing"
  /\ cache' = [cache EXCEPT !.pd = [x \in Slot \X Idx |-> mem.ring[x[2]]]]
  /\ dirty' = [dirty EXCEPT !.pd = Slot \X Idx]
  /\ Go(IF shadow THEN "hShadow" ELSE "hBarrier")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
ShadowForce ==
  /\ pc = "hShadow" /\ ForceRevs(cache, dirty.rc) /\ Go("hBarrier")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>
Barrier ==
  /\ pc = "hBarrier" /\ ForceData /\ Go("hSecondary")
  /\ doubt' = "commit"
  /\ UNCHANGED <<marker, mem, op, head, hist, counters>>
Beacon(s, next, r) ==
  /\ cache' = [cache EXCEPT !.bc[s] = r] /\ dirty' = [dirty EXCEPT !.bc = @ \cup {s}] /\ Go(next)
Secondary ==
  /\ pc = "hSecondary" /\ Beacon("S", "hPrimary", rev)
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
Primary ==
  /\ pc = "hPrimary" /\ Beacon("P", "hForce", rev)
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
Acknowledge ==
  /\ pc = "hForce" /\ ForceData
  /\ hist' = Append(hist, att) /\ doubt' = ""
  /\ mem' = [mem EXCEPT !.fr = rev]
  /\ Go("hCleanup")
  /\ UNCHANGED <<marker, op, head, counters>>
\* TXN-307: the marker may stay after a failed cleanup; the next admission then recovers.
Cleanup ==
  /\ pc = "hCleanup" /\ head' = rev
  /\ \/ marker' = [marker EXCEPT !.c = FALSE] /\ UNCHANGED <<mem, nFail>>
     \/ /\ nFail < MaxFail /\ nFail' = nFail + 1 /\ UNCHANGED marker
        /\ mem' = [mem EXCEPT !.need = TRUE]
  /\ Go("idle")
  /\ UNCHANGED <<cache, disk, dirty, op, hist, doubt, nAtt, nCrash, nTrunc>>

\* A writer that ends without a commit removes the marker (rollback); what it wrote or cut is forced when
\* it closes.
EndWithoutCommit ==
  /\ pc = "ready" /\ marker' = [marker EXCEPT !.c = FALSE] /\ Go("idle")
  /\ UNCHANGED <<cache, disk, dirty, mem, op, head, hist, doubt, counters>>
CloseForcesData ==
  /\ pc \in {"idle", "ready"} /\ dirty # Clean /\ ForceData
  /\ UNCHANGED <<pc, marker, mem, op, head, hist, doubt, counters>>
CloseForcesRevs ==
  /\ pc \in {"idle", "ready"} /\ dirty.rc # {} /\ ForceRevs(cache, dirty.rc)
  /\ UNCHANGED <<pc, marker, mem, op, head, hist, doubt, counters>>

-----------------------------------------------------------------------------
(* Explicit truncation: beacons first, then the files.                                               *)
TruncStart ==
  /\ pc = "ready" /\ nTrunc < MaxTrunc /\ head > 0
  /\ \E r \in 0..(head - 1) : target' = r
  /\ nTrunc' = nTrunc + 1
  /\ IF TruncRepair /\ cache.bc["P"] # cache.bc["S"]
     THEN Go("tAlign") /\ src' = Source(cache, Named(cache))
     ELSE Go("tRevs") /\ UNCHANGED src
  /\ marker' = IF TruncRepair THEN [marker EXCEPT !.c = TRUE] ELSE marker
  /\ UNCHANGED <<cache, disk, dirty, mem, rev, att, shadow, head, hist, doubt, nAtt, nCrash, nFail>>
TruncAlign ==
  /\ pc = "tAlign"
  /\ cache' = CopySlot(cache, src, Other(src)) /\ dirty' = SlotDirty(dirty, Other(src)) /\ Go("tAlignForce")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
TruncAlignForce ==
  /\ pc = "tAlignForce" /\ ForceData /\ Go("tRevs")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>
\* This writer staged no record, so it forces the revisions file and writes slots without a ring.
TruncRevs ==
  /\ pc = "tRevs" /\ ForceRevs(cache, dirty.rc) /\ Go("tBarrier")
  /\ UNCHANGED <<marker, mem, op, head, hist, doubt, counters>>
TruncBarrier ==
  /\ pc = "tBarrier" /\ ForceData /\ Go("tSecondary") /\ doubt' = "truncate"
  /\ UNCHANGED <<marker, mem, op, head, hist, counters>>
TruncBeacon(s, next) ==
  /\ cache' = [cache EXCEPT !.bc[s] = target, !.pd = [x \in Slot \X Idx |-> IF x[1] = s THEN NoEnt ELSE @[x]]]
  /\ dirty' = SlotDirty(dirty, s) /\ Go(next)
TruncSecondary ==
  /\ pc = "tSecondary" /\ TruncBeacon("S", "tPrimary")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
TruncPrimary ==
  /\ pc = "tPrimary" /\ TruncBeacon("P", "tForce")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
TruncForce ==
  /\ pc = "tForce" /\ ForceData /\ head' = target
  /\ hist' = SubSeq(hist, 1, target + 1) /\ doubt' = "" /\ Go("tCutData")
  /\ UNCHANGED <<marker, mem, op, counters>>
TruncCutData ==
  /\ pc = "tCutData" /\ CutData(target, "tCutRevs")
  /\ UNCHANGED <<disk, marker, mem, op, head, hist, doubt, counters>>
TruncCutRevs ==
  /\ pc = "tCutRevs" /\ CutRevs(target)
  /\ mem' = [mem EXCEPT !.ring = NoRing, !.staged = FALSE, !.hd = -1, !.pre = target, !.fr = -1]
  /\ Go("tEnd")
  /\ UNCHANGED <<disk, marker, op, head, hist, doubt, counters>>
\* endCommitRecovery: the files show one history, so nobody has to recover.
TruncEnd ==
  /\ pc = "tEnd" /\ Go("idle")
  /\ marker' = IF TruncRepair THEN [marker EXCEPT !.c = FALSE] ELSE marker
  /\ UNCHANGED <<cache, disk, dirty, mem, op, head, hist, doubt, counters>>

-----------------------------------------------------------------------------
(* Failures. TXN-705: after a failed force nothing is written or forced until the reopen.            *)
ForcePcs == {"rOtherForce", "rSourceForce", "cAlignForce", "hBarrier", "hForce", "tAlignForce", "tBarrier", "tForce"}
RevForcePcs == {"hShadow", "tRevs"}
InDoubt == IF pc \in {"hBarrier", "hForce"} THEN "commit" ELSE IF pc \in {"tBarrier", "tForce"} THEN "truncate" ELSE doubt

\* The failed force of the data file wrote some of the bytes; the others are lost or are still dirty.
ForceFails ==
  /\ pc \in ForcePcs /\ nFail < MaxFail /\ nFail' = nFail + 1
  /\ \/ UNCHANGED <<disk, dirty>>
     \/ \E pg \in SUBSET dirty.pg, bc \in SUBSET dirty.bc, pd \in {{}, dirty.pd} :
          /\ disk' = [disk EXCEPT !.pg = [r \in Rev |-> IF r \in pg THEN cache.pg[r] ELSE @[r]],
                                  !.bc = [s \in Slot |-> IF s \in bc THEN cache.bc[s] ELSE @[s]],
                                  !.pd = [x \in Slot \X Idx |-> IF x \in pd THEN cache.pd[x] ELSE @[x]]]
          /\ dirty' = [dirty EXCEPT !.pg = {}, !.bc = {}, !.pd = {}]
  /\ doubt' = InDoubt /\ marker' = [marker EXCEPT !.c = TRUE] /\ Go("fenced")
  /\ UNCHANGED <<cache, mem, op, head, hist, nAtt, nCrash, nTrunc>>
Evicts == LET e == mem.ring[rev % RingCap][1] IN e >= 0 /\ e # rev /\ mem.hd < e
RevForceFails ==
  /\ pc \in RevForcePcs \/ (pc = "cStage" /\ Evicts) \/ (pc = "rRecords" /\ Unproven = {} /\ mem.rw > 0)
  /\ nFail < MaxFail /\ nFail' = nFail + 1
  /\ \/ UNCHANGED dirty
     \/ dirty' = [dirty EXCEPT !.rc = {}]
  /\ marker' = [marker EXCEPT !.c = TRUE] /\ Go("fenced")
  /\ UNCHANGED <<cache, disk, mem, op, head, hist, doubt, nAtt, nCrash, nTrunc>>

\* An ordinary failure of phase 1 (TXN-305): the same writer tries again, or it rolls back.
OrdinaryFailure ==
  /\ pc \in {"cPages", "cRecord", "cRingInit", "cStage", "hPages"} /\ nFail < MaxFail /\ nFail' = nFail + 1
  /\ mem' = [mem EXCEPT !.need = TRUE] /\ \/ Go("ready") \/ Go("idle")
  /\ UNCHANGED <<cache, disk, dirty, marker, op, head, hist, doubt, nAtt, nCrash, nTrunc>>

\* The process ends or the database is reopened: the cache of the operating system stays.
Reopen ==
  /\ \/ pc = "fenced"
     \/ pc # "down" /\ nCrash < MaxCrash
  /\ mem' = [Mem0 EXCEPT !.pre = mem.pre] /\ Go("down")
  /\ nCrash' = IF pc = "fenced" THEN nCrash ELSE nCrash + 1
  /\ UNCHANGED <<cache, disk, dirty, marker, op, head, hist, doubt, nAtt, nFail, nTrunc>>

\* A power failure: every byte that no completed force covered may be there, be missing or be torn.
\* A write that is cut short is no change where the new bytes are the old ones.
Pick(old, new, how) == IF how = "new" \/ old = new THEN new ELSE IF how = "old" THEN old ELSE Torn
Crash ==
  /\ nCrash < MaxCrash /\ nCrash' = nCrash + 1
  /\ \E pg \in [{r \in dirty.pg : disk.pg[r] # cache.pg[r]} -> {"old", "new", "torn"}],
        bc \in [dirty.bc -> {"old", "new", "torn"}],
        pd \in [{x[1] : x \in dirty.pd} -> {"old", "new", "torn"}], 
        rc \in [{r \in dirty.rc : disk.rc[r] # cache.rc[r]} -> {"old", "new", "torn"}],
        mk \in {marker.c} \cup (IF MarkerLoss THEN {marker.d} ELSE {}) :
       /\ ~(\A s \in Slot : s \in dirty.bc /\ bc[s] = "torn" /\ disk.bc[s] # cache.bc[s])
       /\ LET f == [pg |-> [r \in Rev |-> IF r \in DOMAIN pg THEN Pick(disk.pg[r], cache.pg[r], pg[r]) ELSE disk.pg[r]],
                    bc |-> [s \in Slot |-> IF s \in dirty.bc THEN Pick(disk.bc[s], cache.bc[s], bc[s]) ELSE disk.bc[s]],
                    pd |-> [x \in Slot \X Idx |->
                              IF x \in dirty.pd
                              THEN IF pd[x[1]] = "new" \/ disk.pd[x] = cache.pd[x] THEN cache.pd[x]
                                   ELSE IF pd[x[1]] = "old" \/ x[2] > 0 THEN disk.pd[x] ELSE NoEnt
                              ELSE disk.pd[x]],
                    rc |-> [r \in Rev |-> IF r \in DOMAIN rc THEN Pick(disk.rc[r], cache.rc[r], rc[r]) ELSE disk.rc[r]]]
          IN cache' = f /\ disk' = f
       /\ marker' = [c |-> mk, d |-> mk]
  \* The cut of the revisions file may be lost, then the file is as long as before.
  /\ \E pre \in {mem.pre, MaxRev} : mem' = [Mem0 EXCEPT !.pre = pre]
  /\ dirty' = Clean /\ Go("down")
  /\ UNCHANGED <<op, head, hist, doubt, nAtt, nFail, nTrunc>>

\* The open reads the root; the session publishes what the beacons name. Loading the revision index
\* puts every record back that only the tail log still holds (FileChannelReader.healRevisionRecord).
Open ==
  /\ pc = "down" /\ Readable(cache, Named(cache))
  /\ LET lost == {r \in 0..Named(cache) : cache.rc[r] < 0}
     IN /\ cache' = [cache EXCEPT !.rc = [r \in Rev |-> IF r \in lost THEN Record(cache, r) ELSE @[r]]]
        /\ dirty' = [dirty EXCEPT !.rc = @ \cup lost]
  /\ head' = Named(cache) /\ Go("idle")
  /\ hist' = IF RecoveryDue THEN hist ELSE [i \in 1..(Named(cache) + 1) |-> Record(cache, i - 1)]
  /\ doubt' = IF RecoveryDue THEN doubt ELSE ""
  /\ UNCHANGED <<disk, marker, mem, op, counters>>

Next ==
  \/ RecoverStart \/ RecoverOther \/ RecoverOtherForce \/ RecoverSource \/ RecoverSourceForce
  \/ RecoverRecord \/ RecoverRecordsForce \/ RecoverNoRecords \/ RecoverCutData \/ RecoverCutRevs \/ Admit
  \/ Begin \/ Frontier \/ Align \/ AlignForce \/ EarlyPages \/ Pages \/ Extend \/ WriteRecord \/ RingInit \/ Stage
  \/ RingToSlots \/ ShadowForce \/ Barrier \/ Secondary \/ Primary \/ Acknowledge \/ Cleanup
  \/ EndWithoutCommit \/ CloseForcesData \/ CloseForcesRevs
  \/ TruncStart \/ TruncAlign \/ TruncAlignForce \/ TruncRevs \/ TruncBarrier \/ TruncSecondary \/ TruncPrimary \/ TruncForce
  \/ TruncCutData \/ TruncCutRevs \/ TruncEnd
  \/ ForceFails \/ RevForceFails \/ OrdinaryFailure \/ Reopen \/ Crash \/ Open

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
Last == Len(hist) - 1                    \* newest acknowledged revision
Found == Named(cache)                    \* what an open finds

\* TXN-302, TXN-604: an acknowledged revision is there after every stop, and nothing but the
\* candidate of an unacknowledged commit or the target of an unfinished truncation may be found instead.
FrontierSafe ==
  pc = "down" =>
    \/ Found = Last
    \/ doubt = "commit" /\ Found = Last + 1
    \/ doubt = "truncate" /\ Found = target
\* TXN-303: the revision that an open finds is whole.
FoundWhole == pc = "down" => Readable(cache, Found)
\* The same without the case of two torn beacons, to see what else can go wrong.
FoundIsReadable == pc = "down" /\ Found >= 0 => Readable(cache, Found)
\* TXN-204: every acknowledged revision below the frontier keeps its content, for readers and after a stop.
\* A running truncation (TXN-404) has to keep only what is at or below its target.
HistoryKept ==
  LET top == IF pc = "down" THEN Found
             ELSE IF pc \in {"tRevs", "tBarrier", "tSecondary", "tPrimary", "tForce"} THEN target ELSE head
  IN \A r \in 0..Last : r <= top => Readable(cache, r) /\ Record(cache, r) = hist[r + 1]
\* TXN-304: a beacon on the device never names a revision whose bytes are not on the device.
WriteAhead ==
  \A s \in Slot : disk.bc[s] >= 0 /\ (s = "P" \/ disk.bc["P"] < 0) =>
    \/ Readable(disk, disk.bc[s])
    \/ dirty.pg # {} /\ disk.bc[s] > Last
\* TXN-705 clause 5: what recovery settled is on the device in both beacons.
Settled == pc = "ready" /\ mem.settled /\ mem.fr = -1 =>
             disk.bc["P"] = head /\ disk.bc["S"] = head
\* TXN-601: a commit whose outcome is open has a marker.
MarkerHeld == pc \in {"cFrontier", "cAlign", "cPages", "cRecord", "cRingInit", "cStage", "hPages", "hRing", "hShadow",
                      "hBarrier", "hSecondary", "hPrimary", "hForce", "fenced"} => marker.c
=============================================================================
