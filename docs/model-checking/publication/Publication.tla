---------------------------- MODULE Publication ----------------------------
(* Readers that open the newest or an older revision, or a point in time, while commits publish; a   *)
(* session that closes meanwhile; two processes that open and close the database.                    *)
(* Code: AbstractResourceSession (beginNodeReadOnlyTrx, beginStorageEngineReader,                    *)
(* getRevisionNumber(Instant), setLastCommittedUberPage, closeQuiescent), FileChannelStorage         *)
(* (createReader, close), FileChannelWriter.writePageReference (revision index), LocalDatabase       *)
(* (closeQuiescent), DatabaseLock.                                                                   *)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS MaxRev, Readers, Procs, MaxSessions

VARIABLES
  owner,     \* process that holds the lock of the database, or "none"
  sess,      \* [Procs -> "none" | "open" | "closing" | "sealed" | "closed"]
  cached,    \* newest revision that the beacons in the operating system cache name
  durable,   \* newest acknowledged revision
  index,     \* [Procs -> entries of the revision index]: a commit enters its revision before the beacon
  head,      \* [Procs -> published revision]
  w,         \* [Procs -> step of the writer]
  store,     \* [Procs -> whether the storage gives readers]
  regs,      \* readers that the session knows and closes
  rd,        \* [Readers -> [pc, proc, asked, rev, low]]
  sessions   \* how many sessions were opened

vars == <<owner, sess, cached, durable, index, head, w, store, regs, rd, sessions>>
NoRead == [pc |-> "idle", proc |-> "none", asked |-> -1, rev |-> -1, low |-> -1]

Init ==
  /\ owner = "none" /\ sess = [p \in Procs |-> "none"] /\ cached = 0 /\ durable = 0
  /\ index = [p \in Procs |-> 0] /\ head = [p \in Procs |-> 0] /\ w = [p \in Procs |-> "idle"]
  /\ store = [p \in Procs |-> FALSE] /\ regs = {} /\ rd = [t \in Readers |-> NoRead] /\ sessions = 0

(* Database and session.                                                                              *)
OpenDb(p) ==
  /\ sess[p] = "none" /\ owner = "none" /\ sessions < MaxSessions /\ owner' = p /\ sessions' = sessions + 1
  /\ sess' = [sess EXCEPT ![p] = "open"] /\ store' = [store EXCEPT ![p] = TRUE]
  /\ head' = [head EXCEPT ![p] = cached] /\ index' = [index EXCEPT ![p] = cached]
  /\ UNCHANGED <<cached, durable, w, regs, rd>>
CloseStart(p) ==
  /\ sess[p] = "open" /\ sess' = [sess EXCEPT ![p] = "closing"]
  /\ UNCHANGED <<owner, cached, durable, index, head, w, store, regs, rd, sessions>>
\* abort() of the writer waits for a commit that runs; then the readers are closed under the monitor.
CloseReaders(p) ==
  /\ sess[p] = "closing" /\ w[p] = "idle" /\ sess' = [sess EXCEPT ![p] = "sealed"]
  /\ rd' = [t \in Readers |-> IF t \in regs /\ rd[t].proc = p THEN [rd[t] EXCEPT !.pc = "closed"] ELSE rd[t]]
  /\ regs' = {t \in regs : rd[t].proc # p}
  /\ UNCHANGED <<owner, cached, durable, index, head, w, store, sessions>>
CloseStorage(p) ==
  /\ sess[p] = "sealed" /\ sess' = [sess EXCEPT ![p] = "closed"] /\ store' = [store EXCEPT ![p] = FALSE]
  /\ UNCHANGED <<owner, cached, durable, index, head, w, regs, rd, sessions>>
Unlock(p) ==
  /\ sess[p] = "closed" /\ owner = p /\ owner' = "none" /\ sess' = [sess EXCEPT ![p] = "none"]
  /\ UNCHANGED <<cached, durable, index, head, w, store, regs, rd, sessions>>

(* The writer: revision index, beacons, acknowledgement, publication.                                 *)
WStep(p, from, to) == w[p] = from /\ w' = [w EXCEPT ![p] = to]
Stage(p) ==
  /\ sess[p] = "open" /\ head[p] < MaxRev /\ WStep(p, "idle", "staged")
  /\ index' = [index EXCEPT ![p] = head[p] + 1]
  /\ UNCHANGED <<owner, sess, cached, durable, head, store, regs, rd, sessions>>
Beacons(p) ==
  /\ WStep(p, "staged", "written") /\ cached' = head[p] + 1
  /\ UNCHANGED <<owner, sess, durable, index, head, store, regs, rd, sessions>>
Force(p) ==
  /\ WStep(p, "written", "forced") /\ durable' = head[p] + 1
  /\ UNCHANGED <<owner, sess, cached, index, head, store, regs, rd, sessions>>
Publish(p) ==
  /\ WStep(p, "forced", "idle") /\ head' = [head EXCEPT ![p] = @ + 1]
  /\ UNCHANGED <<owner, sess, cached, durable, index, store, regs, rd, sessions>>

(* A reader.                                                                                          *)
Set(t, v) == rd' = [rd EXCEPT ![t] = v]
R == <<owner, sess, cached, durable, index, head, w, sessions>>
\* The newest, any revision that exists, or a time: the head is read first, then the index.
AskNewest(t, p) ==
  /\ rd[t].pc = "idle" /\ sess[p] \in {"open", "closing", "sealed"}
  /\ Set(t, [pc |-> "check", proc |-> p, asked |-> head[p], rev |-> -1, low |-> head[p]]) /\ UNCHANGED <<R, store, regs>>
AskOlder(t, p) ==
  /\ rd[t].pc = "idle" /\ sess[p] \in {"open", "closing", "sealed"}
  /\ \E x \in 0..MaxRev : Set(t, [pc |-> "check", proc |-> p, asked |-> x, rev |-> -1, low |-> -1])
  /\ UNCHANGED <<R, store, regs>>
AskTimeHead(t, p) ==
  /\ rd[t].pc = "idle" /\ sess[p] \in {"open", "closing", "sealed"}
  /\ Set(t, [pc |-> "time", proc |-> p, asked |-> head[p], rev |-> -1, low |-> head[p]]) /\ UNCHANGED <<R, store, regs>>
AskTimeIndex(t) ==
  /\ rd[t].pc = "time"
  /\ LET i == index[rd[t].proc] h == rd[t].asked IN Set(t, [rd[t] EXCEPT !.pc = "check", !.asked = IF i > h THEN h ELSE i])
  /\ UNCHANGED <<R, store, regs>>
\* assertAccess: the session is not closed and the revision is not above the head.
Check(t) ==
  /\ rd[t].pc = "check"
  /\ IF sess[rd[t].proc] \in {"open", "closing", "sealed"} /\ rd[t].asked <= head[rd[t].proc]
     THEN Set(t, [rd[t] EXCEPT !.pc = "create"]) ELSE Set(t, [rd[t] EXCEPT !.pc = "refused"])
  /\ UNCHANGED <<R, store, regs>>
Create(t) ==
  /\ rd[t].pc = "create"
  /\ IF store[rd[t].proc] THEN Set(t, [rd[t] EXCEPT !.pc = "register", !.rev = rd[t].asked])
     ELSE Set(t, [rd[t] EXCEPT !.pc = "refused"])
  /\ UNCHANGED <<R, store, regs>>
\* Under the monitor of the session: assertNotClosed, then the entry. After a close the reader closes itself.
Register(t) ==
  /\ rd[t].pc = "register"
  /\ IF sess[rd[t].proc] \in {"open", "closing"}
     THEN regs' = regs \cup {t} /\ Set(t, [rd[t] EXCEPT !.pc = "open"])
     ELSE UNCHANGED regs /\ sess[rd[t].proc] # "sealed" /\ Set(t, [rd[t] EXCEPT !.pc = "refused"])
  /\ UNCHANGED <<R, store>>
End(t) ==
  /\ rd[t].pc \in {"open", "refused", "closed"} /\ regs' = regs \ {t} /\ Set(t, NoRead) /\ UNCHANGED <<R, store>>

Session(p) == CloseReaders(p) \/ CloseStorage(p) \/ Unlock(p)
Writer(p) == Stage(p) \/ Beacons(p) \/ Force(p) \/ Publish(p)
Reader(t) == AskTimeIndex(t) \/ Check(t) \/ Create(t) \/ Register(t) \/ End(t)
Next == \/ \E p \in Procs : OpenDb(p) \/ CloseStart(p) \/ Session(p) \/ Writer(p)
        \/ \E t \in Readers : Reader(t) \/ \E p \in Procs : AskNewest(t, p) \/ AskOlder(t, p) \/ AskTimeHead(t, p)
Spec == Init /\ [][Next]_vars
        /\ \A p \in Procs : WF_vars(Session(p)) /\ WF_vars(Beacons(p) \/ Force(p) \/ Publish(p))
        /\ \A t \in Readers : WF_vars(Reader(t))

-----------------------------------------------------------------------------
\* TXN-203: no reader holds a revision that is not durable.
ReadsDurable == \A t \in Readers : rd[t].pc = "open" => rd[t].rev <= durable
\* TXN-201: a reader that asked for the newest gets no revision older than the head when it asked.
NewestIsNewest == \A t \in Readers : rd[t].pc = "open" /\ rd[t].low >= 0 => rd[t].rev >= rd[t].low
\* TXN-101: one process writes at a time, and only the owner.
OneOwner == \A p \in Procs : (w[p] # "idle" \/ sess[p] \notin {"none"}) => owner = p
\* TXN-501, TXN-503: after the close of the session no reader of it is open.
NoReaderLeft == \A t \in Readers : rd[t].pc = "open" => sess[rd[t].proc] \in {"open", "closing"} /\ t \in regs
\* TXN-101, TXN-302: a process that opens the database starts at the acknowledged frontier.
OpensAtFrontier == \A p \in Procs : sess[p] = "open" /\ w[p] = "idle" => head[p] = durable
HeadMonotonic == [][\A p \in Procs : sess[p] = "open" /\ sess'[p] = "open" => head'[p] >= head[p]]_vars
\* Progress: a close ends, and a begin gives a reader or an error.
CloseEnds == \A p \in Procs : sess[p] = "closing" ~> sess[p] = "none"
BeginEnds == \A t \in Readers : rd[t].pc = "check" ~> rd[t].pc = "idle"
=============================================================================
