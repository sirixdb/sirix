----------------------------- MODULE WriterClose -----------------------------
(* Thread `writer' changes a document through its transaction and commits.     *)
(* Thread `closer' closes the session: AbstractNodeTrxImpl.close takes the     *)
(* execution lock, rolls back, and gives the frames of the transaction log     *)
(* back.  `neighbour' is a writer of another database on its own thread; it    *)
(* takes free frames, fills them and commits what they hold.                   *)
(* A commit holds the execution lock (runCommit).  A change holds it only when *)
(* the transaction commits by a timer: JsonResourceSessionImpl passes a lock   *)
(* for that case and null otherwise.  Locked = FALSE is the ordinary writer.   *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Frames, MaxOps, Locked
VARIABLES owner, bytes, lock, state, wpc, wf, ops, wstored, cpc, npc, nf, nstored, foreign
vars == <<owner, bytes, lock, state, wpc, wf, ops, wstored, cpc, npc, nf, nstored, foreign>>
None == 0
Init == /\ owner = [f \in Frames |-> "free"] /\ bytes = [f \in Frames |-> "none"]
        /\ lock = "free" /\ state = "running" /\ wpc = "idle" /\ wf = None /\ ops = 0 /\ wstored = {}
        /\ cpc = "idle" /\ npc = "idle" /\ nf = None /\ nstored = {} /\ foreign = FALSE
WRest == UNCHANGED <<cpc, npc, nf, nstored>>
\* ------------------------------------------------- a change: check, resolve, write
WBegin == /\ wpc = "idle" /\ ops < MaxOps /\ (Locked => lock = "free")
          /\ ops' = ops + 1 /\ lock' = (IF Locked THEN "writer" ELSE lock) /\ wpc' = "check"
          /\ UNCHANGED <<owner, bytes, state, wf, wstored, foreign>> /\ WRest
WCheck == /\ wpc = "check"      \* checkAccessAndCommit: refused once the transaction is closed
          /\ IF state = "running" THEN wpc' = "page" /\ UNCHANGED lock
             ELSE wpc' = "stop" /\ lock' = (IF Locked THEN "free" ELSE lock)
          /\ UNCHANGED <<owner, bytes, state, wf, ops, wstored, foreign>> /\ WRest
WPage == /\ wpc = "page"        \* the page of the record: from the log, or a new frame
         /\ \E f \in Frames : /\ owner[f] \in {"writer", "free"} /\ wf' = f
                              /\ owner' = [owner EXCEPT ![f] = "writer"]
         /\ wpc' = "write" /\ UNCHANGED <<bytes, lock, state, ops, wstored, foreign>> /\ WRest
WWrite == /\ wpc = "write" /\ bytes' = [bytes EXCEPT ![wf] = "writer"]
          /\ foreign' = (foreign \/ owner[wf] # "writer")
          /\ wf' = None /\ wpc' = "idle" /\ lock' = (IF Locked THEN "free" ELSE lock)
          /\ UNCHANGED <<owner, state, ops, wstored>> /\ WRest
\* ------------------------------------------------------------- its commit, two steps
WCommit == /\ wpc = "idle" /\ ops < MaxOps /\ lock = "free" /\ ops' = ops + 1
           /\ IF state = "running" THEN lock' = "writer" /\ wpc' = "store" ELSE wpc' = "stop" /\ UNCHANGED lock
           /\ UNCHANGED <<owner, bytes, state, wf, wstored, foreign>> /\ WRest
WStore == /\ wpc = "store" /\ wstored' = wstored \cup {bytes[f] : f \in {g \in Frames : owner[g] = "writer"}}
          /\ owner' = [f \in Frames |-> IF owner[f] = "writer" THEN "free" ELSE owner[f]]
          /\ lock' = "free" /\ wpc' = "idle" /\ UNCHANGED <<bytes, state, wf, ops, foreign>> /\ WRest
Writer == WBegin \/ WCheck \/ WPage \/ WWrite \/ WCommit \/ WStore
\* ------------------------------------------------------------------------- the close
CRest == UNCHANGED <<bytes, wpc, wf, ops, wstored, npc, nf, nstored, foreign>>
CLock == cpc = "idle" /\ lock = "free" /\ lock' = "closer" /\ cpc' = "free" /\ UNCHANGED <<owner, state>> /\ CRest
CFree == /\ cpc = "free" /\ owner' = [f \in Frames |-> IF owner[f] = "writer" THEN "free" ELSE owner[f]]
         /\ cpc' = "flag" /\ UNCHANGED <<lock, state>> /\ CRest
CFlag == cpc = "flag" /\ state' = "closed" /\ lock' = "free" /\ cpc' = "end" /\ UNCHANGED owner /\ CRest
Closer == CLock \/ CFree \/ CFlag
\* --------------------------------------------------------------------- the neighbour
NRest == UNCHANGED <<lock, state, wpc, wf, ops, wstored, cpc, foreign>>
NTake == /\ npc = "idle" /\ \E f \in Frames : owner[f] = "free" /\ nf' = f /\ owner' = [owner EXCEPT ![f] = "neighbour"]
                                              /\ bytes' = [bytes EXCEPT ![f] = "neighbour"]
         /\ npc' = "commit" /\ UNCHANGED nstored /\ NRest
NCommit == npc = "commit" /\ nstored' = nstored \cup {bytes[nf]} /\ npc' = "end" /\ UNCHANGED <<owner, bytes, nf>> /\ NRest
Next == Writer \/ Closer \/ NTake \/ NCommit
Spec == Init /\ [][Next]_vars /\ WF_vars(Writer) /\ SF_vars(CLock) /\ WF_vars(CFree \/ CFlag)
\* TXN-504, MEM-104: the closed writer writes into no frame that is not its own
NoForeignWrite == ~foreign
\* JAPI-104, TXN-201: the neighbour commits what it wrote
NeighbourStoresItsOwn == nstored \subseteq {"neighbour"}
\* TXN-505: a commit is not torn by the close
CommitIsWhole == wstored \subseteq {"writer", "none"}
\* nothing waits for ever
CloseEnds == <>(cpc = "end")
==============================================================================
