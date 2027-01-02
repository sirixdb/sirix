---------------------------- MODULE PipelineTrace ----------------------------
(* Whether an execution of the real code is a behaviour of Pipeline. The events come from the test   *)
(* hook of the transaction, from the thread factory of the pool and from the program. "head",        *)
(* "permit" and "fenced" are read from the session and the writer, "beacon" is the newest revision    *)
(* that the data file names. The two threads are not stopped for an event, so a step of the other     *)
(* thread may be visible before its own event: such steps are silent, and the event then only checks  *)
(* where the thread stands.                                                                           *)
EXTENDS Pipeline, Json, IOUtils

Log == ndJsonDeserialize(IOEnv.TRACE)
VARIABLES l, act
tvars == <<vars, l, act>>

S == Log[l].event.state
W == IF S.who = "pool" THEN Pool ELSE User
\* A hardening that runs may have written the beacons already; they are acknowledged at the commit point only.
Newest == LET mine == {hard'[w].rev : w \in {x \in {User, Pool} : hard'[x].step \in {"catalogue", "hardened"}}}
          IN {durable'} \cup {x \in mine \cup given' \cup (IF upc' = "second" THEN {durable' + 1} ELSE {}) : x > durable'}
Checked == /\ permit' = S.permit /\ head' = S.head /\ (fence' # 0) = S.fenced /\ S.beacon \in Newest

Is(name, A) == Kept(A) /\ act' = name
At(name, P) == P /\ UNCHANGED vars /\ act' = "-"
E(event, B) == l <= Len(Log) /\ Log[l].event.name = event /\ l' = l + 1 /\ B /\ Checked

Observed ==
  \/ E("Write", Is("Write", Write))
  \/ E("Phase1", Is("Phase1", Phase1))
  \/ E("StartFails", Is("Submit", Submit /\ upc' = "foreground"))
  \/ E("Foreground", Is("Foreground", Foreground) \/ Is("Help", Help))
  \/ E("Take", Is("Take", Take))
  \/ E("HardenFailed", Is("Harden", Harden(W) /\ hard'[W].step = "failed-clear")
                        \/ At("HardenFailed", hard[W].step = "failed-clear"))
  \/ E("Stands", LoseInside /\ lost' = "stands" /\ act' = "LoseInside")
  \/ E("GivenUp", ReportFailure /\ act' = "ReportFailure")
  \/ E("CloseRefused", UNCHANGED vars /\ act' = "-" /\ upc = "given-up" /\ permit = 0)
  \/ E("GoesOn", GoOn /\ (look = "late" \/ upc = "given-up") /\ act' = "GoOn")
  \/ E("Published", Is("Publish", Publish(W)) \/ At("Published", hard[W].step = "clear"))
  \/ E("WriterClosed", Is("CloseWriter", CloseWriter(W)) \/ At("WriterClosed", hard[W].step = "finish"))
  \/ E("PartFinished", Is("Finish", Finish(W)) \/ At("PartFinished", hard[W].step = "release"))
  \/ E("WorkerDies", Is("WorkerDies", WorkerDies))
  \/ E("OtherStartsWorker", Is("OtherStartsWorker", OtherStartsWorker))
  \/ E("Closed", Is("CloseTrx", CloseTrx) \/ (CloseGivenUp /\ act' = "CloseGivenUp"))
  \/ E("NewWriter", Is("NewWriter", NewWriter /\ upc' # "refused"))
  \/ E("Refused", Is("NewWriter", NewWriter /\ upc' = "refused"))
  \/ E("SecondCommit", Is("SecondCommit", SecondCommit /\ upc' = "end"))
Silent ==
  /\ l <= Len(Log) /\ l' = l
  /\ \/ Is("Acquire", Acquire) \/ Is("Submit", Submit /\ upc' = "next") \/ Is("Next1", Next1)
     \* A task whose part the writer has taken over: the pool drops it, and no code reports that.
     \/ Is("Take", Take /\ hard' = hard)
     \* The writer learns the failure at its next change, before it asks for another commit: it accepts
     \* nothing and goes to its close, as if it had written and then waited.
     \/ Is("Write", Write /\ S.fenced)
     \/ \E w \in {User, Pool} :
          \/ Is("StartHardening", StartHardening(w))
          \/ Is("Harden", Harden(w) /\ (hard'[w].step = "hardened" \/ S.fenced))
          \/ Is("CommitPoint", CommitPoint(w)) \/ Is("Publish", Publish(w)) \/ Is("ClearRoot", ClearRoot(w))
          \/ Is("CloseWriter", CloseWriter(w)) \/ Is("Marker", Marker(w)) \/ Is("Record", Record(w))
          \/ Is("FenceUnknown", FenceUnknown(w)) \/ Is("Finish", Finish(w)) \/ Is("Release", Release(w))
     \/ LookFinished /\ act' = "LookFinished"
     \/ LookLate /\ act' = "LookLate"
     \/ LookAgain /\ act' = "LookAgain"
     \/ GiveUp /\ act' = "GiveUp"
\* A writer whose hardening failed ends without another commit.
TInit == Init /\ l = 1 /\ act = "-"
TSpec == TInit /\ TLCSet(1, 1) /\ [][Observed \/ Silent]_tvars

Unexplained == l <= Len(Log)
Reached == TLCSet(1, IF l > TLCGet(1) THEN l ELSE TLCGet(1))
Report == PrintT(<<"explained", TLCGet(1) - 1, "of", Len(Log), IF TLCGet(1) <= Len(Log) THEN Log[TLCGet(1)].event.name ELSE "">>)
Shown == [act |-> act, l |-> l, upc |-> upc]
=============================================================================
