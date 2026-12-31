---- MODULE TraceGuards ----
EXTENDS PageGuards, Timebox
P == Procs
Want(op) == IF op = "acquire" THEN {"yes", "no"} ELSE {"ok"}
Result(p) == IF ret[p] = "no" THEN 0 ELSE 1
TraceNext == \E p \in P :
  \/ /\ Starts(p, P)
     /\ CASE Event(p).op = "acquire" -> BeginAcquire(p)
          [] Event(p).op = "release" -> BeginRelease(p)
          [] Event(p).op = "retire" -> BeginRetire(p)
  \/ busy[p] /\ Internal(p) /\ UNCHANGED timebox
  \/ Finish(p) /\ Result(p) = Event(p).ret /\ Ends(p)
FinalMatches == guard = Final.guard /\ orphan = Final.orphan /\ closed = Final.closed /\ freed = Final.freed
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
