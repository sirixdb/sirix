---- MODULE TraceOverflow ----
EXTENDS OverflowBudgetMC, Timebox
P == Procs
\* a refused guard: the owner was retired before the read
Refused(p) == /\ pc[p] = "idle" /\ busy[p] /\ Event(p).op = "read" /\ Event(p).ret = 0 /\ ~CanGuard(Event(p).arg \div 10)
TraceNext == \E p \in P :
  \/ Starts(p, P) /\ UNCHANGED vars
  \/ busy[p] /\ pc[p] = "idle" /\ UNCHANGED timebox /\ Event(p).ret = 0 /\ Event(p).op = "retire" /\ Retire(p, Event(p).arg)
  \/ busy[p] /\ pc[p] = "idle" /\ UNCHANGED timebox /\ Event(p).op = "clear" /\ Clear(p)
  \/ busy[p] /\ pc[p] = "idle" /\ UNCHANGED timebox /\ Event(p).op = "read" /\ Event(p).ret # 0 /\ Read(p, Event(p).arg \div 10, Event(p).arg % 10)
  \/ Refused(p) /\ Ends(p) /\ UNCHANGED vars
  \/ busy[p] /\ pc[p] \notin {"idle", "done"} /\ Internal(p) /\ UNCHANGED timebox
  \/ busy[p] /\ Finish(p) /\ IF pc'[p] = "idle" THEN (Event(p).op = "read" => ret[p] = Event(p).ret) /\ Ends(p) ELSE UNCHANGED timebox
Flag(x) == IF page[x] = None THEN 0 ELSE 1
FinalMatches == bytes = Final.entries /\ Final.rest = 0 /\ Flag(1) = Final.kept[1] /\ Flag(2) = Final.kept[2]
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
