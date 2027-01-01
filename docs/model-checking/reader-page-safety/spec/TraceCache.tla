---- MODULE TraceCache ----
EXTENDS CacheSweep, Timebox
P == Procs
BeginRemoval(p) == CASE Event(p).op = "evict" -> BeginEvict(p) [] Event(p).op = "take" -> BeginTake(p)
                     [] Event(p).op = "clear" -> BeginClear(p) [] Event(p).op = "sweep" -> BeginSweep(p)
TraceNext == \E p \in P :
  \/ Starts(p, P) /\ (CASE Event(p).op = "load" -> BeginLoad(p) [] Event(p).op = "release" -> Release(p) [] OTHER -> BeginRemoval(p))
  \/ busy[p] /\ pc[p] # "done" /\ Internal(p) /\ UNCHANGED timebox
  \/ Finish(p) /\ ret[p] = Event(p).ret /\ Ends(p)
FinalMatches == /\ map = Final.map /\ Cardinality({g \in Pages : st[g] # "new"}) = Final.loads
                /\ {g \in Pages : st[g] = "open"} = {Final.open[i] : i \in 1..Len(Final.open)}
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
