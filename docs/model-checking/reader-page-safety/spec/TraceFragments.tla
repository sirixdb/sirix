---- MODULE TraceFragments ----
EXTENDS FragmentCombine, Timebox
P == Readers \cup Evictors
Whole(p) == out[p] # None /\ pg[out[p]].val = Frags
TraceNext == \/ \E p \in Readers :
                  \/ Starts(p, P) /\ Begin(p)
                  \/ busy[p] /\ pc[p] = "idle" /\ Begin(p) /\ UNCHANGED timebox
                  \/ Starts(p, P) /\ UNCHANGED vars
                  \/ busy[p] /\ pc[p] \notin {"idle", "use", "done"} /\ Reader(p) /\ UNCHANGED timebox
                  \/ busy[p] /\ pc[p] = "use" /\ (Event(p).ret = 1) = Whole(p) /\ Use(p) /\ UNCHANGED timebox
                  \/ busy[p] /\ pc[p] = "done" /\ Ends(p) /\ UNCHANGED vars
             \/ \E e \in Evictors :
                  \/ Starts(e, P) /\ UNCHANGED vars
                  \/ busy[e] /\ Evict /\ UNCHANGED timebox
                  \/ busy[e] /\ Ends(e) /\ UNCHANGED vars
RECURSIVE Guards(_)
Guards(i) == IF i = 0 THEN 0 ELSE pg[i].g + Guards(i - 1)
FinalMatches == /\ Guards(n) = Final.guards /\ Cardinality({f \in Frags : fmap[f] # None}) = Final.fragments
                /\ Cardinality({q \in Readers : rmap[q] # None}) = Final.records
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
