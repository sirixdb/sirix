---- MODULE TraceSlots ----
EXTENDS FrameSlots, Timebox
P == Threads
TraceWeight == [c \in Classes |-> c]
TraceSlotCount == [c \in Classes |-> 4 \div c]
TraceNext == \E p \in P :
  \/ Starts(p, P) /\ Event(p).op = "alloc" /\ Begin(p, Event(p).arg)
  \/ Starts(p, P) /\ Event(p).op = "free" /\ BeginFree(p)
  \/ busy[p] /\ pc[p] # "done" /\ Internal(p) /\ UNCHANGED timebox
  \/ pc[p] = "done" /\ Finish(p) /\ (Event(p).op = "alloc" => loc[p].s = <<Event(p).arg, Event(p).ret>>) /\ Ends(p)
Count(set, c) == Cardinality({s \in set : s[1] = c})
FinalMatches == /\ committed = Final.committed
                /\ Count(bits, 1) = Final.recycled1 /\ Count(bits, 2) = Final.recycled2
                /\ credit[1] = Final.credit1 /\ credit[2] = Final.credit2
                /\ fresh[1] - 1 = Final.minted1 /\ fresh[2] - 1 = Final.minted2
                /\ Count(returned, 1) = Final.returned1 /\ Count(returned, 2) = Final.returned2
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
