---- MODULE TraceWriter ----
EXTENDS WriterGate, Timebox
P == {"writer", "closer"}
TraceNext == \/ Starts("writer", P) /\ WBegin /\ kind' = Event("writer").op
             \/ busy["writer"] /\ WGoesOn /\ UNCHANGED timebox
             \/ busy["writer"] /\ pc["writer"] = (IF Event("writer").ret = 1 THEN "idle" ELSE "refused")
                /\ Ends("writer") /\ UNCHANGED vars
             \/ Starts("closer", P) /\ (IF Event("closer").op = "close" THEN CBegin ELSE NTake)
             \/ busy["closer"] /\ pc["closer"] # "idle" /\ CGoesOn /\ UNCHANGED timebox
             \/ busy["closer"] /\ Event("closer").op = "close" /\ Ends("closer") /\ UNCHANGED vars
                /\ pc["closer"] = (IF Event("closer").ret = 1 THEN "end" ELSE "idle")
             \/ busy["closer"] /\ Event("closer").op = "take" /\ Ends("closer") /\ UNCHANGED vars
FinalMatches == (nf # None /\ bytes[nf] = "writer") = Final.changed /\ (state = "closed") = Final.closed
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
