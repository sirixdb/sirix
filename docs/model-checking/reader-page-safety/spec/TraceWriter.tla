---- MODULE TraceWriter ----
EXTENDS WriterClose, Timebox
P == {"writer", "closer"}
\* A change is many writes in the code.  One that overlaps the close may fail at any of them, also after
\* the write that the model shows.
GiveUp == wpc \in {"check", "page", "write"} /\ cpc # "idle" /\ wpc' = "stop"
          /\ UNCHANGED <<owner, bytes, lock, state, wf, ops, wstored, foreign>> /\ WRest
TraceNext == \/ Starts("writer", P) /\ WBegin
             \/ busy["writer"] /\ (WCheck \/ WPage \/ WWrite \/ GiveUp) /\ UNCHANGED timebox
             \/ busy["writer"] /\ (IF Event("writer").ret = 1 THEN wpc = "idle" ELSE wpc = "stop" \/ (wpc = "idle" /\ cpc # "idle"))
                /\ Ends("writer") /\ UNCHANGED vars
             \/ Starts("closer", P) /\ (IF Event("closer").op = "close" THEN CLock ELSE NTake)
             \/ busy["closer"] /\ (CFree \/ CFlag) /\ UNCHANGED timebox
             \/ busy["closer"] /\ cpc = "end" /\ Ends("closer") /\ UNCHANGED vars
FinalMatches == (nf # None /\ bytes[nf] = "writer") = Final.changed /\ (state = "closed") = Final.closed
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
