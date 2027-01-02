---- MODULE TraceStamp ----
EXTENDS StampRead, Timebox
P == Readers \cup {"owner"}
OwnerStart(e) == CASE e.op = "close" -> wpc = "open" [] e.op = "own" -> wpc = "free" [] e.op = "disown" -> wpc = "rel1b"
OwnerEnd(e) == CASE e.op = "own" /\ e.ret = 1 -> wpc = "rel1b" /\ era = e.arg [] OTHER -> wpc = "free"
OwnerRuns(e) == CASE e.op = "close" -> Close \/ Tomb \/ Rel1 \/ Rel2 \/ Push
                  [] e.op = "own" -> e.ret = 1 /\ (A1 \/ A2 \/ W1 \/ W2)
                  [] e.op = "disown" -> R1b \/ Rel2 \/ Push
TraceNext == \/ \E p \in Readers :
                  \/ Starts(p, P) /\ Begin(p)
                  \/ busy[p] /\ pc[p] # "idle" /\ pc[p] # "done" /\ (Bind(p) \/ Ver(p) \/ Clo(p) \/ X(p) \/ Y(p) \/ VB(p) \/ VV(p)) /\ UNCHANGED timebox
                  \/ Fin(p) /\ Ends(p) /\ Event(p).ret = (IF r[p].ok # "valid" THEN 0 ELSE IF r[p].x = 0 /\ r[p].y = 0 THEN 1 ELSE 2)
             \/ Starts("owner", P) /\ OwnerStart(Event("owner")) /\ UNCHANGED vars
             \/ busy["owner"] /\ OwnerRuns(Event("owner")) /\ UNCHANGED timebox
             \/ busy["owner"] /\ OwnerEnd(Event("owner")) /\ Ends("owner") /\ UNCHANGED vars
FinalMatches == era = Final.era /\ closed = Final.closed
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
