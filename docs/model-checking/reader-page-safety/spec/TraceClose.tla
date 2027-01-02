---- MODULE TraceClose ----
EXTENDS SessionClose, Timebox
P == Threads
\* a move that overlaps the close may fail before it holds a guard; later it has to give the guard back
GiveUp == pc["reader"] = "m_guard" /\ Event("reader").ret = 0 /\ pc["closer"] # "idle" /\ Go("reader", "stop")
          /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
Moves == \/ (Reader /\ pc["reader"] \notin {"idle", "m_guard"}) \/ GiveUp
         \/ MGuard /\ gobj'[nobj + 1].page = Event("reader").arg
TraceNext == \/ Starts("reader", P) /\ MoveBegin
             \/ busy["reader"] /\ Moves /\ UNCHANGED timebox
             \/ busy["reader"] /\ pc["reader"] \in {"idle", "stop"} /\ (pc["reader"] = "stop") = (Event("reader").ret = 0) /\ Ends("reader") /\ UNCHANGED vars
             \/ Starts("closer", P) /\ CBegin
             \/ busy["closer"] /\ pc["closer"] # "end" /\ Closer /\ UNCHANGED timebox
             \/ busy["closer"] /\ pc["closer"] = "end" /\ (Event("closer").ret = 0) = ("closer" \in npe) /\ Ends("closer") /\ UNCHANGED vars
Sign(x) == IF x > 0 THEN 1 ELSE IF x < 0 THEN -1 ELSE 0
FinalMatches == Sign(guard[1] - 1) = Final.page1 /\ Sign(guard[2]) = Final.page2
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
