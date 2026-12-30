---- MODULE TraceClose ----
EXTENDS SessionClose, Timebox
P == Threads
Mid == {"m_guard", "m_old", "m_set", "mg1", "mg2", "mg3", "mg4"}
\* the reader meets a field that the close has cleared and gives up inside a move
GiveUp == pc["reader"] \in Mid /\ Event("reader").ret = 0 /\ pc["closer"] # "idle" /\ Go("reader", "stop") /\ inMove' = FALSE
          /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, moves, by, ownerOf, mapped>>
Moves == \/ MOld \/ GTest("reader", "mg1", "mg2", "m_set") \/ GSet("reader", "mg2", "mg3")
         \/ GLook("reader", "mg3", "mg4", "m_set") \/ GDrop("reader", "mg4", "m_set") \/ MSet \/ GiveUp
         \/ MGuard /\ gobj'[nobj + 1].page = Event("reader").arg
CFail == pc["closer"] = "c_null" /\ Event("closer").ret = 0 /\ cur = 0 /\ Go("closer", "c_flag")   \* the close met the cleared field
         /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, moves, by, inMove, ownerOf, mapped>>
TraceNext == \/ Starts("reader", P) /\ MoveBegin
             \/ busy["reader"] /\ Moves /\ UNCHANGED timebox
             \/ busy["reader"] /\ pc["reader"] \in {"idle", "stop"} /\ (pc["reader"] = "stop") = (Event("reader").ret = 0) /\ Ends("reader") /\ UNCHANGED vars
             \/ Starts("closer", P) /\ CBegin
             \/ busy["closer"] /\ pc["closer"] # "end" /\ (Closer \/ CFail) /\ UNCHANGED timebox
             \/ busy["closer"] /\ pc["closer"] = "end" /\ Ends("closer") /\ UNCHANGED vars
Sign(x) == IF x > 0 THEN 1 ELSE IF x < 0 THEN -1 ELSE 0
FinalMatches == Sign(guard[1] - 1) = Final.page1 /\ Sign(guard[2]) = Final.page2
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
