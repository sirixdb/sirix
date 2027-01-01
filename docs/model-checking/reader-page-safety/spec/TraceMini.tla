---- MODULE TraceMini ----
EXTENDS MiniPages, Timebox
P == Admitters \cup Readers \cup {"x1"}
Mask(p) == IF p = None THEN 0 ELSE (IF 1 \in pg[p].vals THEN 1 ELSE 0) + (IF 2 \in pg[p].vals THEN 2 ELSE 0)
\* no promotion and no eviction: the pages stay far below their limits
Admit(a) == Read(a) \/ Lock(a) \/ Prev(a) \/ (Put(a) /\ asked' = asked) \/ DropPrev(a)
TraceNext ==
  \/ \E a \in Admitters : \/ Starts(a, P) /\ Capture(a)
                          \/ busy[a] /\ Admit(a) /\ UNCHANGED timebox
                          \/ busy[a] /\ pc[a] = "idle" /\ Ends(a) /\ UNCHANGED vars
  \/ \E r \in Readers : \/ Starts(r, P) /\ UNCHANGED vars
                        \/ busy[r] /\ (Take(r) \/ (Guard(r) /\ ~pg[held[r]].retired)) /\ UNCHANGED timebox
                        \/ busy[r] /\ pc[r] = "guard" /\ pg[held[r]].retired /\ Event(r).ret = 0 /\ Guard(r) /\ Ends(r)
                        \/ busy[r] /\ pc[r] = "idle" /\ map = None /\ Event(r).ret = 0 /\ Ends(r) /\ UNCHANGED vars
                        \/ busy[r] /\ pc[r] = "use" /\ Event(r).ret = Mask(held[r]) /\ Leave(r) /\ Ends(r)
  \/ Starts("x1", P) /\ Change
  \/ busy["x1"] /\ (Fence \/ Remove) /\ UNCHANGED timebox
  \/ busy["x1"] /\ sw = "end" /\ Ends("x1") /\ UNCHANGED vars
FinalMatches == Mask(map) = Final.vals /\ (IF map = None THEN 0 ELSE pg[map].n) = Final.entries
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
