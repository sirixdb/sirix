---- MODULE TraceLookup ----
EXTENDS LookupCache, Timebox
VARIABLE res        \* what the lookup reports: 0 not kept, 1 kept, 2 no answer
P == Admitters \cup {"x1"}
Result(a) == res' = [res EXCEPT ![a] = IF pc'[a] # "end" THEN @
                                       ELSE CASE pc[a] = "walk" -> 2 [] pc[a] \in {"check", "undo"} -> 0 [] OTHER -> 1]
TraceNext ==
  \/ \E a \in Admitters : \/ Starts(a, P) /\ Capture(a) /\ UNCHANGED res
                          \/ busy[a] /\ pc[a] # "end" /\ Admit(a) /\ Result(a) /\ UNCHANGED timebox
                          \/ busy[a] /\ pc[a] = "end" /\ res[a] = Event(a).ret /\ Ends(a) /\ UNCHANGED <<vars, res>>
  \/ Starts("x1", P) /\ Cut /\ UNCHANGED res
  \/ busy["x1"] /\ (Pages \/ Bump \/ Scan \/ Issue) /\ UNCHANGED <<timebox, res>>
  \/ busy["x1"] /\ sw = "end" /\ Ends("x1") /\ UNCHANGED <<vars, res>>
FinalMatches == IF Final.answer = 0 THEN \A s \in Slots : slot[s].val = None ELSE \E s \in Slots : slot[s].val = Final.answer
TraceVars == <<vars, timebox, res>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P) /\ res = [a \in Admitters |-> 0]
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
