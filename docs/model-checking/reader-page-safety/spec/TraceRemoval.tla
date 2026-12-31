---- MODULE TraceRemoval ----
EXTENDS DatabaseRemoval, Timebox
P == Readers \cup {"x1"}
TraceNext ==
  \/ \E r \in Readers : \/ Starts(r, P) /\ Begin(r)
                        \/ busy[r] /\ (Load(r) \/ Look(r)) /\ UNCHANGED timebox
                        \/ busy[r] /\ pc[r] = (IF Event(r).ret = 1 THEN "leave" ELSE "stop") /\ Ends(r) /\ UNCHANGED vars
                        \/ ~busy[r] /\ Leave(r) /\ UNCHANGED timebox       \* between two recorded moves
  \/ Starts("x1", P) /\ (IF Event("x1").op = "remove" THEN UNCHANGED vars ELSE Create)
  \/ busy["x1"] /\ Event("x1").op = "remove" /\ ((\E r \in Readers : CloseOne(r)) \/ Collect \/ Sweep) /\ UNCHANGED timebox
  \/ busy["x1"] /\ Event("x1").op = "remove" /\ rem = "create" /\ Ends("x1") /\ UNCHANGED vars
  \/ busy["x1"] /\ Event("x1").op = "read" /\ NewRead /\ UNCHANGED timebox
  \/ busy["x1"] /\ Event("x1").op = "read" /\ new.pc = "end" /\ new.saw = Event("x1").ret /\ Ends("x1") /\ UNCHANGED vars
FinalMatches == /\ (IF map[1] = None THEN 0 ELSE 1) = Final.kept
                /\ (IF map[1] = None THEN 0 ELSE page[map[1]].guards) = Final.guards
TraceVars == <<vars, timebox>>
TraceInit == Prepare /\ Init /\ TimeboxInit(P)
Accepted == Consumed(P) /\ FinalMatches
Accept == Accepted => Remember       \* an invariant that is always true and marks the trace
TraceSpec == TraceInit /\ [][TraceNext]_TraceVars
====
