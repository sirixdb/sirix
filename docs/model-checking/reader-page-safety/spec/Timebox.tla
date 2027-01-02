------------------------------- MODULE Timebox --------------------------------
(* The scheduler of the trace specs.  A file holds one trace per line.  Every *)
(* thread has a list of operations with the interval in which each ran.  An   *)
(* operation may begin when no unfinished operation of another thread ended   *)
(* before it started; what lies in one interval may happen in any order.      *)
EXTENDS Integers, Sequences, TLC, TLCExt, Json, IOUtils
VARIABLES trace, next, busy
timebox == <<trace, next, busy>>
File == ndJsonDeserialize(IOEnv.TRACE_FILE)
Ops(p) == IF p \in DOMAIN File[trace].threads THEN File[trace].threads[p] ELSE <<>>
Final == File[trace].final
TimeboxInit(P) == /\ trace \in 1..Len(File) /\ next = [p \in P |-> 1] /\ busy = [p \in P |-> FALSE]
Pending(p) == next[p] <= Len(Ops(p))
Event(p) == Ops(p)[next[p]]
Viable(p, P) == \A q \in P \ {p} : Pending(q) => ~(Event(q).end < Event(p).start)
Starts(p, P) == Pending(p) /\ ~busy[p] /\ Viable(p, P) /\ busy' = [busy EXCEPT ![p] = TRUE] /\ UNCHANGED <<trace, next>>
Ends(p) == busy[p] /\ busy' = [busy EXCEPT ![p] = FALSE] /\ next' = [next EXCEPT ![p] = @ + 1] /\ UNCHANGED trace
Consumed(P) == \A p \in P : ~Pending(p)
\* a register per trace; one worker only
Remember == TLCSet(trace, TRUE)
Prepare == \A i \in 1..Len(File) : TLCSet(i, FALSE)
Unmatched == {i \in 1..Len(File) : ~TLCGet(i)}
TraceMatched == IF Unmatched = {} THEN PrintT(<<"matched", Len(File)>>) ELSE PrintT(<<"unmatched", Unmatched, "of", Len(File)>>) /\ FALSE
===============================================================================
