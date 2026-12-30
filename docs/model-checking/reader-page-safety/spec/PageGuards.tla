------------------------------ MODULE PageGuards ------------------------------
(* Life of ONE page: guards, orphan mark, deferred close, one release of the   *)
(* frame.  Kind = "record": KeyValueLeafPage (monitor, orphan CAS outside it). *)
(* Kind = "hot": HOTLeafPage (lock-free, HOTLeafPage.java acquireGuard,        *)
(* releaseGuard, close, releaseMemory).  One label is one atomic access of the *)
(* code.  States "done" carry the result of an operation in ret.               *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Readers, Retirers, Kind, MaxOps,
  Recheck,      \* FALSE is the code; TRUE: releaseGuard looks at the count again after the orphan mark
  OnlyUnguarded \* TRUE: a page is retired only when its count was seen at zero (clock eviction)
VARIABLES lock, guard, orphan, closed, freed, pc, held, ret, ops, loc
vars == <<lock, guard, orphan, closed, freed, pc, held, ret, ops, loc>>
Procs == Readers \cup Retirers
None == "none"
Init == /\ lock = None /\ guard = 0 /\ orphan = FALSE /\ closed = FALSE /\ freed = 0
        /\ pc = [p \in Procs |-> "idle"] /\ held = [p \in Procs |-> 0]
        /\ ret = [p \in Procs |-> None] /\ ops = [p \in Procs |-> 0]
        /\ loc = [p \in Procs |-> [c |-> FALSE, o |-> FALSE]]
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
Done(p, r) == Go(p, "done") /\ ret' = [ret EXCEPT ![p] = r]
\* ---------------------------------------------------------------- operations
BeginAcquire(p) == /\ pc[p] = "idle" /\ ops[p] < MaxOps /\ ops' = [ops EXCEPT ![p] = @ + 1]
                   /\ Go(p, IF Kind = "record" THEN "ra_lock" ELSE "ha_check")
                   /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ret, loc>>
BeginRelease(p) == /\ pc[p] = "idle" /\ held[p] > 0
                   /\ Go(p, IF Kind = "record" THEN "rr_lock" ELSE "hr_dec")
                   /\ held' = [held EXCEPT ![p] = @ - 1]   \* the holder stops using the page first
                   /\ UNCHANGED <<lock, guard, orphan, closed, freed, ret, ops, loc>>
BeginRetire(p) == /\ pc[p] = "idle" /\ p \in Retirers /\ ops[p] < MaxOps
                  /\ (OnlyUnguarded => guard = 0)
                  /\ ops' = [ops EXCEPT ![p] = @ + 1] /\ Go(p, "mark")
                  /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ret, loc>>
Finish(p) == /\ pc[p] = "done" /\ Go(p, "idle")
             /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ret, ops, loc>>
\* retire() = markOrphaned(); close()
Mark(p) == /\ pc[p] = "mark" /\ orphan' = TRUE
           /\ Go(p, IF Kind = "record" THEN "c_lock" ELSE "hc_count")
           /\ UNCHANGED <<lock, guard, closed, freed, held, ret, ops, loc>>
\* ------------------------------------------------------- record page (monitor)
Lock(p, from, to) == /\ pc[p] = from /\ lock = None /\ lock' = p /\ Go(p, to)
                     /\ UNCHANGED <<guard, orphan, closed, freed, held, ret, ops, loc>>
RaRead(p) == /\ pc[p] = "ra_read" /\ loc' = [loc EXCEPT ![p] = [c |-> closed, o |-> orphan]]
             /\ Go(p, "ra_act") /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ret, ops>>
RaAct(p) == /\ pc[p] = "ra_act" /\ lock' = None
            /\ IF loc[p].c \/ (loc[p].o /\ guard <= 0)
                 THEN Done(p, "no") /\ UNCHANGED <<guard, held>>
                 ELSE /\ guard' = guard + 1 /\ held' = [held EXCEPT ![p] = @ + 1] /\ Done(p, "yes")
            /\ UNCHANGED <<orphan, closed, freed, ops, loc>>
RrDec(p) == /\ pc[p] = "rr_dec" /\ guard' = guard - 1 /\ Go(p, "rr_flag")
            /\ UNCHANGED <<lock, orphan, closed, freed, held, ret, ops, loc>>
RrFlag(p) == /\ pc[p] = "rr_flag"
             /\ IF orphan THEN Go(p, "c_check") /\ UNCHANGED <<lock, ret>>
                          ELSE Done(p, "ok") /\ lock' = None
             /\ UNCHANGED <<guard, orphan, closed, freed, held, ops, loc>>
CCheck(p) == /\ pc[p] = "c_check"
             /\ IF closed \/ guard > 0 THEN Done(p, "ok") /\ lock' = None /\ UNCHANGED closed
                ELSE closed' = TRUE /\ Go(p, "c_free") /\ UNCHANGED <<lock, ret>>
             /\ UNCHANGED <<guard, orphan, freed, held, ops, loc>>
CFree(p) == /\ pc[p] = "c_free" /\ freed' = freed + 1 /\ lock' = None /\ Done(p, "ok")
            /\ UNCHANGED <<guard, orphan, closed, held, ops, loc>>
\* ------------------------------------------------------------ HOT leaf (atomics)
HaCheck(p) == /\ pc[p] = "ha_check"
              /\ IF closed \/ orphan THEN Done(p, "no") ELSE Go(p, "ha_inc") /\ UNCHANGED ret
              /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ops, loc>>
HaInc(p) == /\ pc[p] = "ha_inc" /\ guard' = guard + 1 /\ Go(p, "ha_re")
            /\ UNCHANGED <<lock, orphan, closed, freed, held, ret, ops, loc>>
HaRe(p) == /\ pc[p] = "ha_re"
           /\ IF closed \/ orphan THEN Go(p, "ha_undo") /\ UNCHANGED <<held, ret>>
              ELSE held' = [held EXCEPT ![p] = @ + 1] /\ Done(p, "yes")
           /\ UNCHANGED <<lock, guard, orphan, closed, freed, ops, loc>>
HaUndo(p) == /\ pc[p] = "ha_undo" /\ guard' = guard - 1
             /\ IF guard = 1 THEN Go(p, "ha_cas") /\ UNCHANGED ret ELSE Done(p, "no")
             /\ UNCHANGED <<lock, orphan, closed, freed, held, ops, loc>>
HaCas(p) == /\ pc[p] = "ha_cas"
            /\ IF orphan /\ ~closed THEN closed' = TRUE /\ Go(p, "ha_free") /\ UNCHANGED ret
               ELSE Done(p, "no") /\ UNCHANGED closed
            /\ UNCHANGED <<lock, guard, orphan, freed, held, ops, loc>>
HaFree(p) == /\ pc[p] = "ha_free" /\ freed' = freed + 1 /\ Done(p, "no")
             /\ UNCHANGED <<lock, guard, orphan, closed, held, ops, loc>>
HrDec(p) == /\ pc[p] = "hr_dec" /\ guard' = guard - 1
            /\ IF guard = 1 THEN Go(p, "hr_flag") /\ UNCHANGED ret ELSE Done(p, "ok")
            /\ UNCHANGED <<lock, orphan, closed, freed, held, ops, loc>>
HrFlag(p) == /\ pc[p] = "hr_flag"
             /\ IF orphan THEN Go(p, IF Recheck THEN "hc_count" ELSE "hc_cas") /\ UNCHANGED ret ELSE Done(p, "ok")
             /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ops, loc>>
HcCount(p) == /\ pc[p] = "hc_count"
              /\ IF guard = 0 THEN Go(p, "hc_cas") /\ UNCHANGED ret ELSE Done(p, "ok")
              /\ UNCHANGED <<lock, guard, orphan, closed, freed, held, ops, loc>>
HcCas(p) == /\ pc[p] = "hc_cas"
            /\ IF orphan /\ ~closed THEN closed' = TRUE /\ Go(p, "hc_free") /\ UNCHANGED ret
               ELSE Done(p, "ok") /\ UNCHANGED closed
            /\ UNCHANGED <<lock, guard, orphan, freed, held, ops, loc>>
HcFree(p) == /\ pc[p] = "hc_free" /\ freed' = freed + 1 /\ Done(p, "ok")
             /\ UNCHANGED <<lock, guard, orphan, closed, held, ops, loc>>
Internal(p) == \/ Mark(p) \/ Lock(p, "ra_lock", "ra_read") \/ RaRead(p) \/ RaAct(p)
               \/ Lock(p, "rr_lock", "rr_dec") \/ RrDec(p) \/ RrFlag(p)
               \/ Lock(p, "c_lock", "c_check") \/ CCheck(p) \/ CFree(p)
               \/ HaCheck(p) \/ HaInc(p) \/ HaRe(p) \/ HaUndo(p) \/ HaCas(p) \/ HaFree(p)
               \/ HrDec(p) \/ HrFlag(p) \/ HcCount(p) \/ HcCas(p) \/ HcFree(p)
Step(p) == \/ (p \in Readers /\ BeginAcquire(p)) \/ BeginRelease(p) \/ BeginRetire(p)
           \/ Finish(p) \/ Internal(p)
Next == \E p \in Procs : Step(p)
Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A p \in Procs : WF_vars(Finish(p) \/ Internal(p) \/ BeginRelease(p))
\* ---------------------------------------------------------------- properties
HeldTotal == LET S[X \in SUBSET Procs] == IF X = {} THEN 0
                    ELSE LET x == CHOOSE x \in X : TRUE IN held[x] + S[X \ {x}] IN S[Procs]
TypeOK == guard \in 0..(Cardinality(Procs) * (MaxOps + 1)) /\ freed \in 0..2
\* MEM-104 / TXN-201: a frame is not given back while a reader holds the page
NoFreeWhileHeld == HeldTotal > 0 => freed = 0 /\ ~closed
FreedOnce == freed <= 1
Quiet == \A p \in Procs : pc[p] \in {"idle", "done"}
CountExact == Quiet => guard = HeldTotal
\* MEM-201: an unused retired page gives its frame back
RetiredIsFreed == (Quiet /\ orphan /\ HeldTotal = 0) => freed = 1
EventuallyFreed == orphan ~> freed = 1
NeverOrphan == ~orphan      \* premise check of EventuallyFreed
===============================================================================
