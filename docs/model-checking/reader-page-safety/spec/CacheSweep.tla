------------------------------ MODULE CacheSweep ------------------------------
(* One key of a ShardedPageCache: readers load and guard it                    *)
(* (getOrLoadAndGuard), the clock evicts it (evictAtClockHand), the intent log *)
(* takes it over (TransactionIntentLog.put: removeAndGet, retire), clear()     *)
(* empties the cache, and the resource sweep of BufferManagerImpl              *)
(* .clearCachesForResource/-Database runs get, retire, remove.  A CHM compute  *)
(* is one action.  Guard and close are atomic here: PageGuards checks them.    *)
(* SweepAtomic = FALSE is the code; TRUE is the proposed repair (removeAndGet).*)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Readers, Evictors, Sweepers, Takers, Clearers, Pages, MaxOps, SweepAtomic
VARIABLES map, charge, st, guard, orphan, held, pc, loc, loadLock, ops, ret, wlock
vars == <<map, charge, st, guard, orphan, held, pc, loc, loadLock, ops, ret, wlock>>
None == 0       \* no page
Procs == Readers \cup Evictors \cup Sweepers \cup Takers \cup Clearers
Free == "free"
Init == /\ map = None /\ charge = 0 /\ st = [g \in Pages |-> "new"] /\ guard = [g \in Pages |-> 0]
        /\ orphan = [g \in Pages |-> FALSE] /\ held = [p \in Procs |-> None]
        /\ pc = [p \in Procs |-> "idle"] /\ loc = [p \in Procs |-> [l |-> None, o |-> None, d |-> None, og |-> FALSE]]
        /\ loadLock = Free /\ ops = [p \in Procs |-> 0] /\ ret = [p \in Procs |-> None] /\ wlock = Free
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
\* guard-aware close of page g after its orphan mark, in terms of the state after the step
Shut(g, gd, or, s) == IF g # None /\ or[g] /\ gd[g] = 0 /\ s[g] = "open" THEN [s EXCEPT ![g] = "closed"] ELSE s
CanGuard(g) == g # None /\ st[g] = "open" /\ (~orphan[g] \/ guard[g] > 0)
Begin(p, l) == pc[p] = "idle" /\ ops[p] < MaxOps /\ ops' = [ops EXCEPT ![p] = @ + 1] /\ Go(p, l)
               /\ ret' = [ret EXCEPT ![p] = None]
               /\ UNCHANGED <<map, charge, st, guard, orphan, held, loc, loadLock, wlock>>
Done(p, g) == Go(p, "done") /\ ret' = [ret EXCEPT ![p] = g]
Finish(p) == pc[p] = "done" /\ Go(p, "idle")
             /\ UNCHANGED <<map, charge, st, guard, orphan, held, loc, loadLock, ops, ret, wlock>>
\* ------------------------------------------------------------------ readers
BeginLoad(p) == p \in Readers /\ held[p] = None /\ Begin(p, "probe")
\* up-front probe without the load lock; `next' is where a miss goes
Probe(p, here, next) ==
  /\ pc[p] = here
  /\ \/ /\ map # None /\ CanGuard(map)
        /\ guard' = [guard EXCEPT ![map] = @ + 1] /\ held' = [held EXCEPT ![p] = map] /\ Done(p, map)
        /\ loadLock' = IF loadLock = p THEN Free ELSE loadLock
     \/ /\ ~(map # None /\ CanGuard(map)) /\ Go(p, next) /\ UNCHANGED <<guard, held, ret, loadLock>>
  /\ UNCHANGED <<map, charge, st, orphan, loc, ops, wlock>>
LockLoad(p) == pc[p] = "lock" /\ loadLock = Free /\ loadLock' = p /\ Go(p, "probe2")
               /\ UNCHANGED <<map, charge, st, guard, orphan, held, loc, ops, ret, wlock>>
Load(p) == /\ pc[p] = "load"
           /\ \E g \in Pages : /\ st[g] = "new" /\ \A h \in Pages : h < g => st[h] # "new"
                               /\ st' = [st EXCEPT ![g] = "open"]
                               /\ loc' = [loc EXCEPT ![p].l = g]
           /\ Go(p, "observe")
           /\ UNCHANGED <<map, charge, guard, orphan, held, loadLock, ops, ret, wlock>>
\* map.get + acquireGuard of the observed page, else guard of the loaded one
Observe(p) ==
  /\ pc[p] = "observe" /\ wlock = Free
  /\ LET o == map  og == CanGuard(o) IN
     /\ loc' = [loc EXCEPT ![p].o = o, ![p].og = og]
     /\ guard' = [guard EXCEPT ![IF og THEN o ELSE loc[p].l] = @ + 1]
  /\ Go(p, "admit") /\ UNCHANGED <<map, charge, st, orphan, held, loadLock, ops, ret, wlock>>
Admit(p) ==
  /\ pc[p] = "admit" /\ wlock = Free
  /\ LET o == loc[p].o  l == loc[p].l  og == loc[p].og  mine == IF og THEN o ELSE l IN
     IF map # o
       THEN \* somebody changed the mapping: drop the guard and look again
            /\ guard' = [guard EXCEPT ![mine] = @ - 1]
            /\ st' = Shut(mine, guard', orphan, st)
            /\ Go(p, "observe") /\ UNCHANGED <<map, charge, orphan, held, loc>>
       ELSE IF og
         THEN \* the loaded page lost: it is retired
              /\ held' = [held EXCEPT ![p] = o] /\ orphan' = [orphan EXCEPT ![l] = TRUE]
              /\ loc' = [loc EXCEPT ![p].d = l] /\ Go(p, "retire") /\ UNCHANGED <<map, charge, guard, st>>
         ELSE /\ map' = l /\ charge' = 1 /\ held' = [held EXCEPT ![p] = l]
              /\ loc' = [loc EXCEPT ![p].d = o] /\ Go(p, "retire") /\ UNCHANGED <<guard, orphan, st>>
  /\ UNCHANGED <<loadLock, ops, ret, wlock>>
\* the displaced or unused page is retired outside the compute
RetireOther(p) ==
  /\ pc[p] = "retire"
  /\ LET d == loc[p].d IN
     /\ orphan' = IF d = None THEN orphan ELSE [orphan EXCEPT ![d] = TRUE]
     /\ st' = Shut(d, guard, orphan', st)
  /\ loadLock' = Free /\ Done(p, held[p])
  /\ loc' = [loc EXCEPT ![p] = [l |-> None, o |-> None, d |-> None, og |-> FALSE]]
  /\ UNCHANGED <<map, charge, guard, held, ops, wlock>>
Release(p) == /\ pc[p] = "idle" /\ held[p] # None
              /\ guard' = [guard EXCEPT ![held[p]] = @ - 1] /\ st' = Shut(held[p], guard', orphan, st)
              /\ held' = [held EXCEPT ![p] = None] /\ Done(p, None)
              /\ UNCHANGED <<map, charge, orphan, loc, loadLock, ops, wlock>>
\* ------------------------------------------------- clock: detach in a compute, close outside
BeginEvict(p) == p \in Evictors /\ Begin(p, "evict")
Evict(p) ==
  /\ pc[p] = "evict" /\ wlock = Free
  /\ IF map # None /\ guard[map] = 0
       THEN /\ orphan' = [orphan EXCEPT ![map] = TRUE] /\ loc' = [loc EXCEPT ![p].d = map]
            /\ map' = None /\ charge' = 0 /\ Go(p, "close") /\ UNCHANGED ret
       ELSE Done(p, None) /\ UNCHANGED <<map, charge, orphan, loc>>
  /\ UNCHANGED <<st, guard, held, loadLock, ops, wlock>>
Close(p) == /\ pc[p] = "close" /\ st' = Shut(loc[p].d, guard, orphan, st)
            /\ loc' = [loc EXCEPT ![p].d = None] /\ Done(p, None)
            /\ UNCHANGED <<map, charge, guard, orphan, held, loadLock, ops, wlock>>
\* ------------------------------------------ take-over: removeAndGet, then retire (TIL.put)
Take(p, here, l) ==
  /\ pc[p] = here /\ wlock = Free /\ loc' = [loc EXCEPT ![p].d = map] /\ map' = None /\ charge' = 0
  /\ Go(p, l) /\ UNCHANGED <<st, guard, orphan, held, loadLock, ops, ret, wlock>>
MarkTaken(p) == /\ pc[p] = "mark"
                /\ orphan' = IF loc[p].d = None THEN orphan ELSE [orphan EXCEPT ![loc[p].d] = TRUE]
                /\ Go(p, "close") /\ UNCHANGED <<map, charge, st, guard, held, loc, loadLock, ops, ret, wlock>>
BeginTake(p) == p \in Takers /\ Begin(p, "take")
\* ------------------------------------------------------------ resource/database sweep
BeginSweep(p) == p \in Sweepers /\ Begin(p, IF SweepAtomic THEN "take" ELSE "s_get")
SGet(p) == /\ pc[p] = "s_get" /\ loc' = [loc EXCEPT ![p].d = map]
           /\ IF map = None THEN Done(p, None) ELSE Go(p, "s_mark") /\ UNCHANGED ret
           /\ UNCHANGED <<map, charge, st, guard, orphan, held, loadLock, ops, wlock>>
SMark(p) == /\ pc[p] = "s_mark"
            /\ orphan' = IF st[loc[p].d] = "closed" THEN orphan ELSE [orphan EXCEPT ![loc[p].d] = TRUE]
            /\ Go(p, "s_close") /\ UNCHANGED <<map, charge, st, guard, held, loc, loadLock, ops, ret, wlock>>
SClose(p) == /\ pc[p] = "s_close" /\ st' = Shut(loc[p].d, guard, orphan, st)
             /\ loc' = [loc EXCEPT ![p].d = None] /\ Go(p, "s_remove")
             /\ UNCHANGED <<map, charge, guard, orphan, held, loadLock, ops, ret, wlock>>
\* Cache.remove: unmaps and uncharges whatever is mapped NOW and retires nothing
SRemove(p) == /\ pc[p] = "s_remove" /\ wlock = Free /\ map' = None /\ charge' = 0 /\ Done(p, None)
              /\ UNCHANGED <<st, guard, orphan, held, loc, loadLock, ops, wlock>>
\* ------------------------------------------------------- clear(): lifecycle write lock
BeginClear(p) == p \in Clearers /\ Begin(p, "w_lock")
WLock(p) == /\ pc[p] = "w_lock" /\ wlock = Free /\ wlock' = p /\ Go(p, "w_take")
            /\ UNCHANGED <<map, charge, st, guard, orphan, held, loc, loadLock, ops, ret>>
WTake(p) == /\ pc[p] = "w_take" /\ loc' = [loc EXCEPT ![p].d = map]
            /\ orphan' = IF map = None THEN orphan ELSE [orphan EXCEPT ![map] = TRUE]
            /\ map' = None /\ charge' = 0 /\ wlock' = Free /\ Go(p, "close")
            /\ UNCHANGED <<st, guard, held, loadLock, ops, ret>>
Internal(p) == \/ Probe(p, "probe", "lock") \/ LockLoad(p) \/ Probe(p, "probe2", "load") \/ Load(p)
               \/ Observe(p) \/ Admit(p) \/ RetireOther(p) \/ Evict(p) \/ Close(p)
               \/ Take(p, "take", "mark") \/ MarkTaken(p) \/ SGet(p) \/ SMark(p) \/ SClose(p) \/ SRemove(p)
               \/ WLock(p) \/ WTake(p)
Step(p) == BeginLoad(p) \/ Release(p) \/ BeginEvict(p) \/ BeginTake(p) \/ BeginSweep(p) \/ BeginClear(p)
           \/ Finish(p) \/ Internal(p)
Next == \E p \in Procs : Step(p)
Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A p \in Procs : WF_vars(Internal(p) \/ Finish(p) \/ Release(p))
\* ---------------------------------------------------------------- properties
\* TXN-201: a page that a reader guards is open
GuardedIsOpen == \A p \in Procs : held[p] # None => st[held[p]] = "open" /\ guard[held[p]] > 0
\* MEM-201: an open page is cached, guarded, or in the hands of a running operation
InHand(g) == \E p \in Procs : pc[p] \notin {"idle", "done"} /\ g \in {loc[p].l, loc[p].o, loc[p].d}
NoLostPage == \A g \in Pages : st[g] = "open" => map = g \/ guard[g] > 0 \/ InHand(g)
\* the same, seen after every operation has ended and every guard is back
NoLostPageAtRest == (\A p \in Procs : pc[p] \in {"idle", "done"} /\ held[p] = None)
                      => \A g \in Pages : st[g] = "open" => map = g
\* MEM-201: the budget holds a charge exactly while a page is mapped
ChargeExact == charge = IF map = None THEN 0 ELSE 1
ReadersReturn == \A p \in Readers : pc[p] = "probe" ~> pc[p] = "done"
===============================================================================
