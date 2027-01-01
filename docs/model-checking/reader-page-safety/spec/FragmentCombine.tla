---------------------------- MODULE FragmentCombine ----------------------------
(* Two readers combine the same record page from its fragments                 *)
(* (NodeStorageEngineReader.getPageFragments, getPreviousPageFragments,        *)
(* adoptFragmentBatch, VersioningType.combineRecordPages) under the record     *)
(* cache's load lock, while eviction takes fragments and combined pages.       *)
(* Fragment 1 is the newest and is loaded under its own load lock; the older   *)
(* ones are probed with getAndGuard, read in one batch and adopted one by one. *)
EXTENDS Integers, FiniteSets, Sequences, TLC
CONSTANTS Readers, Evictors, Frags, MaxPages, MaxEvicts, MaxFaults, SameKey
VARIABLES fmap, rmap, pg, n, pc, loc, rlock, flock, evicts, faults, out
vars == <<fmap, rmap, pg, n, pc, loc, rlock, flock, evicts, faults, out>>
None == 0
Free == "free"
\* pg[i] = [k: 0 combined | fragment number, g: guards, orphan, open, val: set of fragments whose bytes it holds]
Pg == 1..MaxPages
Init == /\ fmap = [f \in Frags |-> None] /\ rmap = [r \in Readers |-> None]     \* rmap[r]: r's record key; SameKey => one key
        /\ pg = [i \in Pg |-> [k |-> -1, g |-> 0, orphan |-> FALSE, open |-> FALSE, val |-> {}]] /\ n = 0
        /\ pc = [p \in Readers \cup Evictors |-> "idle"]
        /\ loc = [p \in Readers |-> [have |-> [f \in Frags |-> None], batch |-> [f \in Frags |-> None], acc |-> {}, f |-> 1]]
        /\ rlock = [r \in Readers |-> Free] /\ flock = [f \in Frags |-> Free] /\ evicts = 0 /\ faults = 0
        /\ out = [p \in Readers |-> None]
Key(p) == IF SameKey THEN CHOOSE r \in Readers : TRUE ELSE p
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
Close(q, i) == IF i # None /\ q[i].orphan /\ q[i].g = 0 THEN [q EXCEPT ![i].open = FALSE] ELSE q
Live(i) == i # None /\ pg[i].open /\ ~pg[i].orphan
Drop(q, i) == Close([q EXCEPT ![i].g = @ - 1], i)
RECURSIVE DropAll(_, _)
DropAll(q, set) == IF set = {} THEN q ELSE LET i == CHOOSE x \in set : TRUE IN DropAll(Drop(q, i), set \ {i})
RECURSIVE Discard(_, _)
Discard(q, set) == IF set = {} THEN q ELSE LET i == CHOOSE x \in set : TRUE IN Discard(Close([q EXCEPT ![i].orphan = TRUE], i), set \ {i})
New(k, g, val) == [k |-> k, g |-> g, orphan |-> FALSE, open |-> TRUE, val |-> val]
Blank == [have |-> [f \in Frags |-> None], batch |-> [f \in Frags |-> None], acc |-> {}, f |-> 1]
\* ---------------------------------------------------- combined page: probe, then load lock
Begin(p) == /\ pc[p] = "idle" /\ out[p] = None
            /\ \/ /\ Live(rmap[Key(p)]) /\ pg' = [pg EXCEPT ![rmap[Key(p)]].g = @ + 1] /\ out' = [out EXCEPT ![p] = rmap[Key(p)]]
                  /\ Go(p, "use") /\ UNCHANGED rlock
               \/ /\ ~Live(rmap[Key(p)]) /\ rlock[Key(p)] = Free /\ rlock' = [rlock EXCEPT ![Key(p)] = p] /\ Go(p, "f1")
                  /\ UNCHANGED <<pg, out>>
            /\ loc' = [loc EXCEPT ![p] = Blank]
            /\ UNCHANGED <<fmap, rmap, n, flock, evicts, faults>>
\* newest fragment: cached and guardable, or load under the fragment's load lock
F1(p) == /\ pc[p] = "f1"
         /\ \/ /\ Live(fmap[1]) /\ pg' = [pg EXCEPT ![fmap[1]].g = @ + 1] /\ loc' = [loc EXCEPT ![p].have[1] = fmap[1]]
               /\ Go(p, "probe") /\ UNCHANGED flock
            \/ /\ ~Live(fmap[1]) /\ flock[1] = Free /\ flock' = [flock EXCEPT ![1] = p] /\ Go(p, "f1load") /\ UNCHANGED <<pg, loc>>
         /\ UNCHANGED <<fmap, rmap, n, rlock, evicts, faults, out>>
F1Load(p) == /\ pc[p] = "f1load" /\ flock' = [flock EXCEPT ![1] = Free]
             /\ \/ /\ Live(fmap[1]) /\ pg' = [pg EXCEPT ![fmap[1]].g = @ + 1] /\ loc' = [loc EXCEPT ![p].have[1] = fmap[1]] /\ Go(p, "probe")
                   /\ UNCHANGED <<fmap, n, faults>>
                \/ /\ ~Live(fmap[1]) /\ n < MaxPages /\ n' = n + 1 /\ pg' = [pg EXCEPT ![n + 1] = New(1, 1, {1})]
                   /\ fmap' = [fmap EXCEPT ![1] = n + 1] /\ loc' = [loc EXCEPT ![p].have[1] = n + 1] /\ Go(p, "probe") /\ UNCHANGED faults
                \/ /\ faults < MaxFaults /\ faults' = faults + 1 /\ Go(p, "fail") /\ UNCHANGED <<pg, n, fmap, loc>>
             /\ UNCHANGED <<rmap, rlock, evicts, out>>
\* getAndGuard for each older fragment
Older == Frags \ {1}
Next1(p) == {f \in Older : f > loc[p].f}
Probe(p) == /\ pc[p] = "probe"
            /\ IF Next1(p) = {} THEN Go(p, "batch") /\ UNCHANGED <<pg, loc>>
               ELSE LET f == CHOOSE x \in Next1(p) : \A y \in Next1(p) : x <= y IN
                    /\ IF Live(fmap[f]) THEN pg' = [pg EXCEPT ![fmap[f]].g = @ + 1] /\ loc' = [loc EXCEPT ![p].have[f] = fmap[f], ![p].f = f]
                       ELSE loc' = [loc EXCEPT ![p].f = f] /\ UNCHANGED pg
                    /\ UNCHANGED pc
            /\ UNCHANGED <<fmap, rmap, n, rlock, flock, evicts, faults, out>>
Missing(p) == {f \in Older : loc[p].have[f] = None}
\* one read for all misses: all pages, or a failure that leaves none
Batch(p) == /\ pc[p] = "batch"
            /\ LET m == Missing(p) IN
               \/ m = {} /\ Go(p, "read") /\ UNCHANGED <<pg, n, loc, faults>>
               \/ /\ m # {} /\ n + Cardinality(m) <= MaxPages
                  /\ LET num(f) == n + Cardinality({x \in m : x <= f}) IN
                     /\ pg' = [i \in Pg |-> IF \E f \in m : num(f) = i THEN New(CHOOSE f \in m : num(f) = i, 0, {CHOOSE f \in m : num(f) = i}) ELSE pg[i]]
                     /\ loc' = [loc EXCEPT ![p].batch = [f \in Frags |-> IF f \in m THEN num(f) ELSE None]]
                  /\ n' = n + Cardinality(m) /\ Go(p, "adopt") /\ UNCHANGED faults
               \/ m # {} /\ faults < MaxFaults /\ faults' = faults + 1 /\ Go(p, "fail") /\ UNCHANGED <<pg, n, loc>>
            /\ UNCHANGED <<fmap, rmap, rlock, flock, evicts, out>>
\* getOrLoadAndGuard(miss, _ -> fragment); the loser is closed; a failure closes what was not adopted
Adopt(p) == /\ pc[p] = "adopt"
            /\ LET m == Missing(p) IN
               IF m = {} THEN Go(p, "read") /\ UNCHANGED <<pg, fmap, loc, faults>>
               ELSE LET f == CHOOSE x \in m : \A y \in m : x <= y  mine == loc[p].batch[f] IN
                    \/ /\ flock[f] = Free
                       /\ IF Live(fmap[f])
                            THEN /\ pg' = Discard([pg EXCEPT ![fmap[f]].g = @ + 1], {mine}) /\ loc' = [loc EXCEPT ![p].have[f] = fmap[f]] /\ UNCHANGED fmap
                            ELSE /\ pg' = [pg EXCEPT ![mine].g = 1] /\ fmap' = [fmap EXCEPT ![f] = mine] /\ loc' = [loc EXCEPT ![p].have[f] = mine]
                       /\ UNCHANGED <<pc, faults>>
                    \/ /\ faults < MaxFaults /\ faults' = faults + 1 /\ pg' = Discard(pg, {loc[p].batch[x] : x \in m}) /\ Go(p, "fail")
                       /\ UNCHANGED <<fmap, loc>>
            /\ UNCHANGED <<rmap, n, rlock, flock, evicts, out>>
\* combine: read the fragments one after another, they must stay open; then release all guards
Read(p) == /\ pc[p] = "read"
           /\ LET left == {f \in Frags : f \notin loc[p].acc} IN
              IF left = {} THEN Go(p, "publish") /\ UNCHANGED loc
              ELSE LET f == CHOOSE x \in left : \A y \in left : x <= y IN
                   loc' = [loc EXCEPT ![p].acc = @ \cup (IF pg[loc[p].have[f]].open THEN pg[loc[p].have[f]].val ELSE {f, 99})] /\ UNCHANGED pc
           /\ UNCHANGED <<fmap, rmap, pg, n, rlock, flock, evicts, faults, out>>
Held(p) == {loc[p].have[f] : f \in Frags} \ {None}
Publish(p) == /\ pc[p] = "publish" /\ n < MaxPages /\ n' = n + 1
              /\ pg' = [DropAll(pg, Held(p)) EXCEPT ![n + 1] = New(0, 1, loc[p].acc)]
              /\ rmap' = [rmap EXCEPT ![Key(p)] = n + 1] /\ out' = [out EXCEPT ![p] = n + 1]
              /\ rlock' = [rlock EXCEPT ![Key(p)] = Free] /\ Go(p, "use") /\ loc' = [loc EXCEPT ![p] = Blank]
              /\ UNCHANGED <<fmap, flock, evicts, faults>>
Fail(p) == /\ pc[p] = "fail" /\ pg' = DropAll(pg, Held(p)) /\ rlock' = [rlock EXCEPT ![Key(p)] = Free]
           /\ loc' = [loc EXCEPT ![p] = Blank] /\ Go(p, "done")
           /\ UNCHANGED <<fmap, rmap, n, flock, evicts, faults, out>>
Use(p) == /\ pc[p] = "use" /\ pg' = Drop(pg, out[p]) /\ out' = [out EXCEPT ![p] = None] /\ Go(p, "done")
          /\ UNCHANGED <<fmap, rmap, n, loc, rlock, flock, evicts, faults>>
Reader(p) == Begin(p) \/ F1(p) \/ F1Load(p) \/ Probe(p) \/ Batch(p) \/ Adopt(p) \/ Read(p) \/ Publish(p) \/ Fail(p) \/ Use(p)
\* clock: the mark under the compute, the close after it - a guard may come in between
Evict == /\ evicts < MaxEvicts /\ evicts' = evicts + 1
         /\ \/ \E f \in Frags : fmap[f] # None /\ pg[fmap[f]].g = 0 /\ pg' = Discard(pg, {fmap[f]}) /\ fmap' = [fmap EXCEPT ![f] = None] /\ UNCHANGED rmap
            \/ \E r \in Readers : rmap[r] # None /\ pg[rmap[r]].g = 0 /\ pg' = Discard(pg, {rmap[r]}) /\ rmap' = [rmap EXCEPT ![r] = None] /\ UNCHANGED fmap
         /\ UNCHANGED <<n, pc, loc, rlock, flock, faults, out>>
Next == Evict \/ \E p \in Readers : Reader(p)
Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ \A p \in Readers : WF_vars(Reader(p))
\* ---------------------------------------------------------------- properties
\* VER-301/305, TXN-201: the combined page holds every fragment's bytes and no other
CombinedIsWhole == \A p \in Readers : pc[p] = "use" => pg[out[p]].open /\ pg[out[p]].val = Frags
FragmentsStayOpen == \A p \in Readers : pc[p] \in {"probe", "batch", "adopt", "read", "publish"} => \A i \in Held(p) : pg[i].open
\* MEM-201: when both are done, every guard is back and every open page is cached
Quiet == \A p \in Readers : pc[p] = "done"
AllGivenBack == Quiet => \A i \in 1..n : pg[i].g = 0 /\ (pg[i].open => \/ \E f \in Frags : fmap[f] = i \/ \E r \in Readers : rmap[r] = i)
BothEnd == \A p \in Readers : <>(pc[p] = "done")
===============================================================================
