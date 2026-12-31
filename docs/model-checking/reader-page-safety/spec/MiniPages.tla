------------------------------ MODULE MiniPages ------------------------------
(* HOTMiniPageCache: small immutable pages with the entries single lookups     *)
(* asked for.  admit runs under the lock of a stripe: it checks the generation,*)
(* guards the page that is mapped, appends its entry to a copy, maps the copy  *)
(* and retires the old page (ShardedPageCache.put).  A sweep raises the        *)
(* generation of every stripe under its lock and then removes and retires the  *)
(* pages without it.  The clock evicts an unguarded page at any time.          *)
(* A page has one state word: retired or not, and the count of guards; both    *)
(* change in one step (HOTMiniPage).  Content 1 is from before the sweep, 2    *)
(* from after; an admitter reads the generation before it reads the content.   *)
(* Fenced = FALSE takes the check of the generation out.  LockedSweep = FALSE  *)
(* is the code: the removal runs outside the stripe lock; TRUE is the proposed *)
(* repair.  Content 2 stands for whatever a lookup reads after the generation  *)
(* was raised.                                                                 *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Admitters, Readers, MaxOps, Fenced, LockedSweep
VARIABLES map, pg, gen, lock, pc, seen, val, prev, ops, held, content, sw, asked
vars == <<map, pg, gen, lock, pc, seen, val, prev, ops, held, content, sw, asked>>
None == 0
Pages == 1..(Cardinality(Admitters) * MaxOps)
Threads == Admitters \cup Readers
Init == /\ map = None /\ pg = [p \in Pages |-> [used |-> FALSE, guards |-> 0, retired |-> FALSE, has |-> {}, vals |-> {}, asked |-> FALSE]]
        /\ gen = 0 /\ lock = "free" /\ pc = [t \in Threads |-> "idle"] /\ seen = [a \in Admitters |-> 0]
        /\ val = [a \in Admitters |-> 0] /\ prev = [a \in Admitters |-> None] /\ ops = [t \in Threads |-> 0]
        /\ held = [r \in Readers |-> None] /\ content = 1 /\ sw = "idle" /\ asked = 0
Go(t, l) == pc' = [pc EXCEPT ![t] = l]
Retire(q, p) == [q EXCEPT ![p].retired = TRUE]
Fresh == CHOOSE p \in Pages : ~pg[p].used /\ \A q \in Pages : ~pg[q].used => p <= q
\* ------------------------------------------------------------------ a lookup that admits
Capture(a) == /\ pc[a] = "idle" /\ ops[a] < MaxOps /\ ops' = [ops EXCEPT ![a] = @ + 1] /\ seen' = [seen EXCEPT ![a] = gen]
              /\ Go(a, "read") /\ UNCHANGED <<map, pg, gen, lock, val, prev, held, content, sw, asked>>
Read(a) == /\ pc[a] = "read" /\ val' = [val EXCEPT ![a] = content] /\ Go(a, "lock")
           /\ UNCHANGED <<map, pg, gen, lock, seen, prev, ops, held, content, sw, asked>>
Lock(a) == /\ pc[a] = "lock" /\ lock = "free"
           /\ IF Fenced /\ gen # seen[a] THEN Go(a, "idle") /\ UNCHANGED lock ELSE lock' = a /\ Go(a, "prev")
           /\ UNCHANGED <<map, pg, gen, seen, val, prev, ops, held, content, sw, asked>>
Prev(a) == /\ pc[a] = "prev"            \* getAndGuard: looks the page up; a guard of a retired page fails
           /\ prev' = [prev EXCEPT ![a] = map]
           /\ pg' = IF map # None THEN [pg EXCEPT ![map].guards = @ + 1] ELSE pg
           /\ Go(a, "put") /\ UNCHANGED <<map, gen, lock, seen, val, ops, held, content, sw, asked>>
\* three outcomes: another thread asked for the whole leaf, this entry makes the page ask, or a new copy
Put(a) == /\ pc[a] = "put" /\ Go(a, "drop")
          /\ IF prev[a] # None /\ pg[prev[a]].asked THEN UNCHANGED <<map, pg, asked>>
             ELSE \/ /\ prev[a] # None /\ pg' = [pg EXCEPT ![prev[a]].asked = TRUE] /\ asked' = asked + 1 /\ UNCHANGED map
                  \/ LET new == [used |-> TRUE, guards |-> 0, retired |-> FALSE, asked |-> FALSE,
                                 has |-> {a} \cup (IF prev[a] # None THEN pg[prev[a]].has ELSE {}),
                                 vals |-> {val[a]} \cup (IF prev[a] # None THEN pg[prev[a]].vals ELSE {})] IN
                     /\ pg' = [p \in Pages |-> IF p = Fresh THEN new ELSE IF p = map THEN [pg[p] EXCEPT !.retired = TRUE] ELSE pg[p]]
                     /\ map' = Fresh /\ UNCHANGED asked
          /\ UNCHANGED <<gen, lock, seen, val, prev, ops, held, content, sw>>
DropPrev(a) == /\ pc[a] = "drop" /\ lock' = "free" /\ Go(a, "idle") /\ prev' = [prev EXCEPT ![a] = None]
               /\ pg' = IF prev[a] # None THEN [pg EXCEPT ![prev[a]].guards = @ - 1] ELSE pg
               /\ UNCHANGED <<map, gen, seen, val, ops, held, content, sw, asked>>
Admitter(a) == Capture(a) \/ Read(a) \/ Lock(a) \/ Prev(a) \/ Put(a) \/ DropPrev(a)
\* ------------------------------------------------------------------------------ a reader
Take(r) == /\ pc[r] = "idle" /\ ops[r] < MaxOps /\ map # None /\ ops' = [ops EXCEPT ![r] = @ + 1]
           /\ held' = [held EXCEPT ![r] = map] /\ Go(r, "guard")
           /\ UNCHANGED <<map, pg, gen, lock, seen, val, prev, content, sw, asked>>
Guard(r) == /\ pc[r] = "guard"
            /\ IF pg[held[r]].retired THEN held' = [held EXCEPT ![r] = None] /\ Go(r, "idle") /\ UNCHANGED pg
               ELSE pg' = [pg EXCEPT ![held[r]].guards = @ + 1] /\ Go(r, "use") /\ UNCHANGED held
            /\ UNCHANGED <<map, gen, lock, seen, val, prev, ops, content, sw, asked>>
Leave(r) == /\ pc[r] = "use" /\ pg' = [pg EXCEPT ![held[r]].guards = @ - 1] /\ held' = [held EXCEPT ![r] = None] /\ Go(r, "idle")
            /\ UNCHANGED <<map, gen, lock, seen, val, prev, ops, content, sw, asked>>
Reader(r) == Take(r) \/ Guard(r) \/ Leave(r)
\* --------------------------------------------------------------------- sweep and clock
SRest == UNCHANGED <<lock, pc, seen, val, prev, ops, held, asked>>
Change == sw = "idle" /\ content' = 2 /\ sw' = "fence" /\ UNCHANGED <<map, pg, gen>> /\ SRest
Fence == sw = "fence" /\ lock = "free" /\ gen' = gen + 1 /\ sw' = "remove" /\ UNCHANGED <<map, pg, content>> /\ SRest
Remove == /\ sw = "remove" /\ (LockedSweep => lock = "free") /\ sw' = "end" /\ map' = None /\ pg' = IF map # None THEN Retire(pg, map) ELSE pg
          /\ UNCHANGED <<gen, content>> /\ SRest
Evict == /\ map # None /\ pg[map].guards = 0 /\ map' = None /\ pg' = Retire(pg, map) /\ UNCHANGED <<gen, content, sw>> /\ SRest
Next == (\E a \in Admitters : Admitter(a)) \/ (\E r \in Readers : Reader(r)) \/ Change \/ Fence \/ Remove \/ Evict
Spec == Init /\ [][Next]_vars /\ (\A a \in Admitters : WF_vars(Admitter(a)) /\ SF_vars(Lock(a))) /\ (\A r \in Readers : WF_vars(Reader(r)))
        /\ WF_vars(Change) /\ SF_vars(Fence) /\ SF_vars(Remove)
\* TXN-201: after the sweep no entry from before it is mapped
NoOldEntry == (sw = "end" /\ map # None) => 1 \notin pg[map].vals
\* MEM-104, MEM-201: a page is mapped or retired, never lost; the mapped one is not retired; guards balance
Accounted == \A p \in Pages : pg[p].used => (map = p) # pg[p].retired
Balanced == \A p \in Pages : pg[p].guards = Cardinality({r \in Readers : pc[r] = "use" /\ held[r] = p})
                                            + Cardinality({a \in Admitters : pc[a] \in {"put", "drop"} /\ prev[a] = p})
\* one page asks for the whole leaf at most once
AsksOnce == asked <= Cardinality({p \in Pages : pg[p].asked})
SweepEnds == <>(sw = "end")
==============================================================================
