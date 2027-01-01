---------------------------- MODULE OverflowBudget -----------------------------
(* StoredOverflowPages (MEM-204): retain, release and clear run under one      *)
(* monitor; the warm read of the reference and the retirement marks do not.    *)
(* Two owning record pages may share a reference.                              *)
EXTENDS Integers, FiniteSets, Sequences, TLC
CONSTANTS Readers, Retirers, Clearers, Refs, Owners, OwnsRef, MaxBytes, MaxLoads, MaxOps
\* OwnsRef[o] = the references of owner o; a payload weighs 1; loads are numbered payload instances
VARIABLES page, entries, bytes, orphan, closed, dropped, pc, loc, lock, loads, ret, ops, guardOf
vars == <<page, entries, bytes, orphan, closed, dropped, pc, loc, lock, loads, ret, ops, guardOf>>
Procs == Readers \cup Retirers \cup Clearers
None == 0
Free == "free"
Init == /\ page = [x \in Refs |-> None] /\ entries = <<>> /\ bytes = 0
        /\ orphan = [o \in Owners |-> FALSE] /\ closed = [o \in Owners |-> FALSE] /\ dropped = [o \in Owners |-> FALSE]
        /\ pc = [p \in Procs |-> "idle"] /\ loc = [p \in Procs |-> [ref |-> None, own |-> None, l |-> None]]
        /\ lock = Free /\ loads = <<>> /\ ret = [p \in Procs |-> None] /\ ops = [p \in Procs |-> 0]
        /\ guardOf = [p \in Procs |-> None]
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
Has(pg) == \E i \in 1..Len(entries) : entries[i].page = pg
Without(s, pg) == SelectSeq(s, LAMBDA e : e.page # pg)
\* a reader guards an owner that is live, or retired and still guarded, then reads the reference
Guarded(o) == \E q \in Readers : guardOf[q] = o
CanGuard(o) == ~closed[o] /\ (~orphan[o] \/ Guarded(o))
Read(p, o, x) == /\ pc[p] = "idle" /\ p \in Readers /\ ops[p] < MaxOps /\ x \in OwnsRef[o] /\ CanGuard(o)
                 /\ ops' = [ops EXCEPT ![p] = @ + 1] /\ guardOf' = [guardOf EXCEPT ![p] = o]
                 /\ loc' = [loc EXCEPT ![p] = [ref |-> x, own |-> o, l |-> None]] /\ Go(p, "warm")
                 /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, lock, loads, ret>>
\* the guard goes; every release on a retired owner tries to close it and releases its references
Closing(o) == \E q \in Procs : pc[q] \in {"x_close", "x_rel", "x_unlock", "x_drop"} /\ loc[q].own = o   \* page monitor
Finish(p) == LET o == guardOf[p] IN
  /\ pc[p] = "done" /\ guardOf' = [guardOf EXCEPT ![p] = None] /\ (o # None => ~Closing(o))
  /\ IF o # None /\ orphan[o] /\ ~closed[o]
       THEN loc' = [loc EXCEPT ![p] = [ref |-> 0, own |-> o, l |-> None]] /\ Go(p, "x_close")
       ELSE Go(p, "idle") /\ UNCHANGED loc
  /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, lock, loads, ret, ops>>
Warm(p) == /\ pc[p] = "warm"
           /\ IF page[loc[p].ref] # None
                THEN ret' = [ret EXCEPT ![p] = page[loc[p].ref]] /\ Go(p, "done")
                ELSE Go(p, "load") /\ UNCHANGED ret
           /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, loc, lock, loads, ops, guardOf>>
Load(p) == /\ pc[p] = "load" /\ Len(loads) < MaxLoads /\ loads' = Append(loads, loc[p].ref)
           /\ loc' = [loc EXCEPT ![p].l = Len(loads) + 1] /\ Go(p, "r_lock")
           /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, lock, ret, ops, guardOf>>
RLock(p) == /\ pc[p] = "r_lock" /\ lock = Free /\ lock' = p /\ Go(p, "r_look")
            /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, loc, loads, ret, ops, guardOf>>
RLook(p) == /\ pc[p] = "r_look"
            /\ IF page[loc[p].ref] # None
                 THEN ret' = [ret EXCEPT ![p] = page[loc[p].ref]] /\ lock' = Free /\ Go(p, "done")
                 ELSE Go(p, "r_admit") /\ UNCHANGED <<ret, lock>>
            /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, loc, loads, ops, guardOf>>
\* evict the oldest until the payload fits, one per step
RAdmit(p) == /\ pc[p] = "r_admit"
             /\ IF bytes + 1 > MaxBytes
                  THEN /\ page' = [page EXCEPT ![Head(entries).ref] = IF @ = Head(entries).page THEN None ELSE @]
                       /\ entries' = Tail(entries) /\ bytes' = bytes - 1 /\ UNCHANGED pc
                  ELSE /\ entries' = Append(entries, [page |-> loc[p].l, ref |-> loc[p].ref]) /\ bytes' = bytes + 1
                       /\ Go(p, "r_swizzle") /\ UNCHANGED page
             /\ UNCHANGED <<orphan, closed, dropped, loc, lock, loads, ret, ops, guardOf>>
RSwizzle(p) == /\ pc[p] = "r_swizzle" /\ page' = [page EXCEPT ![loc[p].ref] = loc[p].l] /\ Go(p, "r_own")
               /\ UNCHANGED <<entries, bytes, orphan, closed, dropped, loc, lock, loads, ret, ops, guardOf>>
\* ownsReference: closed, orphaned, reference still in the owner's map
ROwn(p) == /\ pc[p] = "r_own"
           /\ IF closed[loc[p].own] \/ orphan[loc[p].own] \/ dropped[loc[p].own]
                THEN /\ page' = [page EXCEPT ![loc[p].ref] = IF @ = loc[p].l THEN None ELSE @]
                     /\ entries' = Without(entries, loc[p].l) /\ bytes' = bytes - 1
                ELSE UNCHANGED <<page, entries, bytes>>
           /\ ret' = [ret EXCEPT ![p] = loc[p].l] /\ lock' = Free /\ Go(p, "done")
           /\ UNCHANGED <<orphan, closed, dropped, loc, loads, ops, guardOf>>
\* retirement of an owner: orphan mark, close (deferred while guarded: references released, map kept)
Retire(p, o) == /\ pc[p] = "idle" /\ p \in Retirers /\ ops[p] < MaxOps /\ ~dropped[o] /\ ops' = [ops EXCEPT ![p] = @ + 1]
                /\ ~Closing(o)
                /\ orphan' = [orphan EXCEPT ![o] = TRUE] /\ loc' = [loc EXCEPT ![p] = [ref |-> 0, own |-> o, l |-> None]]
                /\ Go(p, "x_close") /\ UNCHANGED <<page, entries, bytes, closed, dropped, lock, loads, ret, guardOf>>
XClose(p) == /\ pc[p] = "x_close"
             /\ closed' = IF Guarded(loc[p].own) THEN closed ELSE [closed EXCEPT ![loc[p].own] = TRUE]
             /\ loc' = [loc EXCEPT ![p].l = 0, ![p].ref = 0] /\ Go(p, "x_rel")
             /\ UNCHANGED <<page, entries, bytes, orphan, dropped, lock, loads, ret, ops, guardOf>>
\* release(reference) for each reference in turn: read the page outside, act on it inside the monitor
XRel(p) == /\ pc[p] = "x_rel"
           /\ LET todo == {x \in OwnsRef[loc[p].own] : x > loc[p].ref} IN
              IF todo = {} THEN Go(p, "x_drop") /\ UNCHANGED loc
              ELSE LET x == CHOOSE x \in todo : \A y \in todo : x <= y IN
                   /\ loc' = [loc EXCEPT ![p].ref = x, ![p].l = page[x]]
                   /\ Go(p, IF page[x] = None THEN "x_rel" ELSE "x_unlock")
           /\ UNCHANGED <<page, entries, bytes, orphan, closed, dropped, lock, loads, ret, ops, guardOf>>
XUnlock(p) == /\ pc[p] = "x_unlock" /\ lock = Free
              /\ IF \E i \in 1..Len(entries) : entries[i] = [page |-> loc[p].l, ref |-> loc[p].ref]
                   THEN /\ entries' = Without(entries, loc[p].l) /\ bytes' = bytes - 1
                        /\ page' = [page EXCEPT ![loc[p].ref] = IF @ = loc[p].l THEN None ELSE @]
                   ELSE UNCHANGED <<page, entries, bytes>>
              /\ Go(p, "x_rel") /\ UNCHANGED <<orphan, closed, dropped, loc, lock, loads, ret, ops, guardOf>>
XDrop(p) == /\ pc[p] = "x_drop" /\ Go(p, "done")
            /\ dropped' = IF closed[loc[p].own] THEN [dropped EXCEPT ![loc[p].own] = TRUE] ELSE dropped
            /\ UNCHANGED <<page, entries, bytes, orphan, closed, loc, lock, loads, ret, ops, guardOf>>
Clear(p) == /\ pc[p] = "idle" /\ p \in Clearers /\ ops[p] < MaxOps /\ ops' = [ops EXCEPT ![p] = @ + 1] /\ lock = Free
            /\ page' = [x \in Refs |-> IF \E i \in 1..Len(entries) : entries[i].ref = x /\ entries[i].page = page[x]
                                       THEN None ELSE page[x]]
            /\ entries' = <<>> /\ bytes' = 0 /\ Go(p, "done")
            /\ UNCHANGED <<orphan, closed, dropped, loc, lock, loads, ret, guardOf>>
Internal(p) == Warm(p) \/ Load(p) \/ RLock(p) \/ RLook(p) \/ RAdmit(p) \/ RSwizzle(p) \/ ROwn(p)
               \/ XClose(p) \/ XRel(p) \/ XUnlock(p) \/ XDrop(p)
Step(p) == (\E o \in Owners, x \in Refs : Read(p, o, x)) \/ (\E o \in Owners : Retire(p, o)) \/ Clear(p)
           \/ Finish(p) \/ Internal(p)
Next == \E p \in Procs : Step(p)
Spec == Init /\ [][Next]_vars
\* ---------------------------------------------------------------- properties (MEM-204)
WithinBudget == bytes <= MaxBytes
ChargedOnce == lock = Free => /\ bytes = Len(entries)
                              /\ \A i, j \in 1..Len(entries) : i # j => entries[i].page # entries[j].page /\ entries[i].ref # entries[j].ref
SwizzledIsCharged == lock = Free => \A x \in Refs : (page[x] # None) <=> (\E i \in 1..Len(entries) : entries[i] = [page |-> page[x], ref |-> x])
RightPayload == \A p \in Readers : pc[p] = "done" /\ guardOf[p] # None => loads[ret[p]] = loc[p].ref
Quiet == \A p \in Procs : pc[p] \in {"idle", "done"}
\* a payload whose every owner is retired is not kept
RetiredReleases == Quiet => \A i \in 1..Len(entries) : \E o \in Owners : entries[i].ref \in OwnsRef[o] /\ ~orphan[o]
===============================================================================
