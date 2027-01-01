----------------------------- MODULE LookupCache -----------------------------
(* HOTLookupCache: answers of an index lookup, kept without locks.  put checks *)
(* the generation, stores the entry, runs a full fence and checks again; a     *)
(* sweep raises the generation and then clears the slots.  Each admitting      *)
(* thread has a store buffer (x86): its store reaches the memory later unless  *)
(* the fence drains it.                                                        *)
(* The sweep belongs to NodeStorageEngineWriter.truncateTo: the file is cut,   *)
(* the page caches are swept, the answers are swept, and only then can a       *)
(* commit issue the same revision number again, over other content.  All       *)
(* entries here have one key; 1 is the answer of the old content, 2 of the new.*)
(* Fence, Again: the two parts of put; TRUE is the code.                       *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Admitters, Slots, Fence, Again
VARIABLES slot, gen, buf, pc, seen, ans, at, file, cached, sw, left, got
vars == <<slot, gen, buf, pc, seen, ans, at, file, cached, sw, left, got>>
None == 0
Init == /\ slot = [s \in Slots |-> [val |-> None, by |-> "none"]] /\ gen = 0
        /\ buf = [a \in Admitters |-> None]     \* the slot a store is on its way to
        /\ pc = [a \in Admitters |-> "gen"] /\ seen = [a \in Admitters |-> 0] /\ ans = [a \in Admitters |-> None]
        /\ at = [a \in Admitters |-> None] /\ file = 1 /\ cached = 1 /\ sw = "idle" /\ left = {} /\ got = {}
Go(a, l) == pc' = [pc EXCEPT ![a] = l]
SRest == UNCHANGED <<file, cached, sw, left, got>>
\* ---------------------------------------------------------------- a lookup and put
Capture(a) == /\ pc[a] = "gen" /\ seen' = [seen EXCEPT ![a] = gen] /\ Go(a, "walk")
              /\ UNCHANGED <<slot, gen, buf, ans, at>> /\ SRest
Walk(a) == /\ pc[a] = "walk"           \* from the page cache, else from the file; a cut file has no answer
           /\ LET v == IF cached # None THEN cached ELSE file IN
              IF v = None THEN Go(a, "end") /\ UNCHANGED ans ELSE ans' = [ans EXCEPT ![a] = v] /\ Go(a, "check")
           /\ UNCHANGED <<slot, gen, buf, seen, at>> /\ SRest
Check(a) == /\ pc[a] = "check" /\ Go(a, IF gen = seen[a] THEN "pick" ELSE "end")
            /\ UNCHANGED <<slot, gen, buf, seen, ans, at>> /\ SRest
Pick(a) == /\ pc[a] = "pick"
           /\ IF \E s \in Slots : slot[s].val # None THEN Go(a, "end") /\ UNCHANGED at    \* the key is there
              ELSE \E s \in Slots : at' = [at EXCEPT ![a] = s] /\ Go(a, "store")
           /\ UNCHANGED <<slot, gen, buf, seen, ans>> /\ SRest
Store(a) == /\ pc[a] = "store" /\ buf' = [buf EXCEPT ![a] = at[a]] /\ Go(a, IF Fence THEN "fence" ELSE "again")
            /\ UNCHANGED <<slot, gen, seen, ans, at>> /\ SRest
Drain(a) == /\ buf[a] # None /\ slot' = [slot EXCEPT ![buf[a]] = [val |-> ans[a], by |-> a]] /\ buf' = [buf EXCEPT ![a] = None]
            /\ UNCHANGED <<gen, pc, seen, ans, at>> /\ SRest
Fenced(a) == pc[a] = "fence" /\ buf[a] = None /\ Go(a, "again") /\ UNCHANGED <<slot, gen, buf, seen, ans, at>> /\ SRest
Recheck(a) == /\ pc[a] = "again" /\ Go(a, IF Again /\ gen # seen[a] THEN "undo" ELSE "end")
              /\ UNCHANGED <<slot, gen, buf, seen, ans, at>> /\ SRest
Undo(a) == /\ pc[a] = "undo" /\ buf[a] = None /\ Go(a, "end")     \* a compare-and-set, so the buffer is empty
           /\ slot' = IF slot[at[a]].by = a THEN [slot EXCEPT ![at[a]] = [val |-> None, by |-> "none"]] ELSE slot
           /\ UNCHANGED <<gen, buf, seen, ans, at>> /\ SRest
Admit(a) == Capture(a) \/ Walk(a) \/ Check(a) \/ Pick(a) \/ Store(a) \/ Drain(a) \/ Fenced(a) \/ Recheck(a) \/ Undo(a)
\* ------------------------------------------------------------------- the truncation
ARest == UNCHANGED <<buf, pc, seen, ans, at>>
Cut == sw = "idle" /\ file' = None /\ sw' = "pages" /\ UNCHANGED <<slot, gen, cached, left, got>> /\ ARest
Pages == sw = "pages" /\ cached' = None /\ sw' = "bump" /\ UNCHANGED <<slot, gen, file, left, got>> /\ ARest
Bump == sw = "bump" /\ gen' = gen + 1 /\ left' = Slots /\ sw' = "scan" /\ UNCHANGED <<slot, file, cached, got>> /\ ARest
Scan == /\ sw = "scan"
        /\ IF left = {} THEN sw' = "issue" /\ UNCHANGED <<slot, left>>
           ELSE \E s \in left : left' = left \ {s} /\ slot' = [slot EXCEPT ![s] = [val |-> None, by |-> "none"]] /\ UNCHANGED sw
        /\ UNCHANGED <<gen, file, cached, got>> /\ ARest
Issue == sw = "issue" /\ file' = 2 /\ sw' = "end" /\ UNCHANGED <<slot, gen, cached, left, got>> /\ ARest
Get == /\ sw = "end" /\ \E s \in Slots : slot[s].val \notin got \cup {None} /\ got' = got \cup {slot[s].val}
       /\ UNCHANGED <<slot, gen, file, cached, sw, left>> /\ ARest
Sweeper == Cut \/ Pages \/ Bump \/ Scan \/ Issue
Next == (\E a \in Admitters : Admit(a)) \/ Sweeper \/ Get
Spec == Init /\ [][Next]_vars
\* TXN-201: once the lookups that overlapped the truncation are over, no old answer is left
Rest == sw = "end" /\ \A a \in Admitters : pc[a] \in {"gen", "end"} /\ buf[a] = None
NoOldAnswerStays == Rest => \A s \in Slots : slot[s].val # 1
\* TXN-201 without a pause: nobody ever gets an old answer for the new revision.  Holds only when no
\* lookup overlaps the truncation, which is the documented precondition of truncateTo.
NoOldAnswerServed == 1 \notin got
Quiet == (sw \notin {"idle", "end"}) => \A a \in Admitters : pc[a] \in {"gen", "end"}
==============================================================================
