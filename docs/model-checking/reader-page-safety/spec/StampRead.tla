------------------------------ MODULE StampRead -------------------------------
(* Unguarded read of a page: binding generation, slot version, closed flag,    *)
(* the bytes, validation (HOTLeafPage/KeyValueLeafPage readStampBinding,       *)
(* readStamp, validateStamp; FrameSlotAllocator releaseSlot, acquireSlot,      *)
(* releaseBatch).  Two words of content make a torn read visible.  The model   *)
(* is sequentially consistent; the fences of the code are what it assumes.     *)
EXTENDS Integers, TLC
CONSTANTS Readers, MaxEras, ReleaserMayFail, MaxReads
VARIABLES ver, word, slotState, binding, closed, coord, pc, r, wpc, era, reads
vars == <<ver, word, slotState, binding, closed, coord, pc, r, wpc, era, reads>>
\* word[i] = 0 : bytes of the page under test; -1 : zeroed by the OS; n > 0 : bytes of a later owner
Init == /\ ver = 2 /\ word = [i \in 1..2 |-> 0] /\ slotState = "owned" /\ binding = 0 /\ closed = FALSE
        /\ coord = TRUE /\ wpc = "open" /\ era = 0 /\ reads = [t \in Readers |-> 0]
        /\ pc = [t \in Readers |-> "idle"]
        /\ r = [t \in Readers |-> [b |-> 0, v |-> 0, x |-> 0, y |-> 0, ok |-> "none"]]
W == <<ver, word, slotState, binding, closed, coord, wpc, era>>
Set(t, f, v) == r' = [r EXCEPT ![t][f] = v]
Go(t, l) == pc' = [pc EXCEPT ![t] = l]
\* ------------------------------------------------------------------- reader
Begin(t) == pc[t] = "idle" /\ reads[t] < MaxReads /\ reads' = [reads EXCEPT ![t] = @ + 1]
            /\ Go(t, "bind") /\ r' = [r EXCEPT ![t].ok = "none"] /\ UNCHANGED W
Bind(t) == pc[t] = "bind" /\ Set(t, "b", binding) /\ Go(t, "ver") /\ UNCHANGED <<W, reads>>
Ver(t) == pc[t] = "ver" /\ Set(t, "v", ver) /\ Go(t, "clo") /\ UNCHANGED <<W, reads>>
\* readStamp answers odd for a closed page: the reader gives up
Clo(t) == /\ pc[t] = "clo" /\ UNCHANGED <<W, reads>>
          /\ IF closed \/ r[t].v % 2 = 1 \/ r[t].b % 2 = 1
               THEN Set(t, "ok", "retry") /\ Go(t, "done")
               ELSE Go(t, "x") /\ UNCHANGED r
X(t) == pc[t] = "x" /\ Set(t, "x", word[1]) /\ Go(t, "y") /\ UNCHANGED <<W, reads>>
Y(t) == pc[t] = "y" /\ Set(t, "y", word[2]) /\ Go(t, "vb") /\ UNCHANGED <<W, reads>>
VB(t) == /\ pc[t] = "vb" /\ UNCHANGED <<W, reads>>
         /\ IF binding # r[t].b THEN Set(t, "ok", "retry") /\ Go(t, "done")
            ELSE Go(t, "vv") /\ UNCHANGED r
VV(t) == /\ pc[t] = "vv" /\ UNCHANGED <<W, reads>> /\ Go(t, "done")
         /\ Set(t, "ok", IF ver = r[t].v THEN "valid" ELSE "retry")
Fin(t) == pc[t] = "done" /\ Go(t, "idle") /\ UNCHANGED <<W, r, reads>>
Reader(t) == Begin(t) \/ Bind(t) \/ Ver(t) \/ Clo(t) \/ X(t) \/ Y(t) \/ VB(t) \/ VV(t) \/ Fin(t)
\* ---------------------- the page's teardown and the slot's later lives (one chain)
Keep == UNCHANGED <<pc, r, reads>>
Close == wpc = "open" /\ closed' = TRUE /\ wpc' = "tomb" /\ Keep
         /\ UNCHANGED <<ver, word, slotState, binding, coord, era>>
Tomb == wpc = "tomb" /\ binding' = binding + 1 /\ Keep /\ UNCHANGED <<ver, word, slotState, closed, coord, era>>
        /\ \/ wpc' = "rel1"
           \/ ReleaserMayFail /\ wpc' = "stuck"        \* the releaser threw before the slot moved
Rel1 == wpc = "rel1" /\ ver' = ver + 1 /\ wpc' = "rel2" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
Rel2 == wpc = "rel2" /\ ver' = ver + 1 /\ wpc' = "push" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
Push == wpc = "push" /\ slotState' = "recycled" /\ wpc' = "free" /\ Keep /\ UNCHANGED <<ver, word, binding, closed, coord, era>>
\* transfer: claim, odd, OS release (contents zero OR kept), even, returned
Claim == wpc = "free" /\ slotState = "recycled" /\ era < MaxEras /\ slotState' = "transfer" /\ wpc' = "t1" /\ Keep
         /\ UNCHANGED <<ver, word, binding, closed, coord, era>>
T1 == wpc = "t1" /\ ver' = ver + 1 /\ wpc' = "t2" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
T2 == wpc = "t2" /\ \/ word' = word \/ word' = [i \in 1..2 |-> -1]
      /\ wpc' = "t3" /\ Keep /\ UNCHANGED <<ver, slotState, binding, closed, coord, era>>
T3 == wpc = "t3" /\ ver' = ver + 1 /\ wpc' = "t4" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
T4 == wpc = "t4" /\ slotState' = "returned" /\ wpc' = "free" /\ Keep /\ UNCHANGED <<ver, word, binding, closed, coord, era>>
\* the next owner
A1 == wpc = "free" /\ era < MaxEras /\ slotState \in {"recycled", "returned"} /\ slotState' = "owned" /\ era' = era + 1
      /\ ver' = ver + 1 /\ wpc' = "a2" /\ Keep /\ UNCHANGED <<word, binding, closed, coord>>
A2 == wpc = "a2" /\ ver' = ver + 1 /\ wpc' = "w1" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
W1 == wpc = "w1" /\ word' = [word EXCEPT ![1] = era] /\ wpc' = "w2" /\ Keep /\ UNCHANGED <<ver, slotState, binding, closed, coord, era>>
W2 == wpc = "w2" /\ word' = [word EXCEPT ![2] = era] /\ wpc' = "rel1b" /\ Keep /\ UNCHANGED <<ver, slotState, binding, closed, coord, era>>
R1b == wpc = "rel1b" /\ ver' = ver + 1 /\ wpc' = "rel2" /\ Keep /\ UNCHANGED <<word, slotState, binding, closed, coord, era>>
Owner == Close \/ Tomb \/ Rel1 \/ Rel2 \/ Push \/ Claim \/ T1 \/ T2 \/ T3 \/ T4 \/ A1 \/ A2 \/ W1 \/ W2 \/ R1b
Next == Owner \/ \E t \in Readers : Reader(t)
Spec == Init /\ [][Next]_vars
\* MEM-104: a read that validates saw the bytes of its page
ValidIsTrue == \A t \in Readers : r[t].ok = "valid" => r[t].x = 0 /\ r[t].y = 0
VersionGrows == [][ver' >= ver]_vars
NeverValidLate == \A t \in Readers : ~(r[t].ok = "retry" /\ slotState = "returned")  \* reachability check
===============================================================================
