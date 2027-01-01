------------------------------ MODULE FrameSlots ------------------------------
(* FrameSlotAllocator: recycled bit set and its count credit, fresh and        *)
(* returned slots, the byte budget, cross-class transfer, the wait loop with   *)
(* page-cache relief, and the shutdown handshake.  Class c has Slots[c] slots  *)
(* of Weight[c] byte units and a release granule of one slot.  A held slot is either     *)
(* pinned by its thread or cached unguarded, where relief can take it.         *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Threads, Classes, Slots, Weight, Budget, MaxAllocs, MaxPasses, Killer, MaxOsFaults
VARIABLES bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, pc, loc, allocs, inflight, ret, osf
vars == <<bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, pc, loc, allocs, inflight, ret, osf>>
None == 0
S == UNION {{c} \X (1..Slots[c]) : c \in Classes}
One == [c \in Classes |-> 1]
Two == [c \in Classes |-> 2]
Cached == "cached"
Nobody == "nobody"
Procs == Threads \cup Killer
Init == /\ bits = {} /\ credit = [c \in Classes |-> 0] /\ returned = {} /\ fresh = [c \in Classes |-> 1]
        /\ committed = 0 /\ owner = [s \in S |-> Nobody] /\ active = 0 /\ transferring = Nobody
        /\ terminated = FALSE /\ gone = FALSE /\ pc = [p \in Procs |-> "idle"]
        /\ loc = [p \in Procs |-> [c |-> CHOOSE c \in Classes : TRUE, s |-> <<None, None>>, passes |-> 0, t |-> <<None, None>>, xs |-> {}]]
        /\ allocs = [p \in Procs |-> 0] /\ inflight = {} /\ ret = [p \in Procs |-> "none"] /\ osf = 0
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
\* ------------------------------------------------------------------- allocate
Begin(p, c) == /\ p \in Threads /\ pc[p] = "idle" /\ allocs[p] < MaxAllocs /\ allocs' = [allocs EXCEPT ![p] = @ + 1]
               /\ loc' = [loc EXCEPT ![p].c = c, ![p].passes = 0] /\ Go(p, "enter")
               /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, inflight, ret, osf>>
Enter(p) == /\ pc[p] = "enter" /\ active' = active + 1 /\ Go(p, "term")
            /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
Term(p) == /\ pc[p] = "term"
           /\ IF terminated THEN active' = active - 1 /\ Go(p, "done") /\ ret' = [ret EXCEPT ![p] = "refused"]
              ELSE Go(p, "credit") /\ UNCHANGED <<active, ret>>
           /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, transferring, terminated, gone, loc, allocs, inflight, osf>>
\* the count may be negative for a moment: a claim can precede the releaser's increment
Credit(p) == /\ pc[p] = "credit"
             /\ IF credit[loc[p].c] = 0 THEN Go(p, "reserve") /\ UNCHANGED credit
                ELSE credit' = [credit EXCEPT ![loc[p].c] = @ - 1] /\ Go(p, "scan")
             /\ loc' = [loc EXCEPT ![p].passes = 0]
             /\ UNCHANGED <<bits, returned, fresh, committed, owner, active, transferring, terminated, gone, allocs, inflight, ret, osf>>
Take(p, s) == owner' = [owner EXCEPT ![s] = p] /\ loc' = [loc EXCEPT ![p].s = s] /\ Go(p, "done") /\ ret' = [ret EXCEPT ![p] = "slot"]
Scan(p) == /\ pc[p] = "scan"
           /\ \/ \E s \in bits : s[1] = loc[p].c /\ bits' = bits \ {s} /\ Take(p, s) /\ UNCHANGED credit
              \/ /\ ~\E s \in bits : s[1] = loc[p].c
                 /\ IF loc[p].passes < MaxPasses
                      THEN loc' = [loc EXCEPT ![p].passes = @ + 1] /\ UNCHANGED <<pc, credit>>
                      ELSE credit' = [credit EXCEPT ![loc[p].c] = @ + 1] /\ Go(p, "reserve") /\ UNCHANGED loc
                 /\ UNCHANGED <<bits, owner, ret, osf>>
           /\ UNCHANGED <<returned, fresh, committed, active, transferring, terminated, gone, allocs, inflight, osf>>
Reserve(p) == /\ pc[p] = "reserve"
              /\ IF committed + Weight[loc[p].c] <= Budget THEN committed' = committed + Weight[loc[p].c] /\ Go(p, "mint") ELSE Go(p, "x_flag") /\ UNCHANGED committed
              /\ UNCHANGED <<bits, credit, returned, fresh, owner, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
Mint(p) == /\ pc[p] = "mint"
           /\ LET c == loc[p].c IN
              \/ \E s \in returned : s[1] = c /\ returned' = returned \ {s} /\ Take(p, s) /\ UNCHANGED <<fresh, committed, active>>
              \/ /\ ~\E s \in returned : s[1] = c
                 /\ IF fresh[c] <= Slots[c]
                      THEN fresh' = [fresh EXCEPT ![c] = @ + 1] /\ Take(p, <<c, fresh[c]>>) /\ UNCHANGED <<committed, active>>
                      ELSE committed' = committed - Weight[c] /\ Go(p, "refused") /\ UNCHANGED <<fresh, owner, loc, active, ret>>
                 /\ UNCHANGED returned
           /\ UNCHANGED <<bits, credit, transferring, terminated, gone, allocs, inflight, osf>>
\* refusal: the request leaves the in-flight count, asks the caches for relief, starts over
Refused(p) == /\ pc[p] = "refused" /\ active' = active - 1 /\ Go(p, "relief")
              /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
Relief(p) == /\ pc[p] = "relief"
             /\ \/ \E s \in S : /\ owner[s] = Cached /\ owner' = [owner EXCEPT ![s] = p] /\ loc' = [loc EXCEPT ![p].t = s] /\ Go(p, "v_bit")
                \/ (~\E s \in S : owner[s] = Cached) /\ Go(p, "enter") /\ UNCHANGED <<owner, loc>>
             /\ UNCHANGED <<bits, credit, returned, fresh, committed, active, transferring, terminated, gone, allocs, inflight, ret, osf>>
\* ------------------------------------------------------------- release of a slot
FreeBit(p, here, next) == /\ pc[p] = here /\ bits' = bits \cup {loc[p].t} /\ owner' = [owner EXCEPT ![loc[p].t] = Nobody] /\ Go(p, next)
                   /\ UNCHANGED <<credit, returned, fresh, committed, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
FreeCount(p, here, next, r) == /\ pc[p] = here /\ credit' = [credit EXCEPT ![loc[p].t[1]] = @ + 1] /\ active' = active - 1 /\ Go(p, next)
                     /\ ret' = [ret EXCEPT ![p] = r]
                     /\ UNCHANGED <<bits, returned, fresh, committed, owner, transferring, terminated, gone, loc, allocs, inflight, osf>>
BeginFree(p) == /\ pc[p] = "idle" /\ \E s \in S : owner[s] = p /\ loc' = [loc EXCEPT ![p].t = s]
                /\ Go(p, "f_bit") /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, allocs, inflight, ret, osf>>
\* the thread drops its guard: the frame stays cached, unguarded
Unguard(p) == /\ pc[p] = "idle" /\ \E s \in S : owner[s] = p /\ owner' = [owner EXCEPT ![s] = Cached]
              /\ UNCHANGED <<bits, credit, returned, fresh, committed, active, transferring, terminated, gone, pc, loc, allocs, inflight, ret, osf>>
\* ------------------------------ transfer: claim a batch of recycled slots of another class
RECURSIVE Bytes(_)
Bytes(set) == IF set = {} THEN 0 ELSE LET s == CHOOSE s \in set : TRUE IN Weight[s[1]] + Bytes(set \ {s})
XClass(p) == (CHOOSE s \in loc[p].xs : TRUE)[1]
XFlag(p) == /\ pc[p] = "x_flag"
            /\ IF transferring # Nobody THEN Go(p, "refused") /\ UNCHANGED transferring
               ELSE transferring' = p /\ Go(p, "x_term")
            /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, terminated, gone, loc, allocs, inflight, ret, osf>>
XTerm(p) == /\ pc[p] = "x_term" /\ (IF terminated THEN Go(p, "x_fail") ELSE Go(p, "x_claim"))
            /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
XClaim(p) == /\ pc[p] = "x_claim"
             /\ \/ \E c \in Classes \ {loc[p].c} : \E batch \in SUBSET {s \in bits : s[1] = c} :
                     /\ batch # {} /\ bits' = bits \ batch /\ inflight' = inflight \cup batch
                     /\ loc' = [loc EXCEPT ![p].xs = batch] /\ Go(p, "x_count")
                \/ (~\E s \in bits : s[1] # loc[p].c) /\ Go(p, "x_fail") /\ UNCHANGED <<bits, inflight, loc>>
             /\ UNCHANGED <<credit, returned, fresh, committed, owner, active, transferring, terminated, gone, allocs, ret, osf>>
XCount(p) == /\ pc[p] = "x_count" /\ credit' = [credit EXCEPT ![XClass(p)] = @ - Cardinality(loc[p].xs)] /\ Go(p, "x_os")
             /\ UNCHANGED <<bits, returned, fresh, committed, owner, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
\* the OS call succeeds, or fails (a bounded number of times) and the slot is recycled again (MEM-107)
XOs(p) == /\ pc[p] = "x_os" /\ ~gone /\ inflight' = inflight \ loc[p].xs
          /\ \/ returned' = returned \cup loc[p].xs /\ Go(p, "x_refund") /\ UNCHANGED <<bits, osf>>
             \/ /\ osf < MaxOsFaults /\ osf' = osf + 1 /\ bits' = bits \cup loc[p].xs /\ Go(p, "x_back") /\ UNCHANGED returned
          /\ UNCHANGED <<credit, fresh, committed, owner, active, transferring, terminated, gone, loc, allocs, ret>>
XBack(p) == /\ pc[p] = "x_back" /\ credit' = [credit EXCEPT ![XClass(p)] = @ + Cardinality(loc[p].xs)] /\ Go(p, "x_fail")
            /\ UNCHANGED <<bits, returned, fresh, committed, owner, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
XRefund(p) == /\ pc[p] = "x_refund" /\ committed' = committed - Bytes(loc[p].xs) /\ loc' = [loc EXCEPT ![p].xs = {}] /\ Go(p, "x_ok")
              /\ UNCHANGED <<bits, credit, returned, fresh, owner, active, transferring, terminated, gone, allocs, inflight, ret, osf>>
XEnd(p, here, next) == /\ pc[p] = here /\ transferring' = Nobody /\ Go(p, next)
           /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, terminated, gone, loc, allocs, inflight, ret, osf>>
Finish(p) == /\ pc[p] = "done" /\ Go(p, "idle")
             /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, terminated, gone, loc, allocs, inflight, ret, osf>>
\* ------------------------------------------------------------------- shutdown()
KStart(p) == /\ p \in Killer /\ pc[p] = "idle" /\ allocs[p] = 0 /\ allocs' = [allocs EXCEPT ![p] = 1] /\ terminated' = TRUE /\ Go(p, "k_xfer")
             /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, gone, loc, inflight, ret, osf>>
KFail(p) == terminated' = FALSE /\ Go(p, "done") /\ ret' = [ret EXCEPT ![p] = "refused"] /\ UNCHANGED gone
KXfer(p) == /\ pc[p] = "k_xfer" /\ (IF transferring # Nobody THEN KFail(p) ELSE Go(p, "k_act") /\ UNCHANGED <<terminated, gone, ret>>)
            /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, loc, allocs, inflight, osf>>
KAct(p) == /\ pc[p] = "k_act" /\ (IF active # 0 THEN KFail(p) ELSE gone' = TRUE /\ Go(p, "done") /\ ret' = [ret EXCEPT ![p] = "down"] /\ UNCHANGED terminated)
           /\ UNCHANGED <<bits, credit, returned, fresh, committed, owner, active, transferring, loc, allocs, inflight, osf>>
Internal(p) == \/ Enter(p) \/ Term(p) \/ Credit(p) \/ Scan(p) \/ Reserve(p) \/ Mint(p) \/ Refused(p) \/ Relief(p)
               \/ FreeBit(p, "v_bit", "v_count") \/ FreeCount(p, "v_count", "enter", "none")
               \/ FreeBit(p, "f_bit", "f_count") \/ FreeCount(p, "f_count", "done", "freed")
               \/ XFlag(p) \/ XTerm(p) \/ XClaim(p) \/ XCount(p) \/ XOs(p) \/ XBack(p) \/ XRefund(p)
               \/ XEnd(p, "x_ok", "reserve") \/ XEnd(p, "x_fail", "refused") \/ Finish(p) \/ KXfer(p) \/ KAct(p)
Step(p) == (\E c \in Classes : Begin(p, c)) \/ BeginFree(p) \/ Unguard(p) \/ KStart(p) \/ Internal(p)
Next == \E p \in Procs : Step(p)
Spec == Init /\ [][Next]_vars
\* every thread runs on and gives its frames back in the end
LiveSpec == Spec /\ \A p \in Procs : WF_vars(Internal(p) \/ BeginFree(p))
\* ---------------------------------------------------------------- properties
Owned == {s \in S : owner[s] # Nobody}
Minted == {s \in S : s[2] < fresh[s[1]]}
\* MEM-103: a slot is never both claimed and allocated; MEM-101: minted = owned + recycled + inTransfer + returned
OnePlace == /\ bits \cap Owned = {} /\ returned \cap Owned = {} /\ inflight \cap Owned = {}
            /\ bits \cap returned = {} /\ inflight \cap (bits \cup returned) = {}
            /\ Minted = bits \cup returned \cup Owned \cup inflight
WithinLimit == committed <= Budget /\ committed >= Bytes(bits \cup Owned \cup inflight)
Quiet == \A p \in Procs : pc[p] \in {"idle", "done"}
CreditExact == Quiet => /\ \A c \in Classes : credit[c] = Cardinality({s \in bits : s[1] = c})
                        /\ committed = Bytes(bits \cup Owned) /\ active = Cardinality(Owned)
\* MEM-107 (d): the regions go back only when nobody owns, admits or transfers
SafeShutdown == gone => /\ Owned = {} /\ transferring = Nobody /\ inflight = {}
                        /\ \A p \in Threads : pc[p] \notin {"credit", "scan", "reserve", "mint", "x_claim", "x_count", "x_os", "x_back", "x_refund"}
\* MEM-108: a request ends when readers give their guards back
NeverRefused == \A p \in Threads : pc[p] # "relief"      \* premise check: must be violated
Progress == \A p \in Threads : pc[p] = "enter" ~> pc[p] = "done"
===============================================================================
