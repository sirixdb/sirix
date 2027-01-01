------------------------------ MODULE GateOrder ------------------------------
(* The locks that a close, a truncation, a commit and the background part of   *)
(* a commit take, in the order in which the code takes them:                   *)
(*   gate     TransactionExecutionLock of the transaction (TXN-506)            *)
(*   slot     asyncCommitPermit: the background part of the last commit        *)
(*   history  the history lock of the derived index maintainer                 *)
(*   commit   the commit lock of the session                                   *)
(* `writer' changes, commits, commits in the background or truncates; `timer'  *)
(* commits in the background; `closer' closes the session; `keeper' is the     *)
(* maintainer.  The pool may never start a background part, and a part that    *)
(* runs may stand still for good.  Whoever waits for the slot has the gate.    *)
(* WriterGate has the steps inside the gate; here a take is one step.          *)
(*                                                                             *)
(* The code now: Claim = GiveUp = TRUE, PartTakesGate = FALSE.                 *)
(*   Claim          a waiting thread runs a part that no thread has started    *)
(*   GiveUp         a waiting thread leaves a part that stands still           *)
(*   PartTakesGate  the background part takes the gate before it publishes     *)
EXTENDS Integers, TLC
CONSTANTS MaxOps, Claim, GiveUp, PartTakesGate
VARIABLES pc, kind, ops, gate, first, slot, history, commit, part, state, failed
vars == <<pc, kind, ops, gate, first, slot, history, commit, part, state, failed>>
Callers == {"writer", "timer", "closer"}
Kinds == {"change", "commit", "background", "truncate"}
Init == /\ pc = [t \in Callers \cup {"keeper"} |-> "idle"] /\ kind = [t \in Callers |-> "-"] /\ ops = 0
        /\ gate = "nobody" /\ first = "nobody" /\ slot = "free" /\ history = "nobody" /\ commit = "nobody"
        /\ part = "none" /\ state = "running" /\ failed = FALSE
Go(t, p) == pc' = [pc EXCEPT ![t] = p]
Begin(t, k) == /\ pc[t] = "idle" /\ ops < MaxOps /\ ops' = ops + 1 /\ kind' = [kind EXCEPT ![t] = k] /\ Go(t, "gate")
               /\ UNCHANGED <<gate, first, slot, history, commit, part, state, failed>>
BeginClose == /\ pc["closer"] = "idle" /\ kind' = [kind EXCEPT !["closer"] = "close"] /\ Go("closer", "gate")
              /\ UNCHANGED <<ops, gate, first, slot, history, commit, part, state, failed>>
\* ----------------------------------------------------------------- the gate
Announce(t) == /\ pc[t] = "gate" /\ first = "nobody" /\ gate # "nobody" /\ gate # "closed" /\ first' = t
               /\ UNCHANGED <<pc, kind, ops, gate, slot, history, commit, part, state, failed>>
Enter(t) == /\ pc[t] = "gate" /\ first \in {"nobody", t} /\ gate = "nobody" /\ gate' = t /\ first' = "nobody"
            /\ Go(t, IF kind[t] = "change" THEN "leave" ELSE "slot")
            /\ UNCHANGED <<kind, ops, slot, history, commit, part, state, failed>>
Refused(t) == /\ pc[t] = "gate" /\ gate = "closed" /\ first' = (IF first = t THEN "nobody" ELSE first) /\ Go(t, "end")
              /\ UNCHANGED <<kind, ops, gate, slot, history, commit, part, state, failed>>
Leave(t) == /\ pc[t] = "leave" /\ gate' = "nobody" /\ Go(t, IF t = "closer" THEN "end" ELSE "idle")
            /\ UNCHANGED <<kind, ops, first, slot, history, commit, part, state, failed>>
\* ----------------------------------------- the slot, awaited inside the gate
AfterSlot(t) == CASE failed /\ kind[t] # "close" -> "leave" [] kind[t] = "commit" -> "commit" [] kind[t] = "truncate" -> "history"
                  [] kind[t] = "background" -> "seal" [] OTHER -> "free"
SlotFree(t) == /\ pc[t] = "slot" /\ slot = "free" /\ Go(t, AfterSlot(t))
               /\ UNCHANGED <<kind, ops, gate, first, slot, history, commit, part, state, failed>>
SlotClaim(t) == /\ Claim /\ pc[t] = "slot" /\ part = "handed over" /\ part' = "none" /\ slot' = "free" /\ Go(t, AfterSlot(t))
                /\ UNCHANGED <<kind, ops, gate, first, history, commit, state, failed>>
\* the caller learns that the part was given up; only the close goes on after that
SlotGiveUp(t) == /\ GiveUp /\ pc[t] = "slot" /\ part = "stands" /\ failed' = TRUE
                 /\ Go(t, IF kind[t] = "close" THEN "free" ELSE "leave")
                 /\ UNCHANGED <<kind, ops, gate, first, slot, history, commit, part, state>>
Seal(t) == /\ pc[t] = "seal" /\ slot' = "taken" /\ part' = "handed over" /\ Go(t, "leave")
           /\ UNCHANGED <<kind, ops, gate, first, history, commit, state, failed>>
\* ------------------------------------------- the two locks behind the slot
TakeHistory(t) == /\ pc[t] = "history" /\ history = "nobody" /\ history' = t /\ Go(t, "commit")
                  /\ UNCHANGED <<kind, ops, gate, first, slot, commit, part, state, failed>>
TakeCommit(t) == /\ pc[t] = "commit" /\ commit = "nobody" /\ commit' = t /\ Go(t, "write")
                 /\ UNCHANGED <<kind, ops, gate, first, slot, history, part, state, failed>>
Write(t) == /\ pc[t] = "write" /\ commit' = "nobody" /\ history' = (IF history = t THEN "nobody" ELSE history) /\ Go(t, "leave")
            /\ UNCHANGED <<kind, ops, gate, first, slot, part, state, failed>>
Free == /\ pc["closer"] = "free" /\ state' = "closed" /\ gate' = "closed" /\ Go("closer", "end")
        /\ UNCHANGED <<kind, ops, first, slot, history, commit, part, failed>>
\* ------------------------------------------------------ the background part
Start == /\ part = "handed over" /\ part' = "runs" /\ UNCHANGED <<pc, kind, ops, gate, first, slot, history, commit, state, failed>>
Stand == /\ part = "runs" /\ part' = "stands" /\ UNCHANGED <<pc, kind, ops, gate, first, slot, history, commit, state, failed>>
Publish == /\ part = "runs" /\ (PartTakesGate => gate = "nobody") /\ part' = "none" /\ slot' = "free"
           /\ UNCHANGED <<pc, kind, ops, gate, first, history, commit, state, failed>>
\* ---------------------------- the maintainer writes its own resource under the history lock
Keep == \/ pc["keeper"] = "idle" /\ history = "nobody" /\ history' = "keeper" /\ Go("keeper", "write")
           /\ UNCHANGED <<kind, ops, gate, first, slot, commit, part, state, failed>>
        \/ pc["keeper"] = "write" /\ history' = "nobody" /\ Go("keeper", "idle")
           /\ UNCHANGED <<kind, ops, gate, first, slot, commit, part, state, failed>>
Caller(t) == Announce(t) \/ Enter(t) \/ Refused(t) \/ Leave(t) \/ SlotFree(t) \/ SlotClaim(t) \/ SlotGiveUp(t) \/ Seal(t)
             \/ TakeHistory(t) \/ TakeCommit(t) \/ Write(t) \/ (t = "closer" /\ Free)
Next == \/ \E k \in Kinds : Begin("writer", k)
        \/ Begin("timer", "background") \/ BeginClose \/ Start \/ Stand \/ Publish \/ Keep
        \/ \E t \in Callers : Caller(t)
\* No fairness for Start and Stand: a part may never start. TakeHistory is strongly fair, as the lock is given
\* back between two rounds of the maintainer.
Spec == /\ Init /\ [][Next]_vars /\ \A t \in Callers : WF_vars(Caller(t)) /\ SF_vars(TakeHistory(t)) /\ SF_vars(Enter(t))
        /\ WF_vars(Publish) /\ WF_vars(pc["keeper"] = "write" /\ Keep) /\ WF_vars(BeginClose)
\* -------------------------------------------------------------- properties
\* TXN-506 clause 2, TXN-707 clause 4: the close and every other call end
CallsEnd == \A t \in Callers : pc[t] = "gate" ~> pc[t] \in {"idle", "end"}
CloseEnds == <>(pc["closer"] = "end")
\* TXN-404: no background part publishes beside a truncation
TruncatesAlone == pc["writer"] = "write" /\ kind["writer"] = "truncate" => part = "none"
\* the order: whoever waits for the gate holds nothing, and whoever waits for the slot holds no later lock
Ordered == \A t \in Callers : /\ pc[t] = "gate" => gate # t /\ history # t /\ commit # t
                              /\ pc[t] = "slot" => gate = t /\ history # t /\ commit # t
\* premises
NeverAllAtOnce == ~(pc["writer"] = "slot" /\ kind["writer"] = "truncate" /\ pc["closer"] = "gate" /\ part = "runs" /\ first = "timer")
NeverTruncatedLate == ~(pc["writer"] = "history" /\ history = "keeper" /\ first = "closer")
==============================================================================
