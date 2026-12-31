----------------------------- MODULE SessionClose -----------------------------
(* Thread `reader' moves the cursor of a session; thread `closer' closes that  *)
(* session (AbstractResourceSession.closeQuiescent -> AbstractNodeReadOnlyTrx  *)
(* .close -> NodeStorageEngineReader.close).  `bystander' is a reader of       *)
(* ANOTHER session, on its own thread, that keeps a guard on page 1.  The      *)
(* clock evicts unguarded pages.                                               *)
(* The two switches are the parts of the repair; TRUE is the code now:         *)
(*   Take    a thread takes the guard out of its field in one exchange and     *)
(*           gives back what it got; before, it read the field, closed the     *)
(*           guard and cleared the field, and both threads could do so         *)
(*   Look    the reader looks at the close latch after it stored a new guard   *)
(*           (replaceCurrentPageGuard, holdPageGuard) and gives it back        *)
(* The model is sequentially consistent; for that the code has the exchange,   *)
(* and in the close a full fence, between the store and the look.              *)
EXTENDS Integers, FiniteSets, Sequences, TLC
CONSTANTS Pages, MaxMoves, Take, Look, Bystander
VARIABLES guard, gone, cur, gobj, nobj, latch, trxClosed, pc, loc, moves, by, mapped, npe
vars == <<guard, gone, cur, gobj, nobj, latch, trxClosed, pc, loc, moves, by, mapped, npe>>
Objs == 1..(MaxMoves + 1)
Threads == {"reader", "closer"}
Init == /\ guard = [g \in Pages |-> (IF g = 1 /\ Bystander THEN 1 ELSE 0) + (IF g = 1 THEN 1 ELSE 0)]
        /\ gone = [g \in Pages |-> FALSE]
        /\ gobj = [o \in Objs |-> [page |-> 1, closed |-> o # 1]]   \* object 1: the cursor stands on page 1
        /\ cur = 1 /\ nobj = 1 /\ trxClosed = FALSE /\ latch = FALSE
        /\ pc = [t \in Threads |-> "idle"]
        /\ loc = [t \in Threads |-> [o |-> 0, n |-> 0]]
        /\ moves = 0 /\ by = Bystander /\ npe = {}
        /\ mapped = [g \in Pages |-> TRUE]
Go(t, l) == pc' = [pc EXCEPT ![t] = l]
PageOf(t) == gobj[loc[t].o].page
\* PageGuard.close() on the object in loc[t].o; `back' is the caller's continuation
Shut(t) == gobj' = [gobj EXCEPT ![loc[t].o].closed = TRUE]
GTest(t, here, next, back) ==
  /\ pc[t] = here /\ Go(t, IF gobj[loc[t].o].closed THEN back ELSE next)
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
GSet(t, here, next) ==
  /\ pc[t] = here /\ Shut(t) /\ Go(t, next)
  /\ UNCHANGED <<guard, gone, cur, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
GLook(t, here, next, back) ==
  /\ pc[t] = here /\ Go(t, IF gone[PageOf(t)] \/ guard[PageOf(t)] <= 0 THEN back ELSE next)
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
GDrop(t, here, back) ==
  /\ pc[t] = here /\ guard' = [guard EXCEPT ![PageOf(t)] = @ - 1] /\ Go(t, back)
  /\ UNCHANGED <<gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
Close(t, p, back) == GTest(t, p \o "1", p \o "2", back) \/ GSet(t, p \o "2", p \o "3")
                     \/ GLook(t, p \o "3", p \o "4", back) \/ GDrop(t, p \o "4", back)
\* takeCurrentPageGuard(), closeCurrentPageGuard(): one exchange
FTake(t, here, p, none) ==
  /\ Take /\ pc[t] = here /\ cur' = 0
  /\ IF cur = 0 THEN Go(t, none) /\ UNCHANGED loc ELSE loc' = [loc EXCEPT ![t].o = cur] /\ Go(t, p \o "1")
  /\ UNCHANGED <<guard, gone, gobj, nobj, latch, trxClosed, moves, by, mapped, npe>>
\* before: looks at the field, reads it again, closes the object, clears the field
FTest(t, here, read, none) ==
  /\ ~Take /\ pc[t] = here /\ Go(t, IF cur = 0 THEN none ELSE read)
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
FRead(t, here, p, fail) ==      \* the second read of the field: null when the other thread was faster
  /\ pc[t] = here
  /\ IF cur = 0 THEN npe' = npe \cup {t} /\ Go(t, fail) /\ UNCHANGED loc
     ELSE loc' = [loc EXCEPT ![t].o = cur] /\ Go(t, p \o "1") /\ UNCHANGED npe
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, moves, by, mapped>>
FNull(t, here, next) ==
  /\ pc[t] = here /\ cur' = 0 /\ Go(t, next)
  /\ UNCHANGED <<guard, gone, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
\* ------------------------------------------------ reader: moveTo to another page
MoveBegin == /\ pc["reader"] = "idle" /\ moves < MaxMoves /\ moves' = moves + 1
             /\ Go("reader", IF trxClosed THEN "stop" ELSE "m_guard")
             /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, by, mapped, npe>>
MGuard == /\ pc["reader"] = "m_guard"
          /\ \E g \in Pages : /\ guard' = [guard EXCEPT ![g] = @ + 1]
                              /\ nobj' = nobj + 1 /\ gobj' = [gobj EXCEPT ![nobj + 1] = [page |-> g, closed |-> FALSE]]
                              /\ loc' = [loc EXCEPT !["reader"].n = nobj + 1]
                              /\ gone' = [gone EXCEPT ![g] = FALSE] /\ mapped' = [mapped EXCEPT ![g] = TRUE]
          /\ Go("reader", IF Take THEN "m_swap" ELSE "m_old")
          /\ UNCHANGED <<cur, latch, trxClosed, moves, by, npe>>
MSet == /\ pc["reader"] = "m_set" /\ cur' = loc["reader"].n /\ Go("reader", IF Look THEN "m_look" ELSE "idle")
        /\ UNCHANGED <<guard, gone, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
\* the exchange: the new guard in, the old one out, which this thread then gives back
MSwap == /\ pc["reader"] = "m_swap" /\ cur' = loc["reader"].n
         /\ IF cur = 0 THEN Go("reader", IF Look THEN "m_look" ELSE "idle") /\ UNCHANGED loc
            ELSE loc' = [loc EXCEPT !["reader"].o = cur] /\ Go("reader", "ms1")
         /\ UNCHANGED <<guard, gone, gobj, nobj, latch, trxClosed, moves, by, mapped, npe>>
\* some places of the storage reader give the old guard back before they take the new one
MClear == FTake("reader", "m_guard", "mc", "m_guard") /\ cur # 0
MLook == /\ pc["reader"] = "m_look" /\ Go("reader", IF latch THEN "m_back" ELSE "idle")
         /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, loc, moves, by, mapped, npe>>
\* the look found the latch: give back what is still in the field
MBack == IF Take THEN FTake("reader", "m_back", "mh", "stop")
         ELSE /\ pc["reader"] = "m_back" /\ loc' = [loc EXCEPT !["reader"].o = loc["reader"].n] /\ Go("reader", "mh1")
              /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, trxClosed, moves, by, mapped, npe>>
Reader == \/ MoveBegin \/ MGuard \/ FTest("reader", "m_old", "m_read", "m_set")
          \/ FRead("reader", "m_read", "mg", "stop") \/ Close("reader", "mg", "m_null")
          \/ FNull("reader", "m_null", "m_set") \/ MSet
          \/ MClear \/ Close("reader", "mc", "m_guard") \/ MSwap
          \/ Close("reader", "ms", IF Look THEN "m_look" ELSE "idle")
          \/ MLook \/ MBack \/ Close("reader", "mh", "stop")
\* ------------------------------------------------------------------ closer
CBegin == /\ pc["closer"] = "idle" /\ latch' = TRUE /\ Go("closer", "c_old")
          /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, moves, by, mapped, npe>>
CFlag == /\ pc["closer"] = "c_flag" /\ trxClosed' = TRUE /\ Go("closer", "end")
         /\ UNCHANGED <<guard, gone, cur, gobj, nobj, latch, loc, moves, by, mapped, npe>>
Closer == \/ CBegin \/ FTake("closer", "c_old", "ct", "c_flag") \/ Close("closer", "ct", "c_flag")
          \/ FTest("closer", "c_old", "c_read", "c_null") \/ FRead("closer", "c_read", "cg", "c_null")
          \/ Close("closer", "cg", "c_null") \/ FNull("closer", "c_null", "c_flag") \/ CFlag
\* -------------------------------------------------------------------- clock
Evict == \E g \in Pages : /\ mapped[g] /\ guard[g] = 0 /\ gone' = [gone EXCEPT ![g] = TRUE]
                          /\ mapped' = [mapped EXCEPT ![g] = FALSE]
                          /\ UNCHANGED <<guard, cur, gobj, nobj, latch, trxClosed, pc, loc, moves, by, npe>>
Next == Reader \/ Closer \/ Evict
Spec == Init /\ [][Next]_vars /\ WF_vars(Closer) /\ WF_vars(Reader)
\* JAPI-104, TXN-201: closing one session takes no guard of another session's reader
BystanderKeepsItsPage == by => guard[1] >= 1 /\ ~gone[1]
\* MEM-108, MEM-201: a closed session holds no page once the running move has ended, whether or not
\* the reader comes back to its transaction
AtRest == pc["closer"] = "end" /\ pc["reader"] \in {"idle", "stop"}
ClosedHoldsNothing == AtRest => \A g \in Pages : guard[g] = IF g = 1 /\ by THEN 1 ELSE 0
\* TXN-503: the close runs to its end without a failure of its own
CloseSucceeds == "closer" \notin npe
CloseEnds == (pc["closer"] # "idle") ~> (pc["closer"] = "end")
\* premises, to be violated: the close does overlap a move, and the look does find the latch
NeverGivesBack == pc["reader"] # "mh1"
===============================================================================
