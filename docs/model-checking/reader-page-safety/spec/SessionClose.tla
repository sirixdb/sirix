----------------------------- MODULE SessionClose -----------------------------
(* Thread `reader' moves the cursor of a session; thread `closer' closes that  *)
(* session (AbstractResourceSession.closeQuiescent -> AbstractNodeReadOnlyTrx  *)
(* .close -> NodeStorageEngineReader.close).  `bystander' is a reader of       *)
(* ANOTHER session, on its own thread, that keeps a guard on page 1.  The      *)
(* clock evicts unguarded pages.  A PageGuard object has a plain `closed' flag *)
(* and PageGuard.close tests it, sets it, looks at the count and releases.     *)
(* Coordinated = FALSE is the code.  TRUE: the closer waits for the running    *)
(* move and later moves are refused (the contract a repair would give).        *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Pages, MaxMoves, Coordinated, Bystander
VARIABLES guard, gone, cur, gobj, nobj, trxClosed, pc, loc, moves, by, inMove, ownerOf, mapped
vars == <<guard, gone, cur, gobj, nobj, trxClosed, pc, loc, moves, by, inMove, ownerOf, mapped>>
Objs == 1..(MaxMoves + 1)
Threads == {"reader", "closer"}
Init == /\ guard = [g \in Pages |-> (IF g = 1 /\ Bystander THEN 1 ELSE 0) + (IF g = 1 THEN 1 ELSE 0)]
        /\ gone = [g \in Pages |-> FALSE]
        /\ gobj = [o \in Objs |-> [page |-> 1, closed |-> o # 1]]   \* object 1: the cursor stands on page 1
        /\ cur = 1 /\ nobj = 1 /\ trxClosed = FALSE
        /\ pc = [t \in Threads |-> "idle"]
        /\ loc = [t \in Threads |-> [o |-> 0, n |-> 0, seen |-> FALSE]]
        /\ moves = 0 /\ by = Bystander /\ inMove = FALSE /\ ownerOf = [o \in Objs |-> "cursor"]
        /\ mapped = [g \in Pages |-> TRUE]
Go(t, l) == pc' = [pc EXCEPT ![t] = l]
Rest == <<by, ownerOf>>
\* PageGuard.close() in four steps; `back' is the caller's continuation
GTest(t, here, next, back) ==
  /\ pc[t] = here
  /\ IF gobj[loc[t].o].closed THEN Go(t, back) ELSE Go(t, next)
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, moves, inMove, mapped, Rest>>
GSet(t, here, next) ==
  /\ pc[t] = here /\ gobj' = [gobj EXCEPT ![loc[t].o].closed = TRUE] /\ Go(t, next)
  /\ UNCHANGED <<guard, gone, cur, nobj, trxClosed, loc, moves, inMove, mapped, Rest>>
GLook(t, here, next, back) ==
  /\ pc[t] = here
  /\ IF gone[gobj[loc[t].o].page] \/ guard[gobj[loc[t].o].page] <= 0 THEN Go(t, back) ELSE Go(t, next)
  /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, moves, inMove, mapped, Rest>>
GDrop(t, here, back) ==
  /\ pc[t] = here /\ guard' = [guard EXCEPT ![gobj[loc[t].o].page] = @ - 1] /\ Go(t, back)
  /\ UNCHANGED <<gone, cur, gobj, nobj, trxClosed, loc, moves, inMove, mapped, Rest>>
\* ------------------------------------------------ reader: moveTo to another page
MoveBegin == /\ pc["reader"] = "idle" /\ moves < MaxMoves /\ moves' = moves + 1
             /\ IF trxClosed THEN Go("reader", "stop") /\ UNCHANGED inMove
                ELSE Go("reader", "m_guard") /\ inMove' = TRUE
             /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, loc, mapped, Rest>>
MGuard == /\ pc["reader"] = "m_guard"
          /\ \E g \in Pages : /\ guard' = [guard EXCEPT ![g] = @ + 1]
                              /\ nobj' = nobj + 1 /\ gobj' = [gobj EXCEPT ![nobj + 1] = [page |-> g, closed |-> FALSE]]
                              /\ loc' = [loc EXCEPT !["reader"].n = nobj + 1]
                              /\ gone' = [gone EXCEPT ![g] = FALSE] /\ mapped' = [mapped EXCEPT ![g] = TRUE]
          /\ Go("reader", "m_old")
          /\ UNCHANGED <<cur, trxClosed, moves, inMove, Rest>>
\* releaseCurrentPageGuard(): reads the field, closes the object, nulls the field
MOld == /\ pc["reader"] = "m_old" /\ loc' = [loc EXCEPT !["reader"].o = cur]
        /\ Go("reader", IF cur = 0 THEN "m_set" ELSE "mg1")
        /\ UNCHANGED <<guard, gone, cur, gobj, nobj, trxClosed, moves, inMove, mapped, Rest>>
MSet == /\ pc["reader"] = "m_set" /\ cur' = loc["reader"].n /\ Go("reader", "idle") /\ inMove' = FALSE
        /\ UNCHANGED <<guard, gone, gobj, nobj, trxClosed, loc, moves, mapped, Rest>>
Reader == MoveBegin \/ MGuard \/ MOld \/ GTest("reader", "mg1", "mg2", "m_set") \/ GSet("reader", "mg2", "mg3")
          \/ GLook("reader", "mg3", "mg4", "m_set") \/ GDrop("reader", "mg4", "m_set") \/ MSet
\* ------------------------------------------------------------------ closer
CBegin == /\ pc["closer"] = "idle" /\ (Coordinated => ~inMove)
          /\ (IF Coordinated THEN trxClosed' = TRUE ELSE UNCHANGED trxClosed)
          /\ loc' = [loc EXCEPT !["closer"].o = cur]
          /\ Go("closer", IF cur = 0 THEN "c_null" ELSE "cg1")
          /\ UNCHANGED <<guard, gone, cur, gobj, nobj, moves, inMove, mapped, Rest>>
CNull == /\ pc["closer"] = "c_null" /\ cur' = 0 /\ Go("closer", "c_flag")
         /\ UNCHANGED <<guard, gone, gobj, nobj, trxClosed, loc, moves, inMove, mapped, Rest>>
CFlag == /\ pc["closer"] = "c_flag" /\ trxClosed' = TRUE /\ Go("closer", "end")
         /\ UNCHANGED <<guard, gone, cur, gobj, nobj, loc, moves, inMove, mapped, Rest>>
Closer == CBegin \/ GTest("closer", "cg1", "cg2", "c_null") \/ GSet("closer", "cg2", "cg3")
          \/ GLook("closer", "cg3", "cg4", "c_null") \/ GDrop("closer", "cg4", "c_null") \/ CNull \/ CFlag
\* -------------------------------------------------------------------- clock
Evict == \E g \in Pages : /\ mapped[g] /\ guard[g] = 0 /\ gone' = [gone EXCEPT ![g] = TRUE]
                          /\ mapped' = [mapped EXCEPT ![g] = FALSE]
                          /\ UNCHANGED <<guard, cur, gobj, nobj, trxClosed, pc, loc, moves, inMove, Rest>>
Next == Reader \/ Closer \/ Evict
Spec == Init /\ [][Next]_vars
\* JAPI-104, TXN-201: closing one session takes no guard of another session's reader
BystanderKeepsItsPage == by => guard[1] >= 1 /\ ~gone[1]
\* MEM-108, MEM-201: a closed session holds no page
AtRest == pc["closer"] = "end" /\ pc["reader"] \in {"idle", "stop"} /\ (pc["reader"] = "stop" \/ moves = MaxMoves)
ClosedHoldsNothing == AtRest => \A g \in Pages : guard[g] = IF g = 1 /\ by THEN 1 ELSE 0
===============================================================================
