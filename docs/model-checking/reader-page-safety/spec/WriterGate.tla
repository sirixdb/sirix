----------------------------- MODULE WriterGate -----------------------------
(* The lock of a write transaction (TransactionExecutionLock, TXN-506) with    *)
(* everything that takes it: `writer' changes a record, loads many in one      *)
(* change ("load"), loads them as a shredder does, which lets a waiting thread *)
(* go first between two records ("shred"), commits, or commits in the          *)
(* background; `timer' is the timed commit; `closer' closes the session from   *)
(* outside.  `worker' stores the pages that a background commit has sealed,    *)
(* and takes no lock.                                                          *)
(* `neighbour' is a writer of another database that gets free frames.          *)
(*                                                                             *)
(* The lock is one word `holder' and one word `first' for the thread that       *)
(* waits.  Each step below is one access to one of them.  A thread that waits  *)
(* polls; only the close gives up after a time.                                *)
(*                                                                             *)
(* TRUE is the code now, for each switch:                                      *)
(*   Gate     every change takes the lock                                      *)
(*   LoadGate a load takes it around its records                               *)
(*   GiveWay  a shredder gives it back between two records if somebody waits    *)
(*   Pause    "close": while a load waits for its input, a close can go first   *)
(*            "none": it holds the lock then; "all": it gives it to anybody     *)
(*   Depth    what a change calls counts, and does not give the lock back      *)
(*   Turn     a change that begins later lets a waiting thread go first        *)
(*   Await    the close waits for the background commit before it frees        *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Frames, MaxOps, MaxRecords, MaxTimeouts, Timed, Endless, Gate, LoadGate, Depth, Turn, Await, GiveWay, Pause
VARIABLES holder, first, nested, pc, after, kind, left, wf, ops, timeouts,
          owner, bytes, state, worker, stored, nstored, npc, nf, foreign
gate == <<holder, first, nested>>
mem  == <<owner, bytes, stored, foreign>>
nb   == <<npc, nf, nstored>>
job  == <<kind, left, wf, ops>>
vars == <<gate, pc, after, job, timeouts, mem, state, worker, nb>>
None == 0
Threads == {"writer", "timer", "closer"}
Kinds == {"change", "load", "shred", "commit", "background"}
Loads == {"load", "shred"}
Init == /\ holder = "nobody" /\ first = "nobody" /\ nested = 0
        /\ pc = [t \in Threads |-> "idle"] /\ after = [t \in Threads |-> "-"]
        /\ kind = "-" /\ left = 0 /\ wf = None /\ ops = 0 /\ timeouts = 0
        /\ owner = [f \in Frames |-> "free"] /\ bytes = [f \in Frames |-> "none"] /\ stored = {} /\ foreign = FALSE
        /\ state = "running" /\ worker = "idle" /\ npc = "idle" /\ nf = None /\ nstored = {}
Go(t, p) == pc' = [pc EXCEPT ![t] = p]
\* ------------------------------------------------------------ the lock, for all threads
LRest == UNCHANGED <<nested, job, mem, state, worker, nb>>
Read(t) == /\ pc[t] = "read" /\ Go(t, IF Turn /\ first # "nobody" THEN "turn" ELSE "take")
           /\ UNCHANGED <<holder, first, after, timeouts>> /\ LRest
Take(t) == /\ pc[t] = "take"
           /\ IF holder = "nobody" THEN holder' = t /\ Go(t, "in") ELSE UNCHANGED holder /\ Go(t, "turn")
           /\ UNCHANGED <<first, after, timeouts>> /\ LRest
Announce(t) == /\ pc[t] = "turn" /\ ~(t = "closer" /\ holder = "paused")
               /\ IF ~Turn THEN UNCHANGED first /\ Go(t, "takeTurn")
                  ELSE IF first \in {"nobody", t} THEN first' = t /\ Go(t, "takeTurn")
                  ELSE UNCHANGED first /\ Go(t, "look")
               /\ UNCHANGED <<holder, after, timeouts>> /\ LRest
TakeTurn(t) == /\ pc[t] = "takeTurn"
               /\ IF holder = "nobody" THEN holder' = t /\ Go(t, "clear") /\ after' = [after EXCEPT ![t] = "in"]
                  ELSE UNCHANGED <<holder, after>> /\ Go(t, "look")
               /\ UNCHANGED <<first, timeouts>> /\ LRest
Look(t) == /\ pc[t] = "look"
           /\ \/ holder = "closed" /\ Go(t, "clear") /\ after' = [after EXCEPT ![t] = "refused"] /\ UNCHANGED timeouts
              \/ holder # "closed" /\ Go(t, "turn") /\ UNCHANGED <<after, timeouts>>
              \/ /\ t = "closer" /\ holder # "closed" /\ timeouts < MaxTimeouts
                 /\ timeouts' = timeouts + 1 /\ Go(t, "clear") /\ after' = [after EXCEPT ![t] = "idle"]
           /\ UNCHANGED <<holder, first>> /\ LRest
Clear(t) == /\ pc[t] = "clear" /\ first' = (IF first = t THEN "nobody" ELSE first) /\ Go(t, after[t])
            /\ UNCHANGED <<holder, after, timeouts>> /\ LRest
Lock(t) == Read(t) \/ Take(t) \/ Announce(t) \/ TakeTurn(t) \/ Look(t) \/ Clear(t)
\* ------------------------------------------------------------------------- the writer
WBegin == /\ pc["writer"] = "idle" /\ (Endless \/ ops < MaxOps)
          /\ \E k \in Kinds : /\ kind' = k /\ left' = (IF k \in Loads THEN MaxRecords ELSE 1)
                              /\ LET locks == IF k \in Loads THEN LoadGate ELSE Gate \/ k \in {"commit", "background"}
                                 IN Go("writer", IF locks THEN "read" ELSE "in")
          /\ ops' = (IF Endless THEN ops ELSE ops + 1)
          /\ UNCHANGED <<gate, after, wf, timeouts, mem, state, worker, nb>>
WIn == /\ pc["writer"] = "in"
       /\ Go("writer", IF state # "running" THEN "out" ELSE IF kind \in Loads \cup {"change"} THEN "record" ELSE kind)
       /\ UNCHANGED <<gate, after, job, timeouts, mem, state, worker, nb>>
\* a record of a load goes through the public insert, which takes the lock again
WRecord == /\ pc["writer"] \in {"record", "fed"}
           /\ IF left = 0 THEN Go("writer", "out") /\ UNCHANGED <<nested, left>>
              ELSE Go("writer", "page") /\ left' = left - 1 /\ nested' = (IF kind \in Loads THEN nested + 1 ELSE nested)
           /\ UNCHANGED <<holder, first, after, kind, wf, ops, timeouts, mem, state, worker, nb>>
WGiveWay == /\ GiveWay /\ pc["writer"] \in {"record", "fed"} /\ kind = "shred" /\ holder = "writer" /\ first # "nobody"
            /\ holder' = "nobody" /\ Go("writer", "read")
            /\ UNCHANGED <<first, nested, after, job, timeouts, mem, state, worker, nb>>
\* Each wait brings the next record ("fed"), but the input may stall for good, so no fairness for WResume.
\*  "over": the close has taken a paused load.
WPause == /\ pc["writer"] = "record" /\ kind \in Loads /\ left > 0 /\ holder = "writer" /\ Go("writer", "input")
          /\ holder' = (CASE Pause = "close" -> "paused" [] Pause = "all" -> "nobody" [] OTHER -> holder)
          /\ UNCHANGED <<first, nested, after, job, timeouts, mem, state, worker, nb>>
WResume == /\ pc["writer"] = "input"
           /\ \/ holder = "closed" /\ UNCHANGED holder /\ Go("writer", "refused")
              \/ holder \in {"paused", "writer"} /\ holder' = "writer" /\ Go("writer", "fed")
              \/ Pause = "all" /\ holder = "nobody" /\ holder' = "writer" /\ Go("writer", "fed")
           /\ UNCHANGED <<first, nested, after, job, timeouts, mem, state, worker, nb>>
WPage == /\ pc["writer"] = "page"
         /\ \E f \in Frames : owner[f] \in {"writer", "free"} /\ wf' = f /\ owner' = [owner EXCEPT ![f] = "writer"]
         /\ Go("writer", "write") /\ UNCHANGED <<gate, after, kind, left, ops, timeouts, bytes, stored, foreign, state, worker, nb>>
WWrite == /\ pc["writer"] = "write" /\ bytes' = [bytes EXCEPT ![wf] = "writer"]
          /\ foreign' = (foreign \/ owner[wf] # "writer") /\ wf' = None /\ Go("writer", "record")
          /\ IF kind \notin Loads THEN UNCHANGED gate
             ELSE nested' = nested - 1 /\ holder' = (IF ~Depth /\ holder = "writer" THEN "nobody" ELSE holder) /\ UNCHANGED first
          /\ UNCHANGED <<after, kind, left, ops, timeouts, owner, stored, state, worker, nb>>
Mine == {f \in Frames : owner[f] = "writer"}
Give(o) == [f \in Frames |-> IF owner[f] \in o THEN "free" ELSE owner[f]]
\* a commit of any kind first waits for the background commit before it
Store(t, p) == /\ pc[t] = p /\ worker = "idle" /\ stored' = stored \cup {bytes[f] : f \in Mine} /\ owner' = Give({"writer"})
               /\ Go(t, "out") /\ UNCHANGED <<gate, after, job, timeouts, bytes, foreign, state, worker, nb>>
WSeal == /\ pc["writer"] = "background" /\ worker = "idle" /\ worker' = "storing"
         /\ owner' = [f \in Frames |-> IF f \in Mine THEN "sealed" ELSE owner[f]]
         /\ Go("writer", "out") /\ UNCHANGED <<gate, after, job, timeouts, bytes, stored, foreign, state, nb>>
Unlock(t) == /\ pc[t] = "out" /\ holder' = (IF holder = t THEN "nobody" ELSE holder)
             /\ Go(t, IF t = "timer" THEN "end" ELSE "idle")
             /\ UNCHANGED <<first, nested, after, job, timeouts, mem, state, worker, nb>>
WGoesOn == WIn \/ WPause \/ WGiveWay \/ WRecord \/ WPage \/ WWrite \/ Store("writer", "commit") \/ WSeal \/ Unlock("writer") \/ Lock("writer")
\* ------------------------------------------------- the background commit, frame by frame
Sealed == {f \in Frames : owner[f] = "sealed"}
KStore == /\ worker = "storing" /\ worker' = "done" /\ stored' = stored \cup {bytes[f] : f \in Sealed}
          /\ UNCHANGED <<gate, pc, after, job, timeouts, owner, bytes, foreign, state, nb>>
\* it gives back what it sealed; a frame that the close gave away meanwhile is foreign
KFree == /\ worker = "done" /\ worker' = "idle" /\ owner' = Give({"sealed"})
         /\ foreign' = (foreign \/ state = "closed") /\ UNCHANGED <<gate, pc, after, job, timeouts, bytes, stored, state, nb>>
\* -------------------------------------------------------------------------- the timer
TBegin == Timed /\ pc["timer"] = "idle" /\ Go("timer", "read") /\ UNCHANGED <<gate, after, job, timeouts, mem, state, worker, nb>>
TIn == /\ pc["timer"] = "in" /\ Go("timer", IF state = "running" THEN "commit" ELSE "out")
       /\ UNCHANGED <<gate, after, job, timeouts, mem, state, worker, nb>>
TGoesOn == TIn \/ Store("timer", "commit") \/ Unlock("timer") \/ Lock("timer")
\* -------------------------------------------------------------------------- the close
CBegin == pc["closer"] = "idle" /\ Go("closer", "read") /\ UNCHANGED <<gate, after, job, timeouts, mem, state, worker, nb>>
CFree == /\ pc["closer"] = "in" /\ (Await => worker = "idle") /\ owner' = Give({"writer", "sealed"}) /\ Go("closer", "flag")
         /\ UNCHANGED <<gate, after, job, timeouts, bytes, stored, foreign, state, worker, nb>>
CFlag == /\ pc["closer"] = "flag" /\ state' = "closed" /\ holder' = "closed" /\ Go("closer", "end")
         /\ UNCHANGED <<first, nested, after, job, timeouts, mem, worker, nb>>
\* a load that waits for its input: the close takes the lock, whoever is announced
CTakeOver == /\ pc["closer"] = "turn" /\ holder = "paused" /\ holder' = "over"
             /\ Go("closer", "clear") /\ after' = [after EXCEPT !["closer"] = "in"]
             /\ UNCHANGED <<first, nested, job, timeouts, mem, state, worker, nb>>
\* a close without an abort is refused while there is uncommitted work, and gives the lock back as it was
CRefused == /\ pc["closer"] = "in" /\ timeouts < MaxTimeouts /\ timeouts' = timeouts + 1 /\ Go("closer", "idle")
            /\ holder' = (IF holder = "over" THEN "paused" ELSE "nobody")
            /\ UNCHANGED <<first, nested, after, job, mem, state, worker, nb>>
CGoesOn == CBegin \/ CTakeOver \/ CRefused \/ CFree \/ CFlag \/ Lock("closer")
\* ---------------------------------------------------------------------- the neighbour
NTake == /\ npc = "idle" /\ \E f \in Frames : owner[f] = "free" /\ nf' = f /\ owner' = [owner EXCEPT ![f] = "neighbour"]
                                              /\ bytes' = [bytes EXCEPT ![f] = "neighbour"]
         /\ npc' = "commit" /\ UNCHANGED <<gate, pc, after, job, timeouts, stored, foreign, state, worker, nstored>>
NCommit == /\ npc = "commit" /\ nstored' = nstored \cup {bytes[nf]} /\ npc' = "end"
           /\ UNCHANGED <<gate, pc, after, job, timeouts, mem, state, worker, nf>>
Next == WBegin \/ WResume \/ WGoesOn \/ TBegin \/ TGoesOn \/ CGoesOn \/ KStore \/ KFree \/ NTake \/ NCommit
\* No fairness for WBegin: the writer may stop between two changes for good.
Spec == Init /\ [][Next]_vars /\ WF_vars(WGoesOn) /\ WF_vars(TGoesOn) /\ WF_vars(CGoesOn) /\ WF_vars(KStore \/ KFree)
\* ------------------------------------------------------------------------- properties
\* TXN-506 clause 1, TXN-504: nobody touches a frame that was given away
NoForeignWrite == ~foreign
\* JAPI-104, TXN-201: the neighbour commits what it wrote
NeighbourStoresItsOwn == nstored \subseteq {"neighbour"}
\* TXN-505: a commit stores what the writer wrote, whole
CommitIsWhole == stored \subseteq {"writer", "none"}
\* the lock has one holder, and the depth is his
OneInside == Cardinality({t \in Threads : pc[t] \in {"in", "record", "fed", "page", "write", "commit", "background", "flag", "out"}}) <= 1
\* TXN-506 clause 3: no commit stores half a subtree while its input is awaited
NoHalfLoad == pc["writer"] = "input" => pc["timer"] \notin {"commit", "out"}
\* a wait that is over holds up nobody
NoTrace == first # "nobody" => pc[first] \in {"turn", "takeTurn", "look", "clear"}
\* TXN-506 clause 4: after the close no change begins
RefusedForGood == [][state = "closed" => bytes' = bytes \/ npc # npc']_vars
\* TXN-506 clauses 2 and 3: the close ends, also beside a writer that never pauses or never comes back
CloseEnds == <>(pc["closer"] = "end")
\* premises: the situations are reached
NeverLoadBesideWait == ~(pc["closer"] = "look" /\ kind = "load" /\ pc["writer"] = "page")
NeverBackgroundBesideClose == ~(pc["closer"] = "in" /\ worker = "storing")
NeverRefused == pc["writer"] # "refused"
NeverOver == ~(holder = "over" /\ first = "timer")
NeverResumed == ~(pc["writer"] = "page" /\ kind = "load" /\ timeouts = MaxTimeouts /\ pc["closer"] = "idle" /\ left < MaxRecords)
NeverInTheMiddle == ~(pc["writer"] = "refused" /\ kind = "shred" /\ left \in 1..(MaxRecords - 1))
NeverRepeated == ~(timeouts = 1 /\ pc["closer"] = "end")
NeverTimerWaits == ~(pc["timer"] = "look" /\ first = "closer")
==============================================================================
