--------------------------- MODULE DatabaseRemoval ---------------------------
(* Databases.removeDatabase while readers run: it closes every session, sweeps *)
(* the caches once (clearCachesForDatabase), deletes the files, and a program  *)
(* may then create a new database at the same path.  A close does not wait for *)
(* a running move, so a move can still load a page of the old database and map *)
(* it behind the sweep.  The caches are keyed by the ids of the database and   *)
(* the resource and by the place in the file; one place is modelled.           *)
(* FreshIds = TRUE is the code: mintDatabaseId draws a new random id, and the  *)
(* id of a resource only grows.  FALSE: the new database gets the old id.      *)
(* The close of one session is atomic here; module SessionClose has its steps. *)
(* Databases.shutdown is the same without sweep, deletion and new database: it *)
(* closes every session and frees no page.                                     *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Readers, MaxMoves, FreshIds
VARIABLES map, page, holds, latch, pc, rem, keys, moves, new
vars == <<map, page, holds, latch, pc, rem, keys, moves, new>>
Ids == {1, 2}
Slots == 1..(Cardinality(Readers) * MaxMoves + 2)      \* page objects, each used once
None == 0
NewId == IF FreshIds THEN 2 ELSE 1
Init == /\ map = [i \in Ids |-> None]
        /\ page = [s \in Slots |-> [of |-> 0, guards |-> 0, orphan |-> FALSE, gone |-> FALSE]]
        /\ holds = [r \in Readers |-> None] /\ latch = [r \in Readers |-> FALSE]
        /\ pc = [r \in Readers |-> "idle"] /\ rem = "idle" /\ keys = {}
        /\ moves = [r \in Readers |-> 0] /\ new = [pc |-> "idle", held |-> None, saw |-> 0]
Fresh == CHOOSE s \in Slots : page[s].of = 0 /\ \A t \in Slots : page[t].of = 0 => s <= t
Drop(pg, s) == [pg EXCEPT ![s].guards = @ - 1, ![s].gone = @ \/ (pg[s].orphan /\ pg[s].guards = 1)]
Retire(pg, s) == [pg EXCEPT ![s].orphan = TRUE, ![s].gone = @ \/ pg[s].guards = 0]
\* ShardedPageCache.getOrLoadAndGuard: one step under the lock of the key
Hit(id) == map[id] # None /\ ~page[map[id]].orphan
\* ------------------------------------------------------- readers of the old one
Begin(r) == /\ pc[r] = "idle" /\ moves[r] < MaxMoves /\ moves' = [moves EXCEPT ![r] = @ + 1]
            /\ pc' = [pc EXCEPT ![r] = IF latch[r] THEN "stop" ELSE "load"]
            /\ UNCHANGED <<map, page, holds, latch, rem, keys, new>>
Load(r) == /\ pc[r] = "load"
           /\ \/ /\ Hit(1) /\ page' = [page EXCEPT ![map[1]].guards = @ + 1] /\ holds' = [holds EXCEPT ![r] = map[1]]
                 /\ pc' = [pc EXCEPT ![r] = "look"] /\ UNCHANGED map
              \/ /\ ~Hit(1) /\ page' = [page EXCEPT ![Fresh] = [of |-> 1, guards |-> 1, orphan |-> FALSE, gone |-> FALSE]]
                 /\ map' = [map EXCEPT ![1] = Fresh] /\ holds' = [holds EXCEPT ![r] = Fresh] /\ pc' = [pc EXCEPT ![r] = "look"]
              \/ /\ ~Hit(1) /\ latch[r] /\ pc' = [pc EXCEPT ![r] = "stop"] /\ UNCHANGED <<map, page, holds>>  \* its files are closed
           /\ UNCHANGED <<latch, rem, keys, moves, new>>
Look(r) == /\ pc[r] = "look"
           /\ IF latch[r] /\ holds[r] # None
              THEN page' = Drop(page, holds[r]) /\ holds' = [holds EXCEPT ![r] = None] /\ pc' = [pc EXCEPT ![r] = "stop"]
              ELSE IF latch[r] THEN pc' = [pc EXCEPT ![r] = "stop"] /\ UNCHANGED <<page, holds>>
              ELSE pc' = [pc EXCEPT ![r] = "leave"] /\ UNCHANGED <<page, holds>>
           /\ UNCHANGED <<map, latch, rem, keys, moves, new>>
Leave(r) == /\ pc[r] = "leave" /\ pc' = [pc EXCEPT ![r] = "idle"]
            /\ IF holds[r] # None THEN page' = Drop(page, holds[r]) /\ holds' = [holds EXCEPT ![r] = None]
               ELSE UNCHANGED <<page, holds>>
            /\ UNCHANGED <<map, latch, rem, keys, moves, new>>
\* ------------------------------------------------------------------ the removal
CloseOne(r) == /\ rem = "idle" /\ ~latch[r] /\ latch' = [latch EXCEPT ![r] = TRUE]
               /\ IF holds[r] # None THEN page' = Drop(page, holds[r]) /\ holds' = [holds EXCEPT ![r] = None]
                  ELSE UNCHANGED <<page, holds>>
               /\ UNCHANGED <<map, pc, rem, keys, moves, new>>
Collect == /\ rem = "idle" /\ (\A r \in Readers : latch[r]) /\ rem' = "sweep"
           /\ keys' = {i \in {1} : map[i] # None}
           /\ UNCHANGED <<map, page, holds, latch, pc, moves, new>>
Sweep == /\ rem = "sweep"
         /\ IF keys = {} THEN rem' = "create" /\ UNCHANGED <<map, page, keys>>
            ELSE LET i == CHOOSE k \in keys : TRUE IN
                 /\ keys' = keys \ {i} /\ map' = [map EXCEPT ![i] = None] /\ UNCHANGED rem
                 /\ page' = IF map[i] = None THEN page ELSE Retire(page, map[i])
         /\ UNCHANGED <<holds, latch, pc, moves, new>>
Create == /\ rem = "create" /\ rem' = "done" /\ new' = [new EXCEPT !.pc = "read"]
          /\ UNCHANGED <<map, page, holds, latch, pc, keys, moves>>
\* ------------------------------------------------------ a reader of the new one
NewRead == /\ new.pc = "read"
           /\ IF Hit(NewId)
              THEN /\ new' = [pc |-> "end", held |-> map[NewId], saw |-> page[map[NewId]].of]
                   /\ page' = [page EXCEPT ![map[NewId]].guards = @ + 1] /\ UNCHANGED map
              ELSE /\ new' = [pc |-> "end", held |-> Fresh, saw |-> 2]
                   /\ page' = [page EXCEPT ![Fresh] = [of |-> 2, guards |-> 1, orphan |-> FALSE, gone |-> FALSE]]
                   /\ map' = [map EXCEPT ![NewId] = Fresh]
           /\ UNCHANGED <<holds, latch, pc, rem, keys, moves>>
Evict == \E i \in Ids : /\ map[i] # None /\ page[map[i]].guards = 0
                        /\ page' = Retire(page, map[i]) /\ map' = [map EXCEPT ![i] = None]
                        /\ UNCHANGED <<holds, latch, pc, rem, keys, moves, new>>
Reader(r) == Begin(r) \/ Load(r) \/ Look(r) \/ Leave(r)
Remover == (\E r \in Readers : CloseOne(r)) \/ Collect \/ Sweep \/ Create
Next == (\E r \in Readers : Reader(r)) \/ Remover \/ NewRead \/ Evict
Spec == Init /\ [][Next]_vars /\ WF_vars(Remover) /\ WF_vars(NewRead) /\ \A r \in Readers : WF_vars(Reader(r))
\* TXN-201: a reader of the new database never gets a page of the removed one
NewReaderSeesItsDatabase == new.saw # 1
\* TXN-201, MEM-104: a page that somebody holds is not freed
HeldPagesLive == (\A r \in Readers : holds[r] # None => ~page[holds[r]].gone) /\ (new.held # None => ~page[new.held].gone)
\* MEM-201, MEM-108: afterwards every page of the old database is freed, or cached without a guard, so
\* that the clock can evict it
Rest == rem = "done" /\ \A r \in Readers : pc[r] \in {"idle", "stop"}
NothingStays == Rest => \A s \in Slots : page[s].of = 1 /\ ~page[s].gone => map[1] = s /\ (new.held # s => page[s].guards = 0)
\* nothing waits for ever
RemovalEnds == (rem # "idle") ~> (new.pc = "end")
\* premise, to be violated: a page of the old database does get in behind the sweep
NeverBehindTheSweep == ~(rem = "done" /\ map[1] # None /\ page[map[1]].of = 1)
===============================================================================
