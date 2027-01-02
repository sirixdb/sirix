------------------------------ MODULE Pipeline ------------------------------
(* The asynchronous commit of one writer (KEEP_OPEN_ASYNC_COMMIT), its close, and the writer after  *)
(* it, over a pool whose threads may fail to start or die.                                          *)
(* Code: AbstractNodeTrxImpl (asyncCommitInternal, hardenAndPublish, awaitPendingAsyncCommit,       *)
(* hardenAfterForegroundFailure, close), NodeStorageEngineWriter (commitWritePages, hardenCommit,   *)
(* close), AbstractResourceSession (requireCommitRecovery, setLastCommittedUberPage),               *)
(* ParallelBulkJsonImporter (adoptBurst).                                                           *)
(* Pool: ForkJoinPool.execute stores the task and then starts a worker; an error of Thread.start    *)
(* leaves runAsync although the task stays stored. A later submission starts a worker only if the    *)
(* queue was empty before it.                                                                       *)
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
  MaxRev,          \* revisions that the program commits asynchronously
  MaxStartFail,    \* how often Thread.start throws inside execute
  MaxDeath,        \* how often a started worker dies before it takes a task
  MaxHardenFail,   \* failures inside hardenCommit
  OtherWork,       \* whether other work in the process starts pool threads
  KeptHandle,      \* whether rows go to the storage writer the import started with; FALSE is the repair of finding 7
  EarlyPages,      \* whether a transaction writes pages before its commit (long values of a bulk load)
  EarlyWaits,      \* repair of finding 8: it does so only when the revision before it is durable
  Claimed,         \* repair of finding 2: whoever hardens claims the task first
  SecondAsync,     \* whether the writer after the pipeline commits in the background too
  Helped,          \* a waiting thread hardens a task itself that nobody claimed, and gives up on a thread that is lost inside
  CanStand,        \* a pool thread can stand still inside the hardening
  CanDieInside,    \* a pool thread can end inside the hardening without giving the permit back
  GoesOn,          \* a thread that stands still goes on some time
  LookOnce,        \* repair of finding 11: a waiting call asks in one read whether the thread ended inside the part
  GiveUpChecks,    \* repair of finding 12: only the step whose time has run out is given up, and no finished part
  EarlyPublished   \* repair of finding 13: an early page waits until its predecessor is published, not only until its
                   \* pending root is gone

Rev == 1..MaxRev
\* The writer after the pipeline commits revision Next1 by an ordinary commit.
AllRev == 1..(MaxRev + 1)
User == "user"
Pool == "pool"

VARIABLES
  upc,        \* step of the user thread
  cur,        \* revision the transaction writes
  permit,     \* asyncCommitPermit
  task,       \* [Rev -> "none" | "queued" | "taken" | "done"]
  claim,      \* [Rev -> BOOLEAN]
  worker,     \* "none" (no thread), "up"
  hard,       \* [who -> [rev, step]]: who runs hardenAndPublish
  closed,     \* storage writers that are closed
  durable,    \* newest acknowledged revision
  head,       \* newest published revision
  fence,      \* "" or the revision whose outcome is unknown
  needRec,    \* requireCommitRecovery
  released,   \* how often the permit was released for a revision
  runs,       \* how often a revision was hardened from its start
  log,        \* [Rev -> number of rows in the intent log of that storage writer]
  sealed,     \* [Rev -> rows that the pages of the revision hold]
  accepted,   \* rows that the caller was told are in
  hit,        \* revisions whose pages an early page of the next one landed on
  lost,       \* "no", "stands", "dead", "over": what became of the pool thread inside the hardening
  given,      \* the revisions whose background part was given up
  reach,      \* [Rev -> "before" | "hardening" | "durable"]: BackgroundCommit.step
  begun,      \* revisions that the beacons may name from now on, whatever the call reports
  root,       \* revisions whose pending root the session holds
  term,       \* postDurableFailureTerminal: the writer accepts nothing but its close
  finished,   \* revisions whose part has called BackgroundCommit.finish
  look,       \* what a waiting call has read: "", "unfinished", "lost", "late"; "report" after it gave up,
              \* "loud" after it failed without giving up
  seen,       \* the step of the part that the call waits for
  nStart, nDeath, nFail

vars == <<upc, cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs,
          log, sealed, accepted, hit, lost, given, reach, begun, root, term, finished, look, seen, nStart, nDeath, nFail>>
\* What only the steps of the background part and of the call that waits for it change.
part == <<reach, begun, root, term, finished, look, seen>>
inside == <<lost, given>>
faults == <<nStart, nDeath, nFail>>
rows == <<log, sealed, accepted, hit>>
Idle == [rev |-> 0, step |-> "idle", back |-> ""]

Init ==
  /\ upc = "write" /\ cur = 1 /\ permit = 1
  /\ task = [r \in Rev |-> "none"] /\ claim = [r \in Rev |-> FALSE]
  /\ worker = "none" /\ hard = [w \in {User, Pool} |-> Idle]
  /\ closed = {} /\ durable = 0 /\ head = 0 /\ fence = 0 /\ needRec = FALSE
  /\ released = [r \in Rev |-> 0] /\ runs = [r \in Rev |-> 0]
  /\ log = [r \in AllRev |-> 0] /\ sealed = [r \in AllRev |-> 0] /\ accepted = 0 /\ hit = {}
  /\ reach = [r \in Rev |-> "before"] /\ begun = {} /\ root = {} /\ term = FALSE /\ finished = {} /\ look = "" /\ seen = ""
  /\ lost = "no" /\ given = {} /\ nStart = 0 /\ nDeath = 0 /\ nFail = 0

Goto(p) == upc' = p

-----------------------------------------------------------------------------
(* The user thread.                                                                                  *)
\* One row per revision. The importer's handle never moves on from the first storage writer.
Handle == IF KeptHandle THEN 1 ELSE cur
Write ==
  /\ upc = "write"
  /\ IF Handle \in closed \/ term
     THEN Goto("await-close") /\ UNCHANGED <<log, accepted>>      \* the call fails loudly
     ELSE /\ log' = [log EXCEPT ![Handle] = @ + 1] /\ accepted' = accepted + 1
          /\ Goto(IF cur \in Rev THEN "await" ELSE "await-close")
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs,
                 sealed, hit, faults, part>>

\* A page written before the commit goes where the last published revision ends. The call may have passed the
\* check of "term" before that was set, so it is no condition here.
WriteEarly ==
  /\ EarlyPages /\ upc = "write" /\ cur \in Rev
  /\ EarlyWaits => IF EarlyPublished THEN head >= cur - 1 ELSE cur - 1 \notin root
  /\ hit' = IF head < cur - 1 THEN hit \cup {cur - 1} ELSE hit
  /\ UNCHANGED <<upc, cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs,
                 log, sealed, accepted, faults, part>>

\* A call that has decided to give the part up, or has done so, goes on with that.
Free == look \notin {"lost", "late", "report"}
\* awaitDurablePredecessor and the acquire of asyncCommitInternal, under the execution lock.
Acquire ==
  /\ upc = "await" /\ permit > 0 /\ Free /\ look' = ""
  /\ IF fence # 0 \/ needRec \/ term THEN Goto("await-close") /\ UNCHANGED permit
     ELSE Goto("phase1") /\ permit' = permit - 1
  /\ UNCHANGED <<cur, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs, rows, faults,
                 reach, begun, root, term, finished, seen>>

\* commitWritePages, putPendingRevisionRoot, reInstantiate.
Phase1 ==
  /\ upc = "phase1"
  /\ sealed' = [sealed EXCEPT ![cur] = log[cur]]
  /\ log' = [log EXCEPT ![cur] = 0]
  /\ root' = root \cup {cur}
  /\ Goto("submit")
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs,
                 accepted, hit, faults, reach, begun, term, finished, look, seen>>

\* CompletableFuture.runAsync: store the task, then start a worker if there is none.
Submit ==
  /\ upc = "submit"
  /\ task' = [task EXCEPT ![cur] = "queued"]
  /\ \/ worker = "none" /\ worker' = "up" /\ Goto("next") /\ UNCHANGED nStart
     \/ worker = "up" /\ UNCHANGED <<worker, nStart>> /\ Goto("next")
     \/ worker = "none" /\ nStart < MaxStartFail /\ nStart' = nStart + 1 /\ UNCHANGED worker /\ Goto("foreground")
  /\ UNCHANGED <<cur, permit, claim, hard, closed, durable, head, fence, needRec, released, runs, rows, nDeath, nFail, part>>

\* hardenAfterForegroundFailure.
Foreground ==
  /\ upc = "foreground"
  /\ IF Claimed /\ claim[cur]
     THEN Goto("next") /\ UNCHANGED <<hard, claim, runs>>      \* the pool has it: submitted after all
     ELSE /\ hard' = [hard EXCEPT ![User] = [rev |-> cur, step |-> "before", back |-> "await-close"]]
          /\ claim' = [claim EXCEPT ![cur] = TRUE] /\ runs' = [runs EXCEPT ![cur] = @ + 1]
          /\ Goto("hardening")
  /\ UNCHANGED <<cur, permit, task, worker, closed, durable, head, fence, needRec, released, rows, faults, part>>

\* The repair: the waiting thread claims a task that no worker took and hardens it.
Help ==
  /\ Helped /\ upc \in {"await", "await-close"} /\ permit = 0 /\ look = ""
  /\ \E x \in Rev :
       /\ task[x] = "queued" /\ ~claim[x] /\ claim' = [claim EXCEPT ![x] = TRUE]
       /\ runs' = [runs EXCEPT ![x] = @ + 1]
       /\ hard' = [hard EXCEPT ![User] = [rev |-> x, step |-> "before", back |-> upc]]
  /\ Goto("hardening")
  /\ UNCHANGED <<cur, permit, task, worker, closed, durable, head, fence, needRec, released, rows, faults, part>>

Next1 ==
  /\ upc = "next" /\ cur' = cur + 1 /\ Goto("write")
  /\ UNCHANGED <<permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs, rows, faults, part>>

\* close and rollback wait for the pipeline first, then release the write permit of the session.
CloseTrx ==
  /\ upc = "await-close" /\ permit > 0 /\ Free /\ Goto("closed")
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs, rows, faults, part>>

\* A new writer of the same resource. TXN-705: the fence refuses it. It ends when its commit is through.
NewWriter ==
  /\ upc = "closed"
  /\ IF fence # 0 THEN Goto("refused") /\ UNCHANGED <<durable, head, needRec>>
     ELSE Goto(IF SecondAsync THEN "second-submit" ELSE "second") /\ needRec' = FALSE /\ UNCHANGED <<durable, head>>
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, fence, released, runs, rows, faults, part>>
SecondCommit ==
  /\ upc = "second"
  /\ IF fence # 0 THEN Goto("refused") /\ UNCHANGED <<durable, head>>
     ELSE Goto("end") /\ durable' = durable + 1 /\ head' = durable + 1
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, fence, needRec, released, runs, rows, faults, part>>

\* The background commit of the second writer. Its task is not in "task": it runs when a worker is there.
Stored == \E x \in Rev : task[x] = "queued"
SecondSubmit ==
  /\ upc = "second-submit" /\ Goto("second-wait")
  /\ worker' = IF worker = "none" /\ ~Stored THEN "up" ELSE worker
  /\ UNCHANGED <<cur, permit, task, claim, hard, closed, durable, head, fence, needRec, released, runs, rows, faults, part>>
SecondWait ==
  /\ upc = "second-wait" /\ (Helped \/ (worker = "up" /\ ~Stored /\ hard[Pool].step = "idle")) /\ Goto("second")
  /\ UNCHANGED <<cur, permit, task, claim, worker, hard, closed, durable, head, fence, needRec, released, runs, rows, faults, part>>

-----------------------------------------------------------------------------
(* hardenAndPublish, by the pool thread or by the user thread after a failed submission.             *)
Take ==
  /\ worker = "up" /\ hard[Pool].step = "idle"
  /\ \E r \in Rev :
       /\ task[r] = "queued" /\ \A q \in 1..(r - 1) : task[q] # "queued"
       /\ IF Claimed /\ claim[r]
          THEN task' = [task EXCEPT ![r] = "done"] /\ UNCHANGED <<hard, claim, runs>>
          ELSE /\ task' = [task EXCEPT ![r] = "taken"] /\ claim' = [claim EXCEPT ![r] = TRUE]
               /\ runs' = [runs EXCEPT ![r] = @ + 1]
               /\ hard' = [hard EXCEPT ![Pool] = [rev |-> r, step |-> "before", back |-> ""]]
  /\ UNCHANGED <<upc, cur, permit, worker, closed, durable, head, fence, needRec, released, rows, faults, part>>

Step(w, s) == hard' = [hard EXCEPT ![w].step = s]
Unchanged(w) == UNCHANGED <<upc, cur, permit, task, claim, worker, released, runs, rows, nStart, nDeath, look, seen>>

\* BackgroundCommit.startHardening. Up to here a failure is known: nothing of the revision was forced. From here
\* on the beacons may name it.
StartHardening(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step = "before"
  /\ IF r \in given
     THEN Step(w, "failed-clear") /\ UNCHANGED <<reach, begun>>
     ELSE Step(w, "catalogue") /\ reach' = [reach EXCEPT ![r] = "hardening"] /\ begun' = begun \cup {r}
  /\ UNCHANGED <<closed, durable, head, fence, needRec, nFail, root, term, finished>> /\ Unchanged(w)
\* hardenCommit: the beacons are forced, or the storage writer fences the resource.
Harden(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step = "catalogue"
  /\ \/ /\ r \notin closed /\ fence = 0
        /\ Step(w, "hardened") /\ UNCHANGED <<fence, nFail>>
     \/ /\ r \in closed \/ fence # 0 \/ nFail < MaxHardenFail
        /\ nFail' = IF r \in closed \/ fence # 0 THEN nFail ELSE nFail + 1
        /\ fence' = IF fence = 0 THEN r ELSE fence
        /\ Step(w, "failed-clear")
  /\ UNCHANGED <<closed, durable, head, needRec, reach, begun, root, term, finished>> /\ Unchanged(w)
\* BackgroundCommit.reachCommitPoint: only now is the revision acknowledged.
CommitPoint(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step = "hardened"
  /\ IF r \in given
     THEN Step(w, "failed-clear") /\ UNCHANGED <<reach, durable>>
     ELSE /\ Step(w, "publish") /\ reach' = [reach EXCEPT ![r] = "durable"]
          /\ durable' = IF r > durable THEN r ELSE durable
  /\ UNCHANGED <<closed, head, fence, needRec, nFail, begun, root, term, finished>> /\ Unchanged(w)
Publish(w) ==
  /\ hard[w].step = "publish"
  /\ head' = IF fence = 0 THEN hard[w].rev ELSE head    \* setLastCommittedUberPage does not compare
  /\ Step(w, "clear")
  /\ UNCHANGED <<closed, durable, fence, needRec, nFail, reach, begun, root, term, finished>> /\ Unchanged(w)
\* clearPendingRevisionRoot, whatever became of the revision.
ClearRoot(w) ==
  /\ hard[w].step \in {"clear", "failed-clear"}
  /\ root' = root \ {hard[w].rev} /\ Step(w, IF hard[w].step = "clear" THEN "close" ELSE "failed-close")
  /\ UNCHANGED <<closed, durable, head, fence, needRec, nFail, reach, begun, term, finished>> /\ Unchanged(w)
\* closeCommittingWriter: not while the outcome is unknown and nothing fences the resource.
Unfenced(r) == reach[r] = "hardening" /\ fence = 0
CloseWriter(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step \in {"close", "failed-close"}
  /\ closed' = IF Unfenced(r) THEN closed ELSE closed \cup {r}
  /\ Step(w, IF hard[w].step = "close" THEN "finish" ELSE "marker")
  /\ UNCHANGED <<durable, head, fence, needRec, nFail, reach, begun, root, term, finished>> /\ Unchanged(w)
\* After a failure: requireCommitRecovery, then backgroundCommitFailed: the writer first, the fence after it.
Marker(w) ==
  /\ hard[w].step = "marker" /\ needRec' = TRUE /\ Step(w, "record")
  /\ UNCHANGED <<closed, durable, head, fence, nFail, reach, begun, root, term, finished>> /\ Unchanged(w)
Record(w) ==
  /\ hard[w].step = "record" /\ term' = TRUE /\ Step(w, "fence")
  /\ UNCHANGED <<closed, durable, head, fence, needRec, nFail, reach, begun, root, finished>> /\ Unchanged(w)
FenceUnknown(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step = "fence" /\ Step(w, "finish")
  /\ fence' = (IF Unfenced(r) THEN r ELSE fence) /\ closed' = closed \cup {r}
  /\ UNCHANGED <<durable, head, needRec, nFail, reach, begun, root, term, finished>> /\ Unchanged(w)
\* The end of the part and the return of its slot are two steps: a waiting call may look in between.
Finish(w) ==
  /\ hard[w].step = "finish" /\ Step(w, "release") /\ finished' = finished \cup {hard[w].rev}
  /\ UNCHANGED <<closed, durable, head, fence, needRec, nFail, reach, begun, root, term>> /\ Unchanged(w)
Release(w) ==
  LET r == hard[w].rev IN
  /\ hard[w].step = "release"
  /\ permit' = permit + 1 /\ released' = [released EXCEPT ![r] = @ + 1]
  /\ hard' = [hard EXCEPT ![w] = Idle]
  /\ IF w = Pool THEN task' = [task EXCEPT ![r] = "done"] /\ UNCHANGED upc
     ELSE Goto(hard[w].back) /\ UNCHANGED task
  /\ UNCHANGED <<cur, claim, worker, closed, durable, head, fence, needRec, runs, rows, faults, part>>

(* The pool.                                                                                         *)
\* A started thread dies before it takes the task: the thread is gone, the task stays stored.
WorkerDies ==
  /\ worker = "up" /\ hard[Pool].step = "idle" /\ \E r \in Rev : task[r] = "queued"
  /\ nDeath < MaxDeath /\ nDeath' = nDeath + 1 /\ worker' = "none"
  /\ UNCHANGED <<upc, cur, permit, task, claim, hard, closed, durable, head, fence, needRec, released, runs, rows,
                 nStart, nFail, part>>
\* Other work of the process starts a thread; it also takes what is stored.
OtherStartsWorker ==
  /\ OtherWork /\ worker = "none" /\ worker' = "up"
  /\ UNCHANGED <<upc, cur, permit, task, claim, hard, closed, durable, head, fence, needRec, released, runs, rows, faults, part>>

(* A pool thread that is lost inside the part, and the call that waits for it: TXN-707 clause 3.     *)
Steady == UNCHANGED <<cur, task, claim, worker, head, durable, runs, rows, faults, reach, begun, finished>>
LoseInside ==
  /\ hard[Pool].step # "idle" /\ lost = "no"
  /\ \/ CanStand /\ lost' = "stands"
     \/ CanDieInside /\ lost' = "dead"
  /\ Steady /\ UNCHANGED <<upc, permit, hard, closed, fence, needRec, released, given, root, term, look, seen>>
GoOn ==
  /\ lost = "stands" /\ lost' = "over"
  /\ Steady /\ UNCHANGED <<upc, permit, hard, closed, fence, needRec, released, given, root, term, look, seen>>

\* The part that the pool thread runs; a call waits for it while the slot is taken.
Part == hard[Pool].rev
InPart == hard[Pool].step # "idle"
Running == InPart /\ Part \notin finished /\ lost # "dead"
Waits == Helped /\ upc \in {"await", "await-close"} /\ permit = 0 /\ InPart
Looks(what) == look' = what /\ seen' = (IF what = "" THEN "" ELSE reach[Part]) /\ Steady
               /\ UNCHANGED <<upc, permit, hard, closed, fence, needRec, released, inside, root, term>>
LookFinished == Waits /\ look = "" /\ Part \notin given /\ Part \notin finished /\ Looks("unfinished")
\* The rule before its repair took "does not run" for "its thread has ended".
LookLost ==
  /\ Waits /\ look = "unfinished"
  /\ IF LookOnce THEN lost = "dead" /\ Part \notin finished ELSE ~Running
  /\ Looks("lost")
\* The stall time passes only over a thread that stands still in one step; it may go on right after that.
LookLate == Waits /\ look = "unfinished" /\ lost = "stands" /\ reach[Part] = seen /\ Looks("late")
Moved == IF InPart THEN Part \in finished \/ reach[Part] # seen ELSE TRUE
LookAgain == look = "unfinished" /\ Moved /\ Looks("")
\* giveUpBackgroundCommit, in one monitor with startHardening, reachCommitPoint and finish.
GiveUp ==
  /\ look \in {"lost", "late"}
  /\ IF ~InPart \/ (GiveUpChecks /\ Moved)
     THEN look' = "" /\ seen' = "" /\ UNCHANGED <<given, term>>
     ELSE look' = "report" /\ given' = given \cup {Part} /\ term' = TRUE /\ UNCHANGED seen
  /\ Steady /\ UNCHANGED <<upc, permit, hard, closed, fence, needRec, released, lost, root>>
\* reportBackgroundCommitFailure. What is known of the revision depends on the step that the thread had
\* reached. The caller takes the place of a dead thread; behind one that stands still the close refuses until
\* it has left.
ReportFailure ==
  /\ look = "report" /\ look' = "" /\ seen' = ""
  /\ LET open == given \ finished
         r == IF InPart THEN Part ELSE 0
     IN IF r = 0 \/ r \notin open
        THEN UNCHANGED <<upc, permit, hard, closed, fence, needRec, released, lost, root>>   \* it has ended after all
        ELSE /\ fence' = IF Unfenced(r) THEN r ELSE fence
             /\ needRec' = (needRec \/ reach[r] # "durable")
             /\ IF lost = "dead"
                THEN /\ closed' = closed \cup {r} /\ permit' = permit + 1 /\ released' = [released EXCEPT ![r] = @ + 1]
                     /\ hard' = [hard EXCEPT ![Pool] = Idle] /\ Goto("await-close") /\ lost' = "over"
                     /\ root' = root \ {r}
                ELSE UNCHANGED <<closed, permit, released, hard, lost, root>> /\ Goto("given-up")
  /\ Steady /\ UNCHANGED <<given, term>>
\* The writer is terminal; its close works as soon as the thread has left the part, before it gives the slot back.
CloseGivenUp ==
  /\ upc = "given-up" /\ ~Running /\ (InPart => ~Unfenced(Part)) /\ Goto("closed")
  /\ Steady /\ UNCHANGED <<permit, hard, closed, fence, needRec, released, inside, root, term, look, seen>>
\* A thread that ends or stands still between the two last steps: each call waits for the stall time and fails,
\* and the close releases the writer, because nobody runs the part.
SlotLost ==
  /\ Waits /\ look \in {"", "loud"} /\ Part \in finished /\ lost \in {"dead", "stands"} /\ look' = "loud"
  /\ Goto(IF upc = "await" THEN "await-close" ELSE "closed")
  /\ Steady /\ UNCHANGED <<permit, hard, closed, fence, needRec, released, inside, root, term, seen>>

UserStep == Write \/ Acquire \/ Phase1 \/ Submit \/ Foreground \/ Next1 \/ Help \/ CloseTrx \/ NewWriter
            \/ SecondSubmit \/ SecondWait \/ SecondCommit
Kept(A) == A /\ UNCHANGED inside
WaitingCall == LookFinished \/ LookLost \/ LookLate \/ LookAgain \/ GiveUp \/ ReportFailure \/ CloseGivenUp \/ SlotLost
UserCall == Kept(UserStep) \/ WaitingCall
Runs(w) == w = Pool => lost \notin {"stands", "dead"}
HardenStep(w) == Runs(w) /\ Kept(StartHardening(w) \/ Harden(w) \/ CommitPoint(w) \/ Publish(w) \/ ClearRoot(w)
                                 \/ CloseWriter(w) \/ Marker(w) \/ Record(w) \/ FenceUnknown(w) \/ Finish(w) \/ Release(w))
Finished == upc \in {"end", "refused"} /\ UNCHANGED vars
Pools == Kept(Take \/ WorkerDies \/ OtherStartsWorker)
Next == UserCall \/ Kept(WriteEarly) \/ HardenStep(User) \/ HardenStep(Pool) \/ Pools \/ LoseInside \/ GoOn \/ Finished

\* A running thread goes on; a live worker takes what is stored. Nothing is promised about faults or
\* about other work in the process.
Fairness == /\ WF_vars(UserCall) /\ WF_vars(HardenStep(User)) /\ WF_vars(HardenStep(Pool))
            /\ WF_vars(Kept(Take)) /\ WF_vars(GoesOn /\ GoOn)
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* TXN-703: the slot of the pipeline is released once for each revision.
ReleasedOnce == permit \in 0..1 /\ \A r \in Rev : released[r] <= 1
\* TXN-703, TXN-702: a revision is hardened once, by one thread.
HardenedOnce == \A r \in Rev : runs[r] <= 1
\* TXN-307, TXN-705: the outcome of an acknowledged revision is never unknown.
KnownStaysKnown == fence # 0 => fence > durable
\* TXN-705: without a failure of the disk or a lost thread nothing fences the resource.
NoFenceWithoutFailure == nFail = 0 /\ given = {} => fence = 0
\* TXN-203: what readers see is durable; TXN-204: the head does not go back.
PublishedIsDurable == head <= durable
HeadMonotonic == [][head' >= head]_vars
\* TXN-302: a revision whose commit is through holds every row that the caller was told is in.
\* A writer that ends with a failure reports that its uncommitted rows are lost.
RECURSIVE Sum(_, _)
Sum(f, n) == IF n = 0 THEN 0 ELSE f[n] + Sum(f, n - 1)
RowsKept == upc \in {"closed", "end"} /\ nFail = 0 /\ given = {} /\ look # "loud" =>
              Sum(sealed, MaxRev + 1) + (IF cur = MaxRev + 1 THEN log[cur] ELSE 0) = accepted
\* TXN-703, TXN-204: no page of a revision is written over.
\* A revision that the beacons may name is readable whenever it is found.
NoPageOver == hit \cap begun = {}
\* TXN-707 clause 3: a part that has finished is not given up, also while its slot is on the way back.
FinishedIsNotGivenUp == [][given' \cap finished \subseteq given]_vars
\* The same clause: each step has the stall time of its own.
StepHasItsTime == [][\A r \in given' \ given : reach[r] = seen]_vars
\* TXN-707 clause 4: when a failed part gives its slot back, the writer is terminal and an unknown outcome fenced.
FailureIsRecorded == \A r \in Rev : released[r] > 0 /\ r \in begun /\ r > durable => term /\ fence # 0
\* Progress: the program ends; no call waits for ever.
Ends == <>(upc \in {"end", "refused"})
\* No call waits for ever, even if a thread stands still inside the hardening for good.
Returns == <>(upc \in {"end", "refused", "given-up"})
\* TXN-707: a revision whose part was given up in front of its commit point is never published.
GivenUpStaysAway == [][\A r \in given : durable < r => durable' < r \/ upc \in {"second"}]_vars
=============================================================================
