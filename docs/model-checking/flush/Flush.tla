-------------------------------- MODULE Flush --------------------------------
(* The background flush of one writer: the foreground, one coordinator thread and the pool of the    *)
(* serializers, with threads that fail to start or die, and rollback or close afterwards.            *)
(* Code: NodeStorageEngineWriter (startAsyncFlushOwned, cancelEnqueuedAsyncSnapshotWrite,            *)
(* executeSnapshotWrite, serializeSnapshotWindowAsync, acquireFlushPermitUntilProgressStalls,        *)
(* writeUnstartedSnapshot, awaitCurrentAsyncFlush, rollback, close), AbstractResourceSession.closeWriteTransaction.          *)
EXTENDS Integers, TLC

CONSTANTS
  MaxEpochs,
  MaxCoordFail,    \* execute of the coordinator throws after it queued the task
  MaxCoordDeath,   \* the coordinator dies with a task that it has not claimed
  TakeOver,        \* a foreground that waits for the permit writes the flush that nobody has claimed
  MaxSerialDeath,  \* a serializer thread dies before it takes the window
  MaxIoFail,       \* a write fails
  OtherWork,       \* other work starts a thread in the serializer pool
  BoundedJoin,     \* the coordinator serializes a window itself that nobody took, and gives up on a serializer that stands still
  CanStand,        \* a serializer can stand still inside the window
  GoesOn           \* it goes on some time

VARIABLES
  f,          \* step of the foreground
  epoch, permit,
  task,       \* "idle", "enqueued", "running", "completed", "cancelled"
  c,          \* step of the coordinator
  window,     \* "none", "queued", "taken", "done"
  serial,     \* whether the serializer pool has a thread
  running,    \* asyncFlushWorkerRunning
  timedOut, failed, freed, writeLock,
  stands,     \* "no", "yes", "over": a serializer stands still inside the window
  lost,       \* the thread that took the task is dead
  nCoord, nDeath, nIo, nLost

vars == <<f, epoch, permit, task, c, window, serial, running, timedOut, failed, freed, writeLock, stands, lost, nCoord, nDeath, nIo, nLost>>
n == <<nCoord, nDeath, nIo>>
coord == <<lost, nLost>>

Init ==
  /\ f = "insert" /\ epoch = 0 /\ permit = 1 /\ task = "idle" /\ c = "idle" /\ window = "none" /\ serial = FALSE
  /\ running = FALSE /\ timedOut = FALSE /\ failed = FALSE /\ freed = FALSE /\ writeLock = TRUE
  /\ stands = "no" /\ lost = FALSE /\ nCoord = 0 /\ nDeath = 0 /\ nIo = 0 /\ nLost = 0

(* Foreground.                                                                                        *)
AcquireStart ==
  /\ f = "insert" /\ epoch < MaxEpochs /\ permit = 1 /\ permit' = 0
  /\ f' = IF failed THEN "end-permit" ELSE "submit"
  /\ UNCHANGED <<epoch, task, c, window, serial, running, timedOut, failed, freed, writeLock, n>>
GivePermitBack ==
  /\ f = "end-permit" /\ permit' = 1 /\ f' = "end"
  /\ UNCHANGED <<epoch, task, c, window, serial, running, timedOut, failed, freed, writeLock, n>>
Submit ==
  /\ f = "submit" /\ epoch' = epoch + 1 /\ task' = "enqueued" /\ running' = TRUE
  /\ \/ f' = "insert" /\ UNCHANGED nCoord
     \/ nCoord < MaxCoordFail /\ nCoord' = nCoord + 1 /\ f' = "cancel"
  /\ UNCHANGED <<permit, c, window, serial, timedOut, failed, freed, writeLock, nDeath, nIo>>
\* The CAS decides who owns the permit.
Cancel ==
  /\ f = "cancel" /\ failed' = TRUE /\ f' = "end"
  /\ IF task = "enqueued" THEN task' = "cancelled" /\ running' = FALSE /\ permit' = 1
     ELSE UNCHANGED <<task, running, permit>>
  /\ UNCHANGED <<epoch, c, window, serial, timedOut, freed, writeLock, n>>
\* No progress for 120 s. A thread that can still go on makes progress before that.
Stuck == /\ c = "join"
         /\ \/ window = "queued" /\ ~serial /\ ~BoundedJoin
            \/ window = "taken" /\ stands = "yes"
TimeOut ==
  /\ f = "insert" /\ permit = 0 /\ Stuck /\ timedOut' = TRUE /\ failed' = TRUE /\ f' = "end"
  /\ UNCHANGED <<epoch, permit, task, c, window, serial, running, freed, writeLock, n>>
\* Every insert asks for a failure first, with the flush still running or not.
Finish ==
  /\ f = "insert" /\ (failed \/ (epoch = MaxEpochs /\ permit = 1)) /\ f' = "end"
  /\ UNCHANGED <<epoch, permit, task, c, window, serial, running, timedOut, failed, freed, writeLock, n>>
\* rollback and close: refuse while the worker runs or a serializer is inside, else free the pages and release the write permit.
End ==
  /\ f = "end" /\ ~running /\ ~(BoundedJoin /\ window = "taken") /\ freed' = TRUE /\ writeLock' = FALSE /\ f' = "ended"
  /\ UNCHANGED <<epoch, permit, task, c, window, serial, running, timedOut, failed, n>>

(* Coordinator: SNAPSHOT_APPEND_EXECUTOR, or the foreground in its place.                             *)
Waits == permit = 0 /\ f \in {"insert", "end"}
Claim ==
  /\ c = "idle" /\ task = "enqueued" /\ task' = "running"
  /\ ~lost \/ (TakeOver /\ Waits)
  /\ c' = IF timedOut THEN "finish" ELSE "window"
  /\ UNCHANGED <<f, epoch, permit, window, serial, running, timedOut, failed, freed, writeLock, n>>
SubmitWindow ==
  /\ c = "window" /\ window' = "queued" /\ serial' = TRUE /\ c' = "join"
  /\ UNCHANGED <<f, epoch, permit, task, running, timedOut, failed, freed, writeLock, n>>
Join ==
  /\ c = "join"
  /\ \/ window = "done" /\ window' = "none"
     \/ BoundedJoin /\ window = "queued" /\ window' = "none"
  /\ \/ c' = "finish" /\ UNCHANGED <<nIo, failed>>
     \/ nIo < MaxIoFail /\ nIo' = nIo + 1 /\ failed' = TRUE /\ c' = "finish"
  /\ UNCHANGED <<f, epoch, permit, task, serial, running, timedOut, freed, writeLock, nCoord, nDeath>>
\* The coordinator has the same stall time as the foreground. The pages stay until the serializer has left.
GiveUp ==
  /\ BoundedJoin /\ c = "join" /\ window = "taken" /\ stands = "yes" /\ failed' = TRUE /\ c' = "finish"
  /\ UNCHANGED <<f, epoch, permit, task, window, serial, running, timedOut, freed, writeLock, n>>
FinishTask ==
  /\ c = "finish" /\ task' = "completed" /\ running' = FALSE /\ permit' = permit + 1 /\ c' = "idle"
  /\ UNCHANGED <<f, epoch, window, serial, timedOut, failed, freed, writeLock, n>>
(* Serializers: SNAPSHOT_FLUSH_POOL.                                                                  *)
TakeWindow ==
  /\ serial /\ window = "queued" /\ window' = "taken"
  /\ UNCHANGED <<f, epoch, permit, task, c, serial, running, timedOut, failed, freed, writeLock, n>>
DoWindow ==
  /\ window = "taken" /\ stands # "yes" /\ window' = "done"
  /\ UNCHANGED <<f, epoch, permit, task, c, serial, running, timedOut, failed, freed, writeLock, n>>
SerializerDies ==
  /\ serial /\ window = "queued" /\ nDeath < MaxSerialDeath /\ nDeath' = nDeath + 1 /\ serial' = FALSE
  /\ UNCHANGED <<f, epoch, permit, task, c, window, running, timedOut, failed, freed, writeLock, nCoord, nIo>>
OtherStarts ==
  /\ OtherWork /\ ~serial /\ serial' = TRUE
  /\ UNCHANGED <<f, epoch, permit, task, c, window, running, timedOut, failed, freed, writeLock, n>>

Steady == UNCHANGED <<f, epoch, permit, task, c, window, serial, running, timedOut, failed, freed, writeLock, n>>
Stand == CanStand /\ window = "taken" /\ stands = "no" /\ stands' = "yes" /\ Steady /\ UNCHANGED coord
GoOn == stands = "yes" /\ stands' = "over" /\ Steady /\ UNCHANGED coord

\* The next submission finds another thread or starts one.
CoordinatorDies ==
  /\ c = "idle" /\ task = "enqueued" /\ ~lost /\ nLost < MaxCoordDeath /\ nLost' = nLost + 1 /\ lost' = TRUE
  /\ Steady /\ UNCHANGED stands
CoordinatorReplaced == lost /\ task # "enqueued" /\ lost' = FALSE /\ UNCHANGED nLost /\ Steady /\ UNCHANGED stands

Kept(A) == A /\ UNCHANGED <<stands, coord>>
Foreground == Kept(AcquireStart \/ GivePermitBack \/ Submit \/ Cancel \/ TimeOut \/ Finish \/ End)
Coordinator == Kept(Claim \/ SubmitWindow \/ Join \/ GiveUp \/ FinishTask)
Serializer == Kept(TakeWindow \/ DoWindow)
Faults == Kept(SerializerDies \/ OtherStarts)
Next == Foreground \/ Coordinator \/ Serializer \/ Faults \/ Stand \/ GoOn \/ CoordinatorDies \/ CoordinatorReplaced
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(Foreground) /\ WF_vars(Coordinator) /\ WF_vars(Serializer)
        /\ WF_vars(CoordinatorReplaced)
        /\ WF_vars(GoesOn /\ GoOn)

-----------------------------------------------------------------------------
\* TXN-702, TXN-703: one permit.
OnePermit == permit \in 0..1
\* TXN-504: pages are freed and the write permit is given back only after every worker has ended.
FreedAfterWorkers == freed => c = "idle" /\ window \notin {"queued", "taken"}
LockAfterWorkers == ~writeLock => ~running
\* Progress: rollback or close of the writer gets through and the resource takes a new writer.
Ends == <>(f = "ended")
\* No call of the writer waits for ever, even if a serializer stands still for good.
Returns == <>(f \in {"end", "ended"})
=============================================================================
