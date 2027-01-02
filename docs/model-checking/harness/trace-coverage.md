Real coverage: 120/127 (94%)

# Trace validation

A model counts only after executions of the real code were found among its behaviours. The tests below
run the product, inject real faults and write one line per event with the state read from the code or
from the files right after it. [check-traces.sh](check-traces.sh) asks TLC for a behaviour of the model
that takes the same steps with the same states, and [coverage.py](coverage.py) counts the actions on it.

| Model | Written by | Traces | Actions taken | Read from the code after each event |
|---|---|---|---|---|
| `commit` | `CommitModelTraceTest` | 30 | 48 of 48 | both beacons, the ring in both slots, every record and every root page, once as a process sees the files and once as the device holds them; the marker; the head |
| `pipeline` | `PipelineModelTraceTest` | 10 | 31 of 37 | the permit of the pipeline, the head of the session, the newest beacon, the fence |
| `truncate` | `TruncateModelTraceTest` | 5 | 16 of 17 | the root of every revision past all caches, the same root in the cache, the head, the answers of the readers |
| `publication` | `PublicationModelTraceTest` | 3 | 17 of 17 | the newest beacon, the head, the revision a reader got; a second real process |
| `flush` | `FlushModelTraceTest` | 8 | 18 of 20 | the permit, the state of the task and whether a worker runs, from the fields of the storage writer |

Not taken: `SecondSubmit` and `SecondWait` of the pipeline, a second writer that commits in the
background over a pool with a lost thread. `CommitThreadLossTest.aCommitAfterAFailedSubmissionEnds`
runs that case on the real code. `WriteEarly`, a long value of an import that is written before the commit:
`SuccessorOfHardeningCommitTest` runs it. `LookAgain`, `LookLost` and `SlotLost`, looks of a waiting
call that change nothing and a thread that dies inside its part: `BackgroundCommitTest` runs the first two; a thread that is lost between
the end of the part and the return of the slot has no test. Of `truncate`, `SessionCloses`: a session that closes under a reader. Of the flush, `GivePermitBack`: the writer learns the failure of the last flush at
one of three places, and the recorded executions took the other two. `CoordinatorReplaced`, a new thread of the pool for a lost one: nothing reports it, and the
executions are explained without it.

`pipeline` and its new executions were checked on 2 January 2027 with the version of TLC of 2 March 2026, the other models before
that and not again.

Left out of the count: `Finished`, the end of a finite program.

## What the injected faults are

- **Stop of the process:** the files are copied inside the call that made the write, and the product
  reopens the copy.
- **Power failure:** `CrashStateMaterializer` builds the image from the recorded writes and forces.
- **Failed force or write:** the channel of the writer throws in place of the call.
- **Lost thread:** the thread factory of the pool throws `OutOfMemoryError`, or returns a thread that ends
  at once. These cases run in their own JVM.
- **Thread that stands still:** a hook of the commit, or the byte handler of the resource, waits until the
  waiting call has given the thread up and a close was refused.

## What the traces corrected

| Model | It said | The code does |
|---|---|---|
| `commit` | the pages go out before the revision record | the record goes first, the last pages with the root after the record and the ring were staged |
| `commit` | after an ordinary failure the same writer simply tries again | recovery stays due, and the retry runs it when it takes its next storage writer |
| `commit` | a reopened store has a preallocated revisions file | a file that was cut stays short, and the next commit extends and forces it |
| `commit` | a writer that closes writes nothing | its close forces both files |
| `commit` | a recovery always forces the revisions file | it does not when the tail log is empty, which is so right after a truncation |
| `pipeline` | a writer learns of a failed hardening when it asks for its next commit | it can learn it at a change before that, and accepts nothing |
| `flush` | a writer learns of a failed flush when it takes the permit | it asks at every insert, also while the flush still runs |
| `truncate` | a commit leaves the caches alone | it reads its own difference and so fills them |

## How far the comparison reaches

- Changed traces are refused: a missing force, two exchanged beacons, another value on the device, a head
  that is published early, a reader with an unpublished revision, a second owner, an ended writer whose
  worker still runs.
- Steps that nothing reports are silent: the serializer threads, and the moment at which a page enters the
  page cache. A trace of `truncate` with the right answer in place of the wrong one is therefore also a
  behaviour of the model, because the page may have entered the cache before it was emptied.
- `commit` allows zeros behind the last record or page at any time; they change no state of the model.

The recorded traces are beside the models. To record them again, set `SIRIX_MODEL_TRACES` to an empty
directory and run the five tests. `force-fails-before-the-next-change` is a second order of `force-fails`; the test records the one that comes. `serializer-dies-helped` is to be recorded on a machine with a free core: where the first thread of the pool gets no time, the coordinator
writes the whole window itself before that thread dies, and the model knows its death only while the window waits. One of six recordings beside full test suites was of that kind. With the same setting, `FlushTraceTest` checks the new executions of the flush.

## A second check of the flush without TLC

`FlushTraceTest` explains the eight executions of the flush too. It holds the model in Java (`FlushModel`), which has for `MC`, `MC_repaired`,
`MC_repaired_stands` and `MC_serializer_dies_safety` the same numbers of generated and distinct states as TLC. TLC takes the same 18 of the
20 actions on the recorded executions.
