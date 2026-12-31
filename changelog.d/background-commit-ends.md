---
section: Fixed
---
- **A pipelined commit no longer waits forever when its background thread dies.** With
  `KEEP_OPEN_ASYNC_COMMIT` a thread of the common pool that ran out of memory left the writer waiting without
  end, and neither a rollback nor a close got through. A waiting call now carries out a commit that no thread has
  started, and gives up on one whose thread has ended, or stands still for longer than
  `sirix.commit.stallTimeoutMillis` (120,000 by default). It then reports what became of the commit, the writer refuses
  further writes, and its close works. A commit that failed behind the write of its beacons is no longer
  published by the close of its storage writer
  ([write-up](docs/postmortems/background-commit-without-a-thread.md)).
