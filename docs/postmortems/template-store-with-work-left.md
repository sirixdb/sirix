# Bug: a sweep over failing writes lost operations when the machine was busy

- Fix / issue: the commit that adds this file. Only the test was wrong; it is on `main` since #1709.
- Symptom: `FailedWriteConformanceTest`, `FILE_CHANNEL JSON_DERIVED`: `operation 48 was not reached`, and the same for 53 and 57. Once in a run of all suites with four processes on four processors; it passed alone, and with the
  same 23 classes before it.
- Trigger: the store that every case is copied from is closed before the worker of the derived resource has done revision 1.
- Root cause: `FaultedShape.create` commits revision 1, which wakes the worker, and closes the database at once. A worker that has not begun by then does not begin, and the template keeps work for whoever opens it. Each case opens
  a copy, which starts a worker, and pauses it. If the worker is faster than the pause it does a batch before the fault is armed. The case then has ten operations fewer than the list that it goes by.
- Why tests missed it: with a processor to spare the worker always begins in time. The number of operations was compared with a first run, and nothing asked whether the template was at rest.
- Regression test: the sweep itself. With a template that is closed while the worker is paused, and a pause that comes 30 ms late in some cases, it lost operations 44 to 54 on the commit before the row form's last changes too. The
  template is now maintained to the end by the thread that makes it, so no case has work left when it opens.
- Lesson: see [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
