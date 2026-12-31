# Bug: five small faults found by using the shell

- Fix / issue: found while [#1636](https://github.com/sirixdb/sirix/issues/1636) was tested by hand;
  specified as points 6 to 9 and 11 of the [shell presentation contract](../shell-presentation.md)
- Symptom:
  1. `sirix-query -q '1+1' 2>/dev/null` printed about 28 lines on logback's set-up before the result.
  2. A second process on an open database got `Error: bit:BIDY0200` and no reason.
  3. A terminal result was written with one system call for each byte: about 266,000 calls for 2,000
     short objects, 141 after the fix, both counted with `strace -f -e trace=write`.
  4. `-q` as the last argument gave `Error: Index 1 out of bounds for length 1`; an unknown parameter
     gave `No query provided` and was not named.
  5. In one session `current-dateTime()` kept the instant of its first use, so
     `jn:open('db','r',current-dateTime())` did not see what the session had committed since.
- Trigger: the commands above; for the second one, any query on a database that another shell has open.
- Root cause:
  1. sirix-core and sirix-query both shipped a `logback.xml`. Logback warns about the second one, and one
     warning makes it print every set-up note on standard output. The libraries ship one file since
     JAPI-116; the shell also stays silent when another jar on its class path brings a second one.
  2. `lookup` of both stores threw `new DocumentException(e.getCause())`. The lock exception has no
     cause, and this constructor drops the message even when there is one.
  3. JLine 4.1.3 wraps the terminal's stream in a `FilterOutputStream` that does not override the block
     write, so each block became a loop over its bytes. JLine 4.2.0 overrides it.
  4. `parseParams` read the next argument without looking whether there is one, and `printUsage` ended
     the process before the message that names the parameter was printed.
  5. `SirixQueryContext` captures the instant once for its lifetime, which is right for one query. The
     shell runs all queries of a session in one context.
- Why tests missed it: the clock tests use one context for one query; the tests that start the process name a logging configuration of their own or
  look only at standard error, the ownership tests stop at the core API, and terminal tests use a mock.
- Regression test: `ShellCommandLineTest`; every case fails before the fix.
- Lesson: check a command's standard output in the packaged form, with nothing configured. Never build
  an exception from the cause of another one alone; the message is on the outer one. The permanent
  destination is [LESSONS.md](../LESSONS.md).
