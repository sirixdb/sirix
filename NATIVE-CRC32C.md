**Answer: not as built today, yes with one more build option.** With the GraalVM the workflows pin (Oracle GraalVM 25.6.5.1) the native image runs `java.util.zip.CRC32C` in software, because the default x64 target `x86-64-v3` leaves out CLMUL. With `-H:CPUFeatures=CLMUL` it runs on the processor's own `crc32` instruction and needs 16 times fewer instructions for a 32 KB page. No other GraalVM is needed.

# CRC32C in the native image

Measured on 1 January 2027 on a 4-core x64 virtual machine (Intel Xeon 2.30 GHz with AVX-512), at commit `aa29328`.

**Interim version: the builds of the command line program and the REST server are still running.**

## What was believed and what is true

| Statement | Result |
|---|---|
| The workflows pin the 25.0 line | **False.** All four workflows have built with the innovation release 25.6.5.1 since 23 to 26 December 2026. Nothing has to move. |
| The 25.0 line runs CRC32C in software | **True**, with every target, `-march=native` included. Its native image has no such routine. |
| 25.1.3 and later hold a routine that needs CLMUL and SSE4.2 | **True**, but it is only built in when the *build* target has both. |
| So a current GraalVM makes CRC32C fast | **False by default.** GraalVM's `x86-64-v3` has SSE4.2 but not CLMUL. |
| Software CRC32C costs 2.7 times the instructions of XXH3 | **False in a real image.** It costs about half of the project's XXH3 over `byte[]` and 4 % of it over direct memory. See [XXH3](#a-second-finding-xxh3-over-direct-memory). |
