**Answer: not as built until now; yes with one more build option, which this branch adds.** With the GraalVM the workflows pin (Oracle GraalVM 25.6.5.1) the native image runs `java.util.zip.CRC32C` in software, because the default x64 target `x86-64-v3` leaves out CLMUL. With `-H:CPUFeatures=CLMUL` it runs on the processor's own `crc32` instruction and needs 16 times fewer instructions for a 32 KB page, 33 times fewer than the project's XXH3 over `byte[]`. No other GraalVM is needed. This branch also repairs XXH3 over direct memory, which was ten times slower in the image than it had to be.

# CRC32C in the native image

Measured on 1 January 2027 on a 4-core x64 virtual machine (Intel Xeon 2.30 GHz with AVX-512), at commit `aa29328`.

## What was believed and what is true

| Statement | Result |
|---|---|
| The workflows pin the 25.0 line | **False.** They build with the innovation release 25.6.5.1, and have at least since 23 December 2026. Nothing has to move. |
| The 25.0 line runs CRC32C in software | **True**, with every target, `-march=native` included. |
| 25.1.3 and later hold a routine that needs CLMUL and SSE4.2 | **True**, but it is built in only when the *build* target has both. |
| So a current GraalVM makes CRC32C fast | **False by default.** GraalVM's `x86-64-v3` has SSE4.2 but not CLMUL, in every release from 25.0 to 25.6. |
| Software CRC32C costs 2.7 times the instructions of XXH3 | **False in a real image.** For 32 KB it costs about half the instructions of the project's XXH3 over `byte[]` over direct memory about a third, now that [XXH3 is repaired there](#xxh3-over-direct-memory-and-other-memory-layouts) (4 % before). In time it is a quarter slower over `byte[]`. |

## Which image holds the instruction

`crc32` instructions found by disassembling the same small program. Only the community edition (CE) was disassembled: the licence of Oracle GraalVM forbids it. For Oracle GraalVM the instruction counts of the next section show the same split.

| Target | CE 25.0.2 | CE 25.1.3 | CE 25.6.5.1 |
|---|---:|---:|---:|
| default (= `x86-64-v3`) | 0 | 0 | 0 |
| `compatibility` | 0 | 0 | 0 |
| `x86-64-v3` with `-H:CPUFeatures=CLMUL` | 0 | 17 | 17 |
| `native` (this machine) | 0 | not built | 17 |

The routine is `com.oracle.svm.graal.stubs.SVMIntrinsicStubsGen.updateBytesCRC32C(int, Pointer, int)`: 612 bytes, three interleaved streams of `crc32q`, joined with `vpclmullqlqdq`. In the image `CRC32C.update(byte[], int, int)` and `CRC32C.update(ByteBuffer)` call it directly. With `-march=native` on a processor with AVX-512 and VPCLMULQDQ it takes a wider form, three times faster again on 32 KB.

All images and the HotSpot JVM return the same checksums.

## Instructions per call

Oracle GraalVM 25.6.5.1, the pinned one. "New" is `x86-64-v3` with CLMUL. XXH3 is the project's own path (`HashAlgorithm.XXH3`), here **before** its repair: over direct memory it now takes 1,341, 7,347, 31,287 and 495,476 instructions for 64 B, 414 B, 2 KB and 32 KB.

| Block | CRC32C direct, until now | CRC32C direct, new | XXH3 direct | CRC32C `byte[]`, until now | CRC32C `byte[]`, new | XXH3 `byte[]` |
|---:|---:|---:|---:|---:|---:|---:|
| 64 B | 386 | 112 | 8,288 | 482 | 108 | 908 |
| 414 B | 2,149 | 294 | 56,210 | 2,393 | 289 | 5,090 |
| 2 KB | 10,055 | 673 | 254,913 | 11,394 | 667 | 21,061 |
| 8 KB | 39,980 | 2,461 | 1,019,280 | 45,145 | 2,488 | 82,426 |
| 32 KB | 159,829 | 9,800 | 4,064,418 | 180,346 | 9,806 | 328,306 |
| 64 KB | 319,563 | 19,517 | 8,122,199 | 360,578 | 19,498 | 656,008 |

The other releases and targets, 32 KB:

| GraalVM | Target | CRC32C direct | CRC32C `byte[]` | XXH3 direct | XXH3 `byte[]` |
|---|---|---:|---:|---:|---:|
| Oracle 25.0.4 | default | 200,807 | 204,952 | 4,014,864 | 358,861 |
| Oracle 25.0.4 | `compatibility` | 196,738 | 204,939 | 3,994,540 | 358,872 |
| Oracle 25.0.4 | v3 with CLMUL | 200,819 | | | |
| Oracle 25.0.5.1 | default | 200,807 | 204,928 | | |
| Oracle 25.0.5.1 | v3 with CLMUL | 200,819 | 204,941 | | |
| CE 25.0.2 | default | 196,748 | | 5,099,573 | 426,084 |
| CE 25.1.3 | v3 | 204,932 | | | |
| CE 25.1.3 | v3 with CLMUL | **8,561** | | | |
| CE 25.6.5.1 | default | 176,255 | 180,389 | 4,488,083 | 406,328 |
| CE 25.6.5.1 | `compatibility` | 176,244 | 180,396 | 4,475,862 | 406,231 |
| CE 25.6.5.1 | v3 with CLMUL | **9,828** | **9,822** | | |
| Oracle 25.6.5.1 | v3 | 159,819 | 180,351 | | |
| Oracle 25.6.5.1 | `compatibility` | 159,817 | 180,364 | | |
| Oracle 25.6.5.1 | v3 with CLMUL | **9,800** | **9,806** | | |

Empty cells were not counted.

## Time per call

Nanoseconds, medians of alternating blocks on the otherwise idle machine, pinned Oracle GraalVM 25.6.5.1. XXH3 over direct memory is shown before its repair; 32 KB now take 20,000.

| Block, memory | CRC32C, until now | CRC32C, new | XXH3 | CRC32C, `native` | HotSpot CRC32C | HotSpot XXH3 |
|---|---:|---:|---:|---:|---:|---:|
| 64 B, direct | 23.6 | 6.5 | 402 | 6.8 | 6.2 | 16.9 |
| 414 B, direct | 200 | 19.1 | 2,806 | 9.8 | 9.7 | 71.7 |
| 2 KB, direct | 1,020 | 69.8 | 13,433 | 28.1 | 23.7 | 373 |
| 8 KB, direct | 4,100 | 274 | 51,770 | 84.7 | 82.7 | 946 |
| 32 KB, direct | 16,450 | 1,094 | 207,653 | 360 | 352 | 3,428 |
| 64 KB, direct | 32,821 | 2,212 | 408,465 | 921 | 895 | 7,719 |
| 64 B, `byte[]` | 31.6 | 5.7 | 35.1 | 6.4 | 5.6 | 23.3 |
| 414 B, `byte[]` | 206 | 19.3 | 212 | 10.4 | 8.8 | 111 |
| 2 KB, `byte[]` | 1,030 | 70.2 | 888 | 27.9 | 24.9 | 497 |
| 8 KB, `byte[]` | 4,136 | 274 | 3,341 | 96.1 | 87.1 | 1,902 |
| 32 KB, `byte[]` | 16,596 | 1,092 | 13,179 | 356 | 351 | 8,013 |
| 64 KB, `byte[]` | 33,146 | 2,206 | 26,250 | 907 | 898 | 16,121 |

For 32 KB the change makes CRC32C 15 times faster: 1.1 instead of 16.5 microseconds, against 13.2 for XXH3 over `byte[]`. In time, software CRC32C is **slower** than XXH3 over `byte[]` (by a quarter from 8 KB on), although it runs fewer instructions: each step of its table loop waits for the one before.

Software CRC32C takes the same time on the other releases: 16.2 microseconds with Oracle 25.0.4, 16.3 with CE 25.0.2 and 16.7 with CE 25.6.5.1, for 32 KB direct.

`native` is `-march=native` on this machine with AVX-512. It is not portable and is shown only as the limit. HotSpot is OpenJDK 25 on the same machine and also uses AVX-512, which is why it is three times faster than the portable image.

## The project's own binaries with the change

All built with the pinned Oracle GraalVM 25.6.5.1, once from `aa29328` and once from this branch.

| | Until now | New |
|---|---:|---:|
| Shared library `libsirix.so.0` | 78,710,968 bytes | 78,710,968 bytes |
| `sirix-cli` | 100,010,464 bytes | 100,076,000 bytes |
| `sirix-rest-api` | 138,742,240 bytes | 138,676,704 bytes |
| Start: `sirix-cli --help` | 4.4 ms | 4.5 ms |
| Start: `sirix-cli`, read a resource of 2,000 records | 26.6 ms | 27.1 ms |
| Start: server until `/health` answers | 14.6 ms | 14.5 ms |
| Start: load the library and create an isolate (its test image) | 0.97 ms | 1.03 ms |

**Size does not change, and start time changes by nothing a user can notice.** Only the library shows a repeatable difference: 0.05 ms more, in either order of starting. Medians of 201 (command line), 41 (server) and 1,001 (library) alternating starts. For the command line program, an identical copy of the old one differed from its original by 2.0 ms on the read, more than old and new differ. The sizes of the two programs are those of plain builds. The published ones are profile-guided: 134,810,080 and 193,792,480 bytes at the end of this branch; I did not build them without the change. The library then has 77,924,536 bytes.

The sizes and start times above were taken with the option alone, before the repairs.

What ran at the end of this branch, with the option and both repairs:

| From | Check | Result |
|---|---|---|
| `release.yml` | both programs: instrumented build, training, profile-guided build, packing, `tests/release/smoke.sh` | pass |
| `native-library.yml` | `:sirix-native:verifyNativeLibrary`, all eleven checks, with the community edition and then with Oracle GraalVM; the 145 tests in `tests/native` | pass |
| `native-library-smoke.yml` | `tests/native/run-smoke.sh all` (core and query) | pass |
| `gradle.yml` | `nativeSmokeTest` of the command line (8 tests), query (50) and server (8) | pass |

The `native-library-smoke.yml` and `gradle.yml` rows build test images of their own, which do not take the new option. They show that the change disturbs nothing, not that they use the instruction. In the shared library, built with the community edition, I found the 17 `crc32` instructions with the change and none without it. The files of the workflows need no change.

The tests on the JVM and the scripts, also at the end of this branch:

| Group | Tests | Failed | Skipped |
|---|---:|---:|---:|
| `io.sirix.page`, `io.sirix.io`, `io.sirix.node` | 9,999 | 1, see below | 3 |
| `io.sirix.index` | 5,908 | 0 | 27 |
| Work budgets in `sirix-core:test` (partly in the row above too) | 637 | 0 | 2 |
| Tasks of `sirix-core` with a JVM of their own | 351 | 0 | 3 |
| Work budgets of query, REST and MCP | 424 | 0 | 14 |
| `.github/scripts/tests` | 1,085 | 0 | 1 |

- **The one failure is not from this branch.** `DocumentRootHeapEncodingTest` allows 1,024 bytes of allocation for 20,000 records and now and then sees a few more. Run 25 times alone it failed once on this branch and once on `main`, with the same number of bytes. In an earlier run of the whole group it passed.
- **The index tests need `-PtestHeapMax=4g` on a machine with 15 GB.** With the 12 GB the build sets, the allocator gets only 512 MB, and an `OutOfMemoryError` ends the test JVM, on `main` in the same way.

## What breaks

- **Processors without CLMUL.** Until now the binaries needed `x86-64-v3` (AVX2, Haswell of 2013 or later). Every Intel and AMD processor with AVX2 also has CLMUL, so no physical machine is lost. A virtual machine can hide it, though. Proxmox's virtual CPU type `x86-64-v3` lists AVX2 but not PCLMULQDQ in the patches I could read, so such guests probably can no longer start the binaries until their CPU type is set to `host` or `Haswell`. This was not tried on Proxmox.
- **What the user then sees** (emulated with a Haswell without CLMUL). The command line program and the server print "The current machine does not support all of the following CPU features that are required by the image" with the list, and end. The shared library returns an error when its isolate is created; the host program goes on.
- **Nothing else** in the builds and tests listed above.

## Older processors and choice at run time

| Target | Runs on | CRC32C |
|---|---|---|
| default and `x86-64-v3` | AVX2 processors; on a Nehalem (emulated) it ends with "CPU ISA level is lower than required" | software |
| `x86-64-v3` with CLMUL (this branch) | AVX2 processors that show CLMUL | processor |
| `compatibility` | every x64 processor | software |
| `native` | processors like the build machine | processor, if that has CLMUL |

**The image does not choose at run time.** The compiler replaces the method only if the build target has the features. The list of features checked at run time (`-H:RuntimeCheckedCPUFeatures`) accepts AVX and AVX-512 features only, and the code that picks a variant at run time is registered only for images with a run-time compiler. So there is no build that is fast on new processors and still starts on a processor without CLMUL.

The default also depends on the build machine: if that lacks `x86-64-v3`, the builder falls back to `compatibility`.

**GraalVM 25.7** (planned for 26 January 2027, after the format date) changes the default on x64 to `haswell`, which includes CLMUL and AES. The command line program and the server will then need the same processors without our option. The shared library names `x86-64-v3` itself and keeps needing it.

## A routine of our own

Not needed, and not worth writing. A table of 16 slices over `MemorySegment` costs 274,488 instructions for 32 KB, even with its memory layouts prepared at build time. That is more than the JDK's own software loop (159,829) and 1.3 times the best XXH3 I saw (218,371, with whole packages initialised at build time, which is not safe here). In time it gains little: 13.2 microseconds against 16.5 for the JDK's loop and 1.1 for the instruction. A table of 8 slices is what the JDK's loop already is.

## XXH3 over direct memory, and other memory layouts

**Repaired on this branch.** XXH3 cost 12 times more over direct memory than over `byte[]`. My first explanation, that `HashAccesses` is initialised at run time, was wrong. The builder does evaluate that class, by simulation, but the result comes too late: a memory access becomes a plain load only if its layout is a constant while the method is parsed. Only the JDK's layouts and those of classes listed for build-time initialisation are. `HashAccesses` had layouts of its own; it now names those of `io.sirix.node.LE`, which was on the list already. Nothing was added to the list.

| XXH3, 32 KB | Before | After |
|---|---:|---:|
| Direct memory, instructions | 4,064,426 | 495,476 |
| Direct memory, time | 199 µs | 20 µs |
| `byte[]`, instructions | 328,301 | 328,309 |

Direct memory still costs 1.5 times as much as `byte[]`. CRC32C on the processor's instruction needs 51 times fewer instructions.

Nine more classes had the same fault, about 800 instructions or more for each access, and are repaired the same way: varints, LZ77 and LZ4 decoding in Java, index keys, postings, index leaves, the memory-mapped reader and the LZ4 frame header. The native `sirix-cli` now writes out a store of 5,000 records with 15 % fewer instructions, in 51.9 instead of 59.5 ms, and creates it with 7 % fewer. Hash values, stored bytes and the speed of HotSpot are unchanged. A test reads every class of the module and fails on a layout outside the list.

The [write-up](docs/postmortems/2027-01-native-checksum-layout-constants.md) has the list with the cost of each class, the reason why `LE` is safe at build time, and the evidence for HotSpot.

## aarch64, by reading only

The routine is there from 25.1.3 on, for **Linux and macOS alike**: it is registered for the architecture with no limit on the operating system. It needs only the `CRC32` feature. That is part of the default target `armv8.1-a`, so **no option is needed**; `compatibility` (`armv8-a`) lacks it. With PMULL and SHA3 a wider form is used. The 25.0 line has no such routine. The option of this branch is x64 only, and the builder for arm64 rejects it, so `build.gradle` adds it only on x64. Nothing was built or run on arm64.

## What the GraalVM line costs

The project already is on the innovation line, so the change costs nothing new. Going back to 25.0 would lose the instruction.

| | 25.0 line | Innovation line (25.1 to 25.6, now 25.6.5.1) |
|---|---|---|
| Support | long-term; quarterly security updates, Oracle's paid support until September 2030 | each release ends when the next one appears, about every month |
| Newest community edition | 25.0.2 of 20 January 2026, none since | 25.6.5.1 of 24 November 2026 |
| CRC32C on the instruction | no | yes, with CLMUL |
| Work for the project | none | follow each release; 25.0.6 and 25.7.0 are due on 19 and 26 January 2027 |

**Licence.** Oracle GraalVM comes under the GraalVM Free Terms and Conditions in both lines (the licence files of 25.0.4, 25.0.5.1 and 25.6.5.1 are identical). Use is free, in production too. Passing on is allowed only without a fee, and this covers the images it builds: nobody may sell the published binaries as such without a licence from Oracle. This is so today and does not change. The community edition is GPL 2 with the Classpath Exception and has no such limit. It builds the shared library, but not the command line program and the server as they are: it has neither the G1 collector (`--gc=G1`) nor profile-guided builds.

## Also repaired

`nativeSharedLibrary` did not name the GraalVM installation as an input of the Gradle task. After a switch to another GraalVM, Gradle took the library for up to date and kept the one from the old compiler. It now rebuilds ([write-up](docs/postmortems/2027-01-native-library-kept-from-another-graalvm.md)).

## To decide before a merge

1. **The higher floor.** CLMUL as a requirement is a new default, which `AGENTS.md` leaves to the maintainer. The specifications (OPS-101, NATIVE-503), the check on the built files and the installation documents on this branch are written as if the answer were yes. They are commits of their own and can be left out together with the three build commits.
2. **Sign-off.** The commits carry no `Signed-off-by` line, because the task wanted no names in them. The DCO check of a pull request needs one (`git rebase --signoff`).
3. **If CLMUL may not be required**, CRC32C stays software in the image: 16.6 microseconds for 32 KB against 13.2 for XXH3 over `byte[]` and 20 over direct memory. Over `byte[]` the move to CRC32C then costs the native programs time until GraalVM 25.7, whose default includes CLMUL. The repair of the layouts does not depend on this answer.

## How it was measured

- **Small program** outside the repository: `java.util.zip.CRC32C`, the project's `HashAlgorithm.XXH3` and a 16-slice table over a direct `ByteBuffer` and a `byte[]`.
- **Instructions:** the virtual machine has no hardware counters, so `perf` cannot count. I counted with callgrind, as the difference of two runs with different numbers of calls. callgrind emulates a processor without AVX-512, so the counts hold for AVX2 machines.
- **Older processors:** emulated with QEMU.
- **Sources:** statements on GraalVM's options come from the sources of the releases and the help text of `native-image`. The dates of support and release could only be read through a search index, because the network here blocks those pages; check them before you rely on them: [support roadmap](https://docs.oracle.com/en/graalvm/support-roadmap.html), [release calendar](https://www.graalvm.org/release-calendar/), [release train](https://medium.com/graalvm/accelerating-the-graalvm-release-train-26b0d7cff2ab).
