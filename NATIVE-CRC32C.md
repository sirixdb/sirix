**Answer: not as built until now; yes with one more build option, which this branch adds.** With the GraalVM the workflows pin (Oracle GraalVM 25.6.5.1) the native image runs `java.util.zip.CRC32C` in software, because the default x64 target `x86-64-v3` leaves out CLMUL. With `-H:CPUFeatures=CLMUL` it runs on the processor's own `crc32` instruction and needs 16 times fewer instructions for a 32 KB page, 33 times fewer than the project's XXH3 over `byte[]`. No other GraalVM is needed.

# CRC32C in the native image

Measured on 1 January 2027 on a 4-core x64 virtual machine (Intel Xeon 2.30 GHz with AVX-512), at commit `aa29328`.

## What was believed and what is true

| Statement | Result |
|---|---|
| The workflows pin the 25.0 line | **False.** They build with the innovation release 25.6.5.1, and have at least since 23 December 2026. Nothing has to move. |
| The 25.0 line runs CRC32C in software | **True**, with every target, `-march=native` included. |
| 25.1.3 and later hold a routine that needs CLMUL and SSE4.2 | **True**, but it is built in only when the *build* target has both. |
| So a current GraalVM makes CRC32C fast | **False by default.** GraalVM's `x86-64-v3` has SSE4.2 but not CLMUL, in every release from 25.0 to 25.6. |
| Software CRC32C costs 2.7 times the instructions of XXH3 | **False in a real image.** It costs about half of the project's XXH3 over `byte[]` and 4 % of it over direct memory ([why](#a-second-finding-xxh3-over-direct-memory)). |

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

Oracle GraalVM 25.6.5.1, the pinned one. "New" is `x86-64-v3` with CLMUL. XXH3 is the project's own path (`HashAlgorithm.XXH3`).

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

Nanoseconds, 32 KB, medians of alternating blocks on the otherwise idle machine. The full range of sizes shows the same ratios from 414 B on; at 64 B the call itself dominates.

**Interim: the timings of the pinned GraalVM follow.**

The last column is what `-march=native` gives on this machine with AVX-512. It is not portable and is shown only as the limit.

## The project's own binaries with the change

All built with the pinned Oracle GraalVM 25.6.5.1, once from `aa29328` and once from this branch.

**Interim: sizes and start times follow. All builds and smoke tests pass.**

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

Not needed, and not worth writing. A table of 16 slices over `MemorySegment` costs 274,488 instructions for 32 KB, more than the JDK's own software loop in the same image (159,829) and 1.3 times the best XXH3 (218,371), both with the memory layouts prepared at build time. A table of 8 slices is what the JDK's loop already is.

## A second finding: XXH3 over direct memory

The project's XXH3 costs 12 times more over direct memory than over `byte[]` in the image (4.06 against 0.33 million instructions for 32 KB). `HashAccesses` is initialised at run time, so its layouts are not constants to the compiler. Initialising `io.sirix.io` and `net.openhft.hashing` at build time lowers it to 0.22 million on the pinned release; on the 25.0 line it does not help. I tried this only in the small program. It matters today, whatever the checksum becomes, and is left for a change of its own. Even then CRC32C with the processor's instruction needs 22 times fewer instructions.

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

## To decide before a merge

1. **The higher floor.** CLMUL as a requirement is a new default, which `AGENTS.md` leaves to the maintainer.
2. **The specifications.** OPS-101 and NATIVE-503 name the CPU target `x86-64-v3`. They should add CLMUL. `tests/native/check_library.py` checks `-march` only, so nothing would notice if the option were lost; a test for it belongs to the same change. I left these files alone, as the task asked.
3. **Sign-off.** The commits carry no `Signed-off-by` line, because the task wanted no names in them. The DCO check of a pull request needs one (`git rebase --signoff`).
4. **If CLMUL may not be required**, CRC32C stays software in the image: 180,000 instructions against 328,000 for XXH3 over `byte[]` for 32 KB, still fewer, but about the same time.

## How it was measured

- **Small program** outside the repository: `java.util.zip.CRC32C`, the project's `HashAlgorithm.XXH3` and a 16-slice table over a direct `ByteBuffer` and a `byte[]`.
- **Instructions:** the virtual machine has no hardware counters, so `perf` cannot count. I counted with callgrind, as the difference of two runs with different numbers of calls. callgrind emulates a processor without AVX-512, so the counts hold for AVX2 machines.
- **Older processors:** emulated with QEMU.
- **Commit messages and sources:** statements on GraalVM's options come from the sources of the releases and the help text of `native-image`. The dates of support and release could only be read through a search index, because the network here blocks those pages; check them before you rely on them: [support roadmap](https://docs.oracle.com/en/graalvm/support-roadmap.html), [release calendar](https://www.graalvm.org/release-calendar/), [release train](https://medium.com/graalvm/accelerating-the-graalvm-release-train-26b0d7cff2ab).
