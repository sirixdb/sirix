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
| `native` (this machine) | 0 | not checked | 17 |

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

**Interim version: the figures of the project's own binaries follow.**
