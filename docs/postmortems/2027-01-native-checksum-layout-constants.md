# Bug: XXH3 over direct memory cost twelve times more than over an array in a native image

- Fix / issue: `HashAccesses` names the layouts of `LE`; no issue number. Found while the cost of the page checksums was measured in native images.
- Symptom: in the command line program and the server as native images, the XXH3-64 checksum of 32 KB of direct memory took 208 µs, and the same bytes in a `byte[]` 13 µs. On HotSpot both take the same time. The values were right.
- Trigger: any page checksum computed over a `MemorySegment` or a direct buffer in a native image, whatever its processor target.
- Root cause: `HashAccesses` derived its own little-endian layouts with `withOrder`. The image builder compiles `segment.get(layout, offset)` to a plain load only if the layout is a constant while it parses the method. It evaluated the initializer of `HashAccesses` by simulation, and the class report says so, but the results of a simulation are not available during parsing. They come later, when the access is already a call through the generic method-handle path. Only the constants of the JDK and of classes that are really initialized at build time are available in time. Every eight bytes cost about 990 instructions.
- Why tests missed it: HotSpot trusts every static final field and compiles both forms to the same code, so a JVM benchmark cannot show the difference. `SegmentHandleConstantsTest` guards the same rule for `VarHandle` fields in the query and projection packages; neither layouts nor the storage classes were covered. The image report shows `SIMULATED`, which reads like a constant.
- Regression test: `SegmentLayoutHoldersTest`, `HashAccessesEquivalenceTest` (`:sirix-core:test`). The first fails on the old class: it keeps three layouts and calls `withOrder` three times. The second checks the values on every length from 0 to 1,100 and on large ones, at sixteen offsets.
- Lesson: a layout used on a hot path comes from `LE`, directly and not through a copy in the class that uses it. See [LESSONS](../LESSONS.md).

## Why no class was added to the build-time list

`LE` was listed already and its fields are all that the accesses need. It is safe to fix at build time:
it holds ten immutable `ValueLayout` constants, each a JDK layout with the byte order of the disk format.
It reads no property, environment variable, path, processor feature or page size, opens no arena,
allocates no memory and holds no random state.
Listing `HashAccesses` itself was the alternative; it would have needed a class of the hashing library
on the list as well, and its `VarHandle` views of `byte[]` cost nothing extra without it.

## Measured

Oracle GraalVM 25.6.5.1, x86-64-v3 with CLMUL, instructions for one XXH3-64 value:

| Bytes | Direct, before | Direct, after | `byte[]`, before | `byte[]`, after |
|---:|---:|---:|---:|---:|
| 64 | 8,298 | 1,341 | 907 | 907 |
| 414 | 56,223 | 7,347 | 5,090 | 5,090 |
| 2,048 | 254,929 | 31,287 | 21,062 | 21,063 |
| 32,768 | 4,064,426 | 495,476 | 328,301 | 328,309 |

32 KB of direct memory took 199 µs before and 20 µs after; the array took 13 µs both times. The program
that was measured hashes native and heap segments. With native segments alone the builder drops a type
check, and the 32 KB cost 372,582 instructions.

The native `sirix-cli` wrote out a store of 5,000 records with five fields each. Its checksums cost
19,962,743 instructions before and 2,671,704 after, and the whole run without garbage collection
610.7 and 594.0 million.

The values of 17,808 inputs (every length from 0 to 1,100 and twelve larger ones to 1 MiB, at sixteen
offsets, as array, native segment, heap segment and direct buffer) were the same before and after, in
the image and on HotSpot. On HotSpot C2 produced the same 6,309 instructions for the eight methods of
the checksum, so nothing is allocated that was not before.
