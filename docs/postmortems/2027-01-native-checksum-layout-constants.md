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

## The same cause elsewhere

One 8-byte access in a loop, by what the class holds and how the image initializes the class (Oracle
GraalVM 25.6.5.1, instructions per access, loop included):

| The class holds | Listed for build time | Simulated | Run time |
|---|---:|---:|---:|
| a layout it derived with `withOrder` | 17 | 822 | 831 |
| a copy of a constant of the JDK or of `LE` | | 17 | 789 |
| the handle of a layout (`layout.varHandle()`) | 22 | 827 | 828 |
| a byte-array view handle | 11 | 11 | 15 |
| an array-element handle | 11 | 11 to 18 | 15 to 18 |
| a field handle | 11 | 0 to 16 | 8 to 22 |

`withOrder` at the access itself costs 1,365. So only layouts and their handles matter. Handles of fields
and arrays, and byte-array views, need nothing.

The classes that held a layout, with the cost of one call through them:

| Class | Held | Work of one call | Before | After |
|---|---|---|---:|---:|
| `DeltaVarIntCodec` | own | write a varint of 3 bytes | 1,617 | 156 |
| `SirixLZ77Codec` | own, in a run-time class | decode 8 KB in Java (fallback of the native decoder) | 2,679,292 | 127,154 |
| `JavaLz4BlockDecoder` | own | decode 300 KB in Java (fallback, blocks above 256 KB) | 30,232,517 | 7,950,248 |
| `HOTPostingFrame` | own, big-endian | encode 32 postings | 51,263 | 8,226 |
| | | decode 32 postings | 36,006 | 6,263 |
| `DiscriminativeBitComputer` | own and `withOrder` at the access | compare two 64-byte keys in one segment | 14,677 | 279 |
| | | compare two 64-byte segments | 24,844 | 1,474 |
| `PathKeySerializer` | `withOrder` at the access | write and read a path key | 3,163 | 96 |
| `HOTLeafPage` | copy, in a run-time class | fill a new leaf with 100 entries | 504,789 | 254,309 |
| `MMFileReader` | own, in a run-time class | one access for each page, four for each revision record | about 820 each | not measured |
| `FFILz4Compressor` | own, in a run-time class | one access for each block | about 820 each | not measured |
| `PageLayout` | copy, in a class the builder can simulate | every page header and directory entry | no extra cost | unchanged |

The [joined page format](../FORMAT_INTEGRATION.md) has no `HOTPostingFrame`. Its `HOTLeafBody`, which writes postings out as
big-endian numbers, and its `TemporalAggregatePacking` derived layouts as well; the test named both when the branches met.

All of them now name the constants of `LE` at the access. Big-endian values are reversed with
`Long.reverseBytes` or `Short.reverseBytes`, which is what the JDK does for a big-endian layout. No class
was added to the build-time list. `PageLayout` cost nothing, but one static field that the builder cannot
evaluate would have made every header access about 45 times more expensive, without a failing test.

`NodeLayout` holds layout handles too and is used by nothing. `Kernel32Calls` is for Windows. Both are
unchanged. The adapters of native calls are `MethodHandle`s and a
[separate option](../NATIVE_IMAGE.md#optional-constant-ffm-adapters-for-optimized-builds).

The native `sirix-cli` with a store of 5,000 records, millions of instructions without garbage collection:

| | Before | Checksum repaired | All repaired |
|---|---:|---:|---:|
| Write the store out | 610.7 | 594.0 | 519.1 |
| Create the store | 1,376.7 | 1,378.6 | 1,283.0 |

Writing it out took 59.5 ms before and 51.9 ms after (median of 82 alternating runs). Each program reads the
store of the other, with the same output.

On HotSpot C2 compiled `DeltaVarIntCodec`, `SirixLZ77Codec`, `JavaLz4BlockDecoder`, `HOTLeafPage` and the
comparison within one segment to the same instructions as before. Where `withOrder` stood at the access
the code became shorter and no longer allocates (256 bytes for a path key, 1,024 and 2,048 for a
comparison of 64-byte keys). `HOTPostingFrame` takes the same operations with registers assigned
differently, in the same time.

`SegmentLayoutHoldersTest` reads every class file of the module and fails on a layout that is kept or
derived outside the build-time list. It found `FFILz4Compressor`, which a text search had missed.
`DiscriminativeBitComputerTest` and `PathKeySerializerTest` did not notice a missing byte reversal in the
segment forms before; they compare them with the array forms now.
