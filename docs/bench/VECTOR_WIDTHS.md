# The vector kernels at 128, 256 and 512 bits

## Result

- **512 bits lose nowhere as a whole.** On both processors with 512-bit registers the widest vectors beat 256
  bits in about 135 of 200 cases and lose 11 to 13, and against the engine's own loop they win 83 of 90 and
  lose 4. No kernel changes on a processor with 256 or 512 bits.
- **128 bits lose clearly for one kind of kernel.** On ARM the loop needs about half the time of the vectors
  when a kernel unpacks bit-packed values or collects a comparison into match bits. These kernels take their
  loop now below 256 bits, by one rule ([CONV-311](../../spec/CONV-conventions.md#conv-311--kernels-that-follow-the-processors-vector-width)).
  All others keep the vectors.

This answers the last open point of [#1482](https://github.com/sirixdb/sirix/issues/1482), the numbers for 512 bits.

## Plan

Written before the first timed run.

- **What is compared.** Every kernel that takes the widest vectors of the processor
  (`SPECIES_PREFERRED`), as the engine ships it, in JVMs with `-XX:MaxVectorSize=16`, `32` and `64`, and
  a plain loop with the same answer in a JVM with default options. Two loops also fix the species
  instead of the JVM option, to show that both ways of choosing a width agree.
- **Cases.** Short and long inputs; lengths that are whole vectors and lengths that leave the longest
  loop tail; the first value on a cache line, four bytes behind one, and in a heap array.
- **Where.** On GitHub's hosted runners with [vector-width-bench.yml](../../.github/workflows/vector-width-bench.yml).
  All forms of a case run directly after one another on one machine. Only ratios within a round compare.
- **When a width loses a case.** Another form takes at most 0.90 of its time in every round of the job.
  It loses the case *repeatedly* when that holds in every job on that processor model, and there are at
  least two.
- **When the engine changes.** There is one rule for all kernels, not one per class. The engine stops
  taking the widest vectors on a kind of processor only if a narrower form, taken by all kernels there,
  repeatedly wins more cases than it repeatedly loses. A kernel whose vectors allocate at a width where the plain
  loop does not has no native form at that width; that counts as a loss whatever its time.

## Amendment after the first ARM job

Written after the first complete job (Neoverse-N2, run 51835966720) and before any other job of either
run had reported.

- **What the job showed.** With 128 bits the plain loop beat the vectors in two families in every case:
  kernels that *unpack bit-packed values*, and kernels that *collect a comparison into a word of 64 match
  bits*. The vectors won or tied in the plain column, name key, text scan and distance kernels, by up to a
  factor of seven.
- **What is wrong with the plan.** Its last point counts cases over all kernels and lets one form win
  everywhere. By that count the loop would win on this processor (95 cases against 83), and the distances
  would lose several times over. It also counts cases of the query filters, which no query reaches.
- **The rule that replaces it.** It is still one rule for all kernels. It asks what a kernel does, not
  which class it is in: where a vector holds fewer than 256 bits, a kernel that unpacks bit-packed values or
  collects a comparison into match bits takes its plain loop. Every other kernel keeps the widest vectors.
- **What would refute it.** The rule stands only if the loop wins these two families repeatedly, as defined
  above, on the ARM jobs that have not reported yet. The loop that counts is the engine's own, so it is
  measured as a form of its own before a kernel changes.

## Second amendment, after the engine's own loop was measured

Written after two ARM jobs with the engine's own loop as a form (Neoverse-N2 and Neoverse-V3, run
51843147443), and before the job that measures the repaired loops.

- **What the jobs showed.** The engine's loop won 54 cases and lost none in nine of the eleven packed column
  kernels, delta counting included. It lost every case of selecting packed values (1.7 to 1.9 times the time
  of the vectors) and the short cases of counting ALP-RD doubles. The rule as written above is refuted for
  these two.
- **Why.** A plain loop that does the same work wins both, so it is not the work. The machine code shows the
  reason: with the bounds of `decodeAt` checked for every value, C2 runs out of registers in these two loops.
  On ARM it keeps the output position on the stack; on x86 it moves the length of the buffer through a vector
  register and back for every value.
- **What follows.** The two loops check the bound once for the range. The rule stays as it is, and is judged
  again with the repaired loops, against the vectors as they are on `main`, in one job.
- **What would refute it.** If a repaired loop does not win its cases, its kernel keeps the vectors.

## Which hosted runners have 512-bit registers

Read from `/proc/cpuinfo` in thirteen jobs of a run started for that (51832484028). A label does not fix the
processor; it differs from job to job.

| processor | widest vectors | jobs |
| --- | --- | --- |
| Intel Xeon Platinum 8573C | 512 bits | 4 |
| Intel Xeon 6973P-C | 512 bits | 2 |
| AMD EPYC 9V74 | 512 bits | 1 |
| AMD EPYC 9V45 | 512 bits | 2 |
| AMD EPYC 7763 | 256 bits | 2 |
| Arm Neoverse-N2 (`ubuntu-*-arm`) | 128 bits | 2 |

A later ARM job ran on a Neoverse-V3, whose vectors also have 128 bits.

## How to read the tables

Each cell gives two things. First, the time of the form in the column divided by the time of the form the table
is named after, as the lowest and the highest case; a case is the median of its rounds in all jobs. **Below 1
the column is faster.** Second, how many cases the column wins and loses (*won / lost*) by the plan's
definition: at most 0.90, or at least 1.11, in every round of every job. The rest is a tie or changes between
rounds. An empty cell was not measured; the engine has no loop of its own there.

## Against 512 bits

Runs 51835966720 and 51845379471, three rounds per job.

| kernel | 256 bits, Xeon 8573C (2 jobs) | 256 bits, EPYC 9V74 (2 jobs) | 128 bits, Xeon 8573C (2 jobs) | 128 bits, EPYC 9V74 (1 job) | engine's loop, EPYC 9V74 (1 job) |
| --- | --- | --- | --- | --- | --- |
| `countPacked12` | 1.27–1.90, 0 / 6 | 0.98–1.74, 0 / 3 | 62–138, 0 / 6 | 43–148, 0 / 6 | 1.33–2.44, 0 / 6 |
| `countPacked30` | 1.15–1.89, 0 / 6 | 0.92–1.69, 0 / 4 | 65–128, 0 / 6 | 75–141, 0 / 6 | 1.28–2.39, 0 / 6 |
| `countPlain` | 1.17–1.94, 0 / 6 | 1.12–1.92, 0 / 6 | 40–155, 0 / 6 | 41–134, 0 / 6 | 1.18–4.88, 0 / 6 |
| `sumPlain` | 1.03–2.01, 0 / 4 | 1.00–1.73, 0 / 3 | 1.18–4.07, 0 / 6 | 1.08–3.40, 0 / 5 | 1.43–8.60, 0 / 6 |
| `sumPacked12` | 1.25–1.76, 0 / 6 | 1.03–1.45, 0 / 5 | 47–91, 0 / 6 | 42–149, 0 / 6 | 1.53–3.01, 0 / 6 |
| `selectPacked12` | 1.36–1.51, 0 / 6 | 1.37–1.45, 0 / 6 | 65–79, 0 / 6 | 42–91, 0 / 6 | 1.69–1.92, 0 / 6 |
| `countDelta` | 1.06–1.50, 0 / 3 | 1.04–1.29, 0 / 3 | 62–126, 0 / 6 | 88–197, 0 / 6 | 0.63–0.90, 4 / 0 |
| `countDouble` | 1.05–1.92, 0 / 5 | 1.06–1.82, 0 / 5 | 77–337, 0 / 6 | 82–242, 0 / 6 | 1.53–3.66, 0 / 6 |
| `countAlp` | 1.17–1.70, 0 / 5 | 1.09–1.36, 0 / 5 | 43–123, 0 / 6 | 65–144, 0 / 6 | 1.23–2.04, 0 / 6 |
| `countAlpRd` | 0.99–2.09, 0 / 3 | 0.92–1.83, 0 / 3 | 58–793, 0 / 6 | 83–873, 0 / 6 | 1.14–2.08, 0 / 6 |
| `countDictId` | 1.38–1.74, 0 / 6 | 1.13–1.77, 0 / 6 | 68–115, 0 / 6 | 53–106, 0 / 6 | 1.36–1.93, 0 / 6 |
| `countDictSet` | 1.26–1.84, 0 / 6 | 1.08–1.55, 0 / 5 | 90–155, 0 / 6 | 99–176, 0 / 6 | 1.37–2.19, 0 / 6 |
| `selectDictId` | 1.32–1.79, 0 / 6 | 1.20–2.16, 0 / 6 | 62–94, 0 / 6 | 53–119, 0 / 6 | 1.27–2.07, 0 / 5 |
| `countTrue` | 1.08–2.04, 0 / 5 | 1.10–1.97, 0 / 5 | 1.45–4.02, 0 / 6 | 1.42–3.98, 0 / 6 | 1.73–4.54, 0 / 6 |
| `decodeOrdinals` | 1.35–1.79, 0 / 6 | 1.23–1.69, 0 / 6 | 54–102, 0 / 6 | 54–107, 0 / 6 | 1.38–2.08, 0 / 6 |
| `countNameKey` | 0.69–1.39, 2 / 4 | 0.72–1.49, 2 / 4 | 0.68–2.11, 2 / 5 | 0.79–2.45, 1 / 5 |  |
| `findNameKey` | 0.68–1.14, 1 / 0 | 0.64–1.13, 1 / 1 | 0.62–1.63, 2 / 4 | 0.59–1.44, 2 / 4 |  |
| `l2Segment` | 0.76–2.07, 1 / 4 | 0.88–1.84, 0 / 6 | 0.84–4.76, 1 / 6 | 0.90–4.19, 0 / 6 |  |
| `dotSegment` | 0.81–1.87, 1 / 5 | 0.86–1.86, 1 / 5 | 0.83–4.28, 1 / 6 | 0.89–4.50, 1 / 6 |  |
| `cosineSegment` | 0.75–1.77, 1 / 4 | 0.83–1.79, 1 / 3 | 0.71–3.39, 1 / 4 | 0.82–3.51, 1 / 5 |  |
| `compareWord` | 1.78–1.88, 0 / 2 | 1.54–1.78, 0 / 2 | 253–284, 0 / 2 | 224–256, 0 / 2 |  |
| `betweenWord` | 2.00–2.14, 0 / 2 | 2.26–2.28, 0 / 2 | 377–407, 0 / 2 | 357–371, 0 / 2 |  |
| `compareLane` | 1.86–2.02, 0 / 2 | 1.49–1.97, 0 / 2 | 227–244, 0 / 2 | 219–315, 0 / 2 |  |
| `equalsId` | 1.44–1.52, 0 / 2 | 1.35–1.57, 0 / 2 | 3.24–3.58, 0 / 2 | 4.09–4.92, 0 / 2 |  |
| `l2Array` | 0.72–1.91, 1 / 2 | 0.84–1.68, 1 / 3 | 0.77–4.55, 1 / 3 | 0.88–3.83, 1 / 3 |  |
| `dotArray` | 0.67–1.98, 1 / 3 | 0.84–1.57, 1 / 3 | 0.76–4.43, 1 / 2 | 0.92–3.56, 0 / 3 |  |
| `cosineArray` | 0.59–1.75, 1 / 2 | 0.76–1.76, 1 / 2 | 0.65–3.38, 2 / 2 | 0.67–3.48, 2 / 3 |  |
| `localName` | 1.00–1.60, 0 / 3 | 0.94–1.24, 0 / 4 | 1.11–2.94, 0 / 4 | 1.03–1.89, 0 / 4 |  |
| `plainAscii` | 0.77–1.99, 2 / 3 | 0.71–1.68, 1 / 3 | 0.70–3.92, 1 / 3 | 0.60–3.12, 1 / 4 |  |
| `needsEscape` | 0.79–2.11, 1 / 3 | 0.74–1.98, 1 / 4 | 0.87–3.94, 1 / 4 | 1.00–3.41, 0 / 4 |  |
| `filterLong` | 1.47–5.58, 0 / 5 | 1.04–4.95, 0 / 2 | 3–10, 0 / 5 | 2–12, 0 / 5 |  |
| `filterGathered` | 1.57–5.86, 0 / 4 | 1.21–5.96, 0 / 3 | 2–11, 0 / 5 | 2–11, 0 / 5 |  |
| `filterDouble` | 1.55–4.48, 0 / 5 | 0.99–4.29, 0 / 2 | 2.50–9.93, 0 / 5 | 2–15, 0 / 5 |  |
| `selectTuples` | 1.47–2.97, 0 / 4 | 1.43–3.88, 0 / 5 | 2.80–5.86, 0 / 5 | 2.15–5.19, 0 / 5 |  |
| `bitmapOr` | 0.55–0.55, 1 / 0 | 0.45–0.45, 1 / 0 | 0.68–0.68, 1 / 0 | 0.50–0.50, 1 / 0 |  |
| `hasNewBits` | 1.26–1.26, 0 / 1 | 1.21–1.21, 0 / 1 | 1.71–1.71, 0 / 1 | 1.82–1.82, 0 / 1 |  |
| **all** | **13 / 139** | **11 / 130** | **14 / 162** | **10 / 165** | **4 / 83** |

The cases that 512 bits lose are mostly lengths that leave the longest tail for a loop (63 and 191 values, for
name keys, distances and text scans), and an OR over 16 words. Finishing such a tail with narrower vectors
could win them back; that is a change of single kernels and not of the width.

The four cases lost to the engine's loop are the short delta blocks. They are the only family where the loop
wins with 512 bits, and it was measured on one job, so nothing follows from it.

## Against 256 bits

AMD EPYC 7763, which has no 512-bit registers. Same runs.

| kernel | 128 bits (1 job) | engine's loop (3 jobs) | benchmark's loop (4 jobs) |
| --- | --- | --- | --- |
| `countPacked12` | 42–109, 0 / 6 | 1.14–1.27, 0 / 4 | 0.89–1.06, 0 / 0 |
| `countPacked30` | 110–118, 0 / 6 | 1.15–1.27, 0 / 6 | 0.91–1.06, 0 / 0 |
| `countPlain` | 64–139, 0 / 6 | 1.07–2.69, 0 / 5 | 0.75–2.75, 0 / 3 |
| `sumPlain` | 0.61–2.01, 0 / 3 | 0.61–2.41, 3 / 3 | 0.48–1.94, 3 / 3 |
| `sumPacked12` | 43–75, 0 / 6 | 0.85–1.64, 2 / 3 | 0.64–1.61, 3 / 3 |
| `selectPacked12` | 49–83, 0 / 6 | 0.94–0.98, 0 / 0 | 0.45–0.49, 6 / 0 |
| `countDelta` | 63–115, 0 / 6 | 0.45–0.50, 3 / 0 | 6–171, 0 / 6 |
| `countDouble` | 156–518, 0 / 6 | 1.48–5.18, 0 / 5 | 1.67–4.63, 0 / 6 |
| `countAlp` | 35–110, 0 / 6 | 0.96–1.18, 0 / 3 | 1.12–1.63, 0 / 4 |
| `countAlpRd` | 122–574, 0 / 6 | 0.86–1.08, 0 / 0 | 0.83–2.91, 0 / 3 |
| `countDictId` | 40–103, 0 / 6 | 0.94–1.27, 0 / 3 | 0.60–0.81, 5 / 0 |
| `countDictSet` | 59–165, 0 / 6 | 1.05–1.17, 0 / 3 | 0.66–0.77, 6 / 0 |
| `selectDictId` | 72–98, 0 / 6 | 0.87–1.17, 0 / 2 | 0.58–0.67, 6 / 0 |
| `countTrue` | 1.53–3.11, 0 / 6 | 1.32–1.71, 0 / 6 | 1.05–1.46, 0 / 5 |
| `decodeOrdinals` | 43–69, 0 / 6 | 0.99–1.17, 0 / 0 | 0.35–0.49, 6 / 0 |
| `countNameKey` | 0.77–1.63, 0 / 5 |  | 1–12, 0 / 6 |
| `findNameKey` | 0.88–1.38, 1 / 4 |  | 1.02–3.40, 0 / 6 |
| `l2Segment` | 1.00–2.01, 0 / 5 |  | 0.90–6.16, 0 / 6 |
| `dotSegment` | 1.02–2.14, 0 / 4 |  | 0.85–6.75, 1 / 6 |
| `cosineSegment` | 0.98–1.80, 0 / 5 |  | 0.80–7.07, 1 / 6 |
| `compareWord` | 273–276, 0 / 2 |  | 3.13–3.25, 0 / 2 |
| `betweenWord` | 408–427, 0 / 2 |  | 3.08–3.41, 0 / 2 |
| `compareLane` | 191–218, 0 / 2 |  | 2.42–2.43, 0 / 2 |
| `equalsId` | 1.93–2.04, 0 / 2 |  | 4.56–5.01, 0 / 2 |
| `l2Array` | 0.84–2.18, 1 / 3 |  | 1.05–7.08, 0 / 4 |
| `dotArray` | 0.88–2.30, 0 / 3 |  | 1.05–8.35, 0 / 4 |
| `cosineArray` | 0.86–1.93, 1 / 3 |  | 0.97–7.32, 0 / 4 |
| `localName` | 0.97–1.73, 0 / 3 |  | 0.62–3.85, 1 / 4 |
| `plainAscii` | 0.75–1.80, 1 / 4 |  | 1.69–9.27, 0 / 5 |
| `needsEscape` | 0.75–1.79, 1 / 4 |  | 1.62–8.41, 0 / 5 |
| `filterLong` | 1.50–2.37, 0 / 4 |  | 0.04–0.10, 5 / 0 |
| `filterGathered` | 1.57–2.76, 0 / 3 |  | 0.04–0.12, 5 / 0 |
| `filterDouble` | 1.52–2.65, 0 / 5 |  | 0.04–0.10, 5 / 0 |
| `selectTuples` | 1.19–2.91, 0 / 1 |  | 0.13–0.25, 5 / 0 |
| `bitmapOr` | 1.06–1.06, 0 / 0 |  | 1.38–1.38, 0 / 1 |
| `hasNewBits` | 1.42–1.42, 0 / 1 |  | 1.68–1.68, 0 / 1 |
| **all** | **5 / 152** | **8 / 43** | **58 / 99** |

The benchmark's loop has the bit width folded into it as a constant. The engine reads that width from the page,
so the benchmark's loop wins comparisons the engine would lose: it beats the vectors on packed selections,
dictionary ids and ordinals, and the engine's own loop does not. This is why the engine's loop counts.

## Against 128 bits

Arm Neoverse-N2 and Neoverse-V3, runs 51835966720 and 51843147443, kernels as they were on `main`.

| kernel | engine's loop (2 jobs) | benchmark's loop (3 jobs) |
| --- | --- | --- |
| `countPacked12` | 0.49–0.54, 6 / 0 | 0.46–0.51, 6 / 0 |
| `countPacked30` | 0.46–0.53, 6 / 0 | 0.45–0.49, 6 / 0 |
| `countPlain` | 1.07–1.53, 0 / 4 | 0.74–1.30, 0 / 4 |
| `sumPlain` | 1.60–1.94, 0 / 6 | 1.26–2.03, 0 / 6 |
| `sumPacked12` | 0.61–0.69, 6 / 0 | 0.55–0.64, 6 / 0 |
| `selectPacked12` | 1.69–1.88, 0 / 6 | 0.29–0.31, 6 / 0 |
| `countDelta` | 0.32–0.44, 3 / 0 | 5–157, 0 / 6 |
| `countDouble` | 0.99–1.03, 0 / 0 | 0.94–1.03, 0 / 0 |
| `countAlp` | 0.55–0.65, 6 / 0 | 0.63–0.73, 6 / 0 |
| `countAlpRd` | 0.23–1.95, 3 / 3 | 0.42–0.44, 6 / 0 |
| `countDictId` | 0.47–0.54, 6 / 0 | 0.30–0.35, 6 / 0 |
| `countDictSet` | 0.48–0.53, 6 / 0 | 0.27–0.31, 6 / 0 |
| `selectDictId` | 0.30–0.31, 6 / 0 | 0.18–0.20, 6 / 0 |
| `countTrue` | 1.78–2.29, 0 / 6 | 1.22–1.36, 0 / 6 |
| `decodeOrdinals` | 0.43–0.54, 6 / 0 | 0.17–0.24, 6 / 0 |
| `countNameKey` |  | 0.95–4.89, 0 / 6 |
| `findNameKey` |  | 0.98–1.39, 0 / 6 |
| `l2Segment` |  | 0.88–4.09, 1 / 6 |
| `dotSegment` |  | 0.88–4.32, 1 / 6 |
| `cosineSegment` |  | 0.99–6.11, 0 / 6 |
| `compareWord` |  | 0.60–0.60, 2 / 0 |
| `betweenWord` |  | 0.50–0.50, 2 / 0 |
| `compareLane` |  | 0.59–0.59, 2 / 0 |
| `equalsId` |  | 0.60–0.60, 2 / 0 |
| `l2Array` |  | 1.29–3.36, 0 / 5 |
| `dotArray` |  | 1.23–3.52, 0 / 5 |
| `cosineArray` |  | 1.36–7.66, 0 / 5 |
| `localName` |  | 0.54–1.42, 2 / 2 |
| `plainAscii` |  | 1.71–2.63, 0 / 5 |
| `needsEscape` |  | 1.47–2.05, 0 / 5 |
| `filterLong` |  | 0.06–0.09, 5 / 0 |
| `filterGathered` |  | 0.05–0.08, 5 / 0 |
| `filterDouble` |  | 0.05–0.08, 5 / 0 |
| `selectTuples` |  | 0.13–0.16, 5 / 0 |
| `bitmapOr` |  | 1.41–1.41, 0 / 1 |
| `hasNewBits` |  | 1.32–1.32, 0 / 1 |
| **all** | **54 / 25** | **92 / 81** |

On x86 the 128-bit form is no candidate: see the columns *128 bits* above. C2 has no instructions for several
steps at that width, runs them in Java code and allocates up to 6.8 MB for one call.

## The changed kernels against the ones on `main`

Run 51849096722: both versions in one job, Neoverse-N2, 1 job of three rounds. Reference: the 128-bit vectors on `main`.

| kernel | kernel after the change | engine's loop before it |
| --- | --- | --- |
| `selectPacked12` | 0.30–0.32, 6 / 0 | 1.36–1.86, 0 / 6 |
| `countAlpRd` | 0.18–0.37, 6 / 0 | 0.23–1.92, 3 / 3 |
| `countDelta` | 0.31–0.44, 6 / 0 | 0.32–1.28, 4 / 1 |
| `countPacked12` | 0.45–0.49, 6 / 0 | 0.46–0.50, 6 / 0 |
| `compareWord` | 0.66–0.66, 2 / 0 |  |
| `betweenWord` | 0.49–0.51, 2 / 0 |  |
| `compareLane` | 0.65–0.65, 2 / 0 |  |
| `equalsId` | 0.60–0.61, 2 / 0 |  |
| **all** | **32 / 0** | **13 / 10** |

The repaired loops win every case, so the second amendment's test is passed and the rule stands.

With 512 bits (EPYC 9V74, run 51850781642, one job) the repaired selection loop comes close to the vectors: 0.81
to 1.19 of their time over all rounds. It wins two of six cases, so nothing follows from it. The repaired loop has
no result against 256 bits yet; the old one tied there.

## Instructions and bytes

Counted, not timed; one call after warm-up, length 1,023 (64 for the match words). Before and after are the
kernels with 16-byte vectors on x86. With 32- and 64-byte vectors both versions need the same instructions and
bytes in all 98 cases of the nineteen kernels.

| kernel | bytes before | bytes after | instructions after |
| --- | --- | --- | --- |
| `countPacked12` | 457,984 | 0 | 31,068 |
| `sumPacked12` | 327,040 | 0 | 33,880 |
| `selectPacked12` | 506,112 | 0 | 29,944 |
| `countDelta` | 1,697,856 | 131,072 | – |
| `countAlp` | 457,984 | 0 | 29,588 |
| `countAlpRd` | 6,869,248 | 0 | 76,778 |
| `countDictId` | 392,576 | 0 | 26,786 |
| `countDictSet` | 588,928 | 0 | 32,814 |
| `selectDictId` | 392,576 | 0 | 31,140 |
| `decodeOrdinals` | 327,040 | 0 | 25,218 |
| `compareWord` | 12,288 | 0 | 624 |
| `betweenWord` | 24,576 | 0 | 612 |
| `compareLane` | 12,288 | 0 | 664 |

`equalsId` is the one kernel that needs more instructions there: 389 instead of 143 for 64 values, because x86
has a short way to collect a mask of four ids. On ARM its loop needs 0.60 of the time.

## Not covered

- **Apple Silicon.** The macOS jobs found no runner within two hours. The ARM result is from two server cores.
- **Time on x86 without 256-bit vectors.** No hosted runner is such a processor; it is judged by instructions and
  bytes in a JVM limited to 16-byte vectors. Comparisons of plain columns (`countPlain`, `countDouble`) and the
  exact form of `countDelta` still allocate there.
- **The query filters** (`ColumnBatchFilter`, `SimdSelect`). They lose to a loop at every width and allocate,
  because their operator is not a constant. No query reaches them, so they are left alone.
- **Graal's JIT and native images**, which compile vectors differently.
- **SVE beyond 128 bits**, such as Neoverse-V1 with 256 bits: the rule reads the width, and nothing was measured.

## Repeat it

Start [vector-width-bench.yml](../../.github/workflows/vector-width-bench.yml) by hand, with a regular expression
for the cases, or run the commands in [VERIFICATION.md](../VERIFICATION.md) on a machine of your own.
