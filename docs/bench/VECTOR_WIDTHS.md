# The vector kernels at 128, 256 and 512 bits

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
