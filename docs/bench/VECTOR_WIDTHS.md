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
