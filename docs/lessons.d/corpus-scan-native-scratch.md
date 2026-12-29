---
kind: note
---
# Bound native scratch by operation size

Automatic native arenas can accumulate large buffers while the Java heap remains small. Own and
close scratch at the resource boundary, reuse it across pages, and bound native bytes through the
allocator. Borrowed decoder views must end at the decoded length and be consumed before reuse.
See [the corpus scanner postmortem](postmortems/corpus-scan-native-scratch.md).
