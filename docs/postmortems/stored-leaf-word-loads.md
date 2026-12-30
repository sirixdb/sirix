# Bug: a stored index leaf read every word with a check of each byte

- Fix / issue: `HOTLeafBody.readSections`; found on 2026-12-29 by profiles of the branch of the 1.0 format against
  main, before any timing. The fault is in the sections of index leaves (FMT-233 to FMT-236) and never reached main.
- Symptom: reads through an index took more instructions than on main: a range over a value index 3.9 % and 10.3 %
  (first and last revision), a scan 8.3 %, a point read of a text 9.7 %. No answer was wrong.
- Trigger: any read of an index leaf that was loaded from a compressed page, which is the usual way.
- Root cause: a leaf in sections reads its columns word by word. A word is one load where the memory of the leaf has
  eight bytes from it on, and a load that checks each byte otherwise. The bound that tells the two apart was set only
  when a leaf was copied into memory of its own (`retainIn`). A leaf from a compressed page is not copied: it stays
  in the memory it was decompressed into, kept the bound of a leaf without memory, and took the checked load for
  every word.
- Why tests missed it: both loads give the same value, so no test of answers can tell them apart, and no work
  counter counted the checked one. The counts of the part ran on a machine whose instruction counter was a
  simulator, with the single leaf operations on leaves that are copied.
- Regression test: `HOTLookupShapeWorkBudgetTest.aLookupInAStoredLeafLoadsItsWordsWithoutACheckOfEachByte`, with
  the new counter `HOTLeafPage.checkedWordLoads()`; without the change its first lookup counts 13 checked loads beside 9 probes of the search.
- After the change, counted in the calling thread at steady state: range -3.0 % and -0.5 %, scan +1.7 % and -3.9 %,
  point read of a number +0.7 % and +2.2 %, of a text +6.9 % and +2.9 %.
- Lesson: see the fragment `stored-leaf-word-loads.md` in [lessons.d](../lessons.d/README.md).
