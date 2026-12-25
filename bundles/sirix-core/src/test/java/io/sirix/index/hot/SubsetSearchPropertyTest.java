package io.sirix.index.hot;

import io.sirix.spec.Verifies;
import java.util.SplittableRandom;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The subset search of a HOT node against a plain reference (CONV-310), for every number of entries
 * and one, two and four bytes per partial key. Three answers are compared with it: the engine's, in
 * the form this JVM's vector width selects, the 128-bit loop and the plain loop. The suite runs at
 * the machine's width and again with 16-byte vectors, so the engine's answer comes from each form.
 */
@Verifies("CONV-310")
final class SubsetSearchPropertyTest {

  @Property(tries = 2000, seed = "14820001")
  void everyFormFindsTheSubsets(@ForAll @IntRange(min = 1, max = 32) final int entries, @ForAll final long seed) {
    assertEveryFormFindsTheSubsets(entries, new SplittableRandom(seed));
  }

  /** Every number of entries, without a random choice of it. */
  @Test
  void everyFormFindsTheSubsetsForEveryNumberOfEntries() {
    for (int entries = 0; entries <= SparsePartialKeys.MAX_ENTRIES; entries++) {
      for (int seed = 0; seed < 16; seed++) {
        assertEveryFormFindsTheSubsets(entries, new SplittableRandom(entries * 31L + seed));
      }
    }
  }

  /** Entries past the count hold stale keys, some of which match, as after a removal. */
  private static void assertEveryFormFindsTheSubsets(final int entries, final SplittableRandom random) {
    final SparsePartialKeys<Byte> byteKeys = SparsePartialKeys.forBytes(32);
    final SparsePartialKeys<Short> shortKeys = SparsePartialKeys.forShorts(32);
    final SparsePartialKeys<Integer> intKeys = SparsePartialKeys.forInts(32);
    final byte[] bytes = new byte[32];
    final short[] shorts = new short[32];
    final int[] ints = new int[32];
    final int[] probes = {random.nextInt(), 0, -1, 0x80808080, 0x7F7F7F7F};
    for (int i = 0; i < 32; i++) {
      ints[i] = switch (random.nextInt(4)) {
        case 0 -> random.nextInt();
        case 1 -> random.nextInt() & probes[0];
        case 2 -> probes[0];
        default -> 1 << random.nextInt(32);
      };
      bytes[i] = (byte) ints[i];
      shorts[i] = (short) ints[i];
      byteKeys.setByteEntry(i, bytes[i]);
      shortKeys.setShortEntry(i, shorts[i]);
      intKeys.setIntEntry(i, ints[i]);
    }
    byteKeys.setNumEntries(entries);
    shortKeys.setNumEntries(entries);
    intKeys.setNumEntries(entries);
    for (final int probe : probes) {
      final byte byteProbe = (byte) probe;
      final int byteSubsets = subsets(ints, entries, probe, 0xFF);
      assertEquals(byteSubsets, byteKeys.search(probe), "engine, one byte per key");
      assertEquals(byteSubsets, NarrowSubsetSearch.search(bytes, entries, byteProbe), "narrow, one byte per key");
      assertEquals(byteSubsets, NarrowSubsetSearch.vectorSearch(bytes, entries, byteProbe), "128 bits, one byte");
      assertEquals(byteSubsets, NarrowSubsetSearch.scalarSearch(bytes, entries, byteProbe), "plain, one byte");
      final short shortProbe = (short) probe;
      final int shortSubsets = subsets(ints, entries, probe, 0xFFFF);
      assertEquals(shortSubsets, shortKeys.search(probe), "engine, two bytes per key");
      assertEquals(shortSubsets, NarrowSubsetSearch.search(shorts, entries, shortProbe), "narrow, two bytes per key");
      assertEquals(shortSubsets, NarrowSubsetSearch.vectorSearch(shorts, entries, shortProbe), "128 bits, two bytes");
      assertEquals(shortSubsets, NarrowSubsetSearch.scalarSearch(shorts, entries, shortProbe), "plain, two bytes");
      final int intSubsets = subsets(ints, entries, probe, -1);
      assertEquals(intSubsets, intKeys.search(probe), "engine, four bytes per key");
      assertEquals(intSubsets, NarrowSubsetSearch.search(ints, entries, probe), "narrow, four bytes per key");
      assertEquals(intSubsets, NarrowSubsetSearch.vectorSearch(ints, entries, probe), "128 bits, four bytes");
      assertEquals(intSubsets, NarrowSubsetSearch.scalarSearch(ints, entries, probe), "plain, four bytes");
    }
  }

  /**
   * The definition, entry by entry: no bit of the entry, cut to its width, is missing in the probe.
   */
  private static int subsets(final int[] stored, final int entries, final int probe, final int width) {
    int result = 0;
    for (int i = 0; i < entries; i++) {
      if ((stored[i] & width & ~probe) == 0) {
        result |= 1 << i;
      }
    }
    return result;
  }
}
