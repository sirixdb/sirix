package io.sirix.index.hot;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.AddLifecycleHook;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-290 against a bit set that knows nothing of the stored form. */
@Verifies("FMT-290")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class PackedGapsPropertyTest {

  private static final int ORDINALS = 1 << 16;
  private static final int SHORTEST = 64;

  /** How a list is made: runs of ordinals, each with gaps up to its own limit. */
  private record Shape(long seed, int ordinals, int greatestGap, int longJumps) {
    BitSet keys() {
      final Random random = new Random(seed);
      final BitSet keys = new BitSet(ORDINALS);
      int key = random.nextInt(Math.min(ORDINALS, greatestGap + 1));
      for (int i = 0; i < ordinals && key < ORDINALS; i++) {
        keys.set(key);
        key += 1 + random.nextInt(greatestGap);
        if (longJumps > 0 && random.nextInt(longJumps) == 0) {
          key += random.nextInt(20_000);
        }
      }
      return keys;
    }
  }

  @Provide
  Arbitrary<Shape> shapes() {
    return Combinators.combine(Arbitraries.longs(), Arbitraries.of(65, 66, 128, 129, 256, 257, 1_000, 10_000, ORDINALS),
        Arbitraries.of(1, 2, 3, 15, 40, 1_000), Arbitraries.of(0, 3, 200, 5_000)).as(Shape::new);
  }

  private static byte[] stored(final BitSet keys) {
    final char[] ordinals = new char[keys.cardinality()];
    int next = 0;
    for (int key = keys.nextSetBit(0); key >= 0; key = keys.nextSetBit(key + 1)) {
      ordinals[next++] = (char) key;
    }
    final byte[] target = new byte[PackedGaps.bufferLength(next) + 3];
    Arrays.fill(target, (byte) 0x5A);
    final int length = PackedGaps.write(ordinals, 0, next, target, 3);
    return Arrays.copyOfRange(target, 3, 3 + length);
  }

  private static BitSet read(final byte[] list, final int length) {
    final char[] keys = new char[PackedGaps.count(list, 0)];
    PackedGaps.read(list, 0, length, keys, 0);
    final BitSet read = new BitSet(ORDINALS);
    int before = -1;
    for (final char key : keys) {
      assertTrue(key > before, "ordinals ascend");
      read.set(key);
      before = key;
    }
    assertEquals(before, PackedGaps.last(list, 0, length));
    return read;
  }

  /** The length that FMT-290 gives for this content in blocks of 128, worked out from the text. */
  private static int lengthOfPackedGaps(final BitSet keys) {
    int length = 5;
    int inBlock = 0;
    int least = 0;
    int greatest = 0;
    int before = -1;
    for (int key = keys.nextSetBit(0);; key = keys.nextSetBit(key + 1)) {
      if (inBlock == 128 || key < 0) {
        final int width = greatest == least
            ? 0
            : 32 - Integer.numberOfLeadingZeros(greatest - least);
        length += 4 + 2 + (least < 128
            ? 1
            : least < 16_384
                ? 2
                : 3) + ((inBlock - 1) * width + 7) / 8;
        inBlock = 0;
        if (key < 0) {
          return length;
        }
      }
      if (inBlock == 0) {
        least = 0;
        greatest = 0;
      } else {
        final int gap = key - before;
        least = inBlock == 1
            ? gap
            : Math.min(least, gap);
        greatest = Math.max(greatest, gap);
      }
      inBlock++;
      before = key;
    }
  }

  @Property(tries = 400)
  @Label("FMT-290: a list is read as it was written, whole and one by one, in the shorter form")
  void roundTrip(@ForAll("shapes") final Shape shape) {
    final BitSet keys = shape.keys();
    if (keys.cardinality() <= SHORTEST) {
      return;
    }
    final byte[] list = stored(keys);
    assertEquals(keys, read(list, list.length));
    assertEquals(keys.cardinality(), PackedGaps.count(list, 0));
    final int packed = lengthOfPackedGaps(keys);
    final int bitmap = 3 + (keys.length() + 7) / 8;
    assertEquals(Math.min(packed, bitmap), list.length);
    assertEquals(packed > bitmap
        ? 2
        : 1, list[0]);
    for (int key = 0; key < ORDINALS; key++) {
      if (keys.get(key) != PackedGaps.contains(list, 0, list.length, key)) {
        throw new AssertionError("ordinal " + key);
      }
    }
    PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]);
    PackedGaps.requireDirectory(list, 0, list.length);
  }

  @Property(tries = 250)
  @Label("FMT-290: every state of a history of changes, with returns to earlier states")
  void histories(@ForAll("shapes") final Shape shape, @ForAll final long seed,
      @ForAll @IntRange(min = 1, max = PackedGaps.MAX_CHANGES) final int mostChanges) {
    final Random random = new Random(seed);
    BitSet keys = shape.keys();
    if (keys.cardinality() <= SHORTEST) {
      return;
    }
    byte[] list = stored(keys);
    final BitSet firstKeys = (BitSet) keys.clone();
    final byte[] firstList = list.clone();
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    for (int step = 0; step < 25; step++) {
      if (random.nextInt(8) == 0) {
        keys = (BitSet) firstKeys.clone();
        list = firstList.clone();
      }
      final BitSet changedKeys = new BitSet(ORDINALS);
      final int near = random.nextInt(ORDINALS);
      final int spread = 1 + random.nextInt(random.nextBoolean()
          ? 300
          : ORDINALS);
      final int changes = 1 + random.nextInt(mostChanges);
      for (int i = 0; i < changes; i++) {
        changedKeys.set((near + random.nextInt(spread)) % ORDINALS);
      }
      final int percentRemoved = random.nextInt(4) * 33;
      final char[] changed = new char[changedKeys.cardinality()];
      final boolean[] removals = new boolean[changed.length];
      final BitSet after = (BitSet) keys.clone();
      int next = 0;
      for (int key = changedKeys.nextSetBit(0); key >= 0; key = changedKeys.nextSetBit(key + 1)) {
        changed[next] = (char) key;
        removals[next] = random.nextInt(100) < percentRemoved;
        after.set(key, !removals[next]);
        next++;
      }
      final byte[] unchanged = list.clone();
      final int length = PackedGaps.change(list, 0, list.length, changed, removals, next, target,
          new char[PackedGaps.SCRATCH_LENGTH], SHORTEST);
      assertTrue(Arrays.equals(unchanged, list), "the old list stays as it is");
      if (after.cardinality() <= SHORTEST) {
        assertEquals(-1, length);
        return;
      }
      assertTrue(length <= 3 + (after.length() + 7) / 8 || target[0] == PackedGaps.GAPS_FORMAT);
      assertTrue(length <= PackedGaps.MAX_LENGTH);
      assertEquals(after, read(target, length));
      if (target[0] == PackedGaps.BITMAP_FORMAT) {
        // Blocks that are not full have more heads, which may make a list longer than the bitmap. The next change packs it
        // again. A few wide gaps do the same to a list that was packed anew.
        assertTrue(after.cardinality() >= length - 3 || list[0] == PackedGaps.GAPS_FORMAT
            || stored(after)[0] == PackedGaps.BITMAP_FORMAT, "a bitmap of few ordinals");
      } else {
        assertBlocksAreFilled(target);
        assertUnusedBitsAreZero(target, length);
      }
      keys = after;
      list = Arrays.copyOf(target, length);
    }
  }

  private static void assertUnusedBitsAreZero(final byte[] list, final int length) {
    final int directory = list[7] & 0xFF | (list[8] & 0xFF) << 8;
    for (int entry = 0; entry < directory; entry += 4) {
      final int block = 5 + (list[7 + entry] & 0xFF | (list[8 + entry] & 0xFF) << 8);
      final int end = entry + 4 == directory
          ? length
          : 5 + (list[11 + entry] & 0xFF | (list[12 + entry] & 0xFF) << 8);
      final int used = (list[block] & 0xFF) * list[block + 1] & 7;
      assertTrue(used == 0 || (list[end - 1] & 0xFF) >>> used == 0, "unused bits of block " + entry / 4);
    }
  }

  /** A block as the text of FMT-290 describes it, packed bit by bit with a given least gap and width. */
  private static byte[] block(final int[] keys, final int least, final int width) {
    final ByteArrayOutputStream block = new ByteArrayOutputStream();
    block.write(keys.length - 1);
    block.write(width);
    int rest = least;
    for (; rest > 127; rest >>>= 7) {
      block.write(rest & 127 | 128);
    }
    block.write(rest);
    final BitSet bits = new BitSet();
    for (int gap = 1; gap < keys.length; gap++) {
      for (int bit = 0; bit < width; bit++) {
        bits.set((gap - 1) * width + bit, (keys[gap] - keys[gap - 1] - least >> bit & 1) == 1);
      }
    }
    block.writeBytes(Arrays.copyOf(bits.toByteArray(), ((keys.length - 1) * width + 7) / 8));
    return block.toByteArray();
  }

  @Property(tries = 1_500)
  @Label("FMT-290: one change keeps the least gap and the width of its block where its gaps fit and need them but for one bit, and packs the block again elsewhere")
  void oneChangeOfABlock(@ForAll @IntRange(min = 65, max = 255) final int count,
      @ForAll @IntRange(min = 0, max = 15) final int widthOfNumbers, @ForAll @IntRange(min = 1, max = 200) final int least,
      @ForAll final long seed) {
    final Random random = new Random(seed);
    final int greatest = Math.min(least + (1 << widthOfNumbers) - 1, 40_000);
    final int[] keys = new int[count];
    keys[0] = 1 + random.nextInt(50);
    int size = 1;
    for (; size < count; size++) {
      // Most gaps are small, so that wide ones fit in as well.
      final int gap = random.nextInt(40) == 0
          ? random.nextInt(least, greatest + 1)
          : random.nextInt(least, Math.min(greatest, least + 90) + 1);
      if (keys[size - 1] + gap >= ORDINALS - 1) {
        break;
      }
      keys[size] = keys[size - 1] + gap;
    }
    if (size <= SHORTEST + 1) {
      return;
    }
    final int[] old = Arrays.copyOf(keys, size);
    // A reader takes a block whose least gap is lower and whose width is greater than they have to be.
    final int storedLeast = Math.max(1, gaps(old).min().getAsInt() - Math.max(0, random.nextInt(6) - 3));
    final int storedWidth = Math.min(16, widthFor(old, storedLeast) + Math.max(0, random.nextInt(5) - 3));
    final byte[] stored = block(old, storedLeast, storedWidth);
    final byte[] list = list(old, stored);

    final boolean remove = random.nextBoolean();
    final int key = switch (random.nextInt(4)) {
      case 0 -> old[random.nextInt(size)];
      case 1 -> Math.min(ORDINALS - 1, old[size - 1] + random.nextInt(2 * greatest));
      default -> random.nextInt(old[size - 1] + 1);
    };
    final BitSet after = new BitSet(ORDINALS);
    Arrays.stream(old).forEach(after::set);
    after.set(key, !remove);
    final int[] changed = after.stream().toArray();

    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    Arrays.fill(target, (byte) 0xA5);
    final int length = PackedGaps.change(list, 0, list.length, new char[] {(char) key}, new boolean[] {remove}, 1, target,
        new char[PackedGaps.SCRATCH_LENGTH], SHORTEST);

    final Block before = new Block(new TreeSet<>(asList(old)), storedLeast, storedWidth);
    final TreeSet<Integer> left = new TreeSet<>(asList(changed));
    final Block now = before.fits(left) && before.isTightFor(left)
        ? new Block(left, storedLeast, storedWidth)
        : Block.packed(left);
    final byte[] packed = list(changed, now.bytes());
    final byte[] bits = after.toByteArray();
    final byte[] expected = packed.length <= 3 + bits.length
        ? packed
        : ByteBuffer.allocate(3 + bits.length)
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .put((byte) 2)
                    .putShort((short) (changed.length - 1))
                    .put(bits)
                    .array();
    assertArrayEquals(expected, Arrays.copyOf(target, length));
  }

  /**
   * An update of a value takes its key out of a list and puts it back. The list must not grow by that for good: not at
   * all where its gaps are equal, as in the list of a field that every record has, and by one bit for a gap elsewhere.
   */
  @Property(tries = 500)
  @Label("FMT-290: ordinals that are removed and added again leave each block tight, and a list of equal gaps as it was")
  void ordinalsThatComeBackLeaveTheListShort(@ForAll("shapes") final Shape shape, @ForAll final boolean equalGaps,
      @ForAll @IntRange(min = 1, max = 40) final int equalGap, @ForAll final long seed) {
    final BitSet keys;
    if (equalGaps) {
      keys = new BitSet(ORDINALS);
      for (int key = 0; key < Math.min(ORDINALS, 2_000 * equalGap); key += equalGap) {
        keys.set(key);
      }
    } else {
      keys = shape.keys();
    }
    if (keys.cardinality() <= SHORTEST + 1) {
      return;
    }
    final int[] all = keys.stream().toArray();
    final Random random = new Random(seed);
    final byte[] first = stored(keys);
    if (first[0] != PackedGaps.GAPS_FORMAT) {
      return;
    }
    byte[] list = first;
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    for (int round = 0; round < 40; round++) {
      // The first ordinal of a block stays, so that the blocks keep their ends.
      final int place = random.nextInt(all.length);
      final char[] key = {(char) all[place % 128 == 0
          ? place + 1 == all.length
              ? 1
              : place + 1
          : place]};
      for (final boolean remove : new boolean[] {true, false}) {
        final int length = PackedGaps.change(list, 0, list.length, key, new boolean[] {remove}, 1, target,
            new char[PackedGaps.SCRATCH_LENGTH], SHORTEST);
        list = Arrays.copyOf(target, length);
        if (list[0] != PackedGaps.GAPS_FORMAT) {
          return;
        }
      }
      assertEquals(keys, read(list, list.length));
      if (equalGaps) {
        assertArrayEquals(first, list);
      }
      assertTrue(list.length <= first.length + (all.length + 127) / 128 * 18, "one bit for a gap, and two bytes");
    }
  }

  /** A block of the model: its ordinals, and the least gap and the width that it is stored with. */
  private record Block(TreeSet<Integer> keys, int least, int width) {
    static Block packed(final Collection<Integer> keys) {
      final int[] all = array(keys);
      if (all.length == 1) {
        return new Block(new TreeSet<>(keys), 0, 0);
      }
      final int least = gaps(all).min().getAsInt();
      return new Block(new TreeSet<>(keys), least, widthFor(all, least));
    }

    /** As another writer may store it. */
    Block looser(final Random random) {
      if (keys.size() == 1) {
        return this;
      }
      final int lower = Math.max(1, least - Math.max(0, random.nextInt(6) - 3));
      return new Block(keys, lower, Math.min(16, widthFor(array(keys), lower) + random.nextInt(3)));
    }

    boolean fits(final TreeSet<Integer> others) {
      return width > 0 && !others.isEmpty() && others.first().equals(keys.first()) && gaps(array(others)).allMatch(
          gap -> gap >= least && gap - least < 1 << width);
    }

    /** The least gap is there, and the width is at most one bit too many, but not 1 where 0 is enough. */
    boolean isTightFor(final TreeSet<Integer> others) {
      final int[] all = array(others);
      return all.length > 1 && gaps(all).min().getAsInt() == least
          && widthFor(all, least) >= Math.max(1, width - 1);
    }

    byte[] bytes() {
      return block(array(keys), least, width);
    }
  }

  private static List<Integer> asList(final int[] keys) {
    return Arrays.stream(keys).boxed().toList();
  }

  private static int[] array(final Collection<Integer> keys) {
    return keys.stream().mapToInt(Integer::intValue).toArray();
  }

  /** The bytes of a list of blocks, or of the bitmap where that is shorter. */
  private static byte[] list(final List<Block> blocks) {
    final BitSet all = new BitSet(ORDINALS);
    int length = 5;
    for (final Block block : blocks) {
      block.keys().forEach(all::set);
      length += 4 + block.bytes().length;
    }
    final byte[] bits = all.toByteArray();
    final boolean bitmap = length > 3 + bits.length;
    final ByteBuffer list = ByteBuffer.allocate(bitmap
        ? 3 + bits.length
        : length).order(ByteOrder.LITTLE_ENDIAN);
    list.put((byte) (bitmap
        ? 2
        : 1)).putShort((short) (all.cardinality() - 1));
    if (bitmap) {
      return list.put(bits).array();
    }
    list.putShort((short) (all.length() - 1));
    int distance = 4 * blocks.size();
    for (final Block block : blocks) {
      list.putShort(block.keys().first().shortValue()).putShort((short) distance);
      distance += block.bytes().length;
    }
    blocks.forEach(block -> list.put(block.bytes()));
    return list.array();
  }

  /** What FMT-290 says of the writer of 1.0. */
  private static List<Block> changed(final List<Block> blocks, final TreeMap<Integer, Boolean> changes) {
    final List<Block> after = new ArrayList<>();
    final TreeSet<Integer> held = new TreeSet<>();
    for (int i = 0; i < blocks.size(); i++) {
      final Block block = blocks.get(i);
      final boolean last = i + 1 == blocks.size();
      final var here = changes.subMap(i == 0
          ? 0
          : block.keys().first(), last
              ? ORDINALS
              : blocks.get(i + 1).keys().first());
      if (here.isEmpty() && held.isEmpty()) {
        after.add(block);
        continue;
      }
      final TreeSet<Integer> keys = new TreeSet<>(block.keys());
      boolean kept = held.isEmpty();
      for (final var change : here.entrySet()) {
        if (change.getValue()) {
          keys.remove(change.getKey());
        } else {
          keys.add(change.getKey());
        }
        kept &= block.fits(keys);
      }
      if (kept && keys.size() <= 256 && (keys.size() >= 64 || last) && block.isTightFor(keys)) {
        after.add(new Block(keys, block.least(), block.width()));
        continue;
      }
      held.addAll(keys);
      if (held.size() < 64 && !last) {
        continue;
      }
      while (!held.isEmpty()) {
        final List<Integer> next = held.stream().limit(held.size() > 256
            ? 128
            : 256).toList();
        after.add(Block.packed(next));
        held.removeAll(next);
      }
    }
    return after;
  }

  @Property(tries = 3_000)
  @Label("FMT-290: changes of blocks of any size keep, pack, join and cut them as the text says, byte for byte")
  void changesOfBlocksOfAnySize(@ForAll @IntRange(min = 1, max = 6) final int count,
      @ForAll @IntRange(min = 1, max = 300) final int greatestGap,
      @ForAll @IntRange(min = 1, max = PackedGaps.MAX_CHANGES) final int mostChanges, @ForAll final long seed) {
    final Random random = new Random(seed);
    final List<Block> blocks = new ArrayList<>();
    int key = random.nextInt(3) * random.nextInt(50);
    for (int i = 0; i < count; i++) {
      final int size = new int[] {1, 2, 63, 64, 65, 66, 127, 128, 129, 254, 255, 256}[random.nextInt(12)];
      final int gap = 1 + random.nextInt(greatestGap);
      final TreeSet<Integer> keys = new TreeSet<>();
      for (int j = 0; j < size && key < ORDINALS; j++, key += 1 + random.nextInt(gap)) {
        keys.add(key);
      }
      if (!keys.isEmpty()) {
        final Block block = Block.packed(keys);
        blocks.add(random.nextBoolean()
            ? block
            : block.looser(random));
      }
    }
    final TreeMap<Integer, Boolean> changes = new TreeMap<>();
    final int greatest = blocks.getLast().keys().last();
    final Block near = blocks.get(random.nextInt(blocks.size()));
    final boolean inOne = random.nextBoolean();
    final int percentRemoved = random.nextInt(5) * 25;
    for (int i = 1 + random.nextInt(mostChanges); i > 0; i--) {
      final int any = inOne
          ? near.keys().first() + random.nextInt(near.keys().last() - near.keys().first() + 2)
          : random.nextInt(greatest + 20);
      final boolean remove = random.nextInt(100) < percentRemoved;
      final Block of = inOne
          ? near
          : blocks.get(random.nextInt(blocks.size()));
      final Integer present = of.keys().ceiling(any);
      changes.put(Math.min(ORDINALS - 1, remove && present != null && random.nextInt(10) > 0
          ? present
          : any), remove);
    }
    final byte[] list = list(blocks);
    if (list[0] != PackedGaps.GAPS_FORMAT) {
      return;
    }
    final char[] changedKeys = new char[changes.size()];
    final boolean[] removals = new boolean[changes.size()];
    int next = 0;
    for (final var change : changes.entrySet()) {
      changedKeys[next] = (char) (int) change.getKey();
      removals[next++] = change.getValue();
    }
    final List<Block> expected = changed(blocks, changes);
    final int keys = expected.stream().mapToInt(block -> block.keys().size()).sum();
    final int shortest = random.nextInt(4) == 0
        ? Math.max(0, keys - random.nextInt(2))
        : 0;
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    Arrays.fill(target, (byte) 0xA5);
    final int length =
        PackedGaps.change(list, 0, list.length, changedKeys, removals, next, target, new char[PackedGaps.SCRATCH_LENGTH], shortest);
    if (keys <= shortest) {
      assertEquals(-1, length);
    } else {
      assertArrayEquals(list(expected), Arrays.copyOf(target, length));
    }
  }

  private static IntStream gaps(final int[] keys) {
    return IntStream.range(1, keys.length).map(key -> keys[key] - keys[key - 1]);
  }

  private static int widthFor(final int[] keys, final int least) {
    return 32 - Integer.numberOfLeadingZeros(gaps(keys).max().getAsInt() - least);
  }

  /** A list of one block. */
  private static byte[] list(final int[] keys, final byte[] block) {
    return ByteBuffer.allocate(9 + block.length)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put((byte) 1)
                     .putShort((short) (keys.length - 1))
                     .putShort((short) keys[keys.length - 1])
                     .putShort((short) keys[0])
                     .putShort((short) 4)
                     .put(block)
                     .array();
  }

  /** No block but the last has less than 64 ordinals, so that small changes cannot fill a list with heads of blocks. */
  private static void assertBlocksAreFilled(final byte[] list) {
    final int directory = list[7] & 0xFF | (list[8] & 0xFF) << 8;
    for (int entry = 0; entry < directory - 4; entry += 4) {
      final int distance = list[7 + entry] & 0xFF | (list[8 + entry] & 0xFF) << 8;
      assertTrue((list[5 + distance] & 0xFF) + 1 >= 64, "block " + entry / 4);
    }
  }

  @Property(tries = 300)
  @Label("FMT-290: a changed bit is refused or read as one well-formed list, and never ends in another error")
  void damageIsRefusedOrWellFormed(@ForAll("shapes") final Shape shape, @ForAll final long seed) {
    final BitSet keys = shape.keys();
    if (keys.cardinality() <= SHORTEST) {
      return;
    }
    final byte[] list = stored(keys);
    final Random random = new Random(seed);
    for (int i = 0; i < 40; i++) {
      final byte[] damaged = list.clone();
      final int at = random.nextInt(random.nextBoolean()
          ? Math.min(40, list.length)
          : list.length);
      damaged[at] ^= (byte) (1 << random.nextInt(8));
      final char[] all = new char[ORDINALS];
      int count = -1;
      try {
        count = PackedGaps.read(damaged, 0, damaged.length, all, 0);
      } catch (final IllegalArgumentException refused) {
        final char[] scratch = new char[PackedGaps.MAX_BLOCK];
        assertThrows(IllegalArgumentException.class,
            () -> PackedGaps.requireWhole(damaged, 0, damaged.length, scratch));
      }
      for (int key = 1; key < count; key++) {
        assertTrue(all[key - 1] < all[key], "ordinals ascend");
      }
      if (damaged[0] == PackedGaps.BITMAP_FORMAT && count >= 0) {
        assertFalse(at > 2, "a bit more or less is another number of bits");
      }
      try {
        PackedGaps.contains(damaged, 0, damaged.length, random.nextInt(ORDINALS));
      } catch (final IllegalArgumentException refused) {
        // A test refuses by name too, and reads no byte outside of the list.
      }
    }
  }
}
