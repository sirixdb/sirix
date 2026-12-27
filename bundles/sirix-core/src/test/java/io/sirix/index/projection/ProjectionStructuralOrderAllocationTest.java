/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import com.sun.management.ThreadMXBean;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Verifies("FMT-310")
final class ProjectionStructuralOrderAllocationTest {

  /** Move the same record back and forth. Its two neighbours never need new labels. */
  @Test
  void movingAndEncodingAllocatesOnlyTheStoredSlotAndReturnedBytes() throws Throwable {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    bean.setThreadAllocatedMemoryEnabled(true);
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final ImmutableNode root = node(0, -1, -1, -1);
    final ImmutableNode array = node(1, 0, -1, -1);
    final ImmutableNode[] end = {root, array, node(2, 1, -1, 3), node(3, 1, 2, 4), node(4, 1, 3, -1)};
    final ImmutableNode[] middle = {root, array, node(2, 1, -1, 4), node(3, 1, 4, -1), node(4, 1, 2, 3)};
    final LongFunction<ImmutableNode> atEnd = key -> end[(int) key];
    final LongFunction<ImmutableNode> between = key -> middle[(int) key];
    final SirixDeweyID left = directory.fullLabel(2, atEnd, sealed);
    final SirixDeweyID right = directory.fullLabel(3, atEnd, sealed);
    // Resolve once to keep the fail-before overlay compilable against the original API.
    final MethodHandle encode =
        MethodHandles.lookup()
                     .findVirtual(ProjectionStructuralOrderDirectory.Accessor.class, "fullLabelBytes",
                         MethodType.methodType(byte[].class, long.class, LongFunction.class,
                             ProjectionStructuralOrderDirectory.RelabelSink.class));
    final byte[][] labels = new byte[4096][];
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < labels.length; index++) {
        final LongFunction<ImmutableNode> lookup = (index & 1) == 0
            ? between
            : atEnd;
        directory.relabelDisplaced(4, lookup, sealed);
        labels[index] = (byte[]) encode.invokeExact(directory, 4L, lookup, sealed);
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    // Two short byte arrays per placement. Include space for uncompressed references.
    assertTrue(bytes <= 64L * labels.length + 8192L, "moving and encoding allocated " + bytes + " bytes");
    for (int index = 0; index < labels.length; index++) {
      final SirixDeweyID label = new SirixDeweyID(labels[index]);
      assertTrue(left.compareTo(label) < 0);
      assertTrue((index & 1) == 0
          ? label.compareTo(right) < 0
          : label.compareTo(right) > 0);
    }
  }

  /** FMT-404. Reusing the decoder cannot make stale bits part of the next slot's label. */
  @Test
  void decodingAlternatingSlotLengthsRequiresTheCanonicalOddLastForm() throws ReflectiveOperationException {
    final var constructor = ProjectionStructuralOrderDirectory.Accessor.class.getDeclaredConstructor(
        ProjectionStructuralOrderDirectory.SlotStore.class);
    constructor.setAccessible(true);
    final TestStore store = new TestStore();
    final var directory = constructor.newInstance(store);
    final int[] longLabel = new int[24];
    Arrays.fill(longLabel, Integer.MAX_VALUE - 1);
    longLabel[0] = 1;
    longLabel[23] = Integer.MAX_VALUE - 2;
    final int[] shortLabel = {1, 270549120, 3};
    for (final int[] expected : new int[][] {longLabel, shortLabel, longLabel, shortLabel}) {
      store.set(expected);
      assertArrayEquals(expected, directory.localLabel(0).getDivisionValues());
    }
    store.slot[store.slot.length - 1] |= 1;
    assertThrows(IllegalStateException.class, () -> directory.localLabel(0), "nonzero padding");
    for (final int[] invalid : new int[][] {{1, 1}, {1, 2}, {1, 3, 2}, {1, 3, 5}}) {
      store.set(invalid);
      assertThrows(IllegalStateException.class, () -> directory.localLabel(0));
    }
    for (final byte[] invalid : new byte[][] {{1}, {2, 4}, {1, 4, 0}, {1, 0}}) {
      store.slot = invalid;
      assertThrows(IllegalStateException.class, () -> directory.localLabel(0));
    }
  }

  private static final class TestStore implements ProjectionStructuralOrderDirectory.SlotStore {
    private byte[] slot;

    void set(final int[] divisions) {
      final byte[] payload = new SirixDeweyID(divisions).toBytes();
      slot = new byte[1 + payload.length];
      slot[0] = 1;
      System.arraycopy(payload, 0, slot, 1, payload.length);
    }

    @Override
    public byte[] get(final long key) {
      return slot;
    }

    @Override
    public void put(final long key, final byte[] value) {
      throw new AssertionError("read rewrote a slot");
    }

    @Override
    public void tombstone(final long key) {
      throw new AssertionError("read deleted a slot");
    }
  }

  private static ImmutableNode node(final int key, final int parent, final int left, final int right) {
    return new ObjectNode(key, parent, 0, 0, right, left, -1, -1, 0L, 0L, 0L, LongHashFunction.xx3(), (byte[]) null);
  }
}
