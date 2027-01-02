/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import com.sun.management.ThreadMXBean;
import io.sirix.index.projection.ProjectionOrderLabelTest.Siblings;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * FMT-310: the bytes that labelling a run of siblings allocates. A static mock of the label encoder
 * in another class makes every later call of it allocate, so this class runs in a clean JVM.
 */
@Verifies("FMT-310")
final class ProjectionOrderLabelAllocationTest {

  /** FMT-310 clause 6. Keep occupied slots on the other half so the heap store never resizes. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void placingARunAllocatesOnlyItsSlotsAndReadingItOnlyItsResults(final boolean append) {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    bean.setThreadAllocatedMemoryEnabled(true);
    final int count = 4096;
    final Siblings siblings = new Siblings(2 * count);
    final ImmutableNode[] nodes = new ImmutableNode[2 * count + Siblings.FIRST_RECORD];
    final LongFunction<ImmutableNode> lookup = key -> nodes[(int) key];
    long previous = Siblings.NONE;
    for (int index = 0; index < 2 * count; index++) {
      previous = siblings.insertAfter(previous);
    }
    for (int index = 0; index < nodes.length; index++) {
      nodes[index] = siblings.node(index);
    }
    final var directory = siblings.directory;
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final int first = append
        ? Siblings.FIRST_RECORD + count
        : Siblings.FIRST_RECORD;
    final SirixDeweyID[] labels = new SirixDeweyID[count];
    directory.fullLabel(first, lookup, sealed);
    long placed = 0L;
    long read = 0L;
    for (int pass = 0; pass < 6; pass++) {
      for (int index = 0; index < count; index++) {
        directory.remove(first + index);
      }
      final long start = bean.getCurrentThreadAllocatedBytes();
      directory.fullLabel(first, lookup, sealed);
      final long minted = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < count; index++) {
        labels[index] = directory.fullLabel(first + index, lookup, sealed);
      }
      read = bean.getCurrentThreadAllocatedBytes() - minted;
      placed = minted - start;
    }
    for (int index = 1; index < count; index++) {
      assertTrue(labels[index - 1].compareTo(labels[index]) < 0);
      assertEquals(labels[index], new SirixDeweyID(labels[index].toBytes()));
    }
    // A short slot fits in 24 bytes. A returned ID owns four divisions and its encoded payload.
    // Allow uncompressed references and fixed JVM bookkeeping, but no extra temporary per sibling.
    final String detail = "bytes for " + count + " siblings: placed=" + placed + ", read=" + read;
    assertTrue(placed <= 32L * count + 8192L, detail);
    assertTrue(read <= 104L * count + 8192L, detail);
  }
}
