package io.sirix.budget;

import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.PageUtils;
import io.sirix.page.SerializationType;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Writing the reference block of a parent page allocates nothing: the writer folds its children
 * into one {@code long} and streams them, whatever their number and the length of their fragment
 * lists.
 */
@Isolated
@Verifies("FMT-228")
final class ReferenceBlockWriteAllocationBudgetTest {

  private static final int CHILDREN = 96;

  private static final int WRITES = 512;

  @Test
  void writingTheReferenceBlockOfAParentAllocatesNothing() throws Exception {
    final PageReference[] slots = new PageReference[Constants.INP_REFERENCE_COUNT];
    final List<PageReference> present = new ArrayList<>(CHILDREN);
    final BitSet bitmap = new BitSet(Constants.INP_REFERENCE_COUNT);
    for (int child = 0; child < CHILDREN; child++) {
      final PageReference reference = new PageReference();
      // A frame offset, a key that is none, and a reference without a key.
      reference.setKey(child % 17 == 0
          ? Constants.NULL_ID_LONG
          : child % 13 == 0
              ? 4_096L * child + 3
              : 4_096L * (child + 1));
      if (child % 5 != 0) {
        reference.setHash(0x9E3779B97F4A7C15L * (child + 1));
      }
      for (int fragment = 1; fragment <= child % 4; fragment++) {
        reference.addPageFragment(new PageFragmentKeyImpl(40 - fragment, 4_096L * (child + 1) - 512L * fragment));
      }
      slots[child * 10] = reference;
      bitmap.set(child * 10);
      present.add(reference);
    }

    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1 << 16)) {
      SerializationType.DATA.serializeFullReferencesPage(sink, slots);
      final long fullBytes = sink.writePosition();
      sink.clear();
      SerializationType.DATA.serializeBitmapReferencesPage(sink, present, bitmap);
      assertEquals(fullBytes, sink.writePosition(), "both bodies store the same bytes for the same children");

      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "write of the reference block of a full and a bitmap body", WRITES, 3, new ZeroAllocationBudget.Workload() {
            @Override
            public void prepare(final int operations) {
              sink.clear();
            }

            @Override
            public long run(final int operations, final int plantedObjects) {
              long bytes = 0;
              for (int write = 0; write < operations; write++) {
                sink.clear();
                SerializationType.DATA.serializeFullReferencesPage(sink, slots);
                bytes += sink.writePosition();
                sink.clear();
                SerializationType.DATA.serializeBitmapReferencesPage(sink, present, bitmap);
                bytes += sink.writePosition();
                if (write < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return bytes;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals(2L * fullBytes * operations, result, "every write of the window must run");
            }
          });
      assertEquals(6, windows.bytes().length);
    }
  }

  /**
   * A page in memory holds an entry for each older fragment. Its checksum stands in the fragment that
   * follows it, not here.
   */
  @Test
  @Verifies("FMT-249")
  void theEntryOfAFragmentHoldsNoChecksum() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    // Its header, a revision and a key.
    assertEquals(24L * 2 * WRITES, bytesOfEntries(2 * WRITES) - bytesOfEntries(WRITES));
  }

  /** A parent that is read has one list for a child with older fragments, made in its final size. */
  @Test
  @Verifies("FMT-228")
  void theFragmentsOfAChildAreReadIntoOneListOfTheirNumber() throws Exception {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final long without = bytesOfReads(indexParent(0));
    for (final int older : new int[] {1, 2, 7, 255}) {
      // For each: the entry, a header, a revision and a key, and its place in the array of the list.
      final long entries = 24L * older;
      final long list = 24 + (16 + 4L * older + 7 & -8);
      assertEquals(WRITES * (entries + list), bytesOfReads(indexParent(older)) - without, older + " older fragments");
    }
  }

  @Test
  @Verifies("FMT-228")
  void namingTheResourceOfTheChildrenOfAnIndexParentAllocatesNothing() throws Exception {
    final HOTIndirectPage parent = indexParent(2);
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "identifiers of the children of an index parent",
        WRITES, 3, (operations, plantedObjects) -> {
          for (int i = 0; i < operations; i++) {
            PageUtils.fixupPageReferenceIds(parent, i, 2L * i);
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return operations;
        });
    PageUtils.fixupPageReferenceIds(parent, 5, 6);
    for (int child = 0; child < parent.getNumChildren(); child++) {
      assertEquals(5, parent.getChildReference(child).getDatabaseId());
      assertEquals(6, parent.getChildReference(child).getResourceId());
    }
  }

  /** A parent of an index whose left child has {@code older} older fragments. */
  private static HOTIndirectPage indexParent(final int older) {
    final PageReference left = new PageReference().setKey(8L * 1_000);
    for (int i = 1; i <= older; i++) {
      left.addPageFragment(new PageFragmentKeyImpl(1_000 - i, 8L * (1_000 - i)));
    }
    return HOTIndirectPage.createBiNode(11L, 5, 3, left, new PageReference().setKey(8L * 2_000));
  }

  private static long bytesOfReads(final HOTIndirectPage parent) throws IOException {
    final ResourceConfiguration configuration = new ResourceConfiguration.Builder("budget").build();
    final PagePersister persister = new PagePersister();
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    persister.serializePage(configuration, sink, parent, SerializationType.DATA);
    final byte[] image = sink.toByteArray();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < 6; window++) {
      final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int i = 0; i < WRITES; i++) {
        persister.deserializePage(configuration, new ByteArrayBytesIn(image), SerializationType.DATA);
      }
      least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    return least;
  }

  /** The least of some windows that make {@code pairs} entries of both kinds. */
  private static long bytesOfEntries(final int pairs) {
    final PageReference newest = new PageReference();
    newest.setKey(4_096L);
    newest.setHash(7L);
    final PageFragmentKeyImpl[] entries = new PageFragmentKeyImpl[2 * pairs];
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < 4; window++) {
      final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int i = 0; i < pairs; i++) {
        entries[2 * i] = new PageFragmentKeyImpl(3, 8L * i);
        entries[2 * i + 1] = PageFragmentKeyImpl.ofNewest(4, newest);
      }
      least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    final PageFragmentKeyImpl entry = entries[1];
    assertEquals(new PageFragmentKeyImpl(4, 4_096L), entry);
    return least;
  }
}
