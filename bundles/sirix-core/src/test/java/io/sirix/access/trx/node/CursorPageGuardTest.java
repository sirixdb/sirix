package io.sirix.access.trx.node;

import io.sirix.access.trx.node.CursorStore.Format;
import io.sirix.api.NodeCursor;
import io.sirix.cache.PageGuard;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114: a read-only cursor holds the page of its record once, whatever happens to the pages it
 * moves over, and a move that fails or throws leaves it where it was. JAPI-105: a key that no node
 * has is reported as such and moves nothing.
 */
final class CursorPageGuardTest {

  private static final int CHILDREN = 4_000;

  /** A key of the second record page and one of the third, far from the edges of their pages. */
  private static final long ON_A = CursorStore.PAGE_SPAN + 401;
  private static final long ON_B = 2 * CursorStore.PAGE_SPAN + 402;

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    return Stream.of(Format.values())
                 .flatMap(
                     format -> Stream.of(VersioningType.values()).map(versioning -> Arguments.of(format, versioning)));
  }

  /**
   * A store whose latest revision changed one leaf of page A and of page B, so both have a history.
   */
  private CursorStore store(final Format format, final VersioningType versioning) throws Exception {
    final CursorStore store = CursorStore.create(directory, format, versioning, CHILDREN);
    try (NodeCursor writer = store.writer()) {
      store.setText(writer, firstTextFrom(store, writer, ON_A + 100), "changed on A");
      store.setText(writer, firstTextFrom(store, writer, ON_B + 100), "changed on B");
      CursorStore.commit(writer);
    }
    return store;
  }

  private static long firstTextFrom(final CursorStore store, final NodeCursor cursor, final long from) {
    for (long key = from; key < from + 8; key++) {
      if (cursor.moveTo(key) && store.onTextLeaf(cursor)) {
        return key;
      }
    }
    throw new IllegalStateException("no text leaf from " + from);
  }

  private static List<Object> expected(final CursorStore store, final long key) throws Exception {
    try (NodeCursor reader = store.reader()) {
      assertTrue(reader.moveTo(key));
      return store.recordAt(reader);
    }
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aCursorHoldsThePageOfItsRecordOnceAndNoOther(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final KeyValueLeafPage a;
      final KeyValueLeafPage b;
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        a = store.pageOf(cursor, ON_A);
        b = store.pageOf(cursor, ON_B);
        assertEquals(1, a.getGuardCount(), "the page of the record is held once");
        assertEquals(0, b.getGuardCount());

        assertTrue(cursor.moveTo(ON_A + 1));
        assertEquals(1, a.getGuardCount(), "a move within the page takes no second guard");

        assertTrue(cursor.moveTo(ON_B));
        assertEquals(0, a.getGuardCount(), "the page the cursor left is given up");
        assertEquals(1, b.getGuardCount());
      }
      assertEquals(0, a.getGuardCount());
      assertEquals(0, b.getGuardCount(), "a closed cursor holds nothing");
    }
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aPageThatWentAwayBeforeTheMoveIsLookedUpAgain(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onB = expected(store, ON_B);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));

        final KeyValueLeafPage closed = store.pageOf(cursor, ON_B);
        closed.close();
        assertTrue(closed.isClosed(), "nobody held the page");
        assertTrue(cursor.moveTo(ON_B), "a closed page is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(0, closed.getGuardCount(), "the closed page was neither held nor released");

        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage orphaned = store.pageOf(cursor, ON_B);
        assertNotSame(closed, orphaned);
        orphaned.markOrphaned();
        assertTrue(cursor.moveTo(ON_B), "an orphaned page is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(0, orphaned.getGuardCount(), "the orphaned page was neither held nor released");
        assertNotSame(orphaned, store.pageOf(cursor, ON_B));

        assertTrue(cursor.moveTo(ON_A));
        store.evictEverything();
        assertTrue(cursor.moveTo(ON_B), "an empty cache is no reason to call the node absent");
        assertEquals(onB, store.recordAt(cursor));
        assertEquals(1, store.pageOf(cursor, ON_B).getGuardCount());
      }
    }
  }

  /**
   * Someone else may still hold an orphaned page: that holder's guard is not the cursor's to take.
   */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aPageAnotherHolderKeepsAliveLosesNoGuard(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onB = expected(store, ON_B);
      try (NodeCursor cursor = store.reader(); NodeCursor other = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        assertTrue(other.moveTo(ON_B));
        final KeyValueLeafPage shared = store.pageOf(cursor, ON_B);
        final int heldByOther = shared.getGuardCount();
        assertEquals(1, heldByOther);
        shared.retire();
        assertFalse(shared.isClosed(), "the other cursor holds it");

        assertTrue(cursor.moveTo(ON_B));
        assertEquals(onB, store.recordAt(cursor));
        assertTrue(cursor.moveTo(ON_A));
        assertEquals(heldByOther, shared.getGuardCount(), "the other cursor still holds its page");
        assertEquals(onB, store.recordAt(other));
        assertTrue(other.moveTo(ON_A));
        assertTrue(shared.isClosed(), "the last holder of an orphaned page closes it");
      }
    }
  }

  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aRecordStaysReadableWhileItsPageIsRetired(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final List<Object> onA = expected(store, ON_A);
      final List<Object> nextOnA = expected(store, ON_A + 1);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage page = store.pageOf(cursor, ON_A);
        store.evictEverything();
        page.retire();
        assertFalse(page.isClosed(), "the cursor holds the page");
        assertEquals(onA, store.recordAt(cursor));
        assertTrue(cursor.moveTo(ON_A + 1), "the page is still the page of its neighbours");
        assertEquals(nextOnA, store.recordAt(cursor));
        assertTrue(cursor.moveTo(ON_B));
        assertTrue(page.isClosed(), "nobody holds the retired page any more");
      }
    }
  }

  @Verifies("JAPI-105")
  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToAKeyWithoutANodeChangesNothing(final Format format, final VersioningType versioning) throws Exception {
    try (CursorStore store = store(format, versioning)) {
      final long removed;
      final long root;
      try (NodeCursor writer = store.writer()) {
        assertTrue(writer.moveTo(ON_B));
        while (writer.getParentKey() != 1) {
          assertTrue(writer.moveToParent());
        }
        removed = writer.getNodeKey();
        store.remove(writer);
        CursorStore.commit(writer);
        root = CursorStore.transaction(writer).getMaxNodeKey();
      }
      final long[] absent = {removed, root + 1, root + 20L * CursorStore.PAGE_SPAN, Long.MAX_VALUE,
          Fixed.NULL_NODE_KEY.getStandardProperty(), -77};
      final List<Object> onA = expected(store, ON_A);
      try (NodeCursor cursor = store.reader()) {
        assertTrue(cursor.moveTo(ON_A));
        final KeyValueLeafPage a = store.pageOf(cursor, ON_A);
        final KeyValueLeafPage b = store.pageOf(cursor, removed);
        for (final long key : absent) {
          assertFalse(cursor.moveTo(key), "no node has the key " + key);
          assertEquals(onA, store.recordAt(cursor));
          assertEquals(1, a.getGuardCount(), "still held once after " + key);
          assertEquals(0, b.getGuardCount(), "not held after " + key);
        }
        // From a record of the very page that has no such record.
        assertTrue(cursor.moveTo(removed + 4));
        final List<Object> nearby = store.recordAt(cursor);
        assertFalse(cursor.moveTo(removed));
        assertEquals(nearby, store.recordAt(cursor));
        assertEquals(1, b.getGuardCount());
      }
      try (NodeCursor writer = store.writer()) {
        assertTrue(writer.moveTo(ON_A));
        for (final long key : absent) {
          assertFalse(writer.moveTo(key));
          assertEquals(onA, store.recordAt(writer));
        }
      }
    }
  }

  /** How a stored record can be damaged so that a move to it has to fail. */
  private enum Damage {
    /** A kind no record has. */
    UNKNOWN_KIND,
    /** A record in its generic form that ends after its first byte but one. */
    RECORD_ENDS_EARLY
  }

  @Verifies("JAPI-105")
  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void aMoveToADamagedRecordThrowsAndChangesNothing(final Format format, final VersioningType versioning)
      throws Exception {
    try (CursorStore store = store(format, versioning)) {
      try (NodeCursor cursor = store.reader()) {
        for (final Damage damage : Damage.values()) {
          // Every target has the kind of the record the cursor stands on, so both use one view.
          final long from = sameKindAs(cursor, ON_B, ON_A);
          for (final long target : new long[] {ON_B, sameKindAs(cursor, from, from + 1)}) {
            assertTrue(cursor.moveTo(from));
            final List<Object> before = store.recordAt(cursor);
            final KeyValueLeafPage own = store.pageOf(cursor, from);
            final KeyValueLeafPage damaged = store.pageOf(cursor, target);
            final long entry = damage(damaged, target, damage);
            try {
              assertThrows(RuntimeException.class, () -> cursor.moveTo(target), damage + " at " + target);
              assertEquals(before, store.recordAt(cursor), damage + ": the cursor stands where it stood");
              assertEquals(1, own.getGuardCount(), damage + ": its page is held once");
              if (damaged != own) {
                assertEquals(0, damaged.getGuardCount(), damage + ": the damaged page is not held");
              }
            } finally {
              setEntry(damaged, target, entry);
            }
            assertTrue(cursor.moveTo(target), "the cursor still works");
            assertEquals(target, cursor.getNodeKey());
          }
        }
      }
    }
  }

  private static long sameKindAs(final NodeCursor cursor, final long key, final long from) {
    assertTrue(cursor.moveTo(key));
    final var kind = cursor.getKind();
    long candidate = from;
    while (!cursor.moveTo(candidate) || cursor.getKind() != kind) {
      candidate++;
    }
    return candidate;
  }

  /** Damage the directory entry of a record in the cached page and return the sound entry. */
  private static long damage(final KeyValueLeafPage page, final long nodeKey, final Damage damage) {
    final int slot = (int) (nodeKey % CursorStore.PAGE_SPAN);
    page.ensureAllChunks();
    final MemorySegment slottedPage = page.getSlottedPage();
    final long entry = PageLayout.getDirEntry(slottedPage, slot);
    final int heapOffset = PageLayout.dirEntryHeapOffset(entry);
    switch (damage) {
      case UNKNOWN_KIND ->
        PageLayout.setDirEntry(slottedPage, slot, heapOffset, PageLayout.dirEntryDataLength(entry), 0xFE);
      case RECORD_ENDS_EARLY -> PageLayout.setDirEntry(slottedPage, slot, heapOffset, 2, 0);
    }
    return entry;
  }

  private static void setEntry(final KeyValueLeafPage page, final long nodeKey, final long entry) {
    page.getSlottedPage()
        .set(ValueLayout.JAVA_LONG_UNALIGNED, PageLayout.dirEntryOffset((int) (nodeKey % CursorStore.PAGE_SPAN)),
            entry);
  }

  /**
   * Cursors move over random keys while another thread empties the caches and retires the pages the
   * cursors are about to use: every step between finding a page and holding it is hit at some time.
   */
  @Verifies("JAPI-114")
  @ParameterizedTest
  @MethodSource("stores")
  void cursorsReadTheirRecordsWhilePagesAreRetired(final Format format, final VersioningType versioning)
      throws Exception {
    final long unguardedBefore = PageGuard.getUnguardedReleaseCount();
    try (CursorStore store = store(format, versioning)) {
      final long[] keys = store.keys();
      final List<List<Object>> model = new ArrayList<>(keys.length);
      try (NodeCursor reader = store.reader()) {
        for (final long key : keys) {
          assertTrue(reader.moveTo(key));
          model.add(store.recordAt(reader));
        }
      }
      final AtomicBoolean done = new AtomicBoolean();
      try (var threads = Executors.newFixedThreadPool(3)) {
        final Future<Long> evictor = threads.submit(() -> {
          final SplittableRandom random = new SplittableRandom(7);
          long retired = 0;
          try (NodeCursor revision = store.reader()) {
            while (!done.get()) {
              if (random.nextInt(8) == 0) {
                store.evictEverything();
              } else {
                store.pageOf(revision, keys[random.nextInt(keys.length)]).retire();
              }
              retired++;
            }
          }
          return retired;
        });
        final List<Future<?>> cursors = new ArrayList<>();
        for (int thread = 0; thread < 2; thread++) {
          final int seed = thread;
          cursors.add(threads.submit(() -> {
            final SplittableRandom random = new SplittableRandom(seed);
            try (NodeCursor cursor = store.reader()) {
              for (int move = 0; move < 6_000; move++) {
                final int target = random.nextInt(keys.length);
                assertTrue(cursor.moveTo(keys[target]), "every key of the model has a node");
                assertEquals(model.get(target), store.recordAt(cursor));
              }
            }
            return null;
          }));
        }
        try {
          for (final Future<?> cursor : cursors) {
            cursor.get();
          }
        } catch (final ExecutionException failure) {
          throw new AssertionError(failure.getCause());
        } finally {
          done.set(true);
        }
        assertTrue(evictor.get() > 0, "pages were retired while the cursors moved");
      }
      try (NodeCursor reader = store.reader()) {
        // The reader itself stands on the document root and holds the first page.
        for (long key = CursorStore.PAGE_SPAN; key < keys[keys.length - 1]; key += CursorStore.PAGE_SPAN) {
          assertEquals(0, store.pageOf(reader, key).getGuardCount(), "no guard is left on the page of " + key);
        }
      }
    }
    assertEquals(unguardedBefore, PageGuard.getUnguardedReleaseCount(), "nobody released a guard it did not hold");
  }
}
