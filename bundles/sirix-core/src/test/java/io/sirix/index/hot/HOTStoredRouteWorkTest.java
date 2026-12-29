/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.api.StorageEngineWriter;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.times;

/**
 * TXN-313, decide before copying: what the first put of a transaction does on the stored pages
 * before it copies them. The decision is made on the stored page and the change on the copy, and
 * neither may repeat the work of the other. Counted in calls, never in time.
 */
@Verifies("TXN-313")
final class HOTStoredRouteWorkTest {

  private static final long FIRST = 5L << 20;
  private static final int KEYS = 64 * 512;
  /** A key of the trie, so that the put adds a posting to an entry which exists. */
  private static final long PRESENT = FIRST + 2 * 600;
  /** A key between two others, so that the put adds an entry. */
  private static final long ABSENT = PRESENT + 1;

  @TempDir
  Path temporaryDirectory;

  /** Two levels of nodes over leaves; every second key is free. */
  private HOTIndexHistory stored(final HOTIndexKind kind, final VersioningType versioning) {
    final HOTIndexHistory history = new HOTIndexHistory(temporaryDirectory.resolve("database"), kind, versioning, 3);
    history.load(LongStream.range(0, KEYS).map(index -> FIRST + 2 * index).boxed().toList(), 1);
    history.commit();
    history.reopen();
    return history;
  }

  /**
   * A copied node hands on the pages of the inner nodes below it, so that none is read twice. The
   * children of a node above leaves are no inner nodes: a put that goes into one leaf leaves the
   * references to all the others alone.
   */
  @ParameterizedTest
  @ValueSource(longs = {PRESENT, ABSENT})
  void aPutIntoOneLeafDoesNotLookAtTheOtherLeavesOfItsNode(final long key) {
    try (HOTIndexHistory history = stored(HOTIndexKind.PATH, VersioningType.INCREMENTAL)) {
      final Map<HOTIndirectPage, PageReference[]> watched = new IdentityHashMap<>();
      try (HOTIndexKind.Writer writer =
          HOTIndexKind.PATH.open(watching(history.transaction().getStorageEngineWriter(), watched))) {
        writer.put(key, 2);
      }
      final Map.Entry<HOTIndirectPage, PageReference[]> aboveLeaves =
          watched.entrySet().stream().filter(entry -> entry.getKey().getHeight() == 1).findAny().orElseThrow();
      assertTrue(watched.size() > 1, "the route has a node above the one that holds the leaves");
      final PageReference[] leaves = aboveLeaves.getValue();
      assertTrue(leaves.length >= 8, "the leaf has neighbours: " + leaves.length);
      final long asked = Arrays.stream(leaves).filter(HOTStoredRouteWorkTest::wasAskedForItsPage).count();
      assertTrue(asked <= 1, () -> asked + " of " + leaves.length + " leaves, but the put goes into one");
    }
  }

  /**
   * The same holds for every node on the way. Its other children can only be known to the writer if
   * it has read one of them, and the first put of a transaction has read its own way alone.
   */
  @ParameterizedTest
  @ValueSource(longs = {PRESENT, ABSENT})
  void theFirstPutDoesNotLookAtTheOtherChildrenOfAnyNode(final long key) {
    try (HOTIndexHistory history = stored(HOTIndexKind.PATH, VersioningType.INCREMENTAL)) {
      final Map<HOTIndirectPage, PageReference[]> watched = new IdentityHashMap<>();
      try (HOTIndexKind.Writer writer =
          HOTIndexKind.PATH.open(watching(history.transaction().getStorageEngineWriter(), watched))) {
        writer.put(key, 2);
      }
      assertTrue(watched.size() > 1, "the route has more than one node");
      watched.forEach((node, children) -> {
        final long asked = Arrays.stream(children).filter(HOTStoredRouteWorkTest::wasAskedForItsPage).count();
        assertTrue(asked <= 1, () -> asked + " of " + children.length + " children of a node of height "
            + node.getHeight() + ", but the put goes into one");
      });
    }
  }

  /**
   * The search that decides also finds the place of the key. The change takes that place: into a
   * stored leaf, whose copy has the same entries, and into a leaf the transaction owns, for a key
   * which is there and for one which is not. The writers of the other kinds read the old entry
   * themselves before they put, which is a search of its own.
   */
  @ParameterizedTest
  @EnumSource(value = HOTIndexKind.class, names = {"PATH", "NAME", "TEMPORAL_AGGREGATE"})
  void aPutSearchesItsLeafOnce(final HOTIndexKind kind) {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTIndexHistory history = stored(kind, VersioningType.FULL)) {
      history.put(ABSENT + 40, 1); // splits the full leaf, which is a search per entry, and makes room
      for (final long[] keys : new long[][] {{PRESENT, ABSENT}, {ABSENT + 4, PRESENT + 4}}) {
        history.commit();
        history.reopen();
        for (final long key : keys) {
          final long beforeLookup = HOTLeafPage.suffixProbeReads();
          kind.read(history.transaction().getStorageEngineWriter(), key);
          final long beforePut = HOTLeafPage.suffixProbeReads();
          history.put(key, 2);
          final long put = HOTLeafPage.suffixProbeReads() - beforePut;
          assertEquals(beforePut - beforeLookup, put, "suffixes read by the put of " + key + ", against one lookup");
          assertTrue(put > 0, "the search is counted");
        }
      }
    }
  }

  /**
   * Whether a posting is new is decided on the stored leaf; the posting list with the new posting is
   * written for the copy, and only once.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theMergedPostingListIsWrittenOnce(final VersioningType versioning) {
    try (HOTIndexHistory history = stored(HOTIndexKind.PATH, versioning);
        HOTIndexKind.Writer writer = HOTIndexKind.PATH.open(history.transaction().getStorageEngineWriter());
        MockedStatic<NodeReferencesSerializer> serializer =
            Mockito.mockStatic(NodeReferencesSerializer.class, Mockito.CALLS_REAL_METHODS)) {
      writer.put(PRESENT, 2);
      serializer.verify(() -> NodeReferencesSerializer.mergePackedSingleBitFromSlot(any(), anyLong(), any(), anyInt(),
          anyInt(), any(), anyInt()), times(1));
    }
  }

  /** {@code engine}, handing out the stored nodes with references that record what they are asked. */
  private static StorageEngineWriter watching(final StorageEngineWriter engine,
      final Map<HOTIndirectPage, PageReference[]> watched) {
    return (StorageEngineWriter) Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
        new Class<?>[] {StorageEngineWriter.class}, (proxy, method, arguments) -> {
          final Object result;
          try {
            result = method.invoke(engine, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
          if (method.getName().startsWith("loadHOTPage") && result instanceof HOTIndirectPage node) {
            watched.computeIfAbsent(node, HOTStoredRouteWorkTest::watchChildren);
          }
          return result;
        });
  }

  private static PageReference[] watchChildren(final HOTIndirectPage node) {
    final PageReference[] children = new PageReference[node.getNumChildren()];
    for (int slot = 0; slot < children.length; slot++) {
      children[slot] = Mockito.spy(node.getChildReference(slot));
      node.setChildReference(slot, children[slot]);
    }
    return children;
  }

  private static boolean wasAskedForItsPage(final PageReference reference) {
    return Mockito.mockingDetails(reference)
                  .getInvocations()
                  .stream()
                  .anyMatch(call -> call.getMethod().getName().equals("getPage"));
  }
}
