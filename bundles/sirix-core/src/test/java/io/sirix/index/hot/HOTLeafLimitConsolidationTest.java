/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.changelog.ChangeLogSlots;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.PageReference;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-237 and FMT-604: maintenance must respect the same ordinary-slot limit as insertion. */
@Isolated
final class HOTLeafLimitConsolidationTest {
  @TempDir
  Path directory;

  private enum Layout {
    AGGREGATE(HOTIndexKind.TEMPORAL_AGGREGATE, 8), AGGREGATE_LONG_KEYS(HOTIndexKind.TEMPORAL_AGGREGATE,
        8), ONE_SLAB(HOTIndexKind.CHANGE_LOG, 64), SEVERAL_SLABS(HOTIndexKind.CHANGE_LOG, 32);

    final HOTIndexKind kind;
    final int splitBit;

    Layout(final HOTIndexKind kind, final int splitBit) {
      this.kind = kind;
      this.splitBit = splitBit;
    }

    byte[] key(final int group, final int entry) {
      return switch (this) {
        case AGGREGATE, AGGREGATE_LONG_KEYS -> {
          final byte[] key = new byte[this == AGGREGATE_LONG_KEYS
              ? 22
              : 13];
          key[0] = 2;
          key[1] = (byte) group;
          key[key.length - 1] = (byte) entry;
          yield key;
        }
        case ONE_SLAB -> ChangeLogSlots.key(1, group + entry);
        case SEVERAL_SLABS -> ChangeLogSlots.key(16 + group, entry);
      };
    }
  }

  private static Stream<Arguments> cases() {
    // The limit of an aggregate leaf is five slots of 2,048 bytes with 16 bytes for key and lengths.
    return Arrays.stream(VersioningType.values())
                 .flatMap(strategy -> Stream.of(Arguments.of(strategy, Layout.AGGREGATE, 3, 3, false),
                     Arguments.of(strategy, Layout.AGGREGATE, 3, 2, true),
                     Arguments.of(strategy, Layout.AGGREGATE_LONG_KEYS, 3, 2, false),
                     Arguments.of(strategy, Layout.ONE_SLAB, 9, 9, false),
                     Arguments.of(strategy, Layout.ONE_SLAB, 5, 5, true),
                     Arguments.of(strategy, Layout.SEVERAL_SLABS, 5, 5, false),
                     Arguments.of(strategy, Layout.SEVERAL_SLABS, 3, 3, true)));
  }

  @ParameterizedTest
  @MethodSource("cases")
  @Verifies("FMT-237")
  @Verifies("FMT-604")
  void consolidationRespectsLeafBytesAcrossPublications(final VersioningType strategy, final Layout layout,
      final int entriesOfFirst, final int entriesOfSecond, final boolean mergeable) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("database"))));
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(1);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("database"))) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("resource")
                                                              .versioningApproach(strategy)
                                                              .maxNumberOfRevisionsToRestore(3)
                                                              .build()));
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        final Map<byte[], byte[]> model = new TreeMap<>(Arrays::compareUnsigned);
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final StorageEngineWriter engine = trx.getStorageEngineWriter();
          withWriter(engine, layout,
              writer -> install(engine, writer, layout, new int[] {entriesOfFirst, entriesOfSecond, 1}, model));
          trx.commit();
        }
        final int expectedChildren = mergeable
            ? 2
            : 3;
        for (int round = 1; round <= 8; round++) {
          try (JsonNodeTrx trx = session.beginNodeTrx()) {
            final StorageEngineWriter engine = trx.getStorageEngineWriter();
            final byte[] third = layout.key(0x80, 0);
            final byte[] value = {(byte) (round + 20)};
            final byte[] first = layout.key(0, 0);
            final byte[] chunk = HOTRawTrie.value(2048 - (round & 1), round);
            withWriter(engine, layout, writer -> {
              writer.doIndex(third, third.length, value, value.length);
              model.put(third, value);
              verify(engine, writer.getRootReference(), model, expectedChildren);
              writer.doIndex(first, first.length, chunk, chunk.length);
              model.put(first, chunk);
              verify(engine, writer.getRootReference(), model, expectedChildren);
            });
            trx.commit();
          }
          try (StorageEngineReader reader = session.beginStorageEngineReader(round + 1)) {
            verify(reader, Objects.requireNonNull(layout.kind.root(reader)), model, expectedChildren);
          }
        }
      }
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    }
  }

  private static void withWriter(final StorageEngineWriter engine, final Layout layout,
      final Consumer<AbstractHOTIndexWriter<?>> action) {
    if (layout.kind == HOTIndexKind.TEMPORAL_AGGREGATE) {
      try (TemporalAggregateStorage writer = new TemporalAggregateStorage(engine, 0)) {
        action.accept(writer);
      }
    } else {
      try (ChangeLogStorage writer = new ChangeLogStorage(engine, 0)) {
        action.accept(writer);
      }
    }
  }

  private static void install(final StorageEngineWriter engine, final AbstractHOTIndexWriter<?> writer,
      final Layout layout, final int[] entries, final Map<byte[], byte[]> model) {
    final IndexType kind = layout.kind.indexType;
    final LongSupplier allocator;
    if (kind == IndexType.TEMPORAL_AGGREGATE) {
      final TemporalAggregateIndexPage page = engine.prepareSecondaryIndexPage(kind);
      allocator = () -> page.incrementAndGetMaxHotPageKey(0);
    } else {
      final ChangeLogIndexPage page = engine.prepareSecondaryIndexPage(kind);
      allocator = () -> page.incrementAndGetMaxHotPageKey(0);
    }
    final PageReference[] children = new PageReference[3];
    final int[] groups = {0, 0x20, 0x80};
    for (int child = 0; child < children.length; child++) {
      final HOTLeafPage leaf = new HOTLeafPage(allocator.getAsLong(), engine.getRevisionNumber(), kind);
      for (int entry = 0; entry < entries[child]; entry++) {
        final byte[] key = layout.key(groups[child], entry);
        final byte[] value = HOTRawTrie.value(child == 2
            ? 1
            : 2048, child * 31 + entry);
        assertTrue(leaf.put(key, value));
        model.put(key, value);
      }
      final PageReference ref = new PageReference();
      ref.setPage(leaf);
      engine.getLog().put(ref, PageContainer.getInstance(leaf, leaf));
      children[child] = ref;
    }
    // Children 0 and 1 are paired. Child 2 is a separate branch, so it remains after the merge.
    final HOTIndirectPage parent = HOTBulkBuilder.assembleIndirect(new int[] {layout.splitBit, layout.splitBit + 2},
        new int[] {0, 1, 2}, children, 1, engine.getRevisionNumber(), kind, allocator);
    final PageReference root = writer.getRootReference();
    root.setPage(parent);
    engine.getLog().put(root, PageContainer.getInstance(parent, parent));
    verify(engine, root, model, 3);
  }

  private static void verify(final StorageEngineReader engine, final PageReference root,
      final Map<byte[], byte[]> model, final int expectedChildren) {
    final Page page = engine.loadHOTPage(root);
    final HOTIndirectPage parent = assertInstanceOf(HOTIndirectPage.class, page);
    assertEquals(expectedChildren, parent.getNumChildren(), "a pair must merge exactly when it fits the byte limit");
    final HOTInvariantValidator.Result result = HOTInvariantValidator.validate(root, engine);
    result.assertOk();
    assertEquals(model.size(), result.storedKeyCount());
    try (HOTTrieReader reader = new HOTTrieReader(engine)) {
      for (final Map.Entry<byte[], byte[]> entry : model.entrySet()) {
        assertArrayEquals(entry.getValue(),
            Objects.requireNonNull(reader.get(root, entry.getKey())).toArray(ValueLayout.JAVA_BYTE));
      }
    }
  }
}
