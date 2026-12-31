/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-709 in the engine's own unit: the entries of the intent log, one per page that the
 * transaction holds in memory. An import leaves no more of them than a flush allows, whatever its
 * size, and what it stores is what an import that never flushes stores.
 */
final class ImportMemoryBoundTest {

  private static final String RESOURCE = "import";

  /** The bound a flush gets here, in pages; production derives it from the memory pool. */
  private static final int BOUND = 16;

  /** More than any fixture touches: the import keeps every page until its commit. */
  private static final int NEVER = 1 << 20;

  /** Records of the larger import; each has six nodes, so a page of 1,024 nodes has about 170. */
  private static final int RECORDS = 24_000;

  /**
   * The pass behind the shredder comes to every page once more, with its cursor and with the writer.
   * A read per record would be more than two hundred for a page.
   */
  private static final int READS_PER_PAGE = 4;

  /** Mutations to a commit of its own that the oracle never reaches. */
  private static final int NO_COMMIT = 10_000_000;

  @TempDir
  Path directory;

  private int stores;

  @AfterEach
  void restoreTheBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  static Stream<Arguments> imports() {
    final List<Arguments> imports = new ArrayList<>();
    for (final boolean xml : new boolean[] {false, true}) {
      for (final HashType hashes : new HashType[] {HashType.NONE, HashType.ROLLING}) {
        for (final VersioningType versioning : VersioningType.values()) {
          imports.add(Arguments.of(xml, hashes, versioning, AfterCommitState.KEEP_OPEN));
        }
        imports.add(Arguments.of(xml, hashes, VersioningType.SLIDING_SNAPSHOT, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
      }
    }
    return imports.stream();
  }

  @ParameterizedTest(name = "xml={0} hashes={1} {2} {3}")
  @MethodSource("imports")
  @Verifies("TXN-709")
  @DisplayName("an import holds no more pages than a flush allows, and stores what an unflushed one stores")
  void anImportHoldsABoundedNumberOfPages(final boolean xml, final HashType hashes, final VersioningType versioning,
      final AfterCommitState mode) {
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Imported small = imported(xml, hashes, versioning, mode, RECORDS / 4);
    final Imported large = imported(xml, hashes, versioning, mode, RECORDS);
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final Imported unflushed = imported(xml, hashes, versioning, AfterCommitState.KEEP_OPEN, RECORDS);

    if (mode == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH) {
      final Imported ownBound = imported(xml, hashes, versioning, mode, RECORDS);
      assertTrue(ownBound.pagesHeld() <= 2 * StorageEpochTestSupport.IMPORT_BOUND,
          "this mode has its own bound, whatever that of a plain transaction is: " + ownBound);
    }

    assertTrue(unflushed.pagesHeld() > 6 * BOUND, "the import touches many more pages than one flush: " + unflushed);
    assertTrue(small.pagesHeld() <= 2 * BOUND && large.pagesHeld() <= 2 * BOUND,
        "pages in memory after an import, small " + small.pagesHeld() + " and large " + large.pagesHeld());
    assertEquals(unflushed.nodes(), large.nodes(), "keys, counts and hashes of every node");
    // A transaction that may commit on its own keeps counts and hashes with every insert, without the
    // pass this test is about.
    assertEquals(imported(xml, hashes, versioning, null, RECORDS).nodes(), large.nodes(), "against single inserts");
    assertTrue(large.reads() <= (long) unflushed.pagesHeld() * READS_PER_PAGE,
        large.reads() + " records read from written pages, of " + unflushed.pagesHeld() + " pages");
  }

  /**
   * What an import left in memory before its commit, how many records it read from pages it had
   * written out, and what a cold read finds after it.
   */
  private record Imported(int pagesHeld, long reads, List<String> nodes) {
    @Override
    public String toString() {
      return pagesHeld + " pages";
    }
  }

  private Imported imported(final boolean xml, final HashType hashes, final VersioningType versioning,
      final @Nullable AfterCommitState mode, final int records) {
    final Path path = directory.resolve("store" + stores++);
    final ResourceConfiguration resource =
        ResourceConfiguration.newBuilder(RESOURCE).hashType(hashes).versioningApproach(versioning).build();
    return xml
        ? importedXml(path, resource, mode, records)
        : importedJson(path, resource, mode, records);
  }

  private static Imported importedJson(final Path path, final ResourceConfiguration resource,
      final @Nullable AfterCommitState mode, final int records) {
    final StringBuilder text = new StringBuilder(records * 40).append('[');
    for (int record = 0; record < records; record++) {
      text.append(record == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(record)
          .append(",\"in\":{\"a\":\"t")
          .append(record)
          .append("\",\"b\":[")
          .append(record)
          .append("]}}");
    }
    text.append(']');
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Imported held;
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(resource);
      try (final var session = database.beginResourceSession(RESOURCE);
          final var wtx = mode == null
              ? session.beginNodeTrx(NO_COMMIT)
              : session.beginNodeTrx(mode)) {
        StorageEpochTestSupport.resetRecordCaptureCounters();
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.toString()), JsonNodeTrx.Commit.NO);
        held = heldBy(wtx);
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE);
        final var rtx = session.beginNodeReadOnlyTrx()) {
      return new Imported(held.pagesHeld(), held.reads(), nodes(rtx));
    }
  }

  private static Imported importedXml(final Path path, final ResourceConfiguration resource,
      final @Nullable AfterCommitState mode, final int records) {
    final StringBuilder text = new StringBuilder(records * 40).append("<r>");
    for (int record = 0; record < records; record++) {
      text.append("<e><id>").append(record).append("</id><a><b>t").append(record).append("</b></a></e>");
    }
    text.append("</r>");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final Imported held;
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(resource);
      try (final var session = database.beginResourceSession(RESOURCE);
          final var wtx = mode == null
              ? session.beginNodeTrx(NO_COMMIT)
              : session.beginNodeTrx(mode)) {
        StorageEpochTestSupport.resetRecordCaptureCounters();
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text.toString()), XmlNodeTrx.Commit.No);
        held = heldBy(wtx);
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openXmlDatabase(path);
        final var session = database.beginResourceSession(RESOURCE);
        final var rtx = session.beginNodeReadOnlyTrx()) {
      return new Imported(held.pagesHeld(), held.reads(), nodes(rtx));
    }
  }

  private static Imported heldBy(final NodeTrx wtx) {
    return new Imported(StorageEpochTestSupport.liveLogEntries(wtx),
        StorageEpochTestSupport.durableDocumentRecordReads(), List.of());
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> List<String> nodes(final T rtx) {
    final List<String> nodes = new ArrayList<>();
    rtx.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(rtx, IncludeSelf.YES); axis.hasNext();) {
      nodes.add(axis.nextLong() + " " + rtx.getDescendantCount() + " " + rtx.getChildCount() + " " + rtx.getHash());
    }
    return nodes;
  }
}
