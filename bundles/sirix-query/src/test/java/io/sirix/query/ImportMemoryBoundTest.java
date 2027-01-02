/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.roaringbitmap.longlong.LongIterator;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.IntConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-407 clauses 3 and 10: an import into a resource that exists holds a bounded number of changed
 * pages however long its input is, and still publishes one revision or none.
 *
 * <p>
 * The unit is the engine's own: the live entries of the transaction's intent log, one for each
 * record page that is changed and not yet written. No wall clock and no heap size is involved.
 * </p>
 */
@Verifies("TXN-407")
final class ImportMemoryBoundTest {

  private static final ArrayObject NO_OPTIONS = new ArrayObject(new QNm[0], new Sequence[0]);

  /** About 1,000 records fill a page, so these are about 40 and 160 pages. */
  private static final int SHORT = 40_000;
  private static final int LONG = 4 * SHORT;

  /** One bound for the open epoch, and room for the pages a single record touches. */
  private static final int MOST_PAGES = 2 * StorageEpochTestSupport.IMPORT_BOUND;

  private static final String TARGET = "target";

  @TempDir
  Path directory;

  private enum Model {
    JSON, XML
  }

  /** The collection of a store over one database that has the empty resource {@link #TARGET}. */
  private interface Import extends AutoCloseable {
    Database<? extends ResourceSession<?, ?>> database();

    /**
     * Imports so many records, calls {@code each} before each of them, and fails after them if asked
     * to.
     */
    void run(int records, IntConsumer each, boolean fails);

    @Override
    void close();
  }

  private Import open(final Model model, final StorageType storage) {
    final Path root = directory.resolve("root");
    final boolean exists = Files.exists(root.resolve("db"));
    final ResourceConfiguration target = ResourceConfiguration.newBuilder(TARGET).storageType(storage).build();
    if (model == Model.JSON) {
      final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(root).storageType(storage).build();
      final JsonDBCollection collection = exists
          ? store.lookup("db")
          : store.create("db", "first", "[1]");
      if (!exists) {
        collection.getDatabase().createResource(target);
      }
      return new Import() {
        @Override
        public Database<JsonResourceSession> database() {
          return collection.getDatabase();
        }

        @Override
        public void run(final int records, final IntConsumer each, final boolean fails) {
          collection.importResource(TARGET, new JsonReader(new Numbers(records, each, fails)), NO_OPTIONS);
        }

        @Override
        public void close() {
          store.close();
        }
      };
    }
    final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(root).storageType(storage).build();
    final XmlDBCollection collection = exists
        ? store.lookup("db")
        : store.create("db", "first", handler -> document(handler, 1, _ -> {
        }, false));
    if (!exists) {
      collection.getDatabase().createResource(target);
    }
    return new Import() {
      @Override
      public Database<XmlResourceSession> database() {
        return collection.getDatabase();
      }

      @Override
      public void run(final int records, final IntConsumer each, final boolean fails) {
        collection.importResource(TARGET, handler -> document(handler, records, each, fails), null, null);
      }

      @Override
      public void close() {
        store.close();
      }
    };
  }

  /** The text {@code [1,1,…]}, or the same without its end. */
  private static final class Numbers extends Reader {
    private final int records;
    private final IntConsumer each;
    private final boolean fails;
    private int next;

    private Numbers(final int records, final IntConsumer each, final boolean fails) {
      this.records = records;
      this.each = each;
      this.fails = fails;
    }

    @Override
    public int read(final char[] buffer, final int offset, final int length) {
      if (next > records) {
        return -1;
      }
      // Two characters at a time, so that the importer has written what it was given before.
      final boolean last = next == records;
      if (!last) {
        each.accept(next);
      }
      buffer[offset] = next == 0
          ? '['
          : ',';
      if (last) {
        buffer[offset] = fails
            ? '}'
            : ']';
        next++;
        return 1;
      }
      buffer[offset + 1] = '1';
      next++;
      return 2;
    }

    @Override
    public void close() {
      // Nothing is open.
    }
  }

  /** Elements with a text and an attribute below one root. */
  private static void document(final NodeSubtreeHandler handler, final int records, final IntConsumer each,
      final boolean fails) {
    final QNm root = new QNm("r");
    final QNm record = new QNm("b");
    handler.begin();
    handler.beginFragment();
    handler.startDocument();
    handler.startElement(root);
    for (int i = 0; i < records / 3; i++) {
      each.accept(i);
      handler.startElement(record);
      handler.attribute(new QNm("a"), new Str("v" + i % 7));
      handler.text(new Str("t" + i % 5));
      handler.endElement(record);
    }
    if (fails) {
      throw new IllegalStateException("the source ends here");
    }
    handler.endElement(root);
    handler.endDocument();
    handler.endFragment();
    handler.end();
  }

  private static int head(final Import imported) {
    try (ResourceSession<?, ?> session = imported.database().beginResourceSession(TARGET)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static long descendants(final Import imported) {
    try (ResourceSession<?, ?> session = imported.database().beginResourceSession(TARGET);
        NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      // A reader starts at the document root.
      return reader.getDescendantCount();
    }
  }

  /** The most changed pages the writer of the target held at any record, and the epochs it ended. */
  private static int[] watched(final Import imported, final int records, final int head, final boolean fails) {
    final int[] watched = new int[2];
    final IntConsumer each = record -> {
      if (record % 16 != 0) {
        return;
      }
      final ResourceSession<?, ?> session = imported.database().beginResourceSession(TARGET);
      final NodeTrx writer = session.getNodeTrx().orElseThrow();
      watched[0] = Math.max(watched[0], StorageEpochTestSupport.liveLogEntries(writer));
      watched[1] = Math.max(watched[1], StorageEpochTestSupport.rotatedEpochs(writer));
      assertEquals(head, session.getMostRecentRevisionNumber(), "nothing is published before the end");
    };
    if (fails) {
      assertThrows(Exception.class, () -> imported.run(records, each, true));
    } else {
      imported.run(records, each, false);
    }
    return watched;
  }

  @ParameterizedTest
  @CsvSource({"JSON, FILE_CHANNEL", "JSON, MEMORY_MAPPED", "XML, FILE_CHANNEL", "XML, MEMORY_MAPPED"})
  void anImportHoldsNoMorePagesForALongerInput(final Model model, final StorageType storage) {
    try (Import imported = open(model, storage)) {
      final int before = head(imported);
      int epochs = 0;
      for (final int records : new int[] {SHORT, LONG}) {
        final int[] failed = watched(imported, records, before, true);
        assertTrue(failed[0] <= MOST_PAGES, records + " records held " + failed[0] + " pages");
        assertTrue(failed[1] > epochs, "a longer input takes more epochs: " + failed[1]);
        epochs = failed[1];
        assertEquals(before, head(imported), "a failed import leaves the revision");
        assertEquals(0, descendants(imported));
      }
      final int[] whole = watched(imported, LONG, before, false);
      assertTrue(whole[0] <= MOST_PAGES, "held " + whole[0] + " pages");
      assertEquals(before + 1, head(imported), "an import is one revision");
    }
    Databases.clearGlobalCaches();
    try (Import reopened = open(model, storage)) {
      // An attribute is no descendant.
      assertEquals(model == Model.JSON
          ? 1 + LONG
          : 1 + LONG / 3 * 2, descendants(reopened));
    }
  }

  /** The process ends in the middle, when a part of the pages is in the file already. */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aProcessThatEndsInTheMiddleOfAnImportLeavesTheRevision(final Model model) {
    final Path image = directory.resolve("image");
    final int records = SHORT;
    final int[] before = new int[1];
    try (Import imported = open(model, StorageType.FILE_CHANNEL)) {
      before[0] = head(imported);
      imported.run(records, record -> {
        if (record == records / 4) {
          assertTrue(StorageEpochTestSupport.rotatedEpochs(
              imported.database().beginResourceSession(TARGET).getNodeTrx().orElseThrow()) > 0);
          copy(directory.resolve("root"), image);
        }
      }, false);
      assertEquals(before[0] + 1, head(imported));
    }
    Databases.clearGlobalCaches();
    final Path whole = directory.resolve("whole");
    move(directory.resolve("root"), whole);
    move(image, directory.resolve("root"));
    try (Import crashed = open(model, StorageType.FILE_CHANNEL)) {
      assertEquals(before[0], head(crashed));
      assertEquals(0, descendants(crashed));
      final List<Long> sizes = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        assertThrows(Exception.class, () -> crashed.run(records, _ -> {
        }, true));
        assertEquals(before[0], head(crashed));
        sizes.add(dataSize(directory.resolve("root")));
      }
      assertEquals(Set.of(sizes.getFirst()), Set.copyOf(sizes), "what a failure leaves behind is used again");
      crashed.run(records, _ -> {
      }, false);
      assertEquals(before[0] + 1, head(crashed));
    }
    Databases.clearGlobalCaches();
    // Times and ids differ by a few bytes; a second copy of the content would be half a file.
    final long size = dataSize(directory.resolve("root"));
    assertTrue(size < dataSize(whole) * 11 / 10, "the next import writes over it too: " + size);
    final long repeated;
    try (Import reopened = open(model, StorageType.FILE_CHANNEL)) {
      repeated = descendants(reopened);
    }
    Databases.clearGlobalCaches();
    move(directory.resolve("root"), image);
    move(whole, directory.resolve("root"));
    try (Import undisturbed = open(model, StorageType.FILE_CHANNEL)) {
      assertEquals(descendants(undisturbed), repeated);
    }
  }

  /**
   * The power fails at any barrier of an import whose pages are in the file already, and what was not
   * forced is lost or stays. The next open finds the revision before it or the whole import.
   */
  @ParameterizedTest
  @CsvSource({"JSON, KEPT", "JSON, LOST", "XML, KEPT", "XML, LOST"})
  void aPowerLossAtAnyBarrierOfAnImportLeavesAllOrNothing(final Model model, final ForceFaults.Loss loss)
      throws IOException {
    directory = directory.toRealPath();
    final Path root = directory.resolve("root");
    final int before;
    try (Import created = open(model, StorageType.FILE_CHANNEL)) {
      before = head(created);
    }
    final Path start = directory.resolve("start");
    move(root, start);
    final long whole = model == Model.JSON
        ? 1 + SHORT
        : 1 + SHORT / 3 * 2;
    int barrier = 0;
    boolean fired = true;
    while (fired) {
      barrier++;
      copy(start, root);
      Databases.clearGlobalCaches();
      try (ForceFaults faults = ForceFaults.install(root)) {
        final Import imported = open(model, StorageType.FILE_CHANNEL);
        faults.arm(barrier, loss);
        final int[] epochs = new int[1];
        try {
          imported.run(SHORT, record -> {
            if (record == SHORT / 4) {
              epochs[0] = StorageEpochTestSupport.rotatedEpochs(
                  imported.database().beginResourceSession(TARGET).getNodeTrx().orElseThrow());
            }
          }, false);
        } catch (final RuntimeException failure) {
          assertTrue(faults.fired(), () -> "barrier failed by itself: " + failure);
        } finally {
          closeAfterFault(imported, faults);
        }
        assertTrue(epochs[0] > 0);
        fired = faults.fired();
        faults.powerLoss();
      }
      Databases.clearGlobalCaches();
      try (Import reopened = open(model, StorageType.FILE_CHANNEL)) {
        final int head = head(reopened);
        assertTrue(head == before || head == before + 1, "barrier " + barrier + ": revision " + head);
        assertEquals(head == before
            ? 0
            : whole, descendants(reopened), "barrier " + barrier);
        if (!fired) {
          assertEquals(before + 1, head);
        }
        if (head == before) {
          reopened.run(SHORT, _ -> {
          }, false);
          assertEquals(whole, descendants(reopened), "after barrier " + barrier);
        }
      }
      SirixFiles.recursiveRemove(root);
    }
    assertTrue(barrier > 2, "an import has a barrier for its pages and one for its beacons: " + barrier);
  }

  /** A store whose last commit has an unknown outcome may say so again when it is closed. */
  private static void closeAfterFault(final Import imported, final ForceFaults faults) {
    try {
      imported.close();
    } catch (final RuntimeException failure) {
      assertTrue(faults.fired(), failure::toString);
    }
  }

  private static long dataSize(final Path root) {
    try {
      return Files.size(root.resolve("db").resolve("resources").resolve(TARGET).resolve("data").resolve("sirix.data"));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void move(final Path from, final Path to) {
    try {
      Files.move(from, to);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The files as they are at this moment, which is what a process that ends now leaves. */
  private static void copy(final Path from, final Path to) {
    try (Stream<Path> tree = Files.walk(from)) {
      for (final Path path : tree.toList()) {
        Files.copy(path, to.resolve(from.relativize(path).toString()));
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * The epochs change nothing in the result: records, hashes, counts and indexes are those of one
   * transaction.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void anXmlImportInEpochsIsWhatOneTransactionWrites(final StorageType storage) {
    final Set<IndexDef> indexes = Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML),
        IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML),
        IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML));
    final List<List<String>> contents = new ArrayList<>();
    try (BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory.resolve("root")).storageType(storage).build()) {
      final XmlDBCollection collection = store.create("db");
      final Database<XmlResourceSession> database = collection.getDatabase();
      // A resource in memory has no epochs: the same import there is the undivided transaction.
      for (final StorageType each : List.of(storage, StorageType.IN_MEMORY)) {
        final String resource = each.name();
        database.createResource(ResourceConfiguration.newBuilder(resource)
                                                     .storageType(each)
                                                     .hashType(HashType.ROLLING)
                                                     .descendantCounts(true)
                                                     .useDeweyIDs(true)
                                                     .buildPathSummary(true)
                                                     .build());
        try (XmlResourceSession session = database.beginResourceSession(resource);
            XmlNodeTrx writer = session.beginNodeTrx()) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(indexes, writer);
          writer.commit();
        }
        collection.importResource(resource, handler -> document(handler, SHORT, _ -> {
        }, false), null, null);
        try (XmlResourceSession session = database.beginResourceSession(resource)) {
          contents.add(content(session, indexes));
        }
      }
    }
    assertTrue(contents.getFirst().size() > SHORT);
    assertEquals(contents.getLast(), contents.getFirst());
  }

  private static List<String> content(final XmlResourceSession session, final Set<IndexDef> indexes) {
    final List<String> content = new ArrayList<>();
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
        assertTrue(reader.moveTo(key));
        content.add(
            key + " " + reader.getKind() + " " + reader.getName() + " " + reader.getValue() + " " + reader.getHash()
                + " " + reader.getDescendantCount() + " " + reader.getDeweyID() + " " + reader.getParentKey() + " "
                + reader.getLeftSiblingKey() + " " + reader.getRightSiblingKey() + " " + reader.getPathNodeKey());
      }
      final XmlIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
      final PathFilter everywhere = new PathFilter(Set.of(), new XmlPCRCollector(reader));
      for (final IndexDef index : indexes) {
        final StorageEngineReader pages = reader.getStorageEngineReader();
        final Iterator<NodeReferences> entries = switch (index.getType()) {
          case NAME -> controller.openNameIndex(pages, index, new NameFilter(Set.of(new QNm("b")), Set.of()));
          case PATH -> controller.openPathIndex(pages, index, everywhere);
          default -> controller.openCASIndex(pages, index,
              new CASFilter(Set.of(), new Str("v3"), SearchMode.EQUAL, new XmlPCRCollector(reader)));
        };
        final List<Long> keys = new ArrayList<>();
        while (entries.hasNext()) {
          final LongIterator found = entries.next().getNodeKeys().getLongIterator();
          while (found.hasNext()) {
            keys.add(found.next());
          }
        }
        assertFalse(keys.isEmpty(), index.getType().name());
        keys.sort(null);
        content.add(index.getType() + " " + keys);
      }
    }
    return content;
  }
}
