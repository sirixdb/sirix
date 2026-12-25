package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.io.StorageType;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.service.validtime.ValidTimeSplitResult;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.sirix.budget.EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The work of a split of XML records depends on the records it names, and reads do not notice that
 * there was one.
 */
@Isolated
final class XmlValidTimeSplitWorkBudgetTest {
  private static final ValidTimeRange MIDDLE = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
  private static final ValidTimeRange NEVER = ValidTimeRange.parse("2027-01-01T00:00:00Z", null);
  private static final ValidTimeSplitPatch PATCH =
      ValidTimeSplitPatch.forXml("[{\"op\":\"replace\",\"path\":\"city\",\"value\":\"Munich\"}]");

  /** Where a record has its bounds, with the places of its nodes behind its own key. */
  private enum Bounds {
    ATTRIBUTES("@", "<c validFrom='2026-01-01T00:00:00Z' validTo='2026-07-01T00:00:00Z'><city>Berlin</city></c>", 5, 1,
        2, 4), ELEMENTS("", "<c><validFrom>2026-01-01T00:00:00Z</validFrom><validTo>2026-07-01T00:00:00Z</validTo>"
            + "<city>Berlin</city></c>", 7, 2, 4, 6);

    private final String prefix;
    private final String record;
    /** The number of nodes of a record; record {@code i} has the node key {@code 2 + nodes i}. */
    private final int nodes;
    private final int start;
    private final int end;
    private final int city;

    Bounds(final String prefix, final String record, final int nodes, final int start, final int end, final int city) {
      this.prefix = prefix;
      this.record = record;
      this.nodes = nodes;
      this.start = start;
      this.end = end;
      this.city = city;
    }

    String records(final int count) {
      return "<r>" + record.repeat(count) + "</r>";
    }

    /** @return every {@code step}-th record, beginning in the middle of the resource */
    long[] keys(final int count, final int selected, final int step) {
      final long[] keys = new long[selected];
      for (int i = 0; i < selected; i++) {
        keys[i] = 2 + (long) nodes * (count / 2 + i * step);
      }
      return keys;
    }
  }

  @TempDir
  Path directory;

  private int stores;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private final class Store implements AutoCloseable {
    private final Path path = directory.resolve("database" + stores++);
    private final Database<XmlResourceSession> database;
    private final XmlResourceSession session;
    private final XmlNodeTrx wtx;

    Store(final Bounds bounds, final String xml) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      database = Databases.openXmlDatabase(path);
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths(bounds.prefix + "validFrom",
                                                       bounds.prefix + "validTo")
                                                   .build());
      session = database.beginResourceSession("resource");
      wtx = session.beginNodeTrx();
      wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml));
    }

    @Override
    public void close() {
      wtx.rollback();
      wtx.close();
      session.close();
      database.close();
    }
  }

  private static ValidTimeSplitResult split(final XmlNodeTrx wtx, final long[] keys, final ValidTimeRange portion,
      final boolean isUpdate) {
    return isUpdate
        ? ValidTimeSplit.update(wtx, keys, 0, keys.length, portion, PATCH)
        : ValidTimeSplit.delete(wtx, keys, 0, keys.length, portion);
  }

  private long visits(final Bounds bounds, final int count, final long[] keys, final ValidTimeRange portion,
      final boolean isUpdate) throws Exception {
    try (Store store = new Store(bounds, bounds.records(count))) {
      final List<ValidTimeSplitResult> results = new ArrayList<>();
      final WorkReport work =
          WorkCapture.of(LIFECYCLE_DOCUMENT_VISITS).run(() -> results.add(split(store.wtx, keys, portion, isUpdate)));
      assertEquals(portion == NEVER
          ? 0
          : 2 * keys.length, results.getFirst().getCreated(), "at most two new records for each affected one");
      return work.of(LIFECYCLE_DOCUMENT_VISITS);
    }
  }

  @ParameterizedTest
  @CsvSource({"ATTRIBUTES,true", "ATTRIBUTES,false", "ELEMENTS,true", "ELEMENTS,false"})
  @Verifies("VTP-502")
  void unrelatedRecordsAreNotRead(final Bounds bounds, final boolean isUpdate) throws Exception {
    for (final int selected : new int[] {1, 8}) {
      for (final ValidTimeRange portion : new ValidTimeRange[] {MIDDLE, NEVER}) {
        final long few = visits(bounds, 32, bounds.keys(32, selected, 2), portion, isUpdate);
        final long many = visits(bounds, 4_096, bounds.keys(4_096, selected, 2), portion, isUpdate);
        assertTrue(few > 0, "the counter is live");
        assertEquals(few, many, selected + " selected beside 32 and 4096 records");
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"ATTRIBUTES,true", "ATTRIBUTES,false", "ELEMENTS,true", "ELEMENTS,false"})
  @Verifies("VTP-502")
  void aBatchNeedsNoMoreThanItsRecordsOneByOne(final Bounds bounds, final boolean isUpdate) throws Exception {
    for (final ValidTimeRange portion : new ValidTimeRange[] {MIDDLE, NEVER}) {
      final long one = visits(bounds, 4_096, bounds.keys(4_096, 1, 4), portion, isUpdate);
      final long many = visits(bounds, 4_096, bounds.keys(4_096, 256, 4), portion, isUpdate);
      assertTrue(many <= 256 * one, "256 records needed " + many + " moves, one of them " + one);
    }
  }

  @ParameterizedTest
  @EnumSource(Bounds.class)
  @Verifies("VTP-502")
  void aRecordOutsideThePortionCostsItsBoundsAndTheWayToTheRoot(final Bounds bounds) throws Exception {
    final long one = visits(bounds, 4_096, bounds.keys(4_096, 1, 4), NEVER, false);
    final long two = visits(bounds, 4_096, bounds.keys(4_096, 2, 4), NEVER, false);
    // Found, checked to be a record, and read: the node three times, its parent once, and each of its
    // nodes
    // with the way back. One move counts up to three visits, for the move and what it delegates to.
    assertTrue(two - one <= 3 * (3 + 1 + 2 * (bounds.nodes - 1)), "a further record needed " + (two - one) + " moves");
  }

  @ParameterizedTest
  @EnumSource(Bounds.class)
  @Verifies("VTP-503")
  void aWalkAfterASplitDoesTheWorkOfAWalkOverTheSameRecords(final Bounds bounds) throws Exception {
    final int count = 512;
    try (Store split = new Store(bounds, bounds.records(count))) {
      split(split.wtx, bounds.keys(count, 64, 2), MIDDLE, true);
      split.wtx.commit();
      try (Store built = new Store(bounds, xml(split.session))) {
        final WorkReport afterSplit = WorkCapture.of(LIFECYCLE_DOCUMENT_VISITS).run(() -> xml(split.session));
        final WorkReport asBuilt = WorkCapture.of(LIFECYCLE_DOCUMENT_VISITS).run(() -> xml(built.session));
        assertTrue(asBuilt.of(LIFECYCLE_DOCUMENT_VISITS) > 0, "the counter is live");
        assertEquals(asBuilt.of(LIFECYCLE_DOCUMENT_VISITS), afterSplit.of(LIFECYCLE_DOCUMENT_VISITS));
        assertEquals(xml(built.session), xml(split.session));
      }
    }
  }

  /** Walks the document and writes it down; its elements have a text or elements as children. */
  private static String xml(final XmlResourceSession session) {
    try (XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveTo(1);
      final StringBuilder xml = new StringBuilder();
      append(rtx, xml);
      return xml.toString();
    }
  }

  private static void append(final XmlNodeReadOnlyTrx rtx, final StringBuilder xml) {
    if (rtx.isText()) {
      xml.append(rtx.getValue());
      return;
    }
    final long element = rtx.getNodeKey();
    final String name = rtx.getName().getLocalName();
    xml.append('<').append(name);
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      xml.append(' ').append(rtx.getName().getLocalName()).append("='").append(rtx.getValue()).append('\'');
      rtx.moveTo(element);
    }
    xml.append('>');
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
      append(rtx, xml);
    }
    xml.append("</").append(name).append('>');
    rtx.moveTo(element);
  }

  /**
   * The same changes one by one in one transaction give the same nodes and a file of the same size.
   */
  @ParameterizedTest
  @EnumSource(Bounds.class)
  @Verifies("VTP-503")
  void aSplitLeavesNothingBesideTheChangesItIsMadeOf(final Bounds bounds) throws Exception {
    final int count = 64;
    final long[] keys = bounds.keys(count, 16, 1);
    try (Store split = new Store(bounds, bounds.records(count));
        Store manual = new Store(bounds, bounds.records(count))) {
      split(split.wtx, keys, NEVER, true); // a call that affects nothing leaves no trace either
      split(split.wtx, keys, MIDDLE, true);
      split.wtx.commit();
      final XmlNodeTrx wtx = manual.wtx;
      try (XmlNodeReadOnlyTrx before = manual.session.beginNodeReadOnlyTrx(1)) {
        for (final long key : keys) {
          before.moveTo(key);
          wtx.moveTo(key);
          set(wtx, wtx.copySubtreeAsLeftSibling(before).getNodeKey() + bounds.end, "2026-03-01T00:00:00Z");
          before.moveTo(key);
          wtx.moveTo(key);
          set(wtx, wtx.copySubtreeAsRightSibling(before).getNodeKey() + bounds.start, "2026-06-01T00:00:00Z");
          set(wtx, key + bounds.city, "Munich");
          set(wtx, key + bounds.start, "2026-03-01T00:00:00Z");
          set(wtx, key + bounds.end, "2026-06-01T00:00:00Z");
        }
      }
      wtx.commit();
      assertEquals(nodes(manual.session), nodes(split.session));
      assertEquals(size(manual.path), size(split.path));
    }
  }

  private static void set(final XmlNodeTrx wtx, final long node, final String value) {
    wtx.moveTo(node);
    wtx.setValue(value);
  }

  /** Every node but the attributes, whose content is in the hash of their element. */
  private static String nodes(final XmlResourceSession session) {
    final StringBuilder nodes = new StringBuilder();
    try (XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
        nodes.append(axis.nextLong())
             .append(' ')
             .append(rtx.getKind())
             .append(' ')
             .append(rtx.getHash())
             .append(' ')
             .append(rtx.getLastModifiedRevisionNumber())
             .append('\n');
      }
    }
    return nodes.toString();
  }

  private static long size(final Path database) throws Exception {
    try (var files = Files.walk(database)) {
      return files.filter(file -> file.getFileName().toString().startsWith("sirix."))
                  .mapToLong(file -> file.toFile().length())
                  .sum();
    }
  }
}
