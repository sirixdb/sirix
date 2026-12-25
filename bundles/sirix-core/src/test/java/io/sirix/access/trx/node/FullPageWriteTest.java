package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-912: a write takes effect, however full the pages are that hold the records it changes. A
 * page holds up to 1,024 records in at most 256 KiB, and every rewrite of a record takes new room
 * in it.
 */
@Verifies("TXN-912")
final class FullPageWriteTest {

  private static final String RESOURCE = "full-page";

  /** Rewrites of one long text that leave a page of any filling without room. */
  private static final int REWRITES_THAT_FILL_A_PAGE = 320;

  @TempDir
  Path directory;

  private Path database;

  @BeforeEach
  void setUp() {
    database = directory.resolve("db");
    Databases.clearGlobalCaches();
  }

  @AfterEach
  void tearDown() {
    Databases.clearGlobalCaches();
  }

  /** The program of issue #1694 and that of issue #1696. */
  @ParameterizedTest
  @CsvSource({"13, 10000", "13, 12000", "250, 1000", "300, 900", "600, 800", "1000, 950"})
  void everyLongStringOfAnObjectCanBeChangedInOneTransaction(final int members, final int length) {
    createJson(builder -> builder);
    final List<Long> keys = new ArrayList<>();
    writeJson(wtx -> {
      wtx.insertObjectAsFirstChild();
      final long object = wtx.getNodeKey();
      for (int i = 0; i < members; i++) {
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild("member" + i, new StringValue("short" + i));
        keys.add(wtx.getNodeKey());
      }
      wtx.commit();
      for (int i = 0; i < members; i++) {
        wtx.moveTo(keys.get(i));
        wtx.setStringValue(text(i, length));
        assertEquals(text(i, length), wtx.getValue(), "right after the change of member " + i);
      }
      assertTexts(wtx, keys, length);
      wtx.commit();
    });
    readJson(rtx -> assertTexts(rtx, keys, length));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aCommitThatCompressesStringsKeepsEveryStringOfAFullPage(final VersioningType versioning) {
    createJson(builder -> builder.versioningApproach(versioning).stringCompressionType(StringCompressionType.FSST));
    final List<Long> elements = new ArrayList<>();
    final List<Long> members = new ArrayList<>();
    writeJson(wtx -> {
      wtx.insertArrayAsFirstChild();
      final long array = wtx.getNodeKey();
      for (int i = 0; i < 900; i++) {
        wtx.moveTo(array);
        elements.add(wtx.insertStringValueAsLastChild(text(i, 300)).getNodeKey());
      }
      wtx.moveTo(array);
      wtx.insertObjectAsLastChild();
      final long object = wtx.getNodeKey();
      // The rest of the first page and the whole second one hold members, a record kind of their own.
      for (int i = 0; i < 1_100; i++) {
        wtx.moveTo(object);
        wtx.insertObjectRecordAsLastChild("member" + i, new StringValue(text(i, 300)));
        members.add(wtx.getNodeKey());
      }
      wtx.commit();
      assertTexts(wtx, elements, 300);
      assertTexts(wtx, members, 300);
    });
    readJson(rtx -> {
      assertTexts(rtx, elements, 300);
      assertTexts(rtx, members, 300);
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aBooleanOfAnArrayCanBeChangedInEveryRevision(final VersioningType versioning) {
    createJson(builder -> builder.versioningApproach(versioning));
    writeJson(wtx -> {
      wtx.insertArrayAsFirstChild();
      final long array = wtx.getNodeKey();
      final long[] booleans = new long[80];
      for (int i = 0; i < booleans.length; i++) {
        wtx.moveTo(array);
        booleans[i] = wtx.insertBooleanValueAsLastChild(false).getNodeKey();
      }
      wtx.moveTo(array);
      final long counter = wtx.insertNumberValueAsLastChild(0).getNodeKey();
      wtx.commit();
      for (int i = 0; i < booleans.length; i++) {
        // The change before it brings the page into the transaction, the boolean not yet.
        wtx.moveTo(counter);
        wtx.setNumberValue(i);
        wtx.moveTo(booleans[i]);
        wtx.setBooleanValue(true);
        assertTrue(wtx.getBooleanValue(), "right after the change in revision " + wtx.getRevisionNumber());
        wtx.commit();
      }
      for (final long key : booleans) {
        wtx.moveTo(key);
        assertTrue(wtx.getBooleanValue());
      }
    });
  }

  @Test
  void aRenameInAFullPageKeepsPrefixAndNamespace() {
    createXml(builder -> builder);
    final List<Long> elements = new ArrayList<>();
    final Consumer<XmlNodeReadOnlyTrx> check = trx -> {
      for (int i = 0; i < elements.size(); i++) {
        trx.moveTo(elements.get(i));
        final QNm name = trx.getName();
        assertEquals("p" + i + ":renamed" + i + " in urn:" + i,
            name.getPrefix() + ":" + name.getLocalName() + " in " + name.getNamespaceURI());
      }
    };
    writeXml(wtx -> {
      final long root = insertRoot(wtx);
      final long text = insertPadding(wtx, root);
      for (int i = 0; i < 200; i++) {
        wtx.moveTo(root);
        elements.add(wtx.insertElementAsFirstChild(new QNm("e")).getNodeKey());
      }
      fillPage(wtx, text);
      for (int i = 0; i < elements.size(); i++) {
        wtx.moveTo(elements.get(i));
        wtx.setName(new QNm("urn:" + i, "p" + i, "renamed" + i));
      }
      check.accept(wtx);
      wtx.commit();
    });
    readXml(check);
  }

  @Test
  void aMoveInAFullPageKeepsTheHashesOfTheNewAncestors() {
    createXml(FullPageWriteTest::hashed);
    writeXml(wtx -> {
      final long root = insertRoot(wtx);
      final long text = insertPadding(wtx, root);
      final List<Long> parents = insertParents(wtx, root);
      final List<Long> moved = new ArrayList<>();
      for (int i = 0; i < 3 * parents.size(); i++) {
        wtx.moveTo(root);
        moved.add(wtx.insertElementAsFirstChild(new QNm("moved")).getNodeKey());
      }
      fillPage(wtx, text);
      for (int i = 0; i < moved.size(); i++) {
        wtx.moveTo(parents.get(i % parents.size()));
        wtx.moveToFirstChild();
        wtx.moveSubtreeToFirstChild(moved.get(i));
        assertHashes(wtx, "after move " + i);
      }
      wtx.commit();
    });
    readXml(rtx -> assertHashes(rtx, "after a reopen"));
  }

  @Test
  void anInsertInAFullPageKeepsTheHashesOfItsAncestors() {
    createXml(FullPageWriteTest::hashed);
    writeXml(wtx -> {
      final long root = insertRoot(wtx);
      final long text = insertPadding(wtx, root);
      final List<Long> parents = insertParents(wtx, root);
      fillPage(wtx, text);
      for (int round = 0; round < 3; round++) {
        for (final long parent : parents) {
          wtx.moveTo(parent);
          wtx.moveToFirstChild();
          wtx.insertElementAsFirstChild(new QNm("inserted"));
          assertHashes(wtx, "after an insert in round " + round);
        }
      }
      wtx.commit();
    });
    readXml(rtx -> assertHashes(rtx, "after a reopen"));
  }

  @Test
  void anImportIntoAFullPageKeepsTheHashesOfItsElements() {
    createXml(FullPageWriteTest::hashed);
    writeXml(wtx -> {
      final long root = insertRoot(wtx);
      final long text = insertPadding(wtx, root);
      fillPage(wtx, text);
      for (int i = 0; i < 3; i++) {
        wtx.moveTo(root);
        wtx.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<imported>" + "<child/>".repeat(130) + "</imported>"));
        assertHashes(wtx, "after import " + i);
      }
    });
    readXml(rtx -> assertHashes(rtx, "after a reopen"));
  }

  @Test
  void anImportThatFillsItsPageKeepsTheHashOfItsRoot() {
    createXml(FullPageWriteTest::hashed);
    writeXml(wtx -> {
      final long root = insertRoot(wtx);
      wtx.moveTo(root);
      // The count and the hash of the root of the import are stored last. The page is full by then:
      // the long comments leave less room than one more needs, the ever shorter ones take the rest.
      final StringBuilder xml = new StringBuilder("<imported>");
      for (int i = 0; i < 1_000; i++) {
        xml.append("<!--").append(text(i, Math.clamp(990 - i, 1, 300))).append("-->");
      }
      wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml.append("</imported>").toString()));
      assertHashes(wtx, "after the import");
    });
    readXml(rtx -> assertHashes(rtx, "after a reopen"));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aHashStaysValidWhenARecordLeavesItsPageWithoutStoredChildCounts(final VersioningType versioning) {
    createXml(builder -> hashed(builder).versioningApproach(versioning).storeChildCount(false));
    writeXml(wtx -> {
      insertRoot(wtx);
      final long first = wtx.insertElementAsFirstChild(new QNm("first")).getNodeKey();
      final long second = wtx.insertElementAsRightSibling(new QNm("second")).getNodeKey();
      final long child = wtx.insertElementAsFirstChild(new QNm("child")).getNodeKey();
      final long next = wtx.insertElementAsRightSibling(new QNm("next")).getNodeKey();
      wtx.moveTo(first);
      wtx.moveSubtreeToFirstChild(child);
      wtx.moveTo(next);
      wtx.moveSubtreeToRightSibling(child);
      // An element's record lists its attributes: this many do not fit into a page.
      for (final long element : new long[] {first, second}) {
        for (int i = 0; i < 600; i++) {
          wtx.moveTo(element);
          wtx.insertAttribute(new QNm("attribute" + i), "value");
        }
      }
      wtx.commit();
      assertHashes(wtx, "after the commit");
    });
    readXml(rtx -> assertHashes(rtx, "after a reopen"));
  }

  private static ResourceConfiguration.Builder hashed(final ResourceConfiguration.Builder builder) {
    return builder.hashType(HashType.ROLLING).descendantCounts(true);
  }

  private static long insertRoot(final XmlNodeTrx wtx) {
    return wtx.insertElementAsFirstChild(new QNm("root")).getNodeKey();
  }

  private static long insertPadding(final XmlNodeTrx wtx, final long root) {
    wtx.moveTo(root);
    return wtx.insertCommentAsFirstChild("padding").getNodeKey();
  }

  /** Rewrites one text of the first page until the page has no room for a longer record. */
  private static void fillPage(final XmlNodeTrx wtx, final long comment) {
    wtx.moveTo(comment);
    for (int i = 0; i < REWRITES_THAT_FILL_A_PAGE; i++) {
      wtx.setValue(text(i, 850 + i % 2));
    }
    for (int length = 512; length > 0; length /= 2) {
      wtx.setValue("x".repeat(length));
      wtx.setValue("x".repeat(length - 1));
    }
  }

  /**
   * Elements with 62 and with 126 descendants. One of the next three below their first child makes
   * the stored count, which may need another byte, the first field that changes in their record.
   */
  private static List<Long> insertParents(final XmlNodeTrx wtx, final long root) {
    final List<Long> parents = new ArrayList<>();
    for (final int descendants : new int[] {62, 62, 62, 126, 126, 126}) {
      wtx.moveTo(root);
      parents.add(wtx.insertElementAsFirstChild(new QNm("parent")).getNodeKey());
      wtx.insertElementAsFirstChild(new QNm("child"));
      for (int i = 1; i < descendants; i++) {
        wtx.insertElementAsRightSibling(new QNm("child"));
      }
    }
    return parents;
  }

  private static void assertHashes(final XmlNodeTrx wtx, final String context) {
    RollingHashOracle.assertStoredHashesEqualFullRehash(
        key -> wtx.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1), context);
  }

  private static void assertHashes(final NodeReadOnlyTrx rtx, final String context) {
    RollingHashOracle.assertStoredHashesEqualFullRehash(
        key -> rtx.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1), context);
  }

  private static void assertTexts(final JsonNodeReadOnlyTrx trx, final List<Long> keys, final int length) {
    for (int i = 0; i < keys.size(); i++) {
      assertTrue(trx.moveTo(keys.get(i)));
      assertEquals(text(i, length), trx.getValue(), "text " + i);
    }
  }

  /** A text of its own for every seed, with words that a string compression finds. */
  private static String text(final int seed, final int length) {
    final Random random = new Random(seed);
    final StringBuilder text = new StringBuilder(length + 16).append(seed).append(' ');
    while (text.length() < length) {
      text.append("value").append(random.nextInt(1_000)).append(' ');
    }
    text.setLength(length);
    return text.toString();
  }

  private void createJson(final UnaryOperator<ResourceConfiguration.Builder> settings) {
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(settings.apply(ResourceConfiguration.newBuilder(RESOURCE)).build());
    }
  }

  private void createXml(final UnaryOperator<ResourceConfiguration.Builder> settings) {
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openXmlDatabase(database)) {
      db.createResource(settings.apply(ResourceConfiguration.newBuilder(RESOURCE)).build());
    }
  }

  private void writeJson(final Consumer<JsonNodeTrx> writer) {
    try (final var db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      writer.accept(wtx);
    }
  }

  private void writeXml(final Consumer<XmlNodeTrx> writer) {
    try (final var db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession(RESOURCE);
        final XmlNodeTrx wtx = session.beginNodeTrx()) {
      writer.accept(wtx);
    }
  }

  /** Reads the newest revision with nothing left in memory from the writer. */
  private void readJson(final Consumer<JsonNodeReadOnlyTrx> reader) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      reader.accept(rtx);
    }
  }

  private void readXml(final Consumer<XmlNodeReadOnlyTrx> reader) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession(RESOURCE);
        final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      reader.accept(rtx);
    }
  }
}
