package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeCursor;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-912, last clause: where a record is stored, and in which layout, is not observable. Every
 * accessor without a parameter gives the same answer through the cursor of a write transaction,
 * with the record's page in the transaction or not, as through a reader of the reopened resource.
 * TXN-202 has the same rule for the owning writer; this checks it for every kind of record.
 */
@Verifies("TXN-912")
final class WriteCursorAccessorTest {

  private static final String RESOURCE = "accessors";

  /** Accessors of the transaction and not of the record the cursor is on. */
  private static final Set<String> OF_THE_TRANSACTION = Set.of("getClass", "hashCode", "toString", "notify",
      "notifyAll", "getId", "getResourceSession", "getStorageEngineReader", "getStorageEngineWriter",
      "getPageTransaction", "getPageWtx", "getPageTrx", "getUser", "getRevisionNumber", "getRevisionTimestamp",
      "getCommitCredentials", "getMaxNodeKey", "isClosed", "getUpdateOperations", "getPathSummary", "getItemList",
      "getNodeReadOnlyTrx", "getWarmBulkRecordAssembler", "getDatabaseConfiguration", "getDatabase");

  @TempDir
  Path directory;

  /**
   * Every width of a stored length, every size near the largest record in a page, and beyond a page.
   */
  private static int[] lengths() {
    return IntStream.concat(IntStream.of(0, 1, 62, 63, 64, 126, 127, 128, 500, 8_191, 8_192, 16_384, 66_000),
        IntStream.rangeClosed(960, 1_030)).toArray();
  }

  @ParameterizedTest
  @CsvSource({"FULL, NONE, true, 0", "INCREMENTAL, NONE, false, 0", "DIFFERENTIAL, FSST, false, 0",
      "SLIDING_SNAPSHOT, FSST, false, 7", "SLIDING_SNAPSHOT, NONE, true, 7"})
  void everyJsonAccessorAgreesWithAReader(final VersioningType versioning, final StringCompressionType compression,
      final boolean deweyIds, final int flushEvery) {
    final Path database = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(resource(versioning, compression, deweyIds));
    }
    // Without the containers of the markers, whose hash changes with them.
    final List<Long> keys = new ArrayList<>();
    final List<TreeMap<String, String>> written;
    try (final var db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx wtx = flushEvery == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(flushEvery, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      wtx.insertObjectAsFirstChild();
      final long object = wtx.getNodeKey();
      final long array = wtx.insertObjectRecordAsFirstChild("array", new ArrayValue()).getNodeKey();
      final List<Long> markers = new ArrayList<>();
      for (final int length : lengths()) {
        final String text = "t".repeat(length);
        final Number number = BigInteger.TEN.pow(length % 2_000).negate();
        wtx.moveTo(array);
        keys.add(wtx.insertStringValueAsFirstChild(text).getNodeKey());
        wtx.moveTo(array);
        keys.add(wtx.insertNumberValueAsFirstChild(number).getNodeKey());
        for (final ObjectRecordValue<?> value : List.<ObjectRecordValue<?>>of(new StringValue(text),
            new NumberValue(number))) {
          wtx.moveTo(object);
          keys.add(wtx.insertObjectRecordAsFirstChild("member" + keys.size(), value).getNodeKey());
        }
        wtx.moveTo(array);
        markers.add(wtx.insertNumberValueAsFirstChild(length).getNodeKey());
      }
      for (final Number number : List.<Number>of(1, -1L, Long.MAX_VALUE, 1.5f, -2.5d, new BigDecimal("1.25"))) {
        wtx.moveTo(array);
        keys.add(wtx.insertNumberValueAsFirstChild(number).getNodeKey());
        wtx.moveTo(object);
        keys.add(wtx.insertObjectRecordAsFirstChild("member" + keys.size(), new NumberValue(number)).getNodeKey());
      }
      for (final ObjectRecordValue<?> value : List.<ObjectRecordValue<?>>of(new BooleanValue(true), new NullValue(),
          new ObjectValue(), new ArrayValue())) {
        wtx.moveTo(object);
        keys.add(wtx.insertObjectRecordAsFirstChild("member" + keys.size(), value).getNodeKey());
      }
      wtx.moveTo(array);
      keys.add(wtx.insertBooleanValueAsFirstChild(true).getNodeKey());
      wtx.moveTo(array);
      keys.add(wtx.insertNullValueAsFirstChild().getNodeKey());
      wtx.moveTo(array);
      keys.add(wtx.insertObjectAsFirstChild().getNodeKey());
      wtx.moveTo(array);
      keys.add(wtx.insertArrayAsFirstChild().getNodeKey());

      written = answers(wtx, JsonNodeReadOnlyTrx.class, keys);
      wtx.commit();
      assertAnswers(written, answers(wtx, JsonNodeReadOnlyTrx.class, keys), "after the commit");
      // Each marker brings its page back into the transaction, the other records of the page stay as they
      // are.
      for (final long marker : markers) {
        wtx.moveTo(marker);
        wtx.setNumberValue(-1);
      }
      assertAnswers(written, answers(wtx, JsonNodeReadOnlyTrx.class, keys), "with the pages in the transaction");
      wtx.commit();
    }
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertAnswers(written, answers(rtx, JsonNodeReadOnlyTrx.class, keys), "after a reopen");
    }
  }

  @ParameterizedTest
  @CsvSource({"FULL, true, 0", "INCREMENTAL, false, 0", "DIFFERENTIAL, true, 0", "SLIDING_SNAPSHOT, false, 7",
      "SLIDING_SNAPSHOT, true, 7"})
  void everyXmlAccessorAgreesWithAReader(final VersioningType versioning, final boolean deweyIds,
      final int flushEvery) {
    final Path database = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openXmlDatabase(database)) {
      db.createResource(resource(versioning, StringCompressionType.NONE, deweyIds));
    }
    // Without the containers of the markers, whose hash changes with them.
    final List<Long> keys = new ArrayList<>();
    final List<TreeMap<String, String>> written;
    try (final var db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession(RESOURCE);
        final XmlNodeTrx wtx = flushEvery == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(flushEvery, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      wtx.insertElementAsFirstChild(new QNm("root"));
      final long root = wtx.getNodeKey();
      final List<Long> markers = new ArrayList<>();
      for (final int length : lengths()) {
        final String text = "t".repeat(length);
        wtx.moveTo(root);
        keys.add(wtx.insertCommentAsFirstChild(text).getNodeKey());
        wtx.moveTo(root);
        keys.add(wtx.insertPIAsFirstChild("target" + length, text).getNodeKey());
        wtx.moveTo(root);
        final long element = wtx.insertElementAsFirstChild(new QNm("urn:" + length, "p", "e" + length)).getNodeKey();
        keys.add(element);
        keys.add(wtx.insertAttribute(new QNm("urn:a", "a", "name"), text).getNodeKey());
        wtx.moveTo(element);
        keys.add(wtx.insertNamespace(new QNm("urn:" + text, "n", "")).getNodeKey());
        wtx.moveTo(element);
        keys.add(wtx.insertTextAsFirstChild(text + "t").getNodeKey());
        wtx.moveTo(root);
        markers.add(wtx.insertCommentAsFirstChild("marker").getNodeKey());
      }
      // The record of an element lists its attributes, so their number makes it outgrow a page too.
      for (int attributes = 440; attributes <= 520; attributes += 4) {
        wtx.moveTo(root);
        final long element = wtx.insertElementAsFirstChild(new QNm("wide")).getNodeKey();
        keys.add(element);
        for (int i = 0; i < attributes; i++) {
          wtx.moveTo(element);
          wtx.insertAttribute(new QNm("a" + i), "");
        }
      }

      written = answers(wtx, XmlNodeReadOnlyTrx.class, keys);
      wtx.commit();
      assertAnswers(written, answers(wtx, XmlNodeReadOnlyTrx.class, keys), "after the commit");
      for (final long marker : markers) {
        wtx.moveTo(marker);
        wtx.setValue("changed");
      }
      assertAnswers(written, answers(wtx, XmlNodeReadOnlyTrx.class, keys), "with the pages in the transaction");
      wtx.commit();
    }
    Databases.clearGlobalCaches();
    try (final var db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession(RESOURCE);
        final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertAnswers(written, answers(rtx, XmlNodeReadOnlyTrx.class, keys), "after a reopen");
    }
  }

  private static ResourceConfiguration resource(final VersioningType versioning,
      final StringCompressionType compression, final boolean deweyIds) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(versioning)
                                .stringCompressionType(compression)
                                .useDeweyIDs(deweyIds)
                                .hashType(HashType.ROLLING)
                                .descendantCounts(true)
                                .build();
  }

  /** The answers to all questions about each record, in the order of the keys. */
  private static List<TreeMap<String, String>> answers(final NodeCursor cursor, final Class<?> questions,
      final List<Long> keys) {
    final List<Method> accessors = accessors(questions);
    assertTrue(accessors.size() > 30, "the accessors are found: " + accessors);
    final List<TreeMap<String, String>> answers = new ArrayList<>(keys.size());
    for (final long key : keys) {
      final TreeMap<String, String> record = new TreeMap<>();
      for (final Method accessor : accessors) {
        // An accessor may move the cursor on its own way to an answer.
        assertTrue(cursor.moveTo(key), "record " + key);
        final Object answer = ask(cursor, accessor);
        if (answer instanceof ImmutableNode node) {
          for (final Method ofNode : accessors(accessor.getReturnType())) {
            // A record holds the keys of its name. The text is the cursor's answer, not the record's.
            if (ofNode.getName().equals("getName")) {
              continue;
            }
            record.put(accessor.getName() + "." + ofNode.getName(), text(ask(node, ofNode)));
          }
        } else {
          record.put(accessor.getName(), text(answer));
        }
      }
      answers.add(record);
    }
    return answers;
  }

  private static List<Method> accessors(final Class<?> type) {
    return Arrays.stream(type.getMethods())
                 .filter(method -> method.getParameterCount() == 0)
                 .filter(method -> method.getName().matches("(get|is|has)[A-Z].*"))
                 .filter(method -> !OF_THE_TRANSACTION.contains(method.getName()))
                 .toList();
  }

  private static Object ask(final Object record, final Method accessor) {
    try {
      return accessor.invoke(record);
    } catch (final InvocationTargetException refusal) {
      return "refused with " + refusal.getCause().getClass().getSimpleName();
    } catch (final IllegalAccessException e) {
      throw new AssertionError(accessor.getName(), e);
    }
  }

  private static String text(final Object answer) {
    return answer instanceof byte[] bytes
        ? Arrays.toString(bytes)
        : String.valueOf(answer);
  }

  private static void assertAnswers(final List<TreeMap<String, String>> expected,
      final List<TreeMap<String, String>> actual, final String context) {
    final TreeMap<String, String> differences = new TreeMap<>();
    for (int i = 0; i < expected.size(); i++) {
      for (final Map.Entry<String, String> answer : expected.get(i).entrySet()) {
        final String other = actual.get(i).get(answer.getKey());
        if (!answer.getValue().equals(other)) {
          differences.putIfAbsent(answer.getKey() + " of " + expected.get(i).get("getKind"),
              "record " + i + " first: " + shorten(answer.getValue()) + ", then " + shorten(other));
        }
      }
    }
    assertEquals(Map.of(), differences, context);
  }

  private static String shorten(final String answer) {
    return answer == null || answer.length() < 80
        ? answer
        : answer.substring(0, 80) + "... of " + answer.length() + " characters";
  }
}
