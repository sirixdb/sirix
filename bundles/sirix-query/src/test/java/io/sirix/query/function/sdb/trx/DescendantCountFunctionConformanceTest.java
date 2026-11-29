/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.sdb.trx;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountReference;
import io.sirix.counts.CountModel.Settings;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountOracle;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.node.NodeKind;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-701: {@code sdb:descendant-count} answers the TXN-901 count as {@code xs:long} on a resource
 * with descendant counts (CONF-110), and raises {@code sdb:SIRIXDBF0007} for every node, leaves
 * included, on a resource without them. It never returns 0 as a stand-in and never counts by
 * traversal.
 *
 * <p>
 * Written from {@code spec/QRY-query-execution.md} (QRY-701) before the implementation exists
 * (CONV-103); planned until descendant-count step 2 lands ({@link CountSteps}). The expected values
 * come from the independent TXN-901 oracle ({@link CountOracle}), read through the Java API at the
 * same revision, never from the function under test. Each case runs for JSON and XML, with counts
 * on under {@code hashType} NONE and ROLLING and with counts off, on the document root, a container
 * and a leaf, on the latest revision and on an older one opened by revision number.
 */
final class DescendantCountFunctionConformanceTest {

  /** QRY-701's error code: the next unused code in the SirixDB function namespaces. */
  private static final QNm REFUSAL = new QNm(SDBFun.SDB_NSURI, SDBFun.SDB_PREFIX, "SIRIXDBF0007");

  private static final String DATABASE = "counts-db";

  private static final String JSON_RESOURCE = "counts-json";

  /** {@code BasicXmlDBStore.create} names the first resource of a collection {@code resource1}. */
  private static final String XML_RESOURCE = "resource1";

  private static final String JSON = "[{\"a\":[1,2,{\"b\":true}],\"c\":\"x\",\"d\":{}},3]";

  private static final String XML = "<r xmlns:p=\"urn:p\" a=\"v\"><x>t</x><!--c--><?pi d?><y p:b=\"w\"/></r>";

  /** Which node of the fixture a case asks about. */
  enum Target {
    ROOT, CONTAINER, LEAF
  }

  @TempDir
  Path directory;

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final Settings setting : Settings.values()) {
        for (final Target target : Target.values()) {
          for (final boolean older : new boolean[] {false, true}) {
            cases.add(Arguments.of(model, setting, target, older));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} olderRevision={3}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "QRY-701")
  @DisplayName("QRY-701: sdb:descendant-count answers the TXN-901 count as xs:long, or raises sdb:SIRIXDBF0007")
  void answersOrRefuses(final CountModel model, final Settings setting, final Target target, final boolean older)
      throws Exception {
    final Fixture fixture = model == CountModel.JSON
        ? jsonFixture(setting)
        : xmlFixture(setting);
    final int revision = older
        ? 1
        : 2;
    final long key = fixture.keys[revision][target.ordinal()];
    final String node = "sdb:select-item(" + fixture.doc(revision) + ", " + key + ")";
    try (final Session session = fixture.open()) {
      if (setting.counts) {
        final long expected = fixture.expected[revision][target.ordinal()];
        assertEquals(Long.toString(expected), session.run("sdb:descendant-count(" + node + ")"),
            "QRY-701: the TXN-901 count of the " + target + " in revision " + revision);
        assertEquals("true", session.run("sdb:descendant-count(" + node + ") instance of xs:long"),
            "QRY-701: the count is typed xs:long");
      } else {
        final QueryException refused =
            assertThrows(QueryException.class, () -> session.run("sdb:descendant-count(" + node + ")"),
                "QRY-701: a resource without counts MUST raise, not return 0, for the " + target);
        assertEquals(REFUSAL, refused.getCode(), refused.getMessage());
        assertEquals("SIRIXDBF0007", refused.getCode().getLocalName());
        assertTrue(refused.getMessage().contains(fixture.resource),
            "QRY-701: the message names the resource: " + refused.getMessage());
        assertTrue(refused.getMessage().contains(CountSeam.SETTING),
            "QRY-701: the message names the descendantCounts setting: " + refused.getMessage());
        assertEquals("caught",
            session.run("try { sdb:descendant-count(" + node + ") } catch sdb:SIRIXDBF0007 { 'caught' }"),
            "QRY-701: a try/catch in the query sees sdb:SIRIXDBF0007");
      }
      // A query that does not call the function is unaffected by the setting.
      assertEquals("1", session.run("count(" + fixture.doc(revision) + ")"));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Fixtures: revision 1 is the stored document, revision 2 adds one container
  // ---------------------------------------------------------------------------------------------

  /** One resource with the keys and oracle counts of each target, per revision (index 1 and 2). */
  private final class Fixture {
    final CountModel model;

    final Settings setting;

    final Path location;

    final String resource;

    final long[][] keys = new long[3][Target.values().length];

    final long[][] expected = new long[3][Target.values().length];

    Fixture(final CountModel model, final Settings setting, final Path location, final String resource) {
      this.model = model;
      this.setting = setting;
      this.location = location;
      this.resource = resource;
    }

    String doc(final int revision) {
      return (model == CountModel.JSON
          ? "jn:doc('"
          : "xn:doc('") + DATABASE + "','" + resource + "', " + revision + ")";
    }

    Session open() {
      return model == CountModel.JSON
          ? new Session(jsonStore(setting, location))
          : new Session(xmlStore(setting, location));
    }
  }

  /** A store with its query context and compile chain. */
  private static final class Session implements AutoCloseable {
    private final AutoCloseable store;

    private final SirixQueryContext context;

    private final SirixCompileChain chain;

    Session(final BasicJsonDBStore store) {
      this.store = store;
      this.context = SirixQueryContext.createWithJsonStore(store);
      this.chain = SirixCompileChain.createWithJsonStore(store);
    }

    Session(final BasicXmlDBStore store) {
      this.store = store;
      this.context = SirixQueryContext.createWithNodeStore(store);
      this.chain = SirixCompileChain.createWithNodeStore(store);
    }

    String run(final String query) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
        new Query(chain, query).serialize(context, writer);
      }
      return out.toString(StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws Exception {
      chain.close();
      context.close();
      store.close();
    }
  }

  private static BasicJsonDBStore jsonStore(final Settings setting, final Path location) {
    final BasicJsonDBStore.Builder builder =
        BasicJsonDBStore.newBuilder().location(location).hashType(setting.hashKind);
    CountSeam.invoke(builder, "descendantCounts", "QRY-701", CountSteps.COUNTS, new Class<?>[] {boolean.class},
        setting.counts);
    return builder.build();
  }

  private static BasicXmlDBStore xmlStore(final Settings setting, final Path location) {
    final BasicXmlDBStore.Builder builder = BasicXmlDBStore.newBuilder().location(location).hashType(setting.hashKind);
    CountSeam.invoke(builder, "descendantCounts", "QRY-701", CountSteps.COUNTS, new Class<?>[] {boolean.class},
        setting.counts);
    return builder.build();
  }

  private Fixture jsonFixture(final Settings setting) {
    final Fixture fixture = new Fixture(CountModel.JSON, setting, directory.resolve("json-" + setting), JSON_RESOURCE);
    try (final BasicJsonDBStore store = jsonStore(setting, fixture.location)) {
      final JsonDBCollection collection = store.create(DATABASE, JSON_RESOURCE, JSON);
      try (final JsonResourceSession session = collection.getDatabase().beginResourceSession(JSON_RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          assertTrue(writer.moveToFirstChild());
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"n\":[1,{\"m\":null}]}"),
              JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        for (final int revision : new int[] {1, 2}) {
          try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
            record(fixture, revision, setting.counts
                ? CountOracle.expectedCounts(reader)
                : null, reader.getNodeKey(), firstChildKey(reader), firstLeafKey(reader));
          }
        }
      }
    }
    return fixture;
  }

  private Fixture xmlFixture(final Settings setting) {
    final Fixture fixture = new Fixture(CountModel.XML, setting, directory.resolve("xml-" + setting), XML_RESOURCE);
    try (final BasicXmlDBStore store = xmlStore(setting, fixture.location)) {
      final XmlDBCollection collection = store.create(DATABASE, new DocumentParser(XML));
      try (final XmlResourceSession session = collection.getDatabase().beginResourceSession(XML_RESOURCE)) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          assertTrue(writer.moveToFirstChild());
          writer.insertElementAsFirstChild(new QNm("n"));
          writer.commit();
        }
        for (final int revision : new int[] {1, 2}) {
          try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
            record(fixture, revision, setting.counts
                ? CountOracle.expectedCounts(reader)
                : null, reader.getNodeKey(), firstChildKey(reader), firstLeafKey(reader));
          }
        }
      }
    }
    return fixture;
  }

  private static void record(final Fixture fixture, final int revision, final Long2LongOpenHashMap oracle,
      final long root, final long container, final long leaf) {
    final long[] keys = {root, container, leaf};
    for (final Target target : Target.values()) {
      final long key = keys[target.ordinal()];
      fixture.keys[revision][target.ordinal()] = key;
      fixture.expected[revision][target.ordinal()] = oracle == null || target == Target.LEAF
          ? 0
          : oracle.get(key);
    }
  }

  @Test
  void leafSelectorsDescendFromTheDocumentRoot() {
    for (final CountModel model : CountModel.values()) {
      final Path database = model.create(directory,
          ResourceConfiguration.newBuilder(CountModel.RESOURCE).hashKind(HashType.ROLLING).useDeweyIDs(false).build());
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, model == CountModel.JSON
              ? "[1]"
              : "<r>t</r>");
          writer.commit();
        }
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          final long leaf = model == CountModel.JSON
              ? firstLeafKey((JsonNodeReadOnlyTrx) reader)
              : firstLeafKey((XmlNodeReadOnlyTrx) reader);
          assertTrue(reader.moveTo(leaf));
          assertEquals(model == CountModel.JSON
              ? "1"
              : "t", reader.getValue());
        }
      }
    }
  }

  private static long firstChildKey(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild());
    final long key = reader.getNodeKey();
    assertTrue(CountOracle.isContainer(reader.getKind()), "the fixture's first child is a container");
    reader.moveToDocumentRoot();
    return key;
  }

  private static long firstChildKey(final XmlNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild());
    final long key = reader.getNodeKey();
    assertEquals(NodeKind.ELEMENT, reader.getKind());
    reader.moveToDocumentRoot();
    return key;
  }

  /** The first leaf in document order: a record without a first child that is not a container. */
  private static long firstLeafKey(final JsonNodeReadOnlyTrx reader) {
    for (final long nodeKey : CountReference.preorder(CountModel.JSON, reader)) {
      assertTrue(reader.moveTo(nodeKey));
      if (!CountOracle.isContainer(reader.getKind()) && !reader.isFusedSyntheticChild()) {
        final long key = reader.getNodeKey();
        reader.moveToDocumentRoot();
        return key;
      }
    }
    throw new AssertionError("the JSON fixture has a leaf");
  }

  private static long firstLeafKey(final XmlNodeReadOnlyTrx reader) {
    for (final long nodeKey : CountReference.preorder(CountModel.XML, reader)) {
      assertTrue(reader.moveTo(nodeKey));
      if (reader.getKind() == NodeKind.TEXT) {
        final long key = reader.getNodeKey();
        reader.moveToDocumentRoot();
        return key;
      }
    }
    throw new AssertionError("the XML fixture has a text leaf");
  }
}
