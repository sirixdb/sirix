/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.ForwardingJsonNodeReadOnlyTrx;
import io.sirix.access.trx.node.xml.ForwardingXmlNodeReadOnlyTrx;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-112 (descendant-count option and honest refusal): {@code Builder.descendantCounts(boolean)}
 * and {@code ResourceConfiguration.hasDescendantCounts()} for the default, true, false and the
 * refused hash combination; {@code getDescendantCount()} refusing with
 * {@link UnsupportedOperationException} on every node kind of a resource without counts, from a
 * read-only transaction on an old revision, from the writer and through a forwarding transaction,
 * with the cursor unchanged and the transaction usable; exact TXN-901 counts where counts exist;
 * and the stable manifest entries. The JSON replay validators' gating is in
 * {@code io.sirix.service.json.replay.DescendantCountReplayValidatorConformanceTest}.
 *
 * <p>
 * Written from {@code spec/JAPI-java-api.md} alone, before the implementation (CONV-103); planned
 * at descendant-count step 2 ({@link CountSteps#COUNTS}).
 */
final class DescendantCountApiConformanceTest {

  /**
   * JSON fixture: object, an array inside an array (the only plain ARRAY record: an array that is an
   * object member is one fused record), fused members of every kind, an empty object and array.
   */
  static final String JSON = "{\"a\":[1,[2],{\"b\":null,\"s\":\"x\",\"t\":true}],\"e\":{},\"f\":[],\"n\":2.5}";

  /**
   * XML fixture: namespaces and attributes at two depths, text, a comment and a processing
   * instruction.
   */
  static final String XML =
      "<r xmlns:p=\"urn:p\" a=\"1\"><p:c b=\"2\" xmlns:q=\"urn:q\">t<!--k--><?pi d?><e/></p:c>u</r>";

  @TempDir
  Path temporary;

  private Path fixture(final CountModel model, final CountModel.Settings settings) {
    final Path database = model.create(temporary, settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? JSON
            : XML);
        writer.commit();
      }
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.moveToTopLevel(writer);
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "{\"z\":[0]}"
            : "<z>0</z>");
        writer.commit();
      }
    }
    return database;
  }

  // ---------------------------------------------------------------------------------------------
  // Builder and accessor
  // ---------------------------------------------------------------------------------------------

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = {"JAPI-112", "CONF-110"})
  @DisplayName("JAPI-112: the builder default, true and false are reported by hasDescendantCounts()")
  void builderAndAccessorReportTheSetting() {
    assertTrue(CountSeam.hasDescendantCounts(ResourceConfiguration.newBuilder("d").build()), "default true");
    assertTrue(CountSeam.hasDescendantCounts(CountSeam.builder("t", true).build()));
    assertFalse(CountSeam.hasDescendantCounts(CountSeam.builder("f", false).build()));
    assertTrue(CountSeam.hasDescendantCounts(CountSeam.builder("r", true).hashKind(HashType.ROLLING).build()),
        "ROLLING with counts is legal");
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = {"JAPI-112", "CONF-110"})
  @DisplayName("JAPI-112: build() refuses ROLLING without counts with IllegalArgumentException")
  void buildRefusesHashesWithoutCounts() {
    final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
        () -> CountSeam.builder("r", false).hashKind(HashType.ROLLING).build());
    assertTrue(refusal.getMessage().contains(CountSeam.SETTING), refusal.getMessage());
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "JAPI-112")
  @DisplayName("JAPI-112: the stable manifest lists Builder.descendantCounts and hasDescendantCounts")
  void stableManifestListsBothMembers() throws Exception {
    Path directory = Path.of("").toAbsolutePath();
    while (directory != null && !Files.isDirectory(directory.resolve("spec"))) {
      directory = directory.getParent();
    }
    assertTrue(directory != null, "the test runs inside the repository");
    final String manifest = Files.readString(directory.resolve("spec").resolve("JAPI-stable-api-manifest.md"));
    assertTrue(manifest.contains("[stable] public Builder descendantCounts("), "Builder.descendantCounts is stable");
    assertTrue(manifest.contains("[stable] public boolean hasDescendantCounts()"), "hasDescendantCounts is stable");
    assertTrue(CountSeam.builderOptionExists(), "the builder exposes the option");
  }

  // ---------------------------------------------------------------------------------------------
  // Honest refusal without counts
  // ---------------------------------------------------------------------------------------------

  /** Where a refusal is asked from. */
  enum Source {
    LATEST_READER, OLD_REVISION_READER, WRITER, FORWARDING
  }

  static Stream<Arguments> refusalCases() {
    return Stream.of(CountModel.values())
                 .flatMap(model -> Stream.of(Source.values()).map(source -> Arguments.of(model, source)));
  }

  @ParameterizedTest
  @MethodSource("refusalCases")
  @CountPlanned(step = CountSteps.COUNTS, value = "JAPI-112")
  @DisplayName("JAPI-112: without counts getDescendantCount() refuses on every node kind, cursor unchanged, trx usable")
  void refusesOnEveryNodeKindWithoutCounts(final CountModel model, final Source source) {
    final Path database = fixture(model, CountModel.Settings.NO_COUNTS);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertFalse(CountSeam.hasDescendantCounts(session.getResourceConfig()));
      switch (source) {
        case LATEST_READER -> {
          try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
            assertRefusesEverywhere(model, reader, Function.identity());
          }
        }
        case OLD_REVISION_READER -> {
          try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
            assertRefusesEverywhere(model, reader, Function.identity());
          }
        }
        case WRITER -> {
          try (final NodeTrx writer = session.beginNodeTrx()) {
            assertRefusesEverywhere(model, writer, Function.identity());
            writer.rollback();
          }
        }
        case FORWARDING -> {
          try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
            assertRefusesEverywhere(model, reader, CountApiForwarding::forwarding);
          }
        }
      }
    }
  }

  /** Visits every node, attributes and namespaces included, and asks each for its count. */
  private static void assertRefusesEverywhere(final CountModel model, final NodeReadOnlyTrx trx,
      final Function<NodeReadOnlyTrx, NodeReadOnlyTrx> view) {
    final NodeCursor cursor = (NodeCursor) trx;
    final NodeReadOnlyTrx asked = view.apply(trx);
    cursor.moveToDocumentRoot();
    int visited = 0;
    final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
    do {
      visited += refuseHere(trx, asked, kinds);
      if (model == CountModel.XML && trx instanceof XmlNodeReadOnlyTrx xml && xml.isElement()) {
        final long element = xml.getNodeKey();
        for (int i = 0; i < xml.getAttributeCount(); i++) {
          assertTrue(xml.moveToAttribute(i));
          visited += refuseHere(trx, asked, kinds);
          assertTrue(xml.moveTo(element));
        }
        for (int i = 0; i < xml.getNamespaceCount(); i++) {
          assertTrue(xml.moveToNamespace(i));
          visited += refuseHere(trx, asked, kinds);
          assertTrue(xml.moveTo(element));
        }
      }
    } while (moveToNextInDocumentOrder(cursor));
    assertTrue(visited > 5, "the fixture visits root, containers and leaves");
    if (model == CountModel.XML) {
      assertTrue(kinds.containsAll(EnumSet.of(NodeKind.XML_DOCUMENT, NodeKind.ELEMENT, NodeKind.TEXT, NodeKind.COMMENT,
          NodeKind.PROCESSING_INSTRUCTION, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE)), kinds::toString);
    } else {
      assertTrue(
          kinds.containsAll(EnumSet.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY, NodeKind.NUMBER_VALUE)),
          kinds::toString);
    }
  }

  private static int refuseHere(final NodeReadOnlyTrx trx, final NodeReadOnlyTrx asked, final Set<NodeKind> kinds) {
    final long before = trx.getNodeKey();
    kinds.add((NodeKind) ((NodeCursor) trx).getKind());
    final UnsupportedOperationException refusal = assertThrows(UnsupportedOperationException.class,
        asked::getDescendantCount, "no number, not even 0, on a resource without counts");
    final String message = String.valueOf(refusal.getMessage());
    assertTrue(message.contains(CountSeam.SETTING), "names descendantCounts: " + message);
    assertTrue(message.contains(CountModel.RESOURCE), "names the resource: " + message);
    assertEquals(before, trx.getNodeKey(), "the cursor stays where it was");
    assertTrue(trx.moveTo(before), "the transaction stays usable");
    return 1;
  }

  /** Preorder over first-child/right-sibling links, the cursor's own navigation. */
  private static boolean moveToNextInDocumentOrder(final NodeCursor cursor) {
    if (cursor.moveToFirstChild()) {
      return true;
    }
    do {
      if (cursor.moveToRightSibling()) {
        return true;
      }
    } while (cursor.moveToParent());
    return false;
  }

  // ---------------------------------------------------------------------------------------------
  // Exact counts where counts exist
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> countedCases() {
    return Stream.of(CountModel.values())
                 .flatMap(model -> Stream.of(CountModel.Settings.withCounts())
                                         .map(settings -> Arguments.of(model, settings)));
  }

  @ParameterizedTest
  @MethodSource("countedCases")
  @CountPlanned(step = CountSteps.COUNTS, value = {"JAPI-112", "TXN-901"})
  @DisplayName("JAPI-112: with counts the call returns the TXN-901 count for containers and 0 for leaves, attributes, namespaces")
  void returnsExactCountsWithCounts(final CountModel model, final CountModel.Settings settings) {
    final Path database = fixture(model, settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      assertTrue(CountSeam.hasDescendantCounts(session.getResourceConfig()));
      for (int revision = 1; revision <= 2; revision++) {
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          model.assertExact(reader, "revision " + revision);
          model.assertExact(CountApiForwarding.forwarding(reader), "forwarding, revision " + revision);
          if (reader instanceof XmlNodeReadOnlyTrx xml) {
            assertAttributesAndNamespacesReportZero(xml);
          }
        }
      }
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.assertExact(writer, "writer");
      }
    }
  }

  private static void assertAttributesAndNamespacesReportZero(final XmlNodeReadOnlyTrx xml) {
    xml.moveToDocumentRoot();
    int seen = 0;
    do {
      if (xml.isElement()) {
        final long element = xml.getNodeKey();
        for (int i = 0; i < xml.getAttributeCount(); i++) {
          assertTrue(xml.moveToAttribute(i));
          assertEquals(0, xml.getDescendantCount(), "an attribute is a leaf");
          seen++;
          assertTrue(xml.moveTo(element));
        }
        for (int i = 0; i < xml.getNamespaceCount(); i++) {
          assertTrue(xml.moveToNamespace(i));
          assertEquals(0, xml.getDescendantCount(), "a namespace is a leaf");
          seen++;
          assertTrue(xml.moveTo(element));
        }
      }
    } while (moveToNextInDocumentOrder(xml));
    assertEquals(4, seen, "the fixture holds two attributes and two namespaces");
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = {"JAPI-112", "TXN-901"})
  @DisplayName("JAPI-112: the document root reports the number of counted records, 0 on an empty container")
  void rootAndEmptyContainerCounts(final CountModel model) {
    final Path database = fixture(model, CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
      final NodeCursor cursor = (NodeCursor) reader;
      cursor.moveToDocumentRoot();
      // JSON: object, a, 1, array, 2, object, b, s, t, e, f, n = 12 records (fused members count once);
      // XML: r, c, t, comment, pi, e, u = 7.
      assertEquals(model == CountModel.JSON
          ? 12
          : 7, reader.getDescendantCount());
      assertEquals(model.recordsInRevision(reader), reader.getDescendantCount());
    }
  }

  /** Forwarding views over a reader, to exercise every forwarding implementation. */
  static final class CountApiForwarding {
    private CountApiForwarding() {}

    static NodeReadOnlyTrx forwarding(final NodeReadOnlyTrx trx) {
      if (trx instanceof JsonNodeReadOnlyTrx json) {
        return new ForwardingJsonNodeReadOnlyTrx() {
          @Override
          public JsonNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
            return json;
          }

          @Override
          public SirixDeweyID getDeweyID() {
            return json.getDeweyID();
          }
        };
      }
      final XmlNodeReadOnlyTrx xml = (XmlNodeReadOnlyTrx) trx;
      return new ForwardingXmlNodeReadOnlyTrx() {
        @Override
        public XmlNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
          return xml;
        }
      };
    }
  }
}
