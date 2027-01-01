/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The names that a path class stores are those of its nodes, whatever their hashes are (FMT-504).
 */
@Verifies("FMT-504")
final class PathClassNamesTest {

  private static final IndexDef PATHS = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML);
  private static final IndexDef VALUES = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 1, IndexDef.DbType.XML);
  private static final IndexDef NAMES = IndexDefs.createNameIdxDef(2, IndexDef.DbType.XML);

  /** The hash of this namespace is 0. */
  private static final String ZERO = "f5a5a608";

  @TempDir
  java.nio.file.Path directory;

  /** Loads the document, forgets everything that is not on disk, and reads. */
  private <T> T afterReopening(final String document,
      final BiFunction<XmlResourceSession, XmlNodeReadOnlyTrx, T> read) {
    final java.nio.file.Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(PATHS, VALUES, NAMES), writer);
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data");
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      return read.apply(session, reader);
    }
  }

  /**
   * A name for the dictionary of a writer that is closed is a fault of the caller, like any other
   * use.
   */
  @Test
  void aClosedWriterTakesNoNameForAPathClass() {
    final java.nio.file.Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("data")) {
        final StorageEngineWriter names;
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("known"));
          writer.commit();
          names = writer.getStorageEngineWriter();
          assertEquals("known", names.getName(names.reserveNameKey("known", NodeKind.ELEMENT), NodeKind.ELEMENT));
        }
        assertThrows(AssertionError.class, () -> names.reserveNameKey("known", NodeKind.ELEMENT));
        assertThrows(AssertionError.class, () -> names.reserveNameKey("new", NodeKind.ELEMENT));
      }
    }
  }

  private static String text(final QNm name) {
    return '{' + name.getNamespaceURI() + '}' + name;
  }

  private static List<String> classes(final PathSummaryReader summary) {
    final List<String> classes = new ArrayList<>();
    for (long key = 1; summary.moveTo(key); key++) {
      classes.add(summary.getPathKind() + " " + text(summary.getName()));
    }
    return classes;
  }

  /**
   * Each row: a document, and its path classes in the order in which their first nodes are stored.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~', value = {
      "<p:a xmlns:p=\"f5a5a608\" y=\"1\"><b/></p:a> | ELEMENT {f5a5a608}p:a, NAMESPACE {f5a5a608}p:, ATTRIBUTE {}y, ELEMENT {}b",
      "<p:a xmlns:p=\"bmgkAEr\"><b/><?t c?></p:a> | ELEMENT {bmgkAEr}p:a, NAMESPACE {bmgkAEr}p:, ELEMENT {}b, PROCESSING_INSTRUCTION {}t",
      "<Aa:BB xmlns:Aa=\"u\"/> | ELEMENT {u}Aa:BB, NAMESPACE {u}Aa:",
      "<r xmlns:Aa=\"u\" Aa:BB=\"1\"/> | ELEMENT {}r, NAMESPACE {u}Aa:, ATTRIBUTE {u}Aa:BB",
      "<r xmlns:BB=\"Aa\"/> | ELEMENT {}r, NAMESPACE {Aa}BB:",
      "<Aa:BB xmlns:Aa=\"AaAa\"><C:Ab xmlns:C=\"BBBB\"/></Aa:BB> | ELEMENT {AaAa}Aa:BB, NAMESPACE {AaAa}Aa:, ELEMENT {BBBB}C:Ab, NAMESPACE {BBBB}C:"})
  void aPathClassHasTheNamesOfItsNodes(final String document, final String classes) {
    final List<String> found = afterReopening(document, (session, _) -> {
      try (final PathSummaryReader summary = session.openPathSummary()) {
        return classes(summary);
      }
    });
    assertEquals(classes, String.join(", ", found));
  }

  /** The classes of a name below a class are those that the name has: a prefix says nothing. */
  @Test
  void aSearchBelowAClassAsksForTheExpandedName() {
    final QNm inNamespace = new QNm("u", "other", "a");
    afterReopening("<a xmlns=\"u\" a=\"1\"><b><p:a xmlns:p=\"u\"/></b></a>", (session, _) -> {
      try (final PathSummaryReader summary = session.openPathSummary()) {
        assertEquals(List.of("ELEMENT {u}a", "NAMESPACE {u}", "ATTRIBUTE {}a", "ELEMENT {u}b", "ELEMENT {u}p:a",
            "NAMESPACE {u}p:"), classes(summary));
        assertEquals(Set.of(1, 5), below(summary, inNamespace, 0, IncludeSelf.NO));
        assertEquals(Set.of(5), below(summary, inNamespace, 1, IncludeSelf.NO));
        assertEquals(Set.of(1, 5), below(summary, inNamespace, 1, IncludeSelf.YES));
        assertEquals(Set.of(5), below(summary, inNamespace, 4, IncludeSelf.YES));
        assertEquals(Set.of(), below(summary, inNamespace, 5, IncludeSelf.NO));
        assertEquals(Set.of(3), below(summary, new QNm("a"), 0, IncludeSelf.NO));
        assertEquals(Set.of(), below(summary, new QNm("u", "", "c"), 0, IncludeSelf.YES));
      }
      return null;
    });
  }

  private static Set<Integer> below(final PathSummaryReader summary, final QNm name, final long key,
      final IncludeSelf includeSelf) {
    return summary.matchDescendants(name, key, includeSelf).stream().boxed().collect(Collectors.toSet());
  }

  /** What is stored, and that a path class is no occurrence of its name. */
  @Test
  void theKeysAreThoseOfTheDictionary() {
    afterReopening("<Aa:BB xmlns:Aa=\"" + ZERO + "\"><b/></Aa:BB>", (session, reader) -> {
      try (final PathSummaryReader summary = session.openPathSummary()) {
        summary.moveTo(1);
        assertEquals(List.of(0, "Aa".hashCode(), "Aa".hashCode() + 1), List.of(summary.getPathNode().getURIKey(),
            summary.getPathNode().getPrefixKey(), summary.getPathNode().getLocalNameKey()));
        reader.moveTo(1);
        assertEquals(1, reader.getNameCount("Aa", NodeKind.ELEMENT));
        assertEquals(1, reader.getNameCount("BB", NodeKind.ELEMENT));
        assertEquals(1, reader.getNameCount("b", NodeKind.ELEMENT));
        reader.moveToFirstChild();
        summary.moveTo(reader.getPathNodeKey());
        assertEquals(List.of(-1, -1, "b".hashCode()), List.of(summary.getPathNode().getURIKey(),
            summary.getPathNode().getPrefixKey(), summary.getPathNode().getLocalNameKey()));
      }
      return null;
    });
  }

  /**
   * The indexes and filters that go through the path classes answer for the names of the document.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '~',
      value = {"<p:a xmlns:p=\"f5a5a608\" y=\"1\"><b/></p:a> | f5a5a608 | p | a | | | y | | | b",
          "<Aa:BB xmlns:Aa=\"u\" Aa:BB=\"1\"><b/></Aa:BB> | u | Aa | BB | u | Aa | BB | | | b"})
  void everyWayThroughThePathClassesFindsTheNodes(final String document, final String uri, final String prefix,
      final String local, final String attributeUri, final String attributePrefix, final String attributeLocal,
      final String childUri, final String childPrefix, final String childLocal) {
    final QNm root = name(uri, prefix, local);
    final QNm attribute = name(attributeUri, attributePrefix, attributeLocal);
    final QNm child = name(childUri, childPrefix, childLocal);
    afterReopening(document, (session, reader) -> {
      final var controller = session.getRtxIndexController(reader.getRevisionNumber());
      final var pages = reader.getStorageEngineReader();
      final var collector = new XmlPCRCollector(reader);
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      final long rootKey = reader.getNodeKey();
      reader.moveToFirstChild();
      final long childKey = reader.getNodeKey();
      reader.moveTo(rootKey);
      reader.moveToAttributeByName(attribute);
      final long attributeKey = reader.getNodeKey();
      final Path<QNm> attributePath = new Path<QNm>().child(root).attribute(attribute);
      try (final PathSummaryReader summary = session.openPathSummary()) {
        assertAll(
            () -> assertEquals(Set.of(rootKey),
                nodes(controller.openPathIndex(pages, PATHS,
                    new PathFilter(Set.of(new Path<QNm>().child(root)), collector))),
                "PATH index, root element"),
            () -> assertEquals(Set.of(childKey),
                nodes(controller.openPathIndex(pages, PATHS,
                    new PathFilter(Set.of(new Path<QNm>().child(root).child(child)), collector))),
                "PATH index, child"),
            () -> assertEquals(Set.of(attributeKey),
                nodes(controller.openPathIndex(pages, PATHS, new PathFilter(Set.of(attributePath), collector))),
                "PATH index, attribute"),
            () -> assertEquals(Set.of(attributeKey),
                nodes(controller.openCASIndex(pages, VALUES,
                    new CASFilter(Set.of(attributePath), new Str("1"), SearchMode.EQUAL, collector))),
                "CAS index"),
            () -> assertEquals(Set.of(childKey),
                nodes(controller.openNameIndex(pages, NAMES, new NameFilter(Set.of(child), Set.of()))), "NAME index"),
            () -> assertEquals(1, summary.match(root, 0, NodeKind.ELEMENT).cardinality(), "classes of the root"),
            () -> assertEquals(1, summary.match(child, 0).cardinality(), "classes of the child"),
            () -> assertEquals(1, summary.match(attribute, 0, NodeKind.ATTRIBUTE).cardinality(), "of the attribute"),
            () -> assertEquals(1,
                summary.matchDescendants(child, Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IncludeSelf.NO)
                       .cardinality(),
                "classes of the child below the document"));
      }
      return null;
    });
  }

  private static QNm name(final String uri, final String prefix, final String local) {
    return new QNm(uri == null
        ? ""
        : uri,
        prefix == null
            ? ""
            : prefix,
        local);
  }

  private static Set<Long> nodes(final Iterator<NodeReferences> answer) {
    final Set<Long> found = new TreeSet<>();
    answer.forEachRemaining(references -> references.getNodeKeys().forEach(found::add));
    return found;
  }

  /** The same names, with a rename onto the hash of the old name, a revert and an older revision. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRenameAndARevertKeepTheNames(final VersioningType versioning) {
    final java.nio.file.Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("data").buildPathSummary(true).versioningApproach(versioning).build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm(ZERO, "Aa", "C"));
        writer.commit();
        writer.setName(new QNm("AaAa", "BB", "Aa"));
        writer.commit();
        writer.insertElementAsFirstChild(new QNm("BBBB", "C", "Ab"));
        writer.commit();
        writer.revertTo(1);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    final List<List<String>> stored = new ArrayList<>();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data")) {
      for (int revision = 1; revision <= 4; revision++) {
        try (final PathSummaryReader summary = session.openPathSummary(revision)) {
          stored.add(classes(summary));
        }
      }
    }
    final List<String> first = List.of("ELEMENT {" + ZERO + "}Aa:C");
    final List<String> second = List.of("ELEMENT {AaAa}BB:Aa");
    assertEquals(List.of(first, second, List.of("ELEMENT {AaAa}BB:Aa", "ELEMENT {BBBB}C:Ab"), first), stored);
  }
}
