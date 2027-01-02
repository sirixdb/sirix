/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.filter.FilterAxis;
import io.sirix.axis.filter.xml.WildcardFilter;
import io.sirix.axis.filter.xml.XmlNameFilter;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Names with one hash stay different names in every place that asks for one (TXN-921): elements,
 * attributes, prefixes, namespace URIs, the path summary, the name index, axis filters and the
 * counts, over revisions, revert and reopening.
 */
final class CollidingXmlNamesTest {

  /** "Aa" and "BB" have one hash, and so has any text that differs in these two letters only. */
  private static final String DOCUMENT = "<Aa xmlns:Aa=\"urn:Aa\" xmlns:BB=\"urn:BB\"><BB Aa=\"1\" BB=\"2\"/>"
      + "<Aa:Aa Aa:Aa=\"3\" BB:Aa=\"4\"/><BB:BB/><Aa:BB/><BB:Aa/><Aa/></Aa>";
  private static final String CHANGED =
      DOCUMENT.replace("<BB Aa=\"1\" BB=\"2\"/>", "<BB BB=\"2\"/>").replace("<Aa/></Aa>", "<BB/></Aa>");

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-921")
  void namesWithOneHashStayApart(final VersioningType versioning) {
    assertEquals("urn:Aa".hashCode(), "urn:BB".hashCode());
    final Path path = directory.resolve("store");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .buildPathSummary(true)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML)), writer);
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
        writer.commit();

        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToLastChild();
        writer.setName(new QNm("BB"));
        writer.moveToParent();
        writer.moveToFirstChild();
        writer.moveToAttributeByName(new QNm("Aa"));
        writer.remove();
        writer.commit();

        writer.revertTo(1);
        writer.commit();
        check(session);
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data")) {
      check(session);
    }
  }

  private static void check(final XmlResourceSession session) {
    for (final int revision : new int[] {1, 2, 3}) {
      final boolean changed = revision == 2;
      assertEquals(changed
          ? CHANGED
          : DOCUMENT, print(session, revision));
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        assertEquals(changed
            ? List.of("Aa")
            : List.of("Aa", "Aa"),
            names(new FilterAxis<>(new DescendantAxis(reader), new XmlNameFilter(reader, "Aa")), reader));
        assertEquals(changed
            ? List.of("BB", "BB")
            : List.of("BB"),
            names(new FilterAxis<>(new DescendantAxis(reader), new XmlNameFilter(reader, "BB")), reader));
        assertEquals(List.of("Aa:BB"),
            names(new FilterAxis<>(new DescendantAxis(reader), new XmlNameFilter(reader, "Aa:BB")), reader));
        final WildcardFilter prefix = new WildcardFilter(reader, "BB", WildcardFilter.EType.PREFIX);
        final List<String> attributes = new ArrayList<>();
        reader.moveToDocumentRoot();
        for (final var elements = new DescendantAxis(reader); elements.hasNext();) {
          final long element = elements.nextLong();
          for (int i = 0; i < reader.getAttributeCount(); i++) {
            reader.moveToAttribute(i);
            if (prefix.filter()) {
              attributes.add(reader.getName() + "=" + reader.getValue());
            }
            reader.moveTo(element);
          }
        }
        assertEquals(List.of("BB:Aa=4"), attributes);
        reader.moveToDocumentRoot();
        assertEquals(changed
            ? List.of("BB", "BB:BB", "Aa:BB", "BB")
            : List.of("BB", "BB:BB", "Aa:BB"),
            names(new FilterAxis<>(new DescendantAxis(reader),
                new WildcardFilter(reader, "BB", WildcardFilter.EType.LOCALNAME)), reader));
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        // Prefixes and local names of a kind share a dictionary.
        assertEquals(changed
            ? 5
            : 6, reader.getNameCount("Aa", NodeKind.ELEMENT));
        assertEquals(changed
            ? 6
            : 5, reader.getNameCount("BB", NodeKind.ELEMENT));
        assertEquals(changed
            ? 3
            : 4, reader.getNameCount("Aa", NodeKind.ATTRIBUTE));
        assertEquals(2, reader.getNameCount("BB", NodeKind.ATTRIBUTE));

        final var controller = session.getRtxIndexController(revision);
        final IndexDef index =
            controller.getIndexes().getIndexDefs().stream().filter(IndexDef::isNameIndex).findFirst().orElseThrow();
        final Map<String, Integer> sizes = new HashMap<>();
        for (final String name : List.of("Aa", "BB")) {
          final List<Long> found = new ArrayList<>();
          controller.openNameIndex(reader.getStorageEngineReader(), index, controller.createNameFilter(Set.of(name)))
                    .forEachRemaining(references -> references.getNodeKeys().forEach(found::add));
          for (final long node : found) {
            assertTrue(reader.moveTo(node));
            assertEquals(new QNm(name), reader.getName());
          }
          sizes.put(name, found.size());
        }
        assertEquals(changed
            ? Map.of("Aa", 1, "BB", 3)
            : Map.of("Aa", 3, "BB", 2), sizes, "revision " + revision);
      }
      try (final PathSummaryReader summary = session.openPathSummary(revision)) {
        for (final String name : List.of("Aa", "BB")) {
          final BitSet paths = summary.match(new QNm(name), 0);
          assertTrue(paths.cardinality() > 0);
          paths.stream().forEach(path -> {
            assertTrue(summary.moveTo(path));
            assertEquals(name, summary.getName().getLocalName());
          });
        }
      }
    }
  }

  private static List<String> names(final Axis axis, final XmlNodeReadOnlyTrx reader) {
    final List<String> names = new ArrayList<>();
    while (axis.hasNext()) {
      axis.nextLong();
      names.add(reader.getName().toString());
    }
    return names;
  }

  private static String print(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }
}
