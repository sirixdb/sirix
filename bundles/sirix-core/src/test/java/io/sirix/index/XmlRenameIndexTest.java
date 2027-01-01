package io.sirix.index;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.hot.CASKeySerializer;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.HOTLongIndexReader;
import io.sirix.index.hot.NameKeySerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("TXN-911")
final class XmlRenameIndexTest {
  @Test
  void mergeAndSplitWithAttributesNamespacesAndValues() throws Exception {
    final Path directory = Files.createTempDirectory("xml-rename-index");
    final Path databasePath = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
        createIndexes(session, writer, 0);
        shred(writer, """
            <r><a><x xmlns:p="urn:p" p:v="same">text<!--comment--><?pi data?><x/></x></a>\
            <b><x xmlns:p="urn:p" p:v="same">text<!--comment--><?pi data?><x/></x></b><b><x/></b></r>
            """);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToRightSibling());
        final long renamed = writer.getNodeKey();
        writer.setName(new QNm("a"));
        compareFresh(session, writer, 1);
        writer.commit();

        assertTrue(writer.moveTo(renamed));
        writer.setName(new QNm("b"));
        compareFresh(session, writer, 2);
        writer.commit();

        assertTrue(writer.moveTo(renamed));
        writer.setName(new QNm("c"));
        writer.rollback();
        compare(writer, 2);
        for (int revision = 1; revision <= 2; revision++) {
          compareRevision(session, revision, revision);
        }
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
    }
  }

  @Test
  void anExclusiveRenameToANewPathRetainsUnrestrictedEntries() throws Exception {
    final Path directory = Files.createTempDirectory("xml-rename-index-exclusive");
    final Path databasePath = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
        createIndexes(session, writer, 0);
        shred(writer, "<r><b><x v='same'>text</x></b></r>");
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        writer.setName(new QNm("a"));
        compareFresh(session, writer, 1);
        writer.commit();
        compareRevision(session, 1, 1);
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
    }
  }

  @Test
  void leafRenameMaintainsAttributesAndNamespacesWithoutChildren() throws Exception {
    final Path directory = Files.createTempDirectory("xml-rename-index-leaf");
    final Path databasePath = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
        createIndexes(session, writer, 0);
        shred(writer, "<r><a xmlns:p='urn:p' p:v='same'/><b xmlns:p='urn:p' p:v='same'/><b/></r>");
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToRightSibling());
        writer.setName(new QNm("a"));
        compareFresh(session, writer, 1);
        assertTrue(writer.moveToRightSibling());
        writer.setName(new QNm("a"));
        compareFresh(session, writer, 2);
        writer.commit();
        compareRevision(session, 1, 2);
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
    }
  }

  @Test
  @Verifies("TXN-913")
  void restrictedIndexesTrackExclusiveRenameMembership() throws Exception {
    final Path directory = Files.createTempDirectory("xml-rename-restricted-index");
    final Path databasePath = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
        final var entering = Set.of("/r/a", "/r/a/x", "/r/a/x/@v", "/r/a/x/pi");
        final var leaving = Set.of("/r/b", "/r/b/x", "/r/b/x/@v", "/r/b/x/pi");
        final var retained = Set.of("/r/a/x", "/r/b/x");
        final var restrictions = List.of(entering, leaving, retained);
        createRestrictedIndexes(session, writer, restrictions, 0);
        shred(writer, "<r><b>root<x v='same'>text<!--comment--><?pi data?></x></b><unrelated/></r>");
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long root = writer.getNodeKey();
        writer.setName(new QNm("a"));
        createRestrictedIndexes(session, writer, restrictions, 3);
        compareRestricted(writer, 3);
        writer.commit();
        assertTrue(writer.moveTo(root));
        writer.setName(new QNm("b"));
        createRestrictedIndexes(session, writer, restrictions, 6);
        compareRestricted(writer, 6);
        writer.commit();

        // The same restrictions must also follow classes that are reassigned during a merge.
        assertTrue(writer.moveTo(root));
        writer.insertElementAsRightSibling(new QNm("a"));
        writer.insertElementAsFirstChild(new QNm("x"));
        assertTrue(writer.moveTo(root));
        writer.setName(new QNm("a"));
        createRestrictedIndexes(session, writer, restrictions, 9);
        compareRestricted(writer, 9);
        writer.rollback();
        compareRestricted(writer, 6);
        for (int revision = 1; revision <= 2; revision++) {
          try (var reader = session.beginNodeReadOnlyTrx(revision)) {
            compareRestricted(reader, revision * 3);
          }
        }
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
    }
  }

  @Test
  @Verifies("TXN-913")
  void restrictedPathIndexTracksNamespaceOnlyLeafInBothDirections() throws Exception {
    checkSingleIndexRename(false, true);
  }

  @Test
  void casIndexTracksAttributeOnlyLeafInBothDirections() throws Exception {
    checkSingleIndexRename(true, false);
  }

  private static void checkSingleIndexRename(final boolean values, final boolean namespace) throws Exception {
    final Path directory = Files.createTempDirectory("xml-rename-single-index");
    final Path databasePath = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
        final var controller = session.getWtxIndexController(writer.getRevisionNumber());
        final var paths = Set.of(parse("/r/a//*", PathParser.Type.XML), parse("/r/a/@v", PathParser.Type.XML));
        controller.createIndexes(Set.of(values
            ? IndexDefs.createCASIdxDef(false, Type.STR, paths, 0, IndexDef.DbType.XML)
            : IndexDefs.createPathIdxDef(paths, 0, IndexDef.DbType.XML)), writer);
        shred(writer, namespace
            ? "<r><b xmlns:p='urn:p'/></r>"
            : "<r><a v='same'/><b v='same'/></r>");
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        if (!namespace) {
          assertTrue(writer.moveToRightSibling());
        }
        final long root = writer.getNodeKey();
        for (int id = 1; id <= 2; id++) {
          writer.setName(new QNm(id == 1
              ? "a"
              : "b"));
          controller.createIndexes(Set.of(values
              ? IndexDefs.createCASIdxDef(false, Type.STR, paths, id, IndexDef.DbType.XML)
              : IndexDefs.createPathIdxDef(paths, id, IndexDef.DbType.XML)), writer);
          final var view = writer.getStorageEngineReader().getTransactionView();
          if (id == 1) {
            assertTrue(values
                ? !entries(
                    HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, id).iterator()).isEmpty()
                : !entries(HOTLongIndexReader.create(view, IndexType.PATH, id).iterator()).isEmpty());
          }
          if (values) {
            assertEquals(entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, id).iterator()),
                entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, 0).iterator()));
          } else {
            assertEquals(entries(HOTLongIndexReader.create(view, IndexType.PATH, id).iterator()),
                entries(HOTLongIndexReader.create(view, IndexType.PATH, 0).iterator()));
          }
          assertTrue(writer.moveTo(root));
        }
        writer.commit();
      }
    } finally {
      Databases.removeDatabase(databasePath);
      Files.deleteIfExists(directory);
    }
  }

  private static void createRestrictedIndexes(final XmlResourceSession session, final XmlNodeTrx writer,
      final List<Set<String>> restrictions, final int offset) {
    final var controller = session.getWtxIndexController(writer.getRevisionNumber());
    for (int i = 0; i < restrictions.size(); i++) {
      final var paths =
          new HashSet<>(restrictions.get(i).stream().map(path -> parse(path, PathParser.Type.XML)).toList());
      controller.createIndexes(Set.of(IndexDefs.createPathIdxDef(paths, offset + i, IndexDef.DbType.XML),
          IndexDefs.createCASIdxDef(false, Type.STR, paths, offset + i, IndexDef.DbType.XML)), writer);
    }
  }

  private static void compareRestricted(final XmlNodeReadOnlyTrx trx, final int offset) {
    final var storage = trx.getStorageEngineReader();
    final var view = storage.hasTrxIntentLog()
        ? storage.getTransactionView()
        : storage;
    for (int i = 0; i < 3; i++) {
      comparePathAndCas(view, i, offset + i);
    }
  }

  private static void comparePathAndCas(final StorageEngineReader view, final int maintained, final int fresh) {
    assertAll(
        () -> assertEquals(entries(HOTLongIndexReader.create(view, IndexType.PATH, fresh).iterator()),
            entries(HOTLongIndexReader.create(view, IndexType.PATH, maintained).iterator()), "PATH " + maintained),
        () -> assertEquals(
            entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, fresh).iterator()),
            entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, maintained).iterator()),
            "CAS " + maintained));
  }

  @Property(tries = 24)
  @Verifies("TXN-913")
  void eachRevisionAgreesWithAFreshBuild(@ForAll final long seed) throws Exception {
    for (final VersioningType versioning : VersioningType.values()) {
      final Random random = new Random(seed);
      final Path directory = Files.createTempDirectory("xml-rename-index-property");
      final Path databasePath = directory.resolve("db");
      Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
      try (var database = Databases.openXmlDatabase(databasePath)) {
        database.createResource(ResourceConfiguration.newBuilder("res").versioningApproach(versioning).build());
        try (var session = database.beginResourceSession("res"); var writer = session.beginNodeTrx()) {
          createIndexes(session, writer, 0);
          final var restrictions = List.of(Set.of("/r/a//x", "/r/b/x", "/r/a/x/@v"));
          createRestrictedIndexes(session, writer, restrictions, 100);
          final StringBuilder document = new StringBuilder("<r>");
          for (int i = 0, count = 2 + random.nextInt(5); i < count; i++) {
            final String name = name(random);
            document.append('<')
                    .append(name)
                    .append("><x v=\"")
                    .append(random.nextInt(3))
                    .append("\">")
                    .append(random.nextInt(3))
                    .append("</x></")
                    .append(name)
                    .append('>');
          }
          shred(writer, document.append("</r>").toString());
          for (int revision = 1; revision <= 4; revision++) {
            for (int step = 0; step < 3; step++) {
              final List<Long> elements = new ArrayList<>();
              writer.moveToDocumentRoot();
              final var axis = new DescendantAxis(writer);
              while (axis.hasNext()) {
                final long key = axis.nextLong();
                if (writer.isElement() && !writer.getName().getLocalName().equals("r")) {
                  elements.add(key);
                }
              }
              assertTrue(writer.moveTo(elements.get(random.nextInt(elements.size()))));
              writer.setName(new QNm(name(random)));
              if (random.nextBoolean()) {
                writer.insertElementAsFirstChild(new QNm(name(random)));
                writer.insertTextAsFirstChild("value" + random.nextInt(3));
              }
            }
            compareFresh(session, writer, revision);
            createRestrictedIndexes(session, writer, restrictions, 100 + revision);
            final var view = writer.getStorageEngineReader().getTransactionView();
            for (int previous = 0; previous < revision; previous++) {
              comparePathAndCas(view, 100 + previous, 100 + revision);
            }
            writer.commit();
          }
          for (int revision = 1; revision <= 4; revision++) {
            compareRevision(session, revision, revision);
            try (var reader = session.beginNodeReadOnlyTrx(revision)) {
              for (int previous = 0; previous < revision; previous++) {
                comparePathAndCas(reader.getStorageEngineReader(), 100 + previous, 100 + revision);
              }
            }
          }
        }
      } finally {
        Databases.removeDatabase(databasePath);
        Files.deleteIfExists(directory);
      }
    }
  }

  private static String name(final Random random) {
    return switch (random.nextInt(3)) {
      case 0 -> "a";
      case 1 -> "b";
      default -> "x";
    };
  }

  private static void shred(final XmlNodeTrx writer, final String xml) {
    new XmlShredder.Builder(writer, XmlShredder.createStringReader(xml), InsertPosition.AS_FIRST_CHILD).build().call();
  }

  private static IndexDef path(final int id) {
    return IndexDefs.createPathIdxDef(Set.of(), id, IndexDef.DbType.XML);
  }

  private static IndexDef cas(final int id) {
    return IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), id, IndexDef.DbType.XML);
  }

  private static IndexDef name(final int id) {
    return IndexDefs.createNameIdxDef(id, IndexDef.DbType.XML);
  }

  private static void createIndexes(final XmlResourceSession session, final XmlNodeTrx writer, final int id) {
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(Set.of(path(id), cas(id), name(id)), writer);
  }

  private static void compareFresh(final XmlResourceSession session, final XmlNodeTrx writer, final int id) {
    createIndexes(session, writer, id);
    compare(writer, id);
  }

  private static void compareRevision(final XmlResourceSession session, final int revision, final int id) {
    try (var reader = session.beginNodeReadOnlyTrx(revision)) {
      compare(reader, id);
    }
  }

  private static void compare(final XmlNodeReadOnlyTrx trx, final int id) {
    final var storage = trx.getStorageEngineReader();
    final var view = storage.hasTrxIntentLog()
        ? storage.getTransactionView()
        : storage;
    assertAll(
        () -> assertEquals(entries(HOTLongIndexReader.create(view, IndexType.PATH, id).iterator()),
            entries(HOTLongIndexReader.create(view, IndexType.PATH, 0).iterator()), "PATH"),
        () -> assertEquals(
            entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, id).iterator()),
            entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, 0).iterator()), "CAS"),
        () -> assertEquals(
            entries(
                HOTIndexReader.create(view, NameKeySerializer.INSTANCE, IndexType.NAME, name(id).getID()).iterator()),
            entries(
                HOTIndexReader.create(view, NameKeySerializer.INSTANCE, IndexType.NAME, name(0).getID()).iterator()),
            "NAME"));
  }

  private static <K> Map<K, String> entries(final Iterator<Map.Entry<K, NodeReferences>> iterator) {
    final Map<K, String> entries = new HashMap<>();
    iterator.forEachRemaining(entry -> {
      final long[] keys = entry.getValue().getNodeKeys().toArray();
      if (keys.length != 0) {
        entries.put(entry.getKey(), Arrays.toString(keys));
      }
    });
    return entries;
  }
}
