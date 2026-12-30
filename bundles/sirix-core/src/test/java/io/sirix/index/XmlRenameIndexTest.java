package io.sirix.index;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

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
            <r><a><x xmlns:p="urn:p" p:v="same">text<!--comment--><?pi data?><x/></x></a>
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

  @Property(tries = 24)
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
          final StringBuilder document = new StringBuilder("<r>");
          for (int i = 0, count = 2 + random.nextInt(5); i < count; i++) {
            final String name = name(random);
            document.append('<').append(name).append("><x v=\"").append(random.nextInt(3))
                    .append("\">").append(random.nextInt(3)).append("</x></").append(name).append('>');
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
            writer.commit();
          }
          for (int revision = 1; revision <= 4; revision++) {
            compareRevision(session, revision, revision);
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
    session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(path(id), cas(id), name(id)), writer);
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
    final var view = storage.hasTrxIntentLog() ? storage.getTransactionView() : storage;
    assertAll(
        () -> assertEquals(entries(HOTLongIndexReader.create(view, IndexType.PATH, id).iterator()),
            entries(HOTLongIndexReader.create(view, IndexType.PATH, 0).iterator()), "PATH"),
        () -> assertEquals(entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, id).iterator()),
            entries(HOTIndexReader.create(view, CASKeySerializer.INSTANCE, IndexType.CAS, 0).iterator()), "CAS"),
        () -> assertEquals(entries(HOTIndexReader.create(view, NameKeySerializer.INSTANCE, IndexType.NAME, name(id).getID()).iterator()),
            entries(HOTIndexReader.create(view, NameKeySerializer.INSTANCE, IndexType.NAME, name(0).getID()).iterator()), "NAME"));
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
