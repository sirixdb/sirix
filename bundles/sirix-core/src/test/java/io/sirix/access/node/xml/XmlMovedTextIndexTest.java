/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.roaringbitmap.longlong.LongIterator;

import java.io.File;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-316: a moved text is in the value indexes at its new place only, whether it joins a text
 * there or not.
 */
@Verifies("JAPI-316")
final class XmlMovedTextIndexTest {

  private static final long MOVED = 3;
  private static final long PARENT = 4;

  /** Where the text goes, and the value it has there. */
  private enum Place {
    RIGHT_OF_TEXT("leftmoved"), LEFT_OF_TEXT("movedleft"), FIRST_CHILD("movedleft"), RIGHT_OF_ELEMENT("movedright");

    private final String joined;

    Place(final String joined) {
      this.joined = joined;
    }
  }

  @TempDir
  File directory;

  @ParameterizedTest
  @CsvSource({"RIGHT_OF_TEXT,true", "LEFT_OF_TEXT,true", "FIRST_CHILD,true", "RIGHT_OF_ELEMENT,true",
      "RIGHT_OF_TEXT,false", "LEFT_OF_TEXT,false", "FIRST_CHILD,false", "RIGHT_OF_ELEMENT,false"})
  void aMovedTextIsIndexedAtItsNewPlaceOnly(final Place place, final boolean joins) {
    final var path = directory.toPath().resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML);
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(values), writer);
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><t>moved</t><p>" + (joins
            ? "left<e/>right"
            : "<!--c--><e/><!--c-->") + "</p></r>"), XmlNodeTrx.Commit.No);
        writer.commit();

        writer.moveTo(PARENT);
        switch (place) {
          case RIGHT_OF_TEXT -> {
            writer.moveToFirstChild();
            writer.moveSubtreeToRightSibling(MOVED);
          }
          case LEFT_OF_TEXT -> {
            writer.moveToFirstChild();
            writer.moveSubtreeToLeftSibling(MOVED);
          }
          case FIRST_CHILD -> writer.moveSubtreeToFirstChild(MOVED);
          case RIGHT_OF_ELEMENT -> {
            writer.moveToFirstChild();
            writer.moveToRightSibling();
            writer.moveSubtreeToRightSibling(MOVED);
          }
        }
        writer.commit();

        final String value = joins
            ? place.joined
            : "moved";
        final List<Long> texts = new ArrayList<>();
        writer.moveTo(PARENT);
        for (boolean child = writer.moveToFirstChild(); child; child = writer.moveToRightSibling()) {
          if (writer.isText() && writer.getValue().equals(value)) {
            texts.add(writer.getNodeKey());
          }
        }
        assertEquals(1, texts.size());
        assertEquals(texts, lookup(writer, values, value, Set.of()), "over every path");
        assertEquals(texts, lookup(writer, values, value, Set.of(Path.parse("/r/p"))), "at the new place");
        assertEquals(List.of(), lookup(writer, values, value, Set.of(Path.parse("/r/t"))), "at the former place");
        if (joins) {
          assertEquals(List.of(), lookup(writer, values, "moved", Set.of()));
        }
      }
    }
  }

  private static List<Long> lookup(final XmlNodeTrx writer, final IndexDef index, final String value,
      final Set<Path<QNm>> paths) {
    final Iterator<NodeReferences> found =
        writer.getResourceSession()
              .getWtxIndexController(writer.getRevisionNumber())
              .openCASIndex(writer.getStorageEngineReader(), index,
                  new CASFilter(paths, new Str(value), SearchMode.EQUAL, new XmlPCRCollector(writer)));
    final List<Long> keys = new ArrayList<>();
    while (found.hasNext()) {
      final LongIterator nodes = found.next().getNodeKeys().getLongIterator();
      while (nodes.hasNext()) {
        keys.add(nodes.next());
      }
    }
    return keys;
  }
}
