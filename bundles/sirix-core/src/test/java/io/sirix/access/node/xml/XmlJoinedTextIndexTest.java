package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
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
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.roaringbitmap.longlong.LongIterator;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-316: a text that joins its neighbour is no longer in an index or in the path statistics. */
@Verifies("JAPI-316")
final class XmlJoinedTextIndexTest {

  /** The ways to take the element from between two texts. */
  private enum Edit {
    REMOVE {
      @Override
      void apply(final XmlNodeTrx writer, final long target, final long element) {
        writer.moveTo(element);
        writer.remove();
      }
    },
    MOVE_AWAY {
      @Override
      void apply(final XmlNodeTrx writer, final long target, final long element) {
        writer.moveTo(target);
        writer.moveSubtreeToFirstChild(element);
      }
    },
    REPLACE_BY_TEXT {
      @Override
      void apply(final XmlNodeTrx writer, final long target, final long element) {
        writer.moveTo(target);
        writer.insertTextAsFirstChild("-");
        writer.commit();
        writer.moveTo(element);
        try (final var reader = writer.getResourceSession().beginNodeReadOnlyTrx()) {
          reader.moveTo(target);
          reader.moveToFirstChild();
          writer.replaceNode(reader);
        }
        writer.moveTo(target);
        writer.moveToFirstChild();
        writer.remove();
      }
    };

    abstract void apply(XmlNodeTrx writer, long target, long element);
  }

  @TempDir
  Path directory;

  /** A resource can keep a value index, path statistics or both; neither depends on the other. */
  @ParameterizedTest
  @CsvSource({"REMOVE,true,true", "REMOVE,true,false", "REMOVE,false,true", "MOVE_AWAY,true,true",
      "MOVE_AWAY,true,false", "MOVE_AWAY,false,true", "REPLACE_BY_TEXT,true,true", "REPLACE_BY_TEXT,true,false",
      "REPLACE_BY_TEXT,false,true"})
  void aJoinedTextIsNotIndexedAnyMore(final Edit edit, final boolean indexed, final boolean statistics) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(
          ResourceConfiguration.newBuilder("r").buildPathSummary(true).buildPathStatistics(statistics).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML);
        if (indexed) {
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(values), writer);
        }
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><t/><p>left<e/>right</p></r>"),
            XmlNodeTrx.Commit.No);
        writer.commit();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        final long target = writer.getNodeKey();
        writer.moveToRightSibling();
        final long parent = writer.getNodeKey();
        writer.moveToFirstChild();
        final long left = writer.getNodeKey();
        writer.moveToRightSibling();
        final long element = writer.getNodeKey();

        edit.apply(writer, target, element);

        final String joined = edit == Edit.REPLACE_BY_TEXT
            ? "left-right"
            : "leftright";
        writer.moveTo(parent);
        assertEquals(1, writer.getChildCount());
        writer.moveToFirstChild();
        assertEquals(joined, writer.getValue());
        if (indexed) {
          assertEquals(List.of(), lookup(writer, values, "left"));
          assertEquals(List.of(), lookup(writer, values, "right"));
          assertEquals(List.of(left), lookup(writer, values, joined));
        }
        writer.commit();
        if (indexed) {
          assertEquals(List.of(), lookup(writer, values, "right"));
          assertEquals(List.of(left), lookup(writer, values, joined));
        }
        if (statistics) {
          // The statistics of a writer wait for its commit.
          assertEquals(1, valuesBelow(writer, parent));
        }
      }
    }
  }

  private static long valuesBelow(final XmlNodeTrx writer, final long parent) {
    writer.moveTo(parent);
    assertEquals(new QNm("p"), writer.getName());
    final PathSummaryReader summary = writer.getPathSummary();
    assertTrue(summary.moveTo(writer.getPathNodeKey()));
    return summary.getPathNode().getStatsValueCount();
  }

  private static List<Long> lookup(final XmlNodeTrx writer, final IndexDef index, final String value) {
    final Iterator<NodeReferences> found =
        writer.getResourceSession()
              .getWtxIndexController(writer.getRevisionNumber())
              .openCASIndex(writer.getStorageEngineReader(), index,
                  new CASFilter(Set.of(), new Str(value), SearchMode.EQUAL, new XmlPCRCollector(writer)));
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
