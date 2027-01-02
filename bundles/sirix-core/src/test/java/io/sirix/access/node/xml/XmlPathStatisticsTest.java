/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-321: after every edit the statistics of a path count the texts and attributes the document
 * has there.
 */
@Verifies("JAPI-321")
final class XmlPathStatisticsTest {

  /**
   * Keys: r 1, t 2, its attribute 3, moved 4, p 5, left 6, e 7, its text 8, right 9, comment 10,
   * instruction 11, a second t 12 with the attribute 13 and other 14.
   */
  private static final String DOCUMENT =
      "<r><t k=\"v\">moved</t><p>left<e>inner</e>right<!--comment--><?target content?></p><t k=\"w\">other</t></r>";

  private enum Edit {
    NOTHING(0) {
      @Override
      void apply(final XmlNodeTrx writer) {
        // The loaded document.
      }
    },
    MOVE_TEXT_TO_TEXT(6) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToRightSibling(4);
      }
    },
    MOVE_TEXT_BEFORE_TEXT(5) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToFirstChild(4);
      }
    },
    MOVE_TEXT_BETWEEN_ELEMENT_AND_TEXT(7) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToRightSibling(4);
      }
    },
    MOVE_TEXT_ALONE(10) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToRightSibling(4);
      }
    },
    MOVE_ELEMENT_WITH_ATTRIBUTE(7) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToFirstChild(2);
      }
    },
    MOVE_ELEMENT_FROM_BETWEEN_TEXTS(2) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToFirstChild(7);
      }
    },
    MOVE_COMMENT(2) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToFirstChild(10);
      }
    },
    MOVE_INSTRUCTION(2) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.moveSubtreeToFirstChild(11);
      }
    },
    REMOVE_COMMENT(10) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.remove();
      }
    },
    REMOVE_INSTRUCTION(11) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.remove();
      }
    },
    REMOVE_ELEMENT(5) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.remove();
      }
    },
    CHANGE_COMMENT(10) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setValue("aaaa");
      }
    },
    CHANGE_INSTRUCTION(11) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setValue("aaaa");
      }
    },
    RENAME_ONE_OF_TWO_ELEMENTS(2) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setName(new QNm("new"));
      }
    },
    RENAME_TO_THE_NAME_OF_ANOTHER(2) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setName(new QNm("p"));
      }
    },
    RENAME_THE_ONLY_ONE(7) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setName(new QNm("new"));
      }
    },
    RENAME_ONE_OF_TWO_ATTRIBUTES(3) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setName(new QNm("new"));
      }
    },
    CHANGE_ATTRIBUTE(3) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setValue("changed");
      }
    },
    CHANGE_TEXT(4) {
      @Override
      void apply(final XmlNodeTrx writer) {
        writer.setValue("changed");
      }
    };

    /** Where the cursor stands when the edit begins. */
    private final long start;

    Edit(final long start) {
      this.start = start;
    }

    abstract void apply(XmlNodeTrx writer);
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(Edit.class)
  void theStatisticsCountTheValuesTheDocumentHas(final Edit edit) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("db"))) {
      database.createResource(
          ResourceConfiguration.newBuilder("r").buildPathSummary(true).buildPathStatistics(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
        writer.commit();
        assertTrue(writer.moveTo(edit.start));

        edit.apply(writer);
        // The statistics of a writer wait for its commit.
        writer.commit();

        final Map<Long, List<String>> document = valuesByPath(writer);
        final PathSummaryReader summary = writer.getPathSummary();
        document.forEach((path, values) -> {
          assertTrue(summary.moveTo(path));
          final PathNode statistics = summary.getPathNode();
          final String at = "path class " + path + " holds " + values;
          assertEquals(values.size(), statistics.getStatsValueCount(), at);
          // A bound that left the path is marked; an unmarked one is the bound of the values.
          if (!values.isEmpty() && !statistics.isStatsMinDirty()) {
            assertEquals(values.getFirst(), string(statistics.getStatsMinBytes()), at);
          }
          if (!values.isEmpty() && !statistics.isStatsMaxDirty()) {
            assertEquals(values.getLast(), string(statistics.getStatsMaxBytes()), at);
          }
        });
      }
    }
  }

  private static String string(final byte[] value) {
    return new String(value, StandardCharsets.UTF_8);
  }

  /**
   * The sorted values of the texts and attributes of each path class that a node of the document is
   * in.
   */
  private static Map<Long, List<String>> valuesByPath(final XmlNodeTrx writer) {
    final Map<Long, List<String>> values = new TreeMap<>();
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    final var nodes = new DescendantAxis(writer, IncludeSelf.YES);
    while (nodes.hasNext()) {
      final long node = nodes.nextLong();
      if (writer.getKind() == NodeKind.ELEMENT || writer.getKind() == NodeKind.PROCESSING_INSTRUCTION) {
        values.computeIfAbsent(writer.getPathNodeKey(), path -> new ArrayList<>());
      } else if (writer.getKind() == NodeKind.TEXT) {
        final String value = writer.getValue();
        writer.moveToParent();
        values.computeIfAbsent(writer.getPathNodeKey(), path -> new ArrayList<>()).add(value);
        writer.moveTo(node);
      }
      for (int i = 0; i < writer.getAttributeCount(); i++) {
        writer.moveToAttribute(i);
        values.computeIfAbsent(writer.getPathNodeKey(), path -> new ArrayList<>()).add(writer.getValue());
        writer.moveTo(node);
      }
    }
    values.values().forEach(Collections::sort);
    return values;
  }
}
