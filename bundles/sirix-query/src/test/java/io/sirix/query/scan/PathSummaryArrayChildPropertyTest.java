/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.summary.PathSummaryWriter;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A synthetic ARRAY child is unique, and its exact lookup and counts agree with the document. */
@Isolated
@Verifies("TXN-914")
final class PathSummaryArrayChildPropertyTest {
  private static final String[] SOURCES = {"left", "right"};
  private static final String[] FIELDS = {"a", "b", "singleton", "fresh"};

  @TempDir
  private Path directory;

  @ParameterizedTest
  @ValueSource(longs = {42L, 19L, 2909L, 10101L, 1234567L, -51L})
  void exactArrayChildrenAndCountsSurviveRandomHistories(final long seed) {
    final Random random = new Random(seed);
    final Path databasePath = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (final var database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .buildPathSummary(true)
                                                   .buildPathStatistics(true)
                                                   .useDeweyIDs(true)
                                                   .build());
      try (final var session = database.beginResourceSession("r")) {
        final String document = "{\"left\":" + records(random) + ",\"right\":" + records(random) + "}";
        edit(session, writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document),
            JsonNodeTrx.Commit.NO));
        final String first = SOURCES[random.nextInt(SOURCES.length)];
        final String second = first.equals(SOURCES[0])
            ? SOURCES[1]
            : SOURCES[0];

        // The destination already exists in another record in the same scope. The source remains
        // in a second record, so this rename must split the old class and join the existing one.
        edit(session, writer -> {
          row(writer, first, 0);
          field(writer, "a");
          writer.setObjectKeyName("b");
        });
        // Exclusive rename into an absent destination keeps the existing child path key.
        edit(session, writer -> {
          row(writer, first, 0);
          field(writer, "singleton");
          writer.setObjectKeyName("fresh");
        });
        edit(session, writer -> {
          row(writer, first, 1);
          field(writer, "a");
          writer.replaceObjectRecordValue(new NumberValue(random.nextInt(10)));
        });
        edit(session, writer -> {
          row(writer, first, 1);
          field(writer, "a");
          writer.replaceObjectRecordValue(new ArrayValue());
          writer.insertStringValueAsFirstChild("x");
        });

        // Each move crosses a named array boundary, with different random source rows.
        edit(session, writer -> {
          randomRow(writer, first, random);
          final long moved = writer.getNodeKey();
          source(writer, second);
          writer.moveSubtreeToFirstChild(moved);
        });
        edit(session, writer -> {
          randomRow(writer, second, random);
          final long moved = writer.getNodeKey();
          randomRow(writer, first, random);
          writer.moveSubtreeToRightSibling(moved);
        });
        edit(session, writer -> {
          randomRow(writer, first, random);
          final long moved = writer.getNodeKey();
          row(writer, second, 0);
          writer.moveSubtreeToLeftSibling(moved);
        });

        edit(session, writer -> {
          try (final var reader = session.beginNodeReadOnlyTrx()) {
            randomRow(reader, second, random);
            source(writer, first);
            writer.copySubtreeAsFirstChild(reader);
            randomRow(reader, first, random);
            randomRow(writer, second, random);
            writer.copySubtreeAsRightSibling(reader);
            randomRow(reader, second, random);
            row(writer, first, 0);
            writer.copySubtreeAsLeftSibling(reader);
          }
        });
        edit(session, writer -> {
          randomRow(writer, first, random);
          writer.remove();
        });
        final int reverted = 1 + random.nextInt(session.getMostRecentRevisionNumber() - 1);
        edit(session, writer -> writer.revertTo(reverted));
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          verify(session, revision);
        }

      }
    }
  }

  private static String records(final Random random) {
    return "[{\"a\":" + array(random) + ",\"singleton\":[[1],[]]},{\"a\":" + array(random) + "},{\"b\":" + array(random)
        + "}]";
  }

  private static String array(final Random random) {
    return switch (random.nextInt(3)) {
      case 0 -> "[]";
      case 1 -> "[\"x\"]";
      default -> "[\"y\",\"x\",\"x\"]";
    };
  }

  private static void edit(final JsonResourceSession session, final Consumer<JsonNodeTrx> change) {
    try (final var writer = session.beginNodeTrx()) {
      change.accept(writer);
      writer.commit();
    }
    verify(session, session.getMostRecentRevisionNumber());
  }

  private static void source(final JsonNodeReadOnlyTrx trx, final String name) {
    trx.moveToDocumentRoot();
    assertTrue(trx.moveToFirstChild());
    field(trx, name);
    assertEquals(NodeKind.OBJECT_NAMED_ARRAY, trx.getKind());
  }

  private static void field(final JsonNodeReadOnlyTrx trx, final String name) {
    assertTrue(trx.moveToFirstChild());
    while (!trx.getName().getLocalName().equals(name)) {
      assertTrue(trx.moveToRightSibling(), "missing field " + name);
    }
  }

  private static void row(final JsonNodeReadOnlyTrx trx, final String name, final int position) {
    source(trx, name);
    atRow(trx, position);
  }

  private static void randomRow(final JsonNodeReadOnlyTrx trx, final String name, final Random random) {
    source(trx, name);
    atRow(trx, random.nextInt(Math.toIntExact(trx.getChildCount())));
  }

  private static void atRow(final JsonNodeReadOnlyTrx trx, final int position) {
    assertTrue(trx.moveToFirstChild());
    for (int row = 0; row < position; row++) {
      assertTrue(trx.moveToRightSibling());
    }
    assertEquals(NodeKind.OBJECT, trx.getKind());
  }

  private static void verify(final JsonResourceSession session, final int revision) {
    try (final var document = session.beginNodeReadOnlyTrx(revision);
        final var summary = session.openPathSummary(revision)) {
      final Map<Long, Integer> references = new HashMap<>();
      document.moveToDocumentRoot();
      countDocumentPaths(document, summary, 0L, references);
      summary.moveToDocumentRoot();
      verifySummaryChildren(summary, references);
      assertTrue(references.isEmpty(), "missing path classes at revision " + revision + ": " + references);

      final var executor = new SirixVectorizedExecutor(session, revision, 1);
      try {
        for (final String source : SOURCES) {
          final String[] path = {source, "[]"};
          for (final String field : FIELDS) {
            final FieldCounts counts = countField(document, source, field);
            final String message = "revision " + revision + " /" + source + "/[]/" + field;
            assertEquals(counts.present(), ((Int64) executor.executeAggregate(null, path, "count", field)).longValue(),
                message);
            // Nested arrays are checked structurally, and the query gate is checked on fields
            // whose array members are strings. Any non-array field must use the document route.
            if (field.equals("a") || field.equals("b")) {
              final var predicate = new PredicateNode.ArrayContains(field, "x");
              assertEquals(counts.present() == counts.arrays(), executor.acceptsPredicate(path, predicate), message);
              if (counts.present() > 0 && counts.present() == counts.arrays()) {
                assertEquals(counts.matches(),
                    ((Int64) executor.executePredicateCount(null, path, predicate)).longValue(), message);
              }
            }
          }
        }
      } finally {
        executor.close();
      }
    }
  }

  /** Independently reconstruct path classes from document structure and names, not record PCRs. */
  private static void countDocumentPaths(final JsonNodeReadOnlyTrx document, final PathSummaryReader summary,
      long parent, final Map<Long, Integer> references) {
    final long key = document.getNodeKey();
    final NodeKind kind = document.getKind();
    if (kind.playsObjectKeyRole()) {
      parent = summary.findChild(parent, document.getName(), NodeKind.OBJECT_NAMED_OBJECT);
      assertTrue(parent > 0L, "missing named path for document record " + key);
      references.merge(parent, 1, Integer::sum);
    }
    if (kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY) {
      parent = summary.findChild(parent, PathSummaryWriter.ARRAY_PATH_QNM, NodeKind.ARRAY);
      assertTrue(parent > 0L, "missing array path for document record " + key);
      references.merge(parent, 1, Integer::sum);
    }
    if (document.moveToFirstChild()) {
      do {
        countDocumentPaths(document, summary, parent, references);
      } while (document.moveToRightSibling());
      assertTrue(document.moveTo(key));
    }
  }

  /** Walk actual sibling links to check uniqueness independently of the lookup being tested. */
  private static void verifySummaryChildren(final PathSummaryReader summary, final Map<Long, Integer> references) {
    final long parent = summary.getNodeKey();
    if (parent > 0L) {
      assertEquals(references.remove(parent), Integer.valueOf(Math.toIntExact(summary.getReferences())),
          "path " + parent);
    }
    long arrayChild = -1L;
    if (summary.moveToFirstChild()) {
      do {
        if (summary.getPathKind() == NodeKind.ARRAY) {
          assertEquals(-1L, arrayChild, "multiple ARRAY children of path " + parent);
          assertEquals(PathSummaryWriter.ARRAY_PATH_QNM, summary.getName());
          arrayChild = summary.getNodeKey();
        }
        verifySummaryChildren(summary, references);
      } while (summary.moveToRightSibling());
      assertTrue(summary.moveTo(parent));
    }
    assertEquals(arrayChild, summary.findChild(parent, PathSummaryWriter.ARRAY_PATH_QNM, NodeKind.ARRAY));
    assertEquals(parent, summary.getNodeKey(), "findChild must preserve the cursor");
  }

  private record FieldCounts(long present, long arrays, long matches) {
  }

  /** Scan the source rows and their direct fields, entirely independent of the path summary. */
  private static FieldCounts countField(final JsonNodeReadOnlyTrx document, final String source, final String field) {
    source(document, source);
    long present = 0L;
    long arrays = 0L;
    long matches = 0L;
    if (document.moveToFirstChild()) {
      do {
        final long row = document.getNodeKey();
        if (document.moveToFirstChild()) {
          do {
            if (!document.getName().getLocalName().equals(field)) {
              continue;
            }
            present++;
            if (document.getKind() == NodeKind.OBJECT_NAMED_ARRAY) {
              arrays++;
              if (document.moveToFirstChild()) {
                do {
                  if (document.getKind() == NodeKind.STRING_VALUE && document.getValue().equals("x")) {
                    matches++;
                    break;
                  }
                } while (document.moveToRightSibling());
              }
            }
            break;
          } while (document.moveToRightSibling());
          assertTrue(document.moveTo(row));
        }
      } while (document.moveToRightSibling());
    }
    return new FieldCounts(present, arrays, matches);
  }
}
