package io.sirix.access.trx.page;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314: a record page that a background flush cannot write stays in the log and is changed
 * there. A copy of a record that a projection index took at an earlier flush must not answer for
 * it.
 */
@Verifies("TXN-314")
final class CapturedRecordOfPinnedPageTest {

  /** Values of these lengths lie in their page, beside it, and in several pages. */
  private static final int[] LENGTHS = {10, 2_000, 300_000};

  /**
   * So many more records that the changed one is not on the last two pages, which a flush holds back.
   */
  private static final int FURTHER_RECORDS = 1_500;

  @TempDir
  Path directory;

  private enum Change {
    /** Fields that come into one record, one by one. */
    INSERT {
      @Override
      void apply(final JsonNodeTrx trx, final long record, final int step) {
        trx.moveTo(record);
        trx.insertObjectRecordAsLastChild("f" + step, new NumberValue(step));
      }
    },
    /** Each field goes into the one before it, so that every count on the way changes. */
    NEST {
      @Override
      void apply(final JsonNodeTrx trx, final long record, final int step) {
        trx.moveTo(record);
        while (trx.moveToLastChild() && trx.isObject()) {
          // down to the innermost object
        }
        if (!trx.isObject()) {
          trx.moveToParent();
        }
        trx.insertObjectRecordAsLastChild("f" + step, new ObjectValue());
      }
    },
    /** A field comes, and the one of two steps before goes. */
    INSERT_AND_REMOVE {
      @Override
      void apply(final JsonNodeTrx trx, final long record, final int step) {
        INSERT.apply(trx, record, step);
        if (step > 1) {
          trx.moveTo(record);
          trx.moveToFirstChild();
          trx.remove();
        }
      }
    },
    /** The value of the indexed field changes and its name as well. */
    SET_AND_RENAME {
      @Override
      void apply(final JsonNodeTrx trx, final long record, final int step) {
        trx.moveTo(record);
        trx.moveToFirstChild();
        trx.setStringValue("value " + step);
        trx.setObjectKeyName(step % 2 == 0
            ? "s"
            : "t");
      }
    };

    abstract void apply(JsonNodeTrx trx, long record, int step);
  }

  private boolean staging;

  /**
   * A value larger than a whole side-page batch stays in its page, and so does every value of a page
   * whose encoding a flush refused. Without staging a value of a few kilobytes has the same effect.
   */
  @BeforeEach
  void keepLongValuesInTheirPages() {
    staging = NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS;
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = false;
  }

  @AfterEach
  void stageAgain() {
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = staging;
  }

  @ParameterizedTest
  @EnumSource(Change.class)
  void countsAndHashesAreThoseWithoutAFlush(final Change change) {
    final long pinnedBefore = TransactionIntentLog.kvlPagesPinnedByPromotion();
    for (final HashType hashes : new HashType[] {HashType.ROLLING, HashType.NONE}) {
      for (final int length : LENGTHS) {
        final String name = change.name() + hashes + length;
        final String expected = nodes(name, hashes, length, change, 0);
        // One flush: the page is being written. Two: it stays in the log. Three: it stayed once more.
        for (int flushes = 1; flushes <= 3; flushes++) {
          assertEquals(expected, nodes(name + "-" + flushes, hashes, length, change, flushes), name + "-" + flushes);
        }
      }
    }
    assertTrue(TransactionIntentLog.kvlPagesPinnedByPromotion() > pinnedBefore, "a page stayed in the log");
  }

  /**
   * All nodes after eight changes of one record in one transaction, with a flush before each of them.
   *
   * @param flushes the flushes before the first change, 0 for none at all
   */
  private String nodes(final String name, final HashType hashes, final int length, final Change change,
      final int flushes) {
    final Path store = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(
          ResourceConfiguration.newBuilder("resource").buildPathSummary(true).hashType(hashes).build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records()), JsonNodeTrx.Commit.NO);
          trx.moveToDocumentRoot();
          session.getWtxIndexController(trx.getRevisionNumber())
                 .createIndexes(
                     Set.of(IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
                         List.of(parse("/[]/s", PathParser.Type.JSON)), List.of(Type.STR), 0, IndexDef.DbType.JSON)),
                     trx);
          trx.commit();
          trx.moveToDocumentRoot();
          trx.moveToFirstChild();
          trx.moveToFirstChild();
          final long record = trx.getNodeKey();
          // The indexed value changes: the index takes a copy of the record at the next flush. The flush
          // after it finds that the page could not be written, and the page stays in the log.
          trx.moveToFirstChild();
          trx.setStringValue("first");
          trx.moveTo(record);
          trx.moveToRightSibling();
          trx.moveToFirstChild();
          trx.setStringValue("x".repeat(length));
          for (int step = 0; step < 8; step++) {
            final int now = step == 0
                ? flushes
                : Math.min(1, flushes);
            for (int flush = 0; flush < now; flush++) {
              trx.moveToDocumentRoot();
              session.getWtxIndexController(trx.getRevisionNumber()).notifyBeforeStorageEpoch();
              StorageEpochTestSupport.startFlush(trx);
            }
            change.apply(trx, record, step);
          }
          trx.commit();
        }
        return read(session);
      }
    }
  }

  private static String records() {
    final StringBuilder records = new StringBuilder("[{\"s\":\"a\"}");
    for (int i = 0; i < FURTHER_RECORDS; i++) {
      records.append(",{\"s\":\"").append(i).append("\"}");
    }
    return records.append(']').toString();
  }

  private static String read(final JsonResourceSession session) {
    final StringBuilder nodes = new StringBuilder();
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
        if (reader.moveTo(key)) {
          nodes.append(key)
               .append(' ')
               .append(reader.getKind())
               .append(' ')
               .append(reader.getName())
               .append(" parent ")
               .append(reader.getParentKey())
               .append(" siblings ")
               .append(reader.getLeftSiblingKey())
               .append(' ')
               .append(reader.getRightSiblingKey())
               .append(" children ")
               .append(reader.getChildCount())
               .append(" descendants ")
               .append(reader.getDescendantCount())
               .append(" hash ")
               .append(reader.getHash())
               .append('\n');
        }
      }
    }
    return nodes.toString();
  }
}
