/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code spec: TXN-404} for the queries of a running process: a compile chain that has answered for
 * a revision answers for the commit that takes the revision's number after a truncation.
 */
final class VectorizedAnswersAfterTruncateTest {

  private static final String DB = "truncated";
  private static final String RESOURCE = "rows";
  private static final int RECORDS = 3_000;

  @TempDir
  Path directory;

  @AfterEach
  void forgetPages() {
    PageSkipRegistry.clear();
  }

  @ParameterizedTest
  @Verifies("TXN-404")
  @ValueSource(strings = {"jn:doc('truncated','rows')[]", "jn:doc('truncated','rows',2)[]"})
  void aChainAnswersForTheCommitThatTookTheNumber(final String source) throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DB)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(DB))) {
      // Without a path summary, a scan takes the pages it may skip from the memory of the process.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(false).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.commit();
        commitRows(writer, true);
      }
      final String count = "count(for $r in " + source + " where $r.amount gt 500 return $r)";
      final String sum = "sum(for $r in " + source + " return $r.amount)";
      try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        assertEquals(count(true), run(chain, context, count));
        assertEquals(sum(true), run(chain, context, sum));

        // The store's session, not a second one: it can close the readers that the chain keeps.
        try (JsonResourceSession session = store.lookup(DB).getDatabase().beginResourceSession(RESOURCE);
            JsonNodeTrx writer = session.beginNodeTrx()) {
          truncateToFirst(session, writer);
          writer.rollback();
          commitRows(writer, false);
          assertEquals(2, session.getMostRecentRevisionNumber());
        }

        assertEquals(count(false), run(chain, context, count));
        assertEquals(sum(false), run(chain, context, sum));
      }
    }
  }

  /**
   * {@code spec: QRY-209} clause 1: a caller can give two commits one time, so the number and the
   * time do not tell a revision of the new resource from one of the old.
   */
  @Test
  @Verifies("QRY-209")
  void aResourceMadeAgainIsScannedByItsOwnPages() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DB)));
    final String count = "count(for $r in jn:doc('truncated','rows')[] where $r.amount gt 500 return $r)";
    for (final boolean firstHalf : new boolean[] {true, false}) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(DB))) {
        if (database.existsResource(RESOURCE)) {
          database.removeResource(RESOURCE);
        }
        database.createResource(
            ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(false).customCommitTimestamps(true).build());
        try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
            JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          insertRows(writer, firstHalf);
          writer.commit("the same time", Instant.parse("2026-01-01T00:00:00Z"));
        }
      }
      try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        assertEquals(count(firstHalf), run(chain, context, count));
      }
    }
  }

  /** The chain keeps readers of the revision it answered for; they must be closed first (TXN-404). */
  private static void truncateToFirst(final JsonResourceSession session, final JsonNodeTrx writer) {
    try {
      writer.truncateTo(1);
    } catch (final SirixRevisionInUseException refusal) {
      for (final OpenReader reader : refusal.getReaders()) {
        session.getNodeReadTrxByTrxId(reader.id()).orElseThrow().close();
      }
      writer.truncateTo(1);
    }
  }

  /** The field {@code amount} is in the first half of the records, or in the second one. */
  private static boolean hasAmount(final int record, final boolean firstHalf) {
    return record < RECORDS / 2 == firstHalf;
  }

  private static int amount(final int record) {
    return record * 7 % 1000;
  }

  private static String count(final boolean firstHalf) {
    int count = 0;
    for (int record = 0; record < RECORDS; record++) {
      if (hasAmount(record, firstHalf) && amount(record) > 500) {
        count++;
      }
    }
    return Integer.toString(count);
  }

  private static String sum(final boolean firstHalf) {
    long sum = 0;
    for (int record = 0; record < RECORDS; record++) {
      if (hasAmount(record, firstHalf)) {
        sum += amount(record);
      }
    }
    return Long.toString(sum);
  }

  private static void commitRows(final JsonNodeTrx writer, final boolean firstHalf) {
    insertRows(writer, firstHalf);
    writer.commit();
  }

  private static void insertRows(final JsonNodeTrx writer, final boolean firstHalf) {
    final StringBuilder rows = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      rows.append(record == 0
          ? ""
          : ",")
          .append(hasAmount(record, firstHalf)
              ? "{\"amount\":"
              : "{\"other\":")
          .append(amount(record))
          .append('}');
    }
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.remove();
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(rows.append(']').toString()),
        JsonNodeTrx.Commit.NO);
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, printer);
    }
    return out.toString(StandardCharsets.UTF_8).trim();
  }
}
