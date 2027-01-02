/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A bulk load through a transaction that commits by itself, after a number of nodes or after a time
 * (TXN-309). The counterexample comes from {@code docs/model-checking/pipeline/Pipeline.tla}
 * ({@code MC_hunt_kept_handle.cfg}).
 */
final class ParallelBulkImportAutoCommitTest {

  private static final String RESOURCE = "resource";

  private static final int RECORDS = 40_000;

  private static final int NODES_PER_COMMIT = 20_000;

  private static final int CHUNK_CHARS = 16_384;

  private enum Loader {
    PARALLEL {
      @Override
      void load(final JsonNodeTrx writer, final String json) {
        ParallelBulkJsonImporter.assemble(writer, new StringReader(json), CHUNK_CHARS, 2);
      }
    },
    SEQUENTIAL {
      @Override
      void load(final JsonNodeTrx writer, final String json) {
        BulkJsonTreeAssembler.assemble(writer, new StringReader(json));
      }
    };

    abstract void load(JsonNodeTrx writer, String json);
  }

  private enum Trigger {
    NODES {
      @Override
      JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state) {
        return session.beginNodeTrx(NODES_PER_COMMIT, state);
      }
    },
    TIME {
      @Override
      JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state) {
        return session.beginNodeTrx(1, TimeUnit.MILLISECONDS, state);
      }
    };

    abstract JsonNodeTrx begin(JsonResourceSession session, AfterCommitState state);
  }

  static List<Arguments> transactions() {
    final List<Arguments> transactions = new ArrayList<>();
    for (final Loader loader : Loader.values()) {
      for (final Trigger trigger : Trigger.values()) {
        for (final AfterCommitState state : AfterCommitState.values()) {
          if (trigger == Trigger.TIME && state == AfterCommitState.CLOSE) {
            continue; // the timer may end the transaction before the load or before its commit
          }
          if (trigger == Trigger.TIME && (state == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
              || state == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
            continue; // refused at the begin of the transaction
          }
          transactions.add(Arguments.of(loader, trigger, state));
        }
      }
    }
    return transactions;
  }

  /** The load is in the store, and no revision shows a part of it. */
  @ParameterizedTest
  @MethodSource("transactions")
  @Verifies("TXN-309")
  void aLoadIsPublishedWhole(final Loader loader, final Trigger trigger, final AfterCommitState state,
      @TempDir final Path root) throws IOException {
    final String json = numbers() + "]";
    final Path store = createStore(root);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = trigger.begin(session, state)) {
      loader.load(writer, json);
      writer.commit();
    }
    assertRevisionsAreEmptyOr(store, json, true);
  }

  /** A load that fails near its end can only be rolled back, and nothing of it is published. */
  @ParameterizedTest
  @MethodSource("transactions")
  @Verifies("TXN-309")
  void aFailedLoadIsNotPublished(final Loader loader, final Trigger trigger, final AfterCommitState state,
      @TempDir final Path root) throws IOException {
    final String json = numbers() + ",{";
    final Path store = createStore(root);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = trigger.begin(session, state)) {
      assertThrows(RuntimeException.class, () -> loader.load(writer, json));
      assertThrows(RuntimeException.class, writer::commit);
      writer.rollback();
    }
    assertRevisionsAreEmptyOr(store, json, false);
  }

  /** A load that is refused wrote nothing, so the transaction goes on. */
  @ParameterizedTest
  @EnumSource(Loader.class)
  @Verifies("TXN-309")
  void aRefusedLoadLeavesTheTransactionUsable(final Loader loader, @TempDir final Path root) throws IOException {
    final Path store = createStore(root);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      assertThrows(IllegalStateException.class, () -> loader.load(writer, "[1]"));
      writer.commit();
    }
    assertRevisionsAreEmptyOr(store, "[]", true);
  }

  private static String numbers() {
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      json.append(record == 0
          ? ""
          : ",").append(record);
    }
    return json.toString();
  }

  private static Path createStore(final Path root) throws IOException {
    final Path store = root.toRealPath().resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashType(HashType.NONE)
                                                   .buildPathSummary(false)
                                                   .storeNodeHistory(false)
                                                   .storeDiffs(false)
                                                   .build());
    }
    return store;
  }

  private static void assertRevisionsAreEmptyOr(final Path store, final String json, final boolean newestHoldsIt) {
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      for (int revision = 1; revision <= newest; revision++) {
        final boolean empty;
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          empty = !reader.hasFirstChild();
        }
        if (!empty || newestHoldsIt && revision == newest) {
          final StringWriter out = new StringWriter();
          JsonSerializer.newBuilder(session, out, revision).build().call();
          assertEquals(json, out.toString(), "revision " + revision + " of " + newest);
        }
      }
    }
  }
}
