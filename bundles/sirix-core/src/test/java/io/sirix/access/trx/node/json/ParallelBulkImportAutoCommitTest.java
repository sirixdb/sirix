/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A parallel bulk import through a transaction that commits by itself after a number of nodes
 * (TXN-302). The counterexample comes from {@code docs/model-checking/pipeline/Pipeline.tla}
 * ({@code MC_hunt_kept_handle.cfg}).
 */
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open fault, see docs/model-checking/README.md")
final class ParallelBulkImportAutoCommitTest {

  private static final String RESOURCE = "resource";

  private static final int RECORDS = 40_000;

  private static final int NODES_PER_COMMIT = 20_000;

  private static final int CHUNK_CHARS = 16_384;

  /** Every record of an import whose commits succeeded is in the store. */
  @ParameterizedTest
  @EnumSource(AfterCommitState.class)
  @Verifies("TXN-302")
  void anImportKeepsEveryRecordAcrossItsOwnCommits(final AfterCommitState state, @TempDir final Path root)
      throws IOException {
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < RECORDS; record++) {
      json.append(record == 0
          ? ""
          : ",").append(record);
    }
    json.append(']');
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
      try (final var session = database.beginResourceSession(RESOURCE);
          final var writer = session.beginNodeTrx(NODES_PER_COMMIT, state)) {
        ParallelBulkJsonImporter.assemble(writer, new StringReader(json.toString()), CHUNK_CHARS, 2);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, session.getMostRecentRevisionNumber()).build().call();
      assertEquals(json.toString(), out.toString());
    }
  }
}
