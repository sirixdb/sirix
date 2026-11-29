/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;

import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;

import java.nio.file.Path;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The two resource models of the descendant-count tests. Every rule in scope holds for JSON and XML
 * alike (TXN-901: "JSON and XML follow the same rule"), so the tests run each case on both.
 *
 * <p>
 * The legal setting pairs of CONF-110 are {@link Settings#COUNTS_NONE} (the 1.0 default),
 * {@link Settings#COUNTS_ROLLING} and {@link Settings#NO_COUNTS}; ROLLING without counts is
 * refused.
 */
public enum CountModel {
  JSON, XML;

  /** The resource name every fixture uses. */
  public static final String RESOURCE = "resource";

  /** The three legal pairs of CONF-110 ({@code descendantCounts}, {@code hashKind}). */
  public enum Settings {
    COUNTS_NONE(true, HashType.NONE), COUNTS_ROLLING(true, HashType.ROLLING), NO_COUNTS(false, HashType.NONE);

    public final boolean counts;

    public final HashType hashKind;

    Settings(final boolean counts, final HashType hashKind) {
      this.counts = counts;
      this.hashKind = hashKind;
    }

    /** The two legal pairs that keep counts. */
    public static Settings[] withCounts() {
      return new Settings[] {COUNTS_NONE, COUNTS_ROLLING};
    }
  }

  /** A FILE_CHANNEL configuration for the pair, without Dewey IDs, through the seam's builder. */
  public ResourceConfiguration configuration(final Settings settings) {
    return CountSeam.builder(RESOURCE, settings.counts)
                    .hashKind(settings.hashKind)
                    .storageType(StorageType.FILE_CHANNEL)
                    .useDeweyIDs(false)
                    .build();
  }

  /** Creates the database and the resource under {@code settings}; returns the database path. */
  public Path create(final Path directory, final Settings settings) {
    return create(directory, configuration(settings));
  }

  /** Creates the database and a resource with {@code configuration}; returns the database path. */
  public Path create(final Path directory, final ResourceConfiguration configuration) {
    final Path database = directory.resolve(name().toLowerCase(Locale.getDefault()) + "-db");
    final DatabaseConfiguration databaseConfiguration = new DatabaseConfiguration(database);
    assertTrue(this == JSON
        ? Databases.createJsonDatabase(databaseConfiguration)
        : Databases.createXmlDatabase(databaseConfiguration));
    try (final Database<?> db = open(database)) {
      assertTrue(db.createResource(configuration));
    }
    return database;
  }

  /** Opens the database of this model. */
  public Database<?> open(final Path database) {
    return this == JSON
        ? Databases.openJsonDatabase(database)
        : Databases.openXmlDatabase(database);
  }

  /** Opens a session on {@link #RESOURCE}. */
  public ResourceSession<?, ?> session(final Database<?> database) {
    return database.beginResourceSession(RESOURCE);
  }

  /** A write transaction with the given auto-commit threshold (0: none) and after-commit state. */
  public NodeTrx writer(final ResourceSession<?, ?> session, final int maxNodeCount,
      final AfterCommitState afterCommit) {
    return maxNodeCount > 0
        ? session.beginNodeTrx(maxNodeCount, afterCommit)
        : session.beginNodeTrx(afterCommit);
  }

  /** Streams {@code document} (JSON text or XML text) as the first child of the cursor. */
  public void importAsFirstChild(final NodeTrx writer, final String document) {
    if (this == JSON) {
      ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader(document),
          JsonNodeTrx.Commit.NO);
    } else {
      ((XmlNodeTrx) writer).insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
    }
  }

  /** Streams {@code document} as the right sibling of the cursor. */
  public void importAsRightSibling(final NodeTrx writer, final String document) {
    if (this == JSON) {
      ((JsonNodeTrx) writer).insertSubtreeAsRightSibling(JsonShredder.createStringReader(document),
          JsonNodeTrx.Commit.NO);
    } else {
      ((XmlNodeTrx) writer).insertSubtreeAsRightSibling(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
    }
  }

  /** Streams {@code document} as the left sibling of the cursor. */
  public void importAsLeftSibling(final NodeTrx writer, final String document) {
    if (this == JSON) {
      ((JsonNodeTrx) writer).insertSubtreeAsLeftSibling(JsonShredder.createStringReader(document),
          JsonNodeTrx.Commit.NO);
    } else {
      ((XmlNodeTrx) writer).insertSubtreeAsLeftSibling(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
    }
  }

  /** TXN-901's oracle over the writer's or a reader's current view. */
  public void assertExact(final NodeReadOnlyTrx trx, final String context) {
    if (this == JSON) {
      CountOracle.assertExact((JsonNodeReadOnlyTrx) trx, context);
    } else {
      CountOracle.assertExact((XmlNodeReadOnlyTrx) trx, context);
    }
    if (trx instanceof NodeTrx writer && writer.getResourceSession().getResourceConfig().withPathSummary) {
      CountOracle.assertPathSummaryExact(writer.getPathSummary(), context + ": uncommitted path summary");
    }
  }

  /** The oracle's counts of every counted record (node key to count; leaves map to 0). */
  public Long2LongOpenHashMap expectedCounts(final NodeReadOnlyTrx trx) {
    return this == JSON
        ? CountOracle.expectedCounts((JsonNodeReadOnlyTrx) trx)
        : CountOracle.expectedCounts((XmlNodeReadOnlyTrx) trx);
  }

  /** The stored count of every key in {@code keys}, read through {@code getDescendantCount()}. */
  public Long2LongOpenHashMap storedCounts(final NodeReadOnlyTrx trx, final Long2LongOpenHashMap keys) {
    final Long2LongOpenHashMap stored = new Long2LongOpenHashMap();
    for (final long key : keys.keySet()) {
      assertTrue(trx.moveTo(key), "node " + key + " vanished");
      stored.put(key, trx.getDescendantCount());
    }
    ((NodeCursor) trx).moveToDocumentRoot();
    return stored;
  }

  /** The oracle's count of the document root. */
  public long recordsInRevision(final NodeReadOnlyTrx trx) {
    return this == JSON
        ? CountOracle.recordsInRevision((JsonNodeReadOnlyTrx) trx)
        : CountOracle.recordsInRevision((XmlNodeReadOnlyTrx) trx);
  }

  /**
   * Checks every revision 1..head of a closed resource after a cold reopen, document and path
   * summary.
   */
  public void assertEveryRevisionExactAfterColdReopen(final Path database, final String context) {
    Databases.clearGlobalCaches();
    try (final Database<?> db = open(database); final ResourceSession<?, ?> session = session(db)) {
      final int head = session.getMostRecentRevisionNumber();
      for (int revision = 1; revision <= head; revision++) {
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertExact(reader, context + ", revision " + revision + " after cold reopen");
        }
        if (session.getResourceConfig().withPathSummary) {
          try (final var paths = session.openPathSummary(revision)) {
            CountOracle.assertPathSummaryExact(paths, context + ", path summary of revision " + revision);
          }
        }
      }
    }
  }

  /**
   * Moves the cursor to the document's single top-level record (the JSON root value, the XML root
   * element).
   */
  public static void moveToTopLevel(final NodeTrx writer) {
    ((NodeCursor) writer).moveToDocumentRoot();
    assertTrue(((NodeCursor) writer).moveToFirstChild(), "the fixture has a top-level record");
  }
}
