/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;

/**
 * The child process of {@link ParentPageHeapBoundTest}: a long series of commits, then one read in
 * each of its revisions, so the page cache is offered the parent page of every revision. Prints the
 * largest heap those pages kept alive at a checkpoint, the bound of MEM-303, the evictions and how
 * many reads returned another value than the one committed.
 */
public final class ParentPageHistoryProgram {

  private static final int RECORDS_PER_PAGE = 1024;
  private static final int RECORD_PAGES = 256;
  private static final int REVISIONS = 600;
  private static final int CHECKPOINT = 100;

  private ParentPageHistoryProgram() {
    throw new AssertionError("no instances");
  }

  /** Arguments: the database directory and the restore window. */
  public static void main(final String[] arguments) {
    final Path directory = Path.of(arguments[0]);
    final int window = Integer.parseInt(arguments[1]);
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("history")
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .hashType(HashType.NONE)
                                                   .buildPathSummary(false)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("history");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final int firstRevision = writeHistory(writer, window);
        readHistory(session, firstRevision);
      }
    }
  }

  /** One full fragment chain for each record page, then one changed page for each revision. */
  private static int writeHistory(final JsonNodeTrx writer, final int window) {
    final StringBuilder json = new StringBuilder("[0");
    for (int i = 1; i < RECORD_PAGES * RECORDS_PER_PAGE - 16; i++) {
      json.append(",0");
    }
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
        JsonNodeTrx.Commit.NO);
    writer.commit();
    for (int round = 0; round < window; round++) {
      for (int page = 0; page < RECORD_PAGES; page++) {
        setValue(writer, page, -1 - round);
      }
      writer.commit();
    }
    final int firstRevision = writer.getRevisionNumber();
    for (int i = 0; i < REVISIONS; i++) {
      setValue(writer, i % RECORD_PAGES, i);
      writer.commit();
    }
    return firstRevision;
  }

  private static void setValue(final JsonNodeTrx writer, final int page, final int value) {
    if (!writer.moveTo(nodeKey(page))) {
      throw new IllegalStateException("no record in page " + page);
    }
    writer.setNumberValue(value);
  }

  private static long nodeKey(final int page) {
    return (long) page * RECORDS_PER_PAGE + RECORDS_PER_PAGE / 2;
  }

  private static void readHistory(final JsonResourceSession session, final int firstRevision) {
    final PageCache cache = (PageCache) Databases.getGlobalBufferManager().getPageCache();
    long largest = 0;
    int wrongAnswers = 0;
    for (int i = 0; i < REVISIONS; i++) {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(firstRevision + i)) {
        if (!reader.moveTo(nodeKey(i % RECORD_PAGES)) || reader.getNumberValue().intValue() != i) {
          wrongAnswers++;
        }
      }
      if ((i + 1) % CHECKPOINT == 0) {
        largest = Math.max(largest, RetainedHeapCounter.retainedByParentPages(cache));
      }
    }
    System.out.println(largest + " " + Runtime.getRuntime().maxMemory() / 8 + " "
        + cache.getStatistics().evictionCount() + " " + wrongAnswers);
  }
}
