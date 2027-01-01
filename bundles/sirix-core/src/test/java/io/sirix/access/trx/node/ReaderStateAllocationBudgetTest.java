/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONV-301: a query opens a reader for each resource and each revision that it touches. What a
 * reader notes about itself, such as whether its revision was asked for (QRY-814), fits into the
 * space that its object has on the storage base {@code 0e82d80411}.
 *
 * <p>
 * Runs in the allocation task, in a process where no other test mocks one of these classes.
 */
@Isolated
final class ReaderStateAllocationBudgetTest {

  /** The base takes 2,736. */
  private static final long BYTES = 2_728;

  private static final String RESOURCE = "r";

  /** Few enough that the optimizing compiler, which leaves objects out, does not come into play. */
  private static final int ROUNDS = 50;

  @TempDir
  Path directory;

  @Test
  void aJsonReaderTakesNoMoreThanOnTheBase() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        requireAtMost(BYTES, session);
      }
    }
  }

  @Test
  void anXmlReaderTakesNoMoreThanOnTheBase() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        requireAtMost(BYTES, session);
      }
    }
  }

  /** The least of the rounds: only the first ones load classes and fill caches. */
  private static void requireAtMost(final long bound, final ResourceSession<?, ?> session) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(threads.isThreadAllocatedMemoryEnabled(), "the JVM counts the bytes of a thread");
    long least = Long.MAX_VALUE;
    for (int round = 0; round < ROUNDS; round++) {
      final long before = threads.getCurrentThreadAllocatedBytes();
      session.beginNodeReadOnlyTrx().close();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
    }
    assertTrue(least > 0, "the counter saw the reader");
    assertTrue(least <= bound, "opening and closing a reader allocates " + least + " bytes, the budget is " + bound);
  }
}
