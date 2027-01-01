/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.Databases;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;

/**
 * Path summaries are kept by revision number (TXN-404). Whoever ends the revisions of a resource or
 * of a database drops its summaries and no other ones: the neighbours would have to be read again.
 */
@Verifies("TXN-404")
final class PathSummaryInvalidationTest {

  private static final long DATABASE = 987_654_361L;

  private static final PathSummaryCacheKey RESOURCE = new PathSummaryCacheKey(DATABASE, 1L, 3);

  private static final PathSummaryCacheKey SAME_DATABASE = new PathSummaryCacheKey(DATABASE, 2L, 3);

  private static final PathSummaryCacheKey OTHER_DATABASE = new PathSummaryCacheKey(DATABASE + 1L, 1L, 3);

  private final PathSummaryData summary = mock(PathSummaryData.class);

  private BufferManager buffers;

  @BeforeEach
  void keepSummaries() {
    buffers = Databases.getGlobalBufferManager();
    buffers.getPathSummaryCache().put(RESOURCE, summary);
    buffers.getPathSummaryCache().put(SAME_DATABASE, summary);
    buffers.getPathSummaryCache().put(OTHER_DATABASE, summary);
  }

  @AfterEach
  void forgetSummaries() {
    buffers.clearAllCaches();
  }

  @Test
  void aResourceLosesItsOwn() {
    buffers.clearCachesForResource(DATABASE, 1L);
    assertNull(buffers.getPathSummaryCache().get(RESOURCE));
    assertSame(summary, buffers.getPathSummaryCache().get(SAME_DATABASE));
    assertSame(summary, buffers.getPathSummaryCache().get(OTHER_DATABASE));
  }

  @Test
  void aDatabaseLosesThoseOfAllItsResources() {
    buffers.clearCachesForDatabase(DATABASE);
    assertNull(buffers.getPathSummaryCache().get(RESOURCE));
    assertNull(buffers.getPathSummaryCache().get(SAME_DATABASE));
    assertSame(summary, buffers.getPathSummaryCache().get(OTHER_DATABASE));
  }
}
