/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.index.IndexType;

/** Test access to the count of record pages whose bytes went to the data file. */
public final class PageWriteTestSupport {

  private PageWriteTestSupport() {}

  /** Record pages of every index written since the process started. */
  public static long recordPagesWritten() {
    long written = 0;
    for (final IndexType type : IndexType.values()) {
      written += PageSectionDiag.pageWritesForIndexType(type.getID());
    }
    return written;
  }
}
