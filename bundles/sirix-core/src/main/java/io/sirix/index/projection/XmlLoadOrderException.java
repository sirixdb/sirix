/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

/**
 * An XML load put a record before one whose row is already built. Rows are written in document
 * order and once, so the load goes on without the index. This is a decline and not a fault of the
 * store, which is why it has a type of its own.
 */
final class XmlLoadOrderException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  XmlLoadOrderException(final long recordKey) {
    super("record " + recordKey + " stands before a record whose row had been built");
  }
}
