/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.node.ByteArrayBytesIn;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

/**
 * Every document page image of a closed resource in the order of its file, so the fragments of all
 * revisions one by one.
 */
final class StoredDocumentPages {

  /** Takes a page; it is closed afterwards. */
  interface Visitor {
    void visit(KeyValueLeafPage page, int imageBytes);
  }

  private static final int FRAME_ALIGNMENT = 8;

  private StoredDocumentPages() {}

  static ResourceConfiguration visit(final Path resource, final Visitor visitor) throws IOException {
    final ResourceConfiguration config = ResourceConfiguration.deserialize(resource);
    final PagePersister persister = new PagePersister();
    try (FileChannel file = FileChannel.open(resource.resolve("data").resolve("sirix.data"))) {
      final ByteBuffer prefix = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      long position = IOStorage.DATA_REGION_START;
      while (position + Integer.BYTES <= file.size()) {
        file.read(prefix.clear(), position);
        final int length = prefix.getInt(0);
        if (length == 0) {
          position += FRAME_ALIGNMENT; // preallocated tail
          continue;
        }
        if (length < 0 || position + Integer.BYTES + length > file.size()) {
          throw new IllegalStateException("no page frame at " + position);
        }
        final byte[] image = new byte[length];
        file.read(ByteBuffer.wrap(image), position + Integer.BYTES);
        if (image[0] == PageKind.KEYVALUELEAFPAGE.getID()) {
          final KeyValueLeafPage page = (KeyValueLeafPage) persister.deserializePage(config,
              new ByteArrayBytesIn(image), SerializationType.DATA);
          try {
            if (page.getIndexType() == IndexType.DOCUMENT) {
              visitor.visit(page, length);
            }
          } finally {
            page.close();
          }
        }
        position = (position + Integer.BYTES + length + FRAME_ALIGNMENT - 1) & -FRAME_ALIGNMENT;
      }
    }
    return config;
  }
}
