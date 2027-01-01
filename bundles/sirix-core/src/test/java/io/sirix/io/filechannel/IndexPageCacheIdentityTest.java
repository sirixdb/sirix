/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.filechannel;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.ClosingExtension;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionRead;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Which history the references of an index page name (TXN-404). A page that is read under one of
 * them is cached under that name, so a wrong one answers from another history.
 */
@Verifies("TXN-404")
final class IndexPageCacheIdentityTest {

  @RegisterExtension
  static final ClosingExtension OWNED = new ClosingExtension();

  private static final long DATABASE = 41;

  private static final long HISTORY = 43;

  private static final long SIDE_PAGE = 42;

  private static final byte[] KEY = {7, 11};

  @TempDir
  Path root;

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void everyWayToReadAnIndexPageNamesTheHistoryOfTheReader(final boolean compressed, final boolean bound)
      throws IOException {
    final ByteHandlerPipeline handler = compressed
        ? new ByteHandlerPipeline(new FFILz4Compressor())
        : new ByteHandlerPipeline();
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder("identity").byteHandlerPipeline(handler).build();
    final long database = bound
        ? DATABASE
        : configuration.getDatabaseId();
    final long history = bound
        ? HISTORY
        : configuration.getCacheIdentity();

    try (FileChannelReader reader = reader("leaf", leaf(), handler, configuration, bound)) {
      try (HOTLeafPage fragment = (HOTLeafPage) reader.readHOTLeafFragment(at(), configuration)) {
        assertNames(database, history, fragment.getPageReference(SIDE_PAGE));
      }
      for (final boolean retained : new boolean[] {false, true}) {
        final HOTProjectionRead read = reader.readHOTProjectionEntry(at(), configuration, KEY, SIDE_PAGE, retained);
        assertNames(database, history, read.entry().sideReference());
      }
    }
    try (FileChannelReader reader = reader("parent", parent(), handler, configuration, bound)) {
      final HOTIndirectPage parent =
          reader.readHOTProjectionEntry(at(), configuration, KEY, SIDE_PAGE, false).indirect();
      for (int child = 0; child < parent.getNumChildren(); child++) {
        assertNames(database, history, parent.getChildReference(child));
      }
    }
  }

  private static void assertNames(final long database, final long history, final PageReference reference) {
    assertNotNull(reference);
    assertEquals(database, reference.getDatabaseId());
    assertEquals(history, reference.getResourceId());
  }

  private static PageReference at() {
    return new PageReference().setKey(0);
  }

  private static Page leaf() {
    final HOTLeafPage leaf = OWNED.own(new HOTLeafPage(5, 1, IndexType.PROJECTION));
    leaf.put(KEY, new byte[] {13, 17});
    leaf.setPageReference(SIDE_PAGE, new PageReference().setKey(777));
    return leaf;
  }

  private static Page parent() {
    return HOTIndirectPage.createBiNode(5, 1, 0, new PageReference().setKey(8), new PageReference().setKey(16));
  }

  private FileChannelReader reader(final String name, final Page page, final ByteHandlerPipeline handler,
      final ResourceConfiguration configuration, final boolean bound) throws IOException {
    final byte[] image;
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(4_096)) {
      new PagePersister().serializePage(configuration, out, page, SerializationType.DATA);
      image = out.toByteArray();
    }
    final byte[] stored = handler.isEmpty()
        ? image
        : handler.compress(MemorySegment.ofArray(image)).toArray(ValueLayout.JAVA_BYTE);
    final Path file = root.resolve(name);
    Files.write(file,
        ByteBuffer.allocate(Integer.BYTES + stored.length)
                  .order(ByteOrder.LITTLE_ENDIAN)
                  .putInt(stored.length)
                  .put(stored)
                  .array());
    final FileChannelReader reader = new FileChannelReader(FileChannel.open(file, StandardOpenOption.READ),
        FileChannel.open(file, StandardOpenOption.READ), handler, SerializationType.DATA, new PagePersister(),
        Caffeine.newBuilder().build());
    if (bound) {
      reader.bindCacheIdentity(DATABASE, HISTORY);
    }
    return reader;
  }
}
