/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.filechannel;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionFileData;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class FileChannelWriterRevisionPublicationTest {
  @TempDir
  Path directory;

  /**
   * TXN-405 progress and the approved inline-publication contract: the supplied cache immediately
   * contains readable metadata. The oracle is the supplied content/timestamps and FMT's first data
   * offset, checked through the public writer, cache and reader. Dropping publication or leaving it
   * pending fails. The profiles cover MEMORY_MAPPED's growing writer and both FILE_CHANNEL record
   * modes.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "true, true"})
  void publishesCompletedMetadataForEveryRevision(final boolean preallocated, final boolean lazyRecords)
      throws Exception {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("publication").byteHandlerPipeline(new ByteHandlerPipeline()).build();
    config.resourcePath = directory;
    final AsyncCache<Integer, RevisionFileData> cache = Caffeine.newBuilder().executor(Runnable::run).buildAsync();
    final PagePersister persister = new PagePersister();
    final Path dataPath = directory.resolve("data");
    final Path revisionsPath = directory.resolve("revisions");
    try (
        FileChannel data =
            FileChannel.open(dataPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FileChannel revisions = FileChannel.open(revisionsPath, StandardOpenOption.CREATE, StandardOpenOption.READ,
            StandardOpenOption.WRITE);
        FileChannel beacon = FileChannel.open(dataPath, StandardOpenOption.READ, StandardOpenOption.WRITE);
        FileChannelWriter writer = new FileChannelWriter(data, revisions, beacon, SerializationType.DATA, persister,
            cache, new RevisionIndexHolder(),
            new FileChannelReader(data, revisions, new ByteHandlerPipeline(), SerializationType.DATA, persister,
                cache.synchronous()),
            preallocated, lazyRecords, revisionsPath, 0L, 0L);
        MemorySegmentBytesOut append = new MemorySegmentBytesOut(4096)) {
      final Instant[] timestamps = {Instant.ofEpochSecond(-2, 123_456_000), Instant.ofEpochSecond(5, 654_321_000)};
      final long[] timestampMicros = {-1_876_544L, 5_654_321L};
      RevisionRootPage page = new RevisionRootPage();
      for (int revision = 0; revision < timestamps.length; revision++) {
        if (revision > 0) {
          page = new RevisionRootPage(page, revision);
        }
        page.assignCommitTimestampMicros(timestamps[revision]);
        page.setCommitMessage("revision-" + revision);
        writer.write(config, new PageReference(), page, append);

        final CompletableFuture<RevisionFileData> published = cache.getIfPresent(revision);
        assertNotNull(published, "a written revision must retain its metadata for synchronous readers");
        assertTrue(published.isDone(), "publication must not leave work for another executor");
        final RevisionFileData metadata = published.getNow(null);
        assertNotNull(metadata);
        assertEquals(timestamps[revision], metadata.timestamp());
        if (revision == 0) {
          assertEquals(IOStorage.DATA_REGION_START, metadata.offset());
        }
        writer.flushBufferedWrites(append);
      }
      for (int revision = 0; revision < timestamps.length; revision++) {
        // Reading the actual page verifies the cached offset and payload hash, including that
        // publishing the next revision did not overwrite the preceding revision's metadata.
        final RevisionRootPage read = writer.readRevisionRootPage(revision, config);
        assertEquals(revision, read.getRevision());
        assertEquals(timestampMicros[revision], read.getRevisionTimestampMicros());
        assertEquals("revision-" + revision, read.getCommitMessage());
      }
    }
  }
}
