package io.sirix.io.filechannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionFileData;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.RevisionRecordDurability;
import io.sirix.io.Superblock;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import io.sirix.page.UberPage;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * FMT-106: a retried commit reuses the revision number of a failed attempt, so its record slot may
 * still hold that attempt's checksum-valid record. The writer must recognise such a slot and make
 * the replacement durable before a beacon names the revision — otherwise a second power loss leaves
 * the stale record shadowing the acknowledged identity.
 *
 * <p>
 * {@link FileChannel#read(ByteBuffer, long)} may legally return fewer bytes than requested, so the
 * probe reads the 32-byte slot in a loop. These cases drive the writer with a channel that delivers
 * the slot in two parts and assert the reused-slot barrier through its observable effect: the
 * {@code force(false)} the revisions file receives in the beacon phase.
 * </p>
 */
final class FileChannelWriterReusedSlotProbeTest {

  /** Bytes the injected first read of the slot delivers — a legal short read, not an error. */
  private static final int SHORT_READ_BYTES = 16;

  /** Slot of the revision this fixture commits. */
  private static final long RECORD_OFFSET = IOStorage.revisionsFileOffset(0);

  private record Fixture(FileChannelWriter writer, List<Boolean> revisionsForces, AtomicInteger shortReads) {
  }

  @Test
  void aShortReadOfTheReusedSlotStillDetectsTheFailedAttemptsRecord(@TempDir final Path tempDir) throws Exception {
    final Fixture fixture = fixture(tempDir, revisionsImage(true));

    commitRevisionZero(fixture.writer(), tempDir);

    assertEquals(1, fixture.shortReads().get(), "the fixture must have split the slot read in two");
    assertEquals(List.of(false), fixture.revisionsForces(),
        "a partially delivered slot must still be read as the valid record it is: the replacement has to be"
            + " durable before a beacon names the revision");
  }

  @Test
  void aShortReadOfAnInvalidOldRecordAddsNoBarrier(@TempDir final Path tempDir) throws Exception {
    final Fixture fixture = fixture(tempDir, revisionsImage(false));

    commitRevisionZero(fixture.writer(), tempDir);

    assertEquals(1, fixture.shortReads().get(), "the fixture must have split the slot read in two");
    assertEquals(List.of(), fixture.revisionsForces(),
        "a slot that cannot shadow the published identity must not cost the commit an extra fsync");
  }

  /** Stages revision 0's record, then runs the beacon phase that publishes it. */
  private static void commitRevisionZero(final FileChannelWriter writer, final Path tempDir) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("reused-slot-probe").byteHandlerPipeline(new ByteHandlerPipeline()).build();
    config.resourcePath = tempDir;
    try (MemorySegmentBytesOut appendBuffer = new MemorySegmentBytesOut(4_096)) {
      writer.write(config, new PageReference(), new RevisionRootPage(), appendBuffer);
    }
    try (MemorySegmentBytesOut beaconBuffer = new MemorySegmentBytesOut(2 * IOStorage.BEACON_SLOT_BYTES)) {
      writer.writeUberPageReference(config, new PageReference(), new UberPage(), beaconBuffer);
    }
  }

  /**
   * The revisions file as the retry finds it: a superblock, and revision 0's slot holding either the
   * failed attempt's checksum-valid record or an all-zero slot that cannot shadow anything. The bytes
   * before the slot stay zero, so a read that starts anywhere but the slot's own offset cannot
   * reconstruct a valid record.
   */
  private static byte[] revisionsImage(final boolean validRecord) {
    final int recordStart = Math.toIntExact(RECORD_OFFSET);
    final byte[] image = new byte[recordStart + IOStorage.REVISIONS_FILE_RECORD_SIZE];
    System.arraycopy(Superblock.MAGIC, 0, image, 0, Superblock.MAGIC.length);
    if (validRecord) {
      final long offset = IOStorage.DATA_REGION_START;
      final long timestampMicros = 1_700_000_000_000_000L;
      final long pageHash = 0x5131L;
      final ByteBuffer record = ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN);
      record.putLong(recordStart, offset);
      record.putLong(recordStart + 8, timestampMicros);
      record.putLong(recordStart + 16, IOStorage.revisionRecordChecksum(offset, timestampMicros, pageHash));
      record.putLong(recordStart + 24, pageHash);
    }
    return image;
  }

  private static Fixture fixture(final Path tempDir, final byte[] revisionsImage) throws IOException {
    final Path revisionsFilePath = tempDir.resolve("sirix.revisions");
    RevisionRecordDurability.invalidateFor(revisionsFilePath);
    final List<Boolean> revisionsForces = new ArrayList<>();
    final AtomicInteger shortReads = new AtomicInteger();
    final FileChannel data = mock(FileChannel.class);
    final FileChannel revisions = mock(FileChannel.class);
    final FileChannel beacon = mock(FileChannel.class);

    when(data.size()).thenReturn(0L);
    // Past the slot, so the record write needs no growth and the probe sees the planted record
    // rather than a fresh zero-fill.
    when(revisions.size()).thenReturn(64L * 1_024);
    consumeWrites(data);
    consumeWrites(revisions);
    consumeWrites(beacon);
    serveReads(revisions, revisionsImage, shortReads);
    doAnswer(invocation -> {
      revisionsForces.add(invocation.getArgument(0));
      return null;
    }).when(revisions).force(anyBoolean());

    final FileChannelReader reader = mock(FileChannelReader.class);
    when(reader.beaconRevisionOrMinusOne(anyLong())).thenReturn(-1);
    when(reader.getRevisionFileData(0)).thenReturn(
        new RevisionFileData(IOStorage.DATA_REGION_START, Instant.EPOCH, 1L));
    when(reader.readBeaconSlot(anyLong())).thenAnswer(invocation -> ByteBuffer.allocate(IOStorage.BEACON_SLOT_BYTES));

    final FileChannelWriter writer = new FileChannelWriter(data, revisions, beacon, SerializationType.DATA,
        new PagePersister(), Caffeine.newBuilder().buildAsync(), new RevisionIndexHolder(), reader, true, true,
        revisionsFilePath, 0L, 0L);
    return new Fixture(writer, revisionsForces, shortReads);
  }

  private static void consumeWrites(final FileChannel channel) throws IOException {
    when(channel.write(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
      final ByteBuffer source = invocation.getArgument(0);
      final int length = source.remaining();
      source.position(source.limit());
      return length;
    });
  }

  /**
   * Serves positional reads from {@code image}, delivering only the first {@link #SHORT_READ_BYTES}
   * of a read that starts at the record slot. Every other read is complete, so the probe's retry
   * succeeds exactly when it resumes at the offset it already reached.
   */
  private static void serveReads(final FileChannel channel, final byte[] image, final AtomicInteger shortReads)
      throws IOException {
    when(channel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
      final ByteBuffer target = invocation.getArgument(0);
      final long offset = invocation.getArgument(1);
      if (offset < 0L || offset >= image.length) {
        return -1;
      }
      final int available = image.length - Math.toIntExact(offset);
      int length = Math.min(target.remaining(), available);
      if (offset == RECORD_OFFSET && length > SHORT_READ_BYTES) {
        length = SHORT_READ_BYTES;
        shortReads.incrementAndGet();
      }
      target.put(image, Math.toIntExact(offset), length);
      return length;
    });
  }
}
