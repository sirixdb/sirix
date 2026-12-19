package io.sirix.io.filechannel;

import io.sirix.io.RevisionIndex;
import io.sirix.io.IOStorage;

import io.sirix.exception.SirixIOException;
import io.sirix.cache.ScratchLease;
import io.sirix.cache.ScratchUse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class FileChannelReaderTest {

  @Test
  void boundsLookBehindAndNeverUsesATombstoneAsAnAddress() {
    var index = RevisionIndex.create(new long[] {1, 2, 3, 4, 5, 6},
        new long[] {100, 101, 9101, 99999, IOStorage.PRUNED_REVISION_OFFSET, 120000});
    assertEquals(2304, FileChannelReader.lookBehind(index, 0, 100));
    assertEquals(2304, FileChannelReader.lookBehind(index, 1, 101));
    assertEquals(9000, FileChannelReader.lookBehind(index, 2, 9101));
    assertEquals(16384, FileChannelReader.lookBehind(index, 3, 99999));
    assertEquals(2304, FileChannelReader.lookBehind(index, 5, 120000));
  }

  @Test
  void readBodyFallsBackOnlyWhenThePrefixIsIncomplete(@TempDir final Path path) throws IOException {
    try (var file = FileChannel.open(path.resolve("root"), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
        StandardOpenOption.READ)) {
      final ByteBuffer scratch = ByteBuffer.allocate(4096);
      final ByteBuffer larger = ByteBuffer.allocate(8192);
      final var lease = mock(ScratchLease.class);
      when(lease.acquire(anyLong(), eq(ScratchUse.READ))).thenReturn(lease);
      when(lease.buffer()).thenReturn(larger);
      for (final int length : new int[] {8, 4096, 4097}) {
        final var data = ByteBuffer.allocate(length + 4);
        data.putInt(length).putLong(771).rewind();
        file.write(data, 12);
        FileChannelReader.readRootPrefix(file, scratch, 12, false, 2304);
        assertEquals(length, scratch.getInt());
        assertFalse(scratch.hasRemaining());
        final var result = FileChannelReader.readRootBody(file, lease, scratch, 12, length);
        assertSame(length == 4097
            ? larger
            : scratch, result);
        assertEquals(length, result.remaining());
        assertEquals(771L, result.getLong());
      }
      file.truncate(24);
      FileChannelReader.readRootPrefix(file, scratch, 12, true, 2304);
      scratch.getInt();
      file.truncate(0);
      assertEquals(771L, FileChannelReader.readRootBody(file, lease, scratch, 12, 8).getLong());
      scratch.clear().limit(0);
      assertThrows(SirixIOException.class, () -> FileChannelReader.readRootBody(file, lease, scratch, 12, 8));
    }
  }

  @Test
  void rootWindowExposesOnlyItsOwnPayloadAndAcceptsShortSpeculation(@TempDir final Path path) throws IOException {
    try (var file = FileChannel.open(path.resolve("data"), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
        StandardOpenOption.READ)) {
      final ByteBuffer scratch = ByteBuffer.allocate(4096).order(ByteOrder.LITTLE_ENDIAN);
      for (final int offset : new int[] {0, 7, 2304, 4095, 8192}) {
        final var data = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
        data.putInt(4).putInt(173).putInt(912).flip();
        file.write(data, offset);
        FileChannelReader.readRootPrefix(file, scratch, offset, true, 2304);
        assertEquals(4, scratch.getInt());
        assertTrue(FileChannelReader.takeRootBody(scratch, 4));
        assertEquals(0, scratch.position());
        assertEquals(173, scratch.getInt());
        assertFalse(scratch.hasRemaining());
        file.truncate(offset + 8);
        FileChannelReader.readRootPrefix(file, scratch, offset, true, 2304);
        assertEquals(4, scratch.getInt());
        assertTrue(FileChannelReader.takeRootBody(scratch, 4));
        assertEquals(173, scratch.getInt());
        file.truncate(offset + 7);
        FileChannelReader.readRootPrefix(file, scratch, offset, true, 2304);
        assertFalse(FileChannelReader.takeRootBody(scratch, scratch.getInt()));
        file.truncate(offset + 4);
        FileChannelReader.readRootPrefix(file, scratch, offset, true, 2304);
        assertEquals(4, scratch.getInt());
        assertFalse(scratch.hasRemaining());
        file.truncate(offset + 3);
        assertThrows(SirixIOException.class, () -> FileChannelReader.readRootPrefix(file, scratch, offset, true, 2304));
      }
    }
  }
}
