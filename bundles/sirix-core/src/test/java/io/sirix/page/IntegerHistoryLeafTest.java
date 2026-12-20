package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.Utils;
import java.lang.foreign.MemorySegment;
import java.util.concurrent.Executors;
import java.util.HexFormat;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Isolated
final class IntegerHistoryLeafTest {
  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("prices").storeIntegerHistory(true).build();
  private static final int PREFIX = 2 + 1 + Integer.BYTES + 1 + PageLayout.DISK_HEADER_BITMAP_SIZE;
  private static final long KEY = 1024 + 128 + 63;

  @BeforeAll
  static void init() {
    Allocators.getInstance().init(8L << 30);
  }

  // Hand-built body, independent of the page writer. Three occupied slots (0, 130, 191)
  // include two preceding lists of different lengths and the high bit of the last word.
  private static byte[] image(int codec, int adjustment, int kind) {
    final byte[] body = HexFormat.of()
                                 .parseHex("0280038002c0" + "23000100000001000000" + "2300020000000100000002000000"
                                     + "2300ffffffff120100e7ff");
    body[4] = (byte) (body[4] + adjustment);
    body[30] = (byte) kind;
    final byte[] compressed = new byte[256];
    final int size = switch (codec) {
      case 0 -> ZeroRunByteCodec.encode(body, 0, body.length, compressed, 0);
      case 2 -> ByteRunCodec.encode(body, 0, body.length, compressed, 0);
      default -> SirixLZ77Codec.encode(MemorySegment.ofArray(body), 0, body.length, compressed, 0);
    };
    final var sink = Bytes.elasticHeapByteBuffer();
    sink.writeByte((byte) 0);
    sink.writeByte((byte) 0);
    Utils.putVarLong(sink, 1);
    sink.writeInt(7);
    sink.writeByte(IndexType.RECORD_TO_REVISIONS.getID());
    final byte[] header = new byte[PageLayout.DISK_HEADER_BITMAP_SIZE];
    header[PageLayout.OFF_POPULATED_COUNT] = 3;
    header[PageLayout.BITMAP_OFF] = 1;
    header[PageLayout.BITMAP_OFF + 16] = 4;
    header[PageLayout.BITMAP_OFF + 23] = (byte) 128;
    sink.write(header);
    sink.writeInt(3);
    sink.writeInt(body.length - 6);
    sink.writeByte((byte) 0);
    sink.writeInt(0);
    sink.writeInt(size);
    sink.writeByte((byte) codec);
    sink.write(compressed, 0, size);
    return sink.toByteArray();
  }

  private static RevisionReferencesNode select(byte[] image, long key, int revision) {
    return PageKind.KEYVALUELEAFPAGE.readHistory(CONFIG, Bytes.wrapForRead(image), key, revision);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 2, 3})
  void readExactlyOneOfSeveralHistories(int codec) {
    final byte[] bytes = image(codec, 0, 35);
    final long borrowed = Allocators.getInstance().scratchStats().totalLentBuffers();
    final var selected = select(bytes, KEY, 7);
    assertEquals(borrowed, Allocators.getInstance().scratchStats().totalLentBuffers());
    assertEquals(KEY, selected.getNodeKey());
    assertEquals(-25, selected.integerAt(0));
    assertEquals(2, select(bytes, 1024 + 130, 7).getRevisions().length);
    assertEquals(1, select(bytes, 1024, 7).getRevisions().length);
    assertNull(select(bytes, KEY, 6));
    assertNull(select(bytes, KEY - 1, 7));
    assertNull(select(bytes, KEY - 1024, 7));
    bytes[7] = IndexType.DOCUMENT.getID();
    assertNull(select(bytes, KEY, 7));
  }

  @Test
  void declineUnsupportedLayoutsAndNonHistoryRecords() {
    for (int offset : new int[] {1, PREFIX + 8, PREFIX + 9}) {
      final byte[] bytes = image(0, 0, 35);
      bytes[offset] = 1;
      assertNull(select(bytes, KEY, 7));
    }
    assertNull(select(image(0, 0, 1), KEY, 7));
  }

  @Test
  void scratchIsReturnedOnBothSuccessAndFailure() throws Exception {
    final byte[] valid = image(0, 0, 35);
    final byte[] malformed = image(0, 1, 35);
    // Each reader starts on a fresh worker, with no inherited codec buffers.
    try (var pool = Executors.newSingleThreadExecutor()) {
      pool.submit(() -> {
        final long before = Allocators.getInstance().scratchStats().totalLentBuffers();
        assertThrows(SirixIOException.class, () -> select(malformed, KEY, 7));
        assertEquals(before, Allocators.getInstance().scratchStats().totalLentBuffers());
        assertEquals(-25, select(valid, KEY, 7).integerAt(0));
        assertEquals(before, Allocators.getInstance().scratchStats().totalLentBuffers());
      }).get();
    }
  }

  @Test
  void rejectInvalidSizeCodecOrDirectory() {
    final byte[] bytes = image(0, 0, 35);
    bytes[PREFIX + 17] = 99;
    assertThrows(SirixIOException.class, () -> select(bytes, KEY, 7));
    final byte[] truncated = image(0, 0, 35);
    truncated[PREFIX + 13] = 120;
    assertThrows(SirixIOException.class, () -> select(truncated, KEY, 7));
    final byte[] badBitmap = image(0, 0, 35);
    badBitmap[8 + PageLayout.OFF_POPULATED_COUNT]++;
    assertThrows(SirixIOException.class, () -> select(badBitmap, KEY, 7));
    final byte[] invalidHeap = image(0, 0, 35);
    invalidHeap[PREFIX + 7] = (byte) 0xff;
    final long before = Allocators.getInstance().scratchStats().totalAcquisitions();
    assertThrows(SirixIOException.class, () -> select(invalidHeap, KEY, 7));
    assertEquals(before, Allocators.getInstance().scratchStats().totalAcquisitions());
    final byte[] longer = image(0, 0, 35);
    longer[PREFIX + 4]++;
    assertThrows(SirixIOException.class, () -> select(longer, KEY, 7));
    assertThrows(SirixIOException.class, () -> select(image(0, 1, 35), KEY, 7));
    final byte[] inconsistent = image(0, 0, 35);
    inconsistent[PREFIX]++;
    assertNull(select(inconsistent, KEY, 7));
  }
}
