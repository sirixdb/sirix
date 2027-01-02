package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import io.sirix.node.Bytes;
import io.sirix.io.IOStorage;
import io.sirix.io.Writer;
import io.sirix.page.ByteRunCodec;
import io.sirix.page.SirixLZ77Codec;
import io.sirix.page.ZeroRunByteCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SortedSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Native allocation is a cost contract, measured at the scan's allocator boundary. */
@Verifies("FMT-406")
final class StoredFormsBudgetTest {
  @TempDir
  Path directory;

  /** One member whose document pages are rows, one with slotted pages only. */
  @ParameterizedTest
  @CsvSource({"json-full-8, row-record:OBJECT", "json-temporal-aggregate, NodeKind.OBJECT"})
  void manyPageMemberUsesConstantNativeScratch(final String name, final String recordText) throws Exception {
    // Oracle: the scanner budget in FMT-corpus-inventory, independent of page count.
    // A per-body output allocation (the reported failure) exceeds this bound.
    final CorpusMember member = CorpusMembers.all()
                                             .stream()
                                             .filter(candidate -> candidate.name().equals(name))
                                             .findFirst()
                                             .orElseThrow();
    final Path home = Files.createDirectory(directory.resolve(member.name()));
    member.script().write(home);
    final Path resource = home.resolve(CorpusHistory.STORE).resolve("resources").resolve(CorpusHistory.RESOURCE);
    // sirix.data is the persisted frame protocol, not implementation source.
    final ByteBuffer frames =
        ByteBuffer.wrap(Files.readAllBytes(resource.resolve("data/sirix.data"))).order(ByteOrder.LITTLE_ENDIAN);
    int pages = 0;
    for (long offset = IOStorage.DATA_REGION_START; offset + Integer.BYTES <= frames.capacity();) {
      final int length = frames.getInt((int) offset);
      if (length == 0) {
        break;
      }
      pages++;
      offset = (offset + Integer.BYTES + length + Writer.PAGE_FRAGMENT_BYTE_ALIGN - 1)
          & -(long) Writer.PAGE_FRAGMENT_BYTE_ALIGN;
    }
    assertTrue(pages > 100, "fixture must exercise many pages: " + pages);
    final DeclaredForms declared = DeclaredForms.ofRunningEngine();
    try (Arena arena = Arena.ofConfined()) {
      final CountingAllocator allocator = new CountingAllocator(arena);
      final SortedSet<String> forms = StoredForms.of(declared, resource, allocator);
      assertTrue(forms.contains("PageKind.KEYVALUELEAFPAGE"));
      assertTrue(forms.contains(recordText));
      assertTrue(allocator.bytes > 0, "allocation counter must observe the scan");
      assertTrue(allocator.bytes <= 2L * (8 << 20) + 64, "native bytes: " + allocator.bytes);
      assertEquals(forms, StoredForms.of(declared, resource));
    }
  }

  @Test
  void shorterBodiesExposeOnlyTheirDecodedBytesForEveryCodec() throws Exception {
    final DeclaredForms declared = DeclaredForms.ofRunningEngine();
    final byte[] longer = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    final byte[] shorter = {7, 8, 9};
    try (Arena arena = Arena.ofConfined()) {
      final StoredForms scan =
          new StoredForms(declared, CorpusHistory.settings("scratch-test").build(), ByteBuffer.allocate(0), arena);
      for (final int codec : new int[] {0, 1, 2, 3, (int) declared.value("ChunkedBodyConfig.CODEC_STORED")}) {
        for (final byte[] raw : new byte[][] {longer, shorter}) {
          final byte[] encoded = encode(raw, codec);
          final MemorySegment decoded = scan.decodeBody(Bytes.wrapForRead(encoded), codec, encoded.length);
          assertEquals(raw.length, decoded.byteSize());
          assertArrayEquals(raw, decoded.toArray(ValueLayout.JAVA_BYTE));
          assertThrows(IndexOutOfBoundsException.class, () -> decoded.get(ValueLayout.JAVA_BYTE, raw.length));
        }
      }
    }
  }

  private static byte[] encode(final byte[] raw, final int codec) {
    final byte[] encoded = new byte[256];
    final int size = switch (codec) {
      case 0 -> ZeroRunByteCodec.encode(raw, 0, raw.length, encoded, 0);
      // Independent LZ4 block fixture: a single literal-only sequence, length in the high nibble.
      case 1 -> {
        encoded[0] = (byte) (raw.length << 4);
        System.arraycopy(raw, 0, encoded, 1, raw.length);
        yield raw.length + 1;
      }
      case 2 -> ByteRunCodec.encode(raw, 0, raw.length, encoded, 0);
      case 3 -> SirixLZ77Codec.encode(MemorySegment.ofArray(raw), 0L, raw.length, encoded, 0);
      default -> {
        System.arraycopy(raw, 0, encoded, 0, raw.length);
        yield raw.length;
      }
    };
    return Arrays.copyOf(encoded, size);
  }

  private static final class CountingAllocator implements SegmentAllocator {
    private final Arena arena;
    private long bytes;

    private CountingAllocator(final Arena arena) {
      this.arena = arena;
    }

    @Override
    public MemorySegment allocate(final long byteSize, final long byteAlignment) {
      bytes += byteSize;
      // Fail before allocating an unbounded regression, rather than exhausting the CI runner.
      assertTrue(bytes <= 2L * (8 << 20) + 64, "native bytes: " + bytes);
      return arena.allocate(byteSize, byteAlignment);
    }
  }
}
