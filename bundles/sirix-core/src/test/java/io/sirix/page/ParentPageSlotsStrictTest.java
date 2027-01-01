package io.sirix.page;

import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.shorts.ShortArrayList;
import it.unimi.dsi.fastutil.shorts.ShortList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-207: which slots a parent page may name, and which images of them a reader refuses. */
@Verifies("FMT-207")
final class ParentPageSlotsStrictTest {

  /** The representations a page image is read from. */
  private enum Input {
    HEAP {
      @Override
      BytesIn<?> of(final byte[] image) {
        return new ByteArrayBytesIn(image);
      }
    },
    SEGMENT {
      @Override
      BytesIn<?> of(final byte[] image) {
        final MemorySegment segment = Arena.ofAuto().allocate(Math.max(1, image.length));
        MemorySegment.copy(image, 0, segment, ValueLayout.JAVA_BYTE, 0, image.length);
        return new MemorySegmentBytesIn(segment.asSlice(0, image.length));
      }
    };

    abstract BytesIn<?> of(byte[] image);
  }

  /** Bytes of a bitmap, and the highest slot that its last byte then names. */
  @ParameterizedTest
  @EnumSource(Input.class)
  void aBitmapWithZeroBytesAtItsEndIsRefused(final Input input) {
    for (final int bytes : new int[] {0, 1, 2, 128}) {
      final byte[] written = fullBody(bytes);
      assertEquals(bytes, written[0] & 0xFF, "the writer stores the bytes up to the highest slot");
      final PageReference[] read = SerializationType.DATA.deserializeFullReferencesPage(input.of(written));
      assertEquals(bytes == 0
          ? 0
          : 1, Arrays.stream(read).filter(Objects::nonNull).count());
      for (final int appended : new int[] {1, 3}) {
        final byte[] longer = withZeroBytes(written, bytes, appended);
        final String length = Integer.toString(bytes + appended);
        assertRefusal(length, () -> SerializationType.DATA.deserializeFullReferencesPage(input.of(longer)));
        assertRefusal(length,
            () -> SerializationType.DATA.deserializeBitmapReferencesPage(Constants.INP_REFERENCE_COUNT,
                input.of(longer)));
        assertRefusal(length, () -> SerializationType.deserializeBitSet(input.of(longer)));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, -2, Short.MIN_VALUE})
  void aNegativeBitmapLengthIsRefused(final int length) {
    final byte[] image = new byte[40];
    image[0] = (byte) length;
    image[1] = (byte) (length >> 8);
    for (final Input input : Input.values()) {
      assertRefusal(Integer.toString(length),
          () -> SerializationType.DATA.deserializeFullReferencesPage(input.of(image)));
      assertRefusal(Integer.toString(length),
          () -> SerializationType.DATA.deserializeBitmapReferencesPage(13, input.of(image)));
    }
  }

  @ParameterizedTest
  @EnumSource(Input.class)
  void aFullBodyHasNoSlotBehindItsLast(final Input input) {
    final byte[] image = new byte[2 + 129 + 3];
    image[0] = (byte) 129;
    image[2 + 128] = 1;
    assertRefusal("slot 1024 ", () -> SerializationType.DATA.deserializeFullReferencesPage(input.of(image)));
  }

  @ParameterizedTest
  @EnumSource(Input.class)
  void moreThanFourReferencesAreRefusedBeforeTheFirstIsRead(final Input input) {
    for (int count = 5; count <= 255; count++) {
      final byte[] image = new byte[2_000];
      image[0] = (byte) count;
      final BytesIn<?> source = input.of(image);
      assertRefusal(Integer.toString(count), () -> SerializationType.DATA.deserializeReferencesPage4(source));
      assertEquals(1, source.position());
    }
  }

  @Test
  void upToFourReferencesReadBack() {
    for (int count = 0; count <= 4; count++) {
      final List<PageReference> references = new ArrayList<>();
      final ShortList offsets = new ShortArrayList();
      for (int index = 0; index < count; index++) {
        references.add(new PageReference().setKey(8L * (index + 1)));
        offsets.add((short) (1_023 - index));
      }
      final byte[] image;
      try (BytesOut<?> out = Bytes.elasticHeapByteBuffer()) {
        SerializationType.DATA.serializeReferencesPage4(out, references, offsets);
        image = out.toByteArray();
      }
      assertEquals(count, image[0]);
      for (final Input input : Input.values()) {
        final DeserializedReferencesPage4Tuple read =
            SerializationType.DATA.deserializeReferencesPage4(input.of(image));
        assertEquals(offsets, read.offsets());
        assertArrayEquals(references.stream().mapToLong(PageReference::getKey).toArray(),
            read.references().stream().mapToLong(PageReference::getKey).toArray());
      }
    }
  }

  /** A full body whose highest slot is the last one of byte {@code bytes - 1}. */
  private static byte[] fullBody(final int bytes) {
    final PageReference[] references = new PageReference[Constants.INP_REFERENCE_COUNT];
    final BitSet slots = new BitSet();
    if (bytes > 0) {
      slots.set(8 * bytes - 1);
      references[8 * bytes - 1] = new PageReference().setKey(64);
    }
    try (BytesOut<?> full = Bytes.elasticHeapByteBuffer(); BytesOut<?> bitmap = Bytes.elasticHeapByteBuffer()) {
      SerializationType.DATA.serializeFullReferencesPage(full, references);
      SerializationType.serializeBitSet(bitmap, slots);
      final byte[] image = full.toByteArray();
      assertArrayEquals(bitmap.toByteArray(), Arrays.copyOf(image, 2 + bytes), "one form of the bitmap");
      return image;
    }
  }

  private static byte[] withZeroBytes(final byte[] image, final int bitmapBytes, final int appended) {
    final byte[] longer = new byte[image.length + appended];
    System.arraycopy(image, 0, longer, 0, 2 + bitmapBytes);
    System.arraycopy(image, 2 + bitmapBytes, longer, 2 + bitmapBytes + appended, image.length - 2 - bitmapBytes);
    longer[0] = (byte) (bitmapBytes + appended);
    return longer;
  }

  private static void assertRefusal(final String named, final Runnable read) {
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, read::run);
    assertTrue(refusal.getMessage().contains(named), refusal::getMessage);
  }
}
