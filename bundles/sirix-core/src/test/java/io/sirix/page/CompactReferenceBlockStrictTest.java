package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static io.sirix.page.ReferenceBlockImages.block;
import static io.sirix.page.ReferenceBlockImages.fragment;
import static io.sirix.page.ReferenceBlockImages.reference;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * What a reader of the reference block refuses: one hand-written image per refusal, each next to an
 * accepted image that differs in the field under test, and every one-byte change of a set of
 * images.
 */
@Verifies("FMT-229")
final class CompactReferenceBlockStrictTest {

  private static final ResourceConfiguration CONFIGURATION =
      ResourceConfiguration.newBuilder("compact-reference-block-strict").build();

  private static final HexFormat HEX = HexFormat.of();

  /** Presence of a bitmap body with one child in slot 0, and with children in slots 0 and 1. */
  private static final String ONE = "0100 01";
  private static final String TWO = "0100 03";

  @Test
  void aVariableLengthIntegerMustBeMinimalAndFitItsField() {
    accepted(ONE + "64 00" + "00", 800);
    // The base 100 with a needless continuation byte.
    refused(ONE + "E400 00" + "00", "not in its smallest form");
    // The base as eleven bytes.
    refused(ONE + "8080808080808080808001 00" + "00", "longer than ten bytes");
    // A tenth byte above 1 does not fit 64 bits.
    refused(ONE + "80808080808080808002 00" + "00", "longer than ten bytes");
    // The largest base, 2^63 - 8, and one step more.
    accepted(ONE + "FFFFFFFFFFFFFFFF0F 00" + "00", Long.MAX_VALUE - 7);
    refused(ONE + "808080808080808010 00" + "00", "base");
    // A base of 2^63 frames fills ten bytes and is still beyond the key range.
    refused(ONE + "80808080808080808001 00" + "00", "base");
  }

  @Test
  void theHashFormMustMatchTheChildren() {
    accepted(ONE + "64 03" + "02 1122334455667788", 800);
    refused(ONE + "64 03" + "00", "hash form 3 without a hash");
    refused(ONE + "64 00" + "02 1122334455667788", "hash in a block of hash form 0");
    final IllegalStateException reserved = refused(ONE + "64 02" + "02 1122334455667788", "hash form 2");
    assertTrue(reserved.getMessage().contains("reserved for a 32-byte digest"), reserved.getMessage());
    // The form that repeated the checksums of the older fragments in the parent.
    final IllegalStateException former = refused(ONE + "64 01" + "02 1122334455667788", "hash form 1");
    assertTrue(former.getMessage().contains("every older fragment"), former.getMessage());
    for (int form = 4; form < 256; form++) {
      refused(ONE + "64 " + HEX.toHexDigits((byte) form) + "00", "hash form " + form);
    }
  }

  @Test
  void theBaseMustBeTheLargestRegularHeadKey() {
    accepted(TWO + "64 00" + "00" + "08", 800, 792);
    // A distance beyond the base would be a negative key.
    refused(TWO + "64 00" + "00" + "A806", "larger than the base");
    accepted(TWO + "64 00" + "00" + "A006", 800, 0);
    // The same two keys under a base of 101: no child stands at the base.
    refused(TWO + "65 00" + "08" + "10", "not the largest regular head key");
    // A block without a regular head key has base 0.
    accepted(TWO + "00 00" + "04" + "04", -15, -15);
    refused(TWO + "01 00" + "04" + "04", "not the largest regular head key");
  }

  @Test
  void aSpecialKeyHasOneForm() {
    accepted(ONE + "00 00" + "0C 0D00000000000000", 13);
    // The special key 2 is not assigned.
    refused(ONE + "00 00" + "14 0D00000000000000", "special key");
    // A frame offset and the missing key have shorter forms.
    refused(ONE + "00 00" + "0C 2003000000000000", "raw head key");
    refused(ONE + "00 00" + "0C F1FFFFFFFFFFFFFF", "raw head key");
    accepted(ONE + "00 00" + "0C F0FFFFFFFFFFFFFF", -16);
  }

  @Test
  void aFragmentListHasOneForm() {
    accepted(ONE + "64 00" + "01" + "02" + "07 28", 800);
    // F with a count of 0, plain and raw.
    refused(ONE + "64 00" + "01" + "00", "fragment count 0");
    refused(ONE + "64 00" + "01" + "01", "fragment count 0");
    // 256 fragments.
    refused(ONE + "64 00" + "01" + "8004", "fragment count");
    // Distances for a head key that is no frame offset.
    refused(ONE + "00 00" + "05" + "02" + "07 28", "not regular");
    accepted(ONE + "00 00" + "05" + "03" + "07 0800000000000000", -15);
    // Raw keys although the head and the fragment are frame offsets.
    refused(ONE + "64 00" + "01" + "03" + "07 8002000000000000", "raw fragment keys");
    accepted(ONE + "64 00" + "01" + "03" + "07 8102000000000000", 800);
  }

  @Test
  void aFragmentKeyMustStayInsideTheKeyRange() {
    // 800 - 8 * 100 = 0 is the lowest key; one frame further is negative.
    accepted(ONE + "64 00" + "01" + "02" + "07 C801", 800);
    refused(ONE + "64 00" + "01" + "02" + "07 CA01", "fragment key");
    // A distance of -2^60 frames cannot be scaled, and 800 + 8 * (2^60 - 1) is beyond 2^63 - 1.
    refused(ONE + "64 00" + "01" + "02" + "07 FFFFFFFFFFFFFFFF1F", "fragment key");
    refused(ONE + "64 00" + "01" + "02" + "07 FDFFFFFFFFFFFFFF1F", "fragment key");
    // 800 + 8 * (2^60 - 101) = 2^63 - 8 is the highest key.
    accepted(ONE + "64 00" + "01" + "02" + "07 " + HEX.formatHex(ReferenceBlockImages.svarint(101 - (1L << 60))), 800);
  }

  @Test
  void aRevisionMustStayInsideTheRevisionRange() {
    accepted(ONE + "64 00" + "01" + "02" + "FFFFFFFF0F 28", 800);
    refused(ONE + "64 00" + "01" + "02" + "8080808010 28", "revision");
    // 2^31 - 1, then one more.
    accepted(ONE + "64 00" + "01" + "04" + "FFFFFFFF07 28" + "00 00", 800);
    refused(ONE + "64 00" + "01" + "04" + "FFFFFFFF07 28" + "01 00", "revision");
    // -2^31, then one less.
    accepted(ONE + "64 00" + "01" + "04" + "8080808008 28" + "00 00", 800);
    refused(ONE + "64 00" + "01" + "04" + "8080808008 28" + "02 00", "revision");
  }

  @Test
  void aBlockThatEndsEarlyOrLateIsRefused() throws IOException {
    final byte[] image = hex(TWO + "64 03" + "03 1122334455667788" + "04" + "07 28" + "00 3C" + "08");
    readBitmapBody(new ByteArrayBytesIn(image));
    for (int length = 0; length < image.length; length++) {
      final byte[] cut = Arrays.copyOf(image, length);
      final var byteArrayBytesIn = new ByteArrayBytesIn(cut);
      assertThrows(RuntimeException.class, () -> readBitmapBody(byteArrayBytesIn), "cut at " + length);
      final var offHeapValue = offHeap(cut);
      assertThrows(RuntimeException.class, () -> readBitmapBody(offHeapValue), "cut at " + length);
    }

    // Bytes behind the last child are the page's to refuse.
    final IndirectPage page = new IndirectPage();
    page.getOrCreateReference(0).setKey(800);
    final byte[] pageImage = pageImage(page);
    new PagePersister().deserializePage(CONFIGURATION, Bytes.wrapForRead(pageImage), SerializationType.DATA);
    final byte[] longer = Arrays.copyOf(pageImage, pageImage.length + 1);
    final var pagePersister = new PagePersister();
    final var bytesValue = Bytes.wrapForRead(longer);
    assertThrows(IllegalStateException.class,
        () -> pagePersister.deserializePage(CONFIGURATION, bytesValue, SerializationType.DATA));
  }

  @Test
  void theHashFormOfAHotIndirectPageMustMatchItsChildren() throws IOException {
    final PageReference left = reference(800);
    final PageReference right = reference(160);
    final byte[] image = pageImage(HOTIndirectPage.createBiNode(11L, 5, 3, left, right));
    final byte[] written = block(Arrays.asList(left, right));
    assertArrayEquals(hex("64 00" + "00" + "8005"), written);
    final byte[] prefix = Arrays.copyOf(image, image.length - written.length);

    readPage(concat(prefix, hex("64 00" + "00" + "8005")));
    readPage(concat(prefix, hex("64 03" + "02 1122334455667788" + "8005")));
    final var concatValue = concat(prefix, hex("64 03" + "00" + "8005"));
    assertThrows(IllegalStateException.class, () -> readPage(concatValue));
    final var concatValue2 = concat(prefix, hex("64 00" + "02 1122334455667788" + "8005"));
    assertThrows(IllegalStateException.class, () -> readPage(concatValue2));
    final var concatValue3 = concat(prefix, hex("64 02" + "00" + "8005"));
    final IllegalStateException reserved = assertThrows(IllegalStateException.class, () -> readPage(concatValue3));
    assertTrue(reserved.getMessage().contains("reserved for a 32-byte digest"), reserved.getMessage());
  }

  @Test
  void aHotIndirectPageRefusesABaseNoChildStandsAt() throws IOException {
    final PageReference left = reference(800);
    final PageReference right = reference(160);
    final byte[] image = pageImage(HOTIndirectPage.createBiNode(11L, 5, 3, left, right));
    final byte[] prefix = Arrays.copyOf(image, image.length - 5);

    readPage(concat(prefix, hex("64 00" + "00" + "8005")));
    // The same two keys under a base of 101.
    final var concatValue = concat(prefix, hex("65 00" + "08" + "8805"));
    final IllegalStateException refused = assertThrows(IllegalStateException.class, () -> readPage(concatValue));
    assertTrue(refused.getMessage().contains("not the largest regular head key"), refused.getMessage());
  }

  /**
   * I2: every one-byte change of a block is refused, or decodes to references whose image is exactly
   * the changed bytes. So no accepted image has a second form, and a damaged block is never read as
   * other references by accident of a lenient field.
   */
  @Test
  void everyOneByteChangeIsRefusedOrIsTheImageOfWhatItDecodesTo() {
    final Random random = new Random(0x229);
    final List<List<PageReference>> pages = new ArrayList<>();
    pages.add(List.of(reference(800)));
    pages.add(List.of(reference(800, 5L), new PageReference(), reference(13), reference(0)));
    final PageReference chained = reference(8_000, -1L);
    fragment(chained, 9, 7_200);
    fragment(chained, 9, 6_400);
    fragment(chained, 7, 80);
    pages.add(List.of(reference(160), chained));
    final PageReference raw = reference(64);
    fragment(raw, 3, 9);
    fragment(raw, -1, 8);
    pages.add(List.of(raw, reference(1L << 40)));
    for (int round = 0; round < 40; round++) {
      final int count = 1 + random.nextInt(5);
      final List<PageReference> references = new ArrayList<>(count);
      for (int index = 0; index < count; index++) {
        final PageReference reference = random.nextInt(6) == 0
            ? new PageReference()
            : reference(8L * random.nextInt(1 << (4 + random.nextInt(20))));
        if (random.nextBoolean()) {
          reference.setHash(random.nextLong());
        }
        long key = Math.max(reference.getKey(), 0);
        int revision = random.nextInt(1_000);
        for (int fragments = random.nextInt(4); fragments > 0; fragments--) {
          key = Math.max(0, key - 8L * random.nextInt(300));
          revision -= random.nextInt(3);
          fragment(reference, revision, key);
        }
        references.add(reference);
      }
      pages.add(references);
    }

    long refusals = 0;
    long otherImages = 0;
    for (final List<PageReference> references : pages) {
      final BitSet slots = new BitSet();
      slots.set(0, references.size());
      final byte[] image = bitmapBody(references, slots);
      final int blockStart = image.length - block(new ArrayList<>(references)).length;
      for (int position = blockStart; position < image.length; position++) {
        for (int value = 0; value < 256; value++) {
          if ((byte) value == image[position]) {
            continue;
          }
          final byte[] changed = image.clone();
          changed[position] = (byte) value;
          final byte[] onHeap = reencode(new ByteArrayBytesIn(changed));
          final byte[] offHeap = reencode(offHeap(changed));
          assertEquals(onHeap == null, offHeap == null, "heap and segment input disagree");
          if (onHeap == null) {
            refusals++;
          } else {
            otherImages++;
            if (!Arrays.equals(changed, onHeap) || !Arrays.equals(changed, offHeap)) {
              fail("accepted " + HEX.formatHex(changed) + " but its references are written as " + HEX.formatHex(onHeap)
                  + " (byte " + position + " of " + HEX.formatHex(image) + ")");
            }
          }
        }
      }
    }
    // Both outcomes occur: a changed key or hash is another image, a changed structure is refused.
    assertTrue(refusals > 1_000, "refusals: " + refusals);
    assertTrue(otherImages > 1_000, "other images: " + otherImages);
  }

  /**
   * The image of what {@code source} decodes to, or {@code null} if the reader or the page refuses.
   */
  private static byte[] reencode(final BytesIn<?> source) {
    final DeserializedBitmapReferencesPageTuple read;
    try {
      read = SerializationType.DATA.deserializeBitmapReferencesPage(Constants.INP_REFERENCE_COUNT, source);
    } catch (final RuntimeException _) {
      return null;
    }
    if (source.remaining() != 0) {
      return null;
    }
    return bitmapBody(read.getReferences(), read.getBitmap());
  }

  private static void accepted(final String imageHex, final long... keys) {
    final byte[] image = hex(imageHex);
    for (final BytesIn<?> source : List.of(new ByteArrayBytesIn(image), offHeap(image))) {
      final DeserializedBitmapReferencesPageTuple read = readBitmapBody(source);
      assertEquals(0, source.remaining(), imageHex);
      assertEquals(keys.length, read.getReferences().size(), imageHex);
      for (int index = 0; index < keys.length; index++) {
        assertEquals(keys[index], read.getReferences().get(index).getKey(), imageHex);
      }
      assertEquals(HEX.formatHex(image), HEX.formatHex(bitmapBody(read.getReferences(), read.getBitmap())),
          "an accepted image is the image the writer emits");
    }
    // A full body stores the same bytes for the same slots.
    final PageReference[] full = SerializationType.DATA.deserializeFullReferencesPage(new ByteArrayBytesIn(image));
    for (int index = 0; index < keys.length; index++) {
      assertEquals(keys[index], full[index].getKey(), imageHex);
    }
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.DATA.serializeFullReferencesPage(sink, full);
    assertEquals(HEX.formatHex(image), HEX.formatHex(sink.toByteArray()), "the full body writes the same image");
  }

  private static IllegalStateException refused(final String imageHex, final String reason) {
    final byte[] image = hex(imageHex);
    final var byteArrayBytesIn = new ByteArrayBytesIn(image);
    final IllegalStateException onHeap =
        assertThrows(IllegalStateException.class, () -> readBitmapBody(byteArrayBytesIn), imageHex);
    final var offHeapValue = offHeap(image);
    final IllegalStateException offHeap =
        assertThrows(IllegalStateException.class, () -> readBitmapBody(offHeapValue), imageHex);
    assertTrue(onHeap.getMessage().contains(reason), imageHex + ": " + onHeap.getMessage());
    assertEquals(onHeap.getMessage(), offHeap.getMessage());
    final var byteArrayBytesInValue = new ByteArrayBytesIn(image);
    final IllegalStateException fullBody = assertThrows(IllegalStateException.class,
        () -> SerializationType.DATA.deserializeFullReferencesPage(byteArrayBytesInValue), imageHex);
    assertEquals(onHeap.getMessage(), fullBody.getMessage(), "a full body refuses the same image");
    return onHeap;
  }

  private static DeserializedBitmapReferencesPageTuple readBitmapBody(final BytesIn<?> source) {
    return SerializationType.DATA.deserializeBitmapReferencesPage(Constants.INP_REFERENCE_COUNT, source);
  }

  private static BytesIn<?> offHeap(final byte[] image) {
    final MemorySegment segment = Arena.ofAuto().allocate(Math.max(image.length, 1));
    MemorySegment.copy(image, 0, segment, ValueLayout.JAVA_BYTE, 0, image.length);
    return Bytes.wrapForRead(segment.asSlice(0, image.length));
  }

  private static byte[] bitmapBody(final List<PageReference> references, final BitSet slots) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.DATA.serializeBitmapReferencesPage(sink, references, slots);
    return sink.toByteArray();
  }

  private static byte[] pageImage(final Page page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    new PagePersister().serializePage(CONFIGURATION, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static void readPage(final byte[] image) throws IOException {
    new PagePersister().deserializePage(CONFIGURATION, Bytes.wrapForRead(image), SerializationType.DATA);
  }

  private static byte[] hex(final String spaced) {
    return HEX.parseHex(spaced.replace(" ", ""));
  }

  private static byte[] concat(final byte[] first, final byte[] second) {
    final byte[] joined = Arrays.copyOf(first, first.length + second.length);
    System.arraycopy(second, 0, joined, first.length, second.length);
    return joined;
  }
}
