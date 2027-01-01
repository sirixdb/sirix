package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.page.delegates.BitmapReferencesPage;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public final class StrictReferenceFormatTest {
  @Test
  public void everyUnknownHashFormRefusesBeforeHashPayload() {
    // bitmap length=1, slot=0; reference block: base 0, hash form, one child at the base with a hash.
    final byte[] bytes = new byte[14];
    bytes[0] = 1;
    bytes[2] = 1;
    bytes[5] = 2;
    for (int form = 1; form < 256; form++) {
      if (form == SerializationType.HASH_FORM_XXH3_64_OF_HEAD) {
        continue;
      }
      bytes[4] = (byte) form;
      final BytesIn<?> source = Bytes.wrapForRead(bytes);
      final IllegalStateException error = assertThrows(IllegalStateException.class,
          () -> SerializationType.DATA.deserializeBitmapReferencesPage(13, source));
      assertTrue(error.getMessage(), error.getMessage().contains("hash form " + form));
      assertEquals(5, source.position());
    }
    bytes[4] = 3;
    bytes[6] = 0x12;
    bytes[13] = 0x34;
    assertEquals(0x1200000000000034L,
        SerializationType.DATA.deserializeBitmapReferencesPage(13, Bytes.wrapForRead(bytes))
                              .getReferences()
                              .getFirst()
                              .getHashAsLong());
    // Hash form 0: the same child without the hash bit, and nothing behind it is read.
    bytes[4] = 0;
    bytes[5] = 0;
    final BytesIn<?> source = Bytes.wrapForRead(bytes);
    assertTrue(
        !SerializationType.DATA.deserializeBitmapReferencesPage(13, source).getReferences().getFirst().hasHash());
    assertEquals(6, source.position());
  }

  @Test
  public void revisionRootBitmapRejectsFirstUnknownSlot() {
    final byte[] bytes = new byte[14];
    bytes[0] = 2;
    bytes[3] = 0x20; // slot 13, beyond the 13 known slots
    final IllegalStateException error = assertThrows(IllegalStateException.class,
        () -> new BitmapReferencesPage(13, Bytes.wrapForRead(bytes), SerializationType.DATA));
    assertTrue(error.getMessage(), error.getMessage().contains("reference slot 13"));
    bytes[3] = 0x10; // slot 12 is valid
    assertEquals(1,
        new BitmapReferencesPage(13, Bytes.wrapForRead(bytes), SerializationType.DATA).getReferencesCount());
  }
}
