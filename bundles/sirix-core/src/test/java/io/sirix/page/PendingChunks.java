package io.sirix.page;

import java.lang.reflect.Field;

/** Damages what a page still holds compressed, as a bad sector or a stray write would. */
public final class PendingChunks {

  private PendingChunks() {}

  /** Flip a bit in every chunk of the page that nobody has expanded yet; there must be one. */
  public static void damage(final KeyValueLeafPage page) throws ReflectiveOperationException {
    final Field body = KeyValueLeafPage.class.getDeclaredField("lazyChunkedBody");
    body.setAccessible(true);
    final Object chunks = body.get(page);
    if (chunks == null || page.isFullyMaterialized()) {
      throw new IllegalStateException("page " + page.getPageKey() + " holds nothing compressed");
    }
    final Field pending = LazyChunkedBody.class.getDeclaredField("pending");
    pending.setAccessible(true);
    for (final byte[] chunk : (byte[][]) pending.get(chunks)) {
      if (chunk != null) {
        chunk[0] ^= 0x40;
      }
    }
  }
}
