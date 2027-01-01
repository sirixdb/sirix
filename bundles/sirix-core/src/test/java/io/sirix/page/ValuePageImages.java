/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;

/**
 * A second writer of the value page, written from the table of FMT-274 and not from
 * {@link ValuePage}.
 */
final class ValuePageImages {

  static final ResourceConfiguration CONFIG = new ResourceConfiguration.Builder("value-page").build();

  private ValuePageImages() {}

  /** What the page stores about one sub-trie. */
  record SubTrie(PageReference root, long largestKey, int height) {
  }

  /** The image of a page with these sub-tries by number, of which there may be any number. */
  static byte[] image(final SortedMap<Integer, SubTrie> subTries) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(24);
    out.write(0);
    out.write(0);
    final byte[] bitmap = new byte[subTries.isEmpty()
        ? 0
        : subTries.lastKey() / 8 + 1];
    subTries.keySet().forEach(number -> bitmap[number / 8] |= (byte) (1 << number % 8));
    out.write(bitmap.length);
    out.write(bitmap.length >>> 8);
    out.writeBytes(bitmap);
    final List<PageReference> roots = new ArrayList<>();
    subTries.values().forEach(subTrie -> roots.add(subTrie.root()));
    out.writeBytes(ReferenceBlockImages.block(roots));
    for (final SubTrie subTrie : subTries.values()) {
      varint(out, subTrie.largestKey());
      out.write(subTrie.height());
    }
    return out.toByteArray();
  }

  static void varint(final ByteArrayOutputStream out, final long value) {
    long rest = value;
    do {
      final int octet = (int) (rest & 0x7F);
      rest >>>= 7;
      out.write(rest == 0
          ? octet
          : octet | 0x80);
    } while (rest != 0);
  }

  static byte[] encode(final Page page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    new PagePersister().serializePage(CONFIG, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  static ValuePage decode(final byte[] image) throws IOException {
    return (ValuePage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image), SerializationType.DATA);
  }
}
