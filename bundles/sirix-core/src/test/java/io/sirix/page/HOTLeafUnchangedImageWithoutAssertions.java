/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.settings.VersioningType;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Consumer;

/**
 * TXN-313 in a JVM that runs as a user's does: with assertions off for {@link PageKind}. Stores a
 * copy of a HOT leaf in which nothing changed, over an older chain, and prints what a reader finds
 * in the resulting chain, for every versioning type.
 *
 * <p>
 * The chain is the one such a copy really sits in: an image of all entries (revision 1), a sparse
 * fragment that replaces one value and tombstones another (revision 2), the copy nothing changed
 * (revision 3) and a sparse fragment above it (revision 4). Each fragment is built from the
 * combination of the ones below it and goes through the wire format, so the copy is stored and read
 * exactly as a commit and a reader would.
 * </p>
 *
 * <p>
 * One line per versioning type on standard output: the name, the number of entries the image of the
 * copy nothing changed holds, and the entries of the combined leaf as
 * {@code <key hex>=<value hex>}, in key order, separated by commas. A tombstone is the entry with
 * an empty value. {@link HOTLeafUnchangedImageWithoutAssertionsTest} runs this and compares the
 * lines with the model it writes itself.
 * </p>
 */
public final class HOTLeafUnchangedImageWithoutAssertions {

  /** The one leaf of the fixture; every fragment carries this page key. */
  static final long PAGE_KEY = 4711;

  /** Entries of the oldest image, keyed by their one-byte key. */
  static final int ENTRIES = 5;

  private HOTLeafUnchangedImageWithoutAssertions() {
    throw new AssertionError("no instances");
  }

  public static void main(final String[] arguments) {
    if (PageKind.class.desiredAssertionStatus()) {
      throw new IllegalStateException("this JVM must run with assertions off for " + PageKind.class.getName());
    }
    Allocators.getInstance().init(1L << 30);
    final StringBuilder report = new StringBuilder();
    for (final VersioningType versioning : VersioningType.values()) {
      report.append(versioning.name()).append(' ').append(entriesOfTheChain(versioning)).append('\n');
    }
    System.out.print(report);
  }

  /** The oldest image's value of entry {@code id}. */
  static byte[] value(final int id) {
    return new byte[] {1, 2, (byte) id};
  }

  /**
   * What revision 2 puts in place of entry 1's value — a different length, over a stride boundary.
   */
  static byte[] replacement() {
    return new byte[] {9, 9, 9, 9, 9, 9, 9, 9, 9};
  }

  /** What revision 4 puts in place of entry 2's value. */
  static byte[] lastValue() {
    return new byte[] {7};
  }

  static byte[] key(final int id) {
    return new byte[] {(byte) id};
  }

  private static String entriesOfTheChain(final VersioningType versioning) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("unchanged-image-" + versioning.name()).versioningApproach(versioning).build();
    final List<HOTLeafPage> chain = new ArrayList<>(); // newest first, as the reader walks it
    try {
      chain.addFirst(oldestImage(config));
      chain.addFirst(fragment(config, chain, 2, leaf -> {
        replace(leaf, 1, replacement());
        tombstone(leaf, 3);
      }));
      // The case under test: a copy of a stored leaf that no operation changed.
      final HOTLeafPage unchangedCopy = fragment(config, chain, 3, leaf -> {
      });
      chain.addFirst(unchangedCopy);
      final int entriesOfTheUnchangedCopy = unchangedCopy.getEntryCount();
      chain.addFirst(fragment(config, chain, 4, leaf -> replace(leaf, 2, lastValue())));
      final HOTLeafPage combined = combine(versioning, chain);
      try {
        return entriesOfTheUnchangedCopy + " " + render(combined);
      } finally {
        closeIfOwned(combined, chain);
      }
    } finally {
      for (final HOTLeafPage fragment : chain) {
        fragment.close();
      }
    }
  }

  private static HOTLeafPage oldestImage(final ResourceConfiguration config) {
    final HOTLeafPage leaf = new HOTLeafPage(PAGE_KEY, 1, IndexType.PROJECTION);
    try {
      for (int id = 0; id < ENTRIES; id++) {
        if (!leaf.put(key(id), value(id))) {
          throw new IllegalStateException("the oldest image must hold entry " + id);
        }
      }
      return roundTrip(config, leaf);
    } finally {
      leaf.close();
    }
  }

  /**
   * Copy the combination of {@code chain} for {@code revision}, apply {@code change} to the copy and
   * store it as the serializer would.
   */
  private static HOTLeafPage fragment(final ResourceConfiguration config, final List<HOTLeafPage> chain,
      final int revision, final Consumer<HOTLeafPage> change) {
    final HOTLeafPage source = combine(config.versioningType, chain);
    try {
      final HOTLeafPage copy = source.copyForRevision(revision);
      try {
        change.accept(copy);
        return roundTrip(config, copy);
      } finally {
        copy.close();
      }
    } finally {
      closeIfOwned(source, chain);
    }
  }

  private static HOTLeafPage combine(final VersioningType versioning, final List<HOTLeafPage> chain) {
    return versioning.combineHOTLeafPages(chain, chain.size(), null);
  }

  /** A combination that is the newest fragment itself belongs to the chain, not to the caller. */
  private static void closeIfOwned(final HOTLeafPage combined, final List<HOTLeafPage> chain) {
    if (combined != chain.getFirst()) {
      combined.close();
    }
  }

  private static void replace(final HOTLeafPage leaf, final int id, final byte[] value) {
    final int index = leaf.findEntry(key(id));
    if (index < 0 || !leaf.updateValue(index, value)) {
      throw new IllegalStateException("entry " + id + " must take its new value");
    }
  }

  private static void tombstone(final HOTLeafPage leaf, final int id) {
    final int index = leaf.findEntry(key(id));
    if (index < 0 || !leaf.deleteAt(index)) {
      throw new IllegalStateException("entry " + id + " must take a tombstone");
    }
  }

  private static HOTLeafPage roundTrip(final ResourceConfiguration config, final HOTLeafPage leaf) {
    try (BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      PageKind.serializeHOTLeaf(config, sink, leaf, 0);
      final ByteArrayBytesIn source = new ByteArrayBytesIn(sink.toByteArray());
      source.position(1);
      return (HOTLeafPage) PageKind.HOT_LEAF_PAGE.deserializePage(config, source, SerializationType.DATA);
    }
  }

  private static String render(final HOTLeafPage leaf) {
    final HexFormat hex = HexFormat.of();
    final StringBuilder rendered = new StringBuilder();
    for (int index = 0; index < leaf.getEntryCount(); index++) {
      if (index > 0) {
        rendered.append(',');
      }
      rendered.append(hex.formatHex(leaf.getKey(index))).append('=').append(hex.formatHex(leaf.copyStoredValue(index)));
    }
    return rendered.toString();
  }
}
