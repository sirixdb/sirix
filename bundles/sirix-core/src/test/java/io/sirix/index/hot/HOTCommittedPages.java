/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The pages of one committed HOT trie as a reader of that revision sees them, and the comparison of
 * two revisions that says which pages a commit stored and which of those hold nothing new.
 *
 * <p>
 * Nothing here asks the writer, the transaction-intent log or a dirty bitmap. A page is stored by a
 * commit exactly when the new trie names an offset that the base trie does not name. A stored page
 * is <em>unchanged</em> when the base trie already holds a page of the same content: the same
 * entries and segment references for a leaf, the same node (type, height, discriminative bits,
 * partial keys) over children of the same content for an indirect page. The page key, the revision
 * stamp and the offsets of the children are not content: a copy of a page under a new page key is
 * unchanged as well, and so is a node whose only news is that an unchanged child was stored again.
 * </p>
 *
 * <p>
 * A page that a transaction changes and changes back is changed (TXN-313), but it looks unchanged
 * here. {@link #uncommittedContents} and {@link #contentAt} read the trie of an open transaction,
 * so that a test can see after each operation whether a content was gone in between.
 * </p>
 */
final class HOTCommittedPages {

  private static final HexFormat HEX = HexFormat.of();

  /**
   * One page of a committed trie.
   *
   * @param offset the durable offset its parent names
   * @param leaf whether it is a leaf
   * @param content the digest of the content as defined in the class comment
   * @param keys the keys of a leaf's entries, tombstones included; empty for an indirect page
   * @param chainLength the number of older fragments its parent names
   */
  record StoredPage(long offset, boolean leaf, String content, List<String> keys, int chainLength) {
  }

  private final Map<Long, StoredPage> byOffset = new LinkedHashMap<>();

  private final Set<String> uncommitted = new HashSet<>();
  private final List<String> staleChains = new ArrayList<>();
  private int pending;
  private int leaves;

  private HOTCommittedPages() {}

  /** The pages of an index that does not exist. */
  static HOTCommittedPages none() {
    return new HOTCommittedPages();
  }

  /** Walk the trie under {@code root}; an index that does not exist has no pages. */
  static HOTCommittedPages read(final StorageEngineReader reader, final @Nullable PageReference root) {
    final HOTCommittedPages pages = new HOTCommittedPages();
    if (root != null && root.getKey() >= 0) {
      pages.collect(reader, root);
      if (pages.pending != 0) {
        throw new IllegalStateException("a committed trie names " + pages.pending + " pages without an offset");
      }
    }
    return pages;
  }

  /** The indirect pages whose parents name older fragments, which only a leaf can have. */
  List<String> staleChains() {
    return staleChains;
  }

  /** The digests of all pages of the trie which an open transaction sees. */
  static Set<String> uncommittedContents(final StorageEngineReader transaction, final @Nullable PageReference root) {
    final HOTCommittedPages pages = new HOTCommittedPages();
    if (root != null) {
      pages.collect(transaction, root);
    }
    return pages.uncommitted;
  }

  /** The number of leaves of the trie which an open transaction sees. */
  static int uncommittedLeaves(final StorageEngineReader transaction, final PageReference root) {
    final HOTCommittedPages pages = new HOTCommittedPages();
    pages.collect(transaction, root);
    return pages.leaves;
  }

  /** The digest of the leaf that an open transaction finds for {@code key}. */
  static String contentAt(final StorageEngineReader transaction, final PageReference root, final String key) {
    final byte[] bytes = HEX.parseHex(key);
    PageReference reference = root;
    while (true) {
      switch (transaction.loadHOTPage(reference)) {
        case HOTLeafPage leaf -> {
          return digest(leaf);
        }
        case HOTIndirectPage node -> reference = node.getChildReference(node.findChildIndex(bytes));
        case null, default -> throw new IllegalStateException("no HOT page at " + reference);
      }
    }
  }

  /** Collect the subtree under {@code reference} and return the digest of its content. */
  private String collect(final StorageEngineReader reader, final PageReference reference) {
    final long offset = reference.getKey();
    final Page page = reader.loadHOTPage(reference);
    final List<PageFragmentKey> chain = reference.getPageFragments();
    return switch (page) {
      case HOTLeafPage leaf -> {
        final List<String> keys = new ArrayList<>(leaf.getEntryCount());
        final StringBuilder content = new StringBuilder();
        for (int i = 0; i < leaf.getEntryCount(); i++) {
          keys.add(HEX.formatHex(leaf.getKey(i)));
        }
        yield put(offset, true, digest(leaf), keys, chain.size());
      }
      case HOTIndirectPage node -> {
        final StringBuilder content = new StringBuilder();
        content.append(node.getNodeType()).append('/').append(node.getHeight()).append('/');
        content.append(Arrays.toString(node.getDiscriminativeBits())).append('/');
        for (int i = 0; i < node.getNumChildren(); i++) {
          content.append(node.getPartialKey(i)).append("->").append(collect(reader, node.getChildReference(i)));
        }
        if (!chain.isEmpty()) {
          staleChains.add("the indirect page at " + offset + " is stored whole, but its parent names " + chain);
        }
        yield put(offset, false, digest(content), List.of(), 0);
      }
      case null, default -> throw new IllegalStateException("no HOT page at offset " + offset + ": " + page);
    };
  }

  private String put(final long offset, final boolean leaf, final String digest, final List<String> keys,
      final int chainLength) {
    uncommitted.add(digest);
    if (leaf) {
      leaves++;
    }
    if (offset < 0) {
      pending++;
    } else if (byOffset.put(offset, new StoredPage(offset, leaf, digest, keys, chainLength)) != null) {
      throw new IllegalStateException("two places of one trie name offset " + offset);
    }
    return digest;
  }

  private static String digest(final HOTLeafPage leaf) {
    final StringBuilder content = new StringBuilder();
    for (int i = 0; i < leaf.getEntryCount(); i++) {
      content.append(HEX.formatHex(leaf.getKey(i)))
             .append('=')
             .append(HEX.formatHex(leaf.copyStoredValue(i)))
             .append(';');
    }
    final long[] sideKeys = leaf.overflowPageRefKeysSorted();
    for (final long sideKey : sideKeys) {
      content.append('#').append(sideKey).append('@').append(leaf.getPageReference(sideKey).getKey());
    }
    if (content.isEmpty()) {
      // An empty leaf has no content that could identify it, so its place in the file does.
      content.append("empty:").append(leaf.getPageKey());
    }
    return digest(content);
  }

  private static String digest(final StringBuilder content) {
    try {
      final byte[] bytes = content.toString().getBytes(StandardCharsets.UTF_8);
      return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The page at {@code offset}, or {@code null} if this trie does not name that offset. */
  @Nullable
  StoredPage at(final long offset) {
    return byOffset.get(offset);
  }

  Collection<StoredPage> all() {
    return byOffset.values();
  }

  /** The pages the commit of this trie stored on top of {@code base}. */
  List<StoredPage> storedSince(final HOTCommittedPages base) {
    final List<StoredPage> stored = new ArrayList<>();
    for (final StoredPage page : byOffset.values()) {
      if (!base.byOffset.containsKey(page.offset)) {
        stored.add(page);
      }
    }
    return stored;
  }

  /** The stored pages whose content the base trie already holds. */
  List<StoredPage> unchangedSince(final HOTCommittedPages base) {
    final Set<String> known = new HashSet<>();
    for (final StoredPage page : base.byOffset.values()) {
      known.add(page.content);
    }
    return storedSince(base).stream().filter(page -> known.contains(page.content)).toList();
  }

  /** Content to page, for a test that follows one page across revisions. */
  Map<String, StoredPage> byContent() {
    final Map<String, StoredPage> result = new HashMap<>();
    for (final StoredPage page : byOffset.values()) {
      result.put(page.content, page);
    }
    return result;
  }

  /**
   * The bytes the frames of {@code pages} take in the data file: little-endian length prefix and
   * image (FMT-202).
   */
  static long frameBytes(final Path dataFile, final Collection<StoredPage> pages) throws IOException {
    long bytes = 0;
    try (RandomAccessFile file = new RandomAccessFile(dataFile.toFile(), "r")) {
      for (final StoredPage page : pages) {
        file.seek(page.offset);
        bytes += Integer.BYTES + Integer.reverseBytes(file.readInt());
      }
    }
    return bytes;
  }
}
