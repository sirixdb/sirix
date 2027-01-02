/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Random histories of one HOT index, with raw keys. The keys differ in few bits which lie in groups,
 * so that nodes fill up above each other, and leaves are small. Most inserts happen right after the
 * store was opened again, when no page is in memory. Every revision is compared with a sorted map.
 * In two of three histories the first revision is a trie put together by hand, as a random cut of the
 * binary trie of its keys: the writer reaches such shapes only after many commits.
 *
 * <p>
 * Arguments: a directory for the stores, the first seed and the number of seeds.
 * </p>
 */
public final class HOTTrieSearch {
  private static final IndexType[] KINDS = {IndexType.PROJECTION, IndexType.PROJECTION, IndexType.CAS, IndexType.PATH,
      IndexType.NAME, IndexType.VALIDTIME, IndexType.TEMPORAL_AGGREGATE, IndexType.CHANGE_LOG};

  private HOTTrieSearch() {}

  /**
   * Runs the histories; a difference ends the process with 1 after all of them.
   *
   * @param args the directory, the first seed and the number of seeds
   */
  public static void main(final String[] args) throws IOException {
    boolean failed = false;
    final long first = Long.parseLong(args[1]);
    for (long seed = first; seed < first + Long.parseLong(args[2]); seed++) {
      final Path directory = Path.of(args[0], "t" + seed);
      final List<String> steps = new ArrayList<>();
      try {
        Files.createDirectories(directory);
        System.out.println("OK trie " + seed + " "
            + (seed % 3 == 0
                ? history(directory.resolve("database"), new Random(seed), steps)
                : assembled(directory.resolve("database"), new Random(seed), steps)));
      } catch (final Exception | Error failure) {
        failed = true;
        System.out.println("FAILED trie " + seed + " steps " + steps.size() + " " + steps.getFirst() + ", last: "
            + String.join(" ", steps.subList(Math.max(1, steps.size() - 6), steps.size())));
        failure.printStackTrace(System.out);
      }
      Databases.clearGlobalCaches();
      try (Stream<Path> files = Files.walk(directory)) {
        files.sorted(Comparator.reverseOrder()).forEach(file -> file.toFile().delete());
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private static String history(final Path store, final Random random, final List<String> steps) {
    final IndexType kind = KINDS[random.nextInt(KINDS.length)];
    final VersioningType versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    final int leafLimit = random.nextInt(3) == 0
        ? 0
        : 200 + random.nextInt(2_000);
    final Keys keys = new Keys(random);
    final int largest = leafLimit == 0
        ? 20_000
        : Math.max(1, leafLimit / (1 + random.nextInt(4)) - keys.length - 16);
    final int count = 100 + random.nextInt(1_200);
    final int opened = 4 + random.nextInt(12);
    final String shape = kind + " " + versioning + " limit " + leafLimit + " value " + largest + " " + keys + " steps " + count;
    steps.add(shape);
    final List<byte[]> put = new ArrayList<>();
    try (HOTRawTrie trie = new HOTRawTrie(store, kind, versioning, leafLimit)) {
      for (int step = 0; step < count; step++) {
        final int what = random.nextInt(100);
        if (what < 8 && !put.isEmpty()) {
          final byte[] key = put.get(random.nextInt(put.size()));
          steps.add("D" + HexFormat.of().formatHex(key));
          trie.delete(key);
        } else {
          final byte[] key = what < 16 && !put.isEmpty()
              ? put.get(random.nextInt(put.size()))
              : keys.next(random);
          final int size = random.nextInt(4) > 0
              ? largest
              : 1 + random.nextInt(largest);
          steps.add(HexFormat.of().formatHex(key) + "/" + size);
          trie.put(key, kind.hasOpaqueValues()
              ? HOTRawTrie.value(size, step)
              : HOTRawTrie.postings(1 + random.nextInt(Math.min(400, 1 + largest / 2)), random.nextInt(65_536),
                  1 + random.nextInt(50)));
          put.add(key);
        }
        if (random.nextInt(Math.max(1, count / opened)) == 0) {
          steps.add("C");
          trie.commit();
          if (random.nextInt(5) > 0) {
            steps.add("O");
            trie.reopen();
          }
        }
      }
      trie.check();
      trie.commit();
      trie.reopen();
      trie.check();
    }
    return shape;
  }

  /** A trie of any valid shape, and a few changes to it, each after the store was opened again. */
  private static String assembled(final Path store, final Random random, final List<String> steps) {
    final VersioningType versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    final Keys keys = new Keys(random);
    final TreeSet<String> sorted = new TreeSet<>();
    final int wanted = 40 + random.nextInt(460);
    for (int i = 0; i < 4 * wanted && sorted.size() < wanted; i++) {
      sorted.add(HexFormat.of().formatHex(keys.next(random)));
    }
    final String shape = versioning + " " + keys + " stored " + sorted.size();
    steps.add(shape);
    final int changes = 2 + random.nextInt(20);
    final List<String> stored = List.copyOf(sorted);
    try (HOTRawTrie trie = new HOTRawTrie(store, IndexType.PROJECTION, versioning)) {
      trie.install(new Shape(trie, stored, random).node(0, sorted.size()));
      trie.reopen();
      for (int change = 0; change < changes; change++) {
        for (int i = random.nextInt(3); i >= 0; i--) {
          final byte[] key;
          if (random.nextInt(4) == 0) {
            key = keys.next(random);
          } else {
            // Beside a stored key, so that it goes into a leaf which is there.
            key = HOTRawTrie.key(stored.get(random.nextInt(stored.size())));
            final int bit = random.nextInt(key.length * 8);
            key[bit >>> 3] ^= (byte) (0x80 >>> (bit & 7));
          }
          final int size = random.nextInt(4) == 0
              ? 16
              : HOTInsertConservationTest.VALUE;
          steps.add(HexFormat.of().formatHex(key) + "/" + size);
          trie.put(key, HOTRawTrie.value(size, change));
        }
        steps.add("C");
        trie.commit();
        trie.reopen();
      }
    }
    return "assembled " + shape + " changes " + changes;
  }

  /**
   * Random cuts of the binary trie of sorted keys. A node takes the inner nodes of the binary trie
   * down to a cut of at most 32 parts; its bits are theirs, and the partial key of a part has a one
   * for each of them it lies on the upper side of.
   */
  private static final class Shape {
    private final HOTRawTrie trie;
    private final List<String> keys;
    private final Random random;
    private final int full;
    private final int small;
    private final boolean lonely;

    Shape(final HOTRawTrie trie, final List<String> keys, final Random random) {
      this.trie = trie;
      this.keys = keys;
      this.random = random;
      full = 4 + random.nextInt(7);
      small = random.nextInt(11);
      lonely = random.nextInt(4) > 0;
    }

    PageReference node(final int from, final int to) {
      final int wanted = random.nextInt(10) < full
          ? HOTIndirectPage.MAX_NODE_ENTRIES
          : 2 + random.nextInt(HOTIndirectPage.MAX_NODE_ENTRIES - 1);
      final List<Part> parts = new ArrayList<>();
      parts.add(new Part(from, to, List.of()));
      final TreeSet<Integer> bits = new TreeSet<>();
      while (parts.size() < wanted) {
        final List<Integer> open = new ArrayList<>();
        for (int i = 0; i < parts.size(); i++) {
          final Part part = parts.get(i);
          // A small part cut off first stays alone on its side of the highest bit.
          final boolean alone = lonely && parts.size() > 1 && (i == 0 || i == parts.size() - 1) && part.to - part.from <= 3
              && part.ones.size() == (i == 0
                  ? 0
                  : 1);
          if (!alone && part.to - part.from > 1 && (bits.size() < 24 || bits.contains(bit(part)))) {
            open.add(i);
          }
        }
        if (open.isEmpty()) {
          break;
        }
        // Cutting the small parts first leaves large ones, which become full nodes below this one.
        final int chosen = random.nextInt(10) < small
            ? open.stream().min(Comparator.comparingInt(i -> parts.get(i).to - parts.get(i).from)).orElseThrow()
            : open.get(random.nextInt(open.size()));
        final Part part = parts.remove(chosen);
        final int bit = bit(part);
        bits.add(bit);
        int cut = part.from;
        while (!HOTBulkBuilder.bitAt(HOTRawTrie.key(keys.get(cut)), bit)) {
          cut++;
        }
        final List<Integer> upper = new ArrayList<>(part.ones);
        upper.add(bit);
        parts.add(chosen, new Part(part.from, cut, part.ones));
        parts.add(chosen + 1, new Part(cut, part.to, upper));
      }
      final List<Integer> order = List.copyOf(bits);
      final int[] partials = new int[parts.size()];
      final PageReference[] children = new PageReference[partials.length];
      for (int i = 0; i < partials.length; i++) {
        final Part part = parts.get(i);
        for (final int one : part.ones) {
          partials[i] |= 1 << order.size() - 1 - order.indexOf(one);
        }
        final int size = part.to - part.from;
        children[i] = size > 3 || size > 1 && random.nextInt(4) == 0
            ? node(part.from, part.to)
            : trie.leaf(size == 3 || random.nextBoolean()
                ? HOTInsertConservationTest.VALUE
                : 16, keys.subList(part.from, part.to).toArray(String[]::new));
      }
      return trie.node(order.stream().mapToInt(Integer::intValue).toArray(), partials, children);
    }

    private int bit(final Part part) {
      return HOTBulkBuilder.msdb(HOTRawTrie.key(keys.get(part.from)), HOTRawTrie.key(keys.get(part.to - 1)));
    }

    private record Part(int from, int to, List<Integer> ones) {
    }
  }

  /** Keys of one length which differ in a few groups of neighbouring bits, drawn in any order or ascending. */
  private static final class Keys {
    private final int length;
    private final byte[] base;
    private final int[] bits;
    private final int order;
    /** Above this many keys out of 100, the groups behind the first take the same few values. */
    private final int skew;
    /** Each kind of key uses some of the bits only, or null if every key may use all of them. */
    private final long[] templates;
    private final int rare;
    private long counter;

    Keys(final Random random) {
      length = 2 + random.nextInt(random.nextBoolean()
          ? 4
          : 30);
      base = new byte[length];
      random.nextBytes(base);
      final int groups = 1 + random.nextInt(3);
      final List<Integer> chosen = new ArrayList<>();
      for (int group = 0; group < groups; group++) {
        final int from = random.nextInt(length * 8);
        final int to = Math.min(length * 8, from + 3 + random.nextInt(8));
        for (int bit = from; bit < to; bit++) {
          if (!chosen.contains(bit)) {
            chosen.add(bit);
          }
        }
      }
      bits = chosen.stream().mapToInt(Integer::intValue).sorted().toArray();
      order = random.nextInt(4);
      skew = random.nextInt(100);
      rare = 4 + random.nextInt(60);
      templates = random.nextInt(3) == 0
          ? null
          : new long[2 + random.nextInt(4)];
      if (templates != null) {
        for (int kind = 0; kind < templates.length; kind++) {
          // A window of five to seven bits, which fills a node or two, and one bit of another window.
          final int width = Math.min(bits.length, 5 + random.nextInt(3));
          templates[kind] = (1L << width) - 1 << random.nextInt(bits.length - width + 1);
          templates[kind] |= 1L << random.nextInt(bits.length);
        }
      }
    }

    byte[] next(final Random random) {
      final byte[] key = base.clone();
      final long pattern = switch (order) {
        case 0 -> counter++;
        case 1 -> -(++counter);
        default -> random.nextLong();
      };
      final int kind = templates == null
          ? 0
          : random.nextInt(templates.length);
      final boolean sparse = templates == null && random.nextInt(100) < skew;
      for (int i = 0; i < bits.length; i++) {
        final boolean one = ((templates == null
            ? pattern
            : pattern & templates[kind] | (long) kind << Math.max(0, bits.length - 3)) >>> bits.length - 1 - i & 1) != 0 && !(sparse && i >= bits.length / 2 && order > 1
            && random.nextBoolean());
        final int mask = 0x80 >>> (bits[i] & 7);
        key[bits[i] >>> 3] = (byte) (one
            ? key[bits[i] >>> 3] | mask
            : key[bits[i] >>> 3] & ~mask);
      }
      if (random.nextInt(rare) == 0) {
        // A bit which few keys have: a node is cut into nearly all of its children and one or two.
        final int bit = random.nextBoolean()
            ? random.nextInt(length * 8)
            : bits[random.nextInt(bits.length)];
        key[bit >>> 3] ^= (byte) (0x80 >>> (bit & 7));
      }
      return key;
    }

    @Override
    public String toString() {
      return "keys of " + length + " bytes, " + bits.length + " bits, order " + order + " kinds " + (templates == null
          ? 1
          : templates.length);
    }
  }
}
