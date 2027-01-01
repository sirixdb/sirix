/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Random;

import static io.sirix.index.hot.HOTRawTrie.LARGEST_VALUE;
import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-309: every value a leaf page can hold goes into a HOT index, whatever else is there. A few
 * large values fill a leaf, so a trie of one or two dozen keys has the shapes for which small
 * values need thousands.
 */
@Verifies("FMT-309")
final class HOTLargeValueInsertTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * Inserts in their order, each as a key and the size of its value, none for a deletion; C is a
   * commit. No operation can be left out without losing what the sequence is about.
   */
  enum Inserts {
    /** Seed 100000178 of the search, shrunk to 17 inserts. */
    LEAF_SPLIT_1("""
        03c000/20000 03e000/20000 03d000/20000 03c001/20000 07f000/20000 07e000/20000 028000/0
        07f001/20000 07f004/20000 040000/0 000000/0 008000/0 07f005/20000 07c000/20000 061000/0
        07c001/20000 07c008/20000
        """),
    /** Seed 100000420 of the search, shrunk to 15 inserts. */
    CUT_NODE_1("""
        150080/20000 350181/20000 350184/20000 200000/20000 350180/20000 350000/20000 151000/0
        3501c0/20000 340000/0 1500c0/0 140080/0 158000/0 001000/0 140000/0 180000/0
        """),
    /** Seed 100000649 of the search, shrunk to 19 inserts. */
    LEAF_SPLIT_2("""
        03c108/20000 03c100/20000 034000/20000 03c10c/20000 070000/20000 03c000/20000 034100/0
        024000/0 078000/20000 020000/0 060000/20000 000000/0 048000/20000 038000/20000 03c104/20000
        032000/0 038001/20000 030000/0 038008/20000
        """),
    /** Seed 100001113 of the search, shrunk to 18 inserts. */
    LEAF_SPLIT_3("""
        00d501/20000 004000/20000 00d500/20000 00d520/20000 009400/20000 00d521/20000 004800/0
        000000/0 00f400/20000 009000/0 00f700/0 00f000/20000 000100/0 008000/0 00f600/0 00e200/0
        00f001/20000 00f020/20000
        """),
    /** Seed 100002758 of the search, shrunk to 19 inserts. */
    LEAF_SPLIT_4("""
        010000/20000 00074c/20000 000740/20000 002680/20000 018000/20000 000741/20000 000780/20000
        01a000/20000 008000/0 000400/0 002700/0 000744/20000 012000/20000 002740/0 000000/0
        002400/20000 002404/20000 002100/0 002401/20000
        """),
    /** Seed 100004543 of the search, shrunk to 12 inserts. */
    CUT_NODE_2("""
        008000/20000 008100/20000 002900/20000 008001/20000 002801/20000 00a000/20000 002902/20000
        002800/20000 000800/0 000000/0 003800/0 001000/0
        """),
    /**
     * The last of 12 inserts goes into the leaf of a sub-insert, whose keys span the bit of its node.
     */
    SUB_INSERT_1("""
        02d7/20000 5ad7/20000 5e6f/20000 5af7/20000 5e2f/20000 0a0f/20000 5e17/20000 11e9/20000
        50e5/20000 5e26/20000 464f/20000 5a86/20000
        """),
    /**
     * The last of 15 inserts goes into the leaf of a sub-insert, whose keys span the bit of its node.
     */
    SUB_INSERT_2("""
        1cc3/20000 1acb/20000 1ed5/20000 3b8b/20000 5ad7/20000 1ec1/20000 52c6/20000 3d75/20000
        1efd/20000 33db/20000 465f/20000 3e0b/20000 2e29/0 3b49/20000 3957/20000
        """),
    /**
     * The last of 18 inserts goes into the leaf of a sub-insert, whose keys span the bit of its node.
     */
    SUB_INSERT_3("""
        07b5/16000 03bd/16000 07f1/16000 03a9/16000 0795/16000 039d/16000 0771/16000 03ad/16000
        0ff1/16000 079d/16000 0ef1/16000 03a5/16000 0391/16000 03a1/16000 0399/16000 0311/16000
        02b5/16000 038d/16000
        """),
    /**
     * The last of 39 inserts splits a full node and gives its key a branch of its own. A leaf on the
     * other side of the branch has a key on the side of the new one, which a lookup must still find.
     */
    BRANCH_IN_FULL_NODE("""
        14434407/1 14434406/65520 1445a400/1 145327f6/1 145327f7/65520 00d964b5/1 149b84/1 144707/1
        145185/1 144305/1 1449/1 129d07b3/1 14df8656/1 16c1/1 14434674/1 045f/1 169fc7/1 1603/1
        144f6696/1 061b/1 169987/1 144525/1 145545/1 04d7/1 16c98682/1 1459/1 16d3/1 1458/1
        16992565/1 161f47/1 169901/1 169938/1 169902/1 169968/1 16997a/1 169910/1 16993b/1 169909/1
        16993f/1
        """),
    /**
     * The last but one of 48 operations splits a leaf at a bit above the branch which leads to it. The
     * last key parts from the upper half and must not be taken for one of its keys.
     */
    BRANCH_OFF_AN_UPPER_HALF("""
        fdcb80/16000 fdcac0/16000 70eb00/16000 edcb82/20000 eceac8/16000 ecfbc8/16000 ffcb82/16000
        7fcac6/16000 fcead8/0 f8fad8/16000 6cebc8/0 70cb04/16000 708a04/16000 fdcb01/16000 efef80/0
        fdeac8/0 e0eb00/0 ebcb82/0 fdaacc/16000 edeb8a/16000 72db04/16000 e5cb02/0 fddf01/16000
        f8fa50/16000 f8ba58/16000 6debc0/0 f8eed8/16000 f9cec0/0 71cb09/16000 f5cb00/0 60ef00/0
        25cb02/0 afca80/0 3ddbc0/0 71cb06/16000 fdda8a/16000 b5cb02/0 f8fad4/16000 7ceada/0 73db44/0
        78fa40/0 C fbcb80/0 bbcb82/0 f9fac8/0 7c8a04/0 7ceaca/65520 7eee9a/0
        """),
    /** The last insert splits a leaf of which one half needs two pages. */
    HALF_OF_TWO_PAGES("""
        2943d1/2513 29c5e9/51649 29c5f8/41 29c7e8/27738 29c5e3/20000
        """);

    private final String operations;

    Inserts(final String operations) {
      this.operations = operations;
    }
  }

  @ParameterizedTest
  @EnumSource(Inserts.class)
  @Verifies("FMT-306")
  void everyInsertSucceedsAndLeavesAValidTrie(final Inserts inserts) {
    try (HOTRawTrie trie =
        new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.INCREMENTAL)) {
      trie.play(inserts.operations);
      trie.commit();
      trie.reopen();
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PROJECTION", "TEMPORAL_AGGREGATE", "CHANGE_LOG"})
  void twoValuesWhichNeedAPageEachGoIntoOneIndex(final IndexType kind) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), kind, VersioningType.FULL)) {
      trie.put(key("40"), value(40_000, 1));
      trie.put(key("41"), value(40_000, 2));
      trie.check();
      trie.put(key("00"), value(LARGEST_VALUE, 3));
      trie.put(key("ff"), value(LARGEST_VALUE, 4));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /** The one leaf of the index has to be split for a value which fills a page alone. */
  @ParameterizedTest
  @ValueSource(strings = {"40", "42"})
  void theLargestValueGoesBesideASmallOne(final String key) {
    try (HOTRawTrie trie =
        new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.INCREMENTAL)) {
      trie.put(key("41"), value(10, 1));
      trie.put(key(key), value(LARGEST_VALUE, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /** The old and the new value do not fit one page together, in the open transaction and after it. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aValueIsReplacedByALargerOneThoughBothDoNotFitOnePage(final VersioningType versioning) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, versioning)) {
      trie.put(key("40"), value(30_000, 1));
      trie.put(key("40"), value(50_000, 2));
      trie.check();
      trie.commit();
      trie.put(key("40"), value(LARGEST_VALUE, 3));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /** Two entries stay on one page as long as the new value fits beside the other entry. */
  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PROJECTION", "TEMPORAL_AGGREGATE", "CHANGE_LOG"})
  void aLargerValueReplacesOneOfSeveralEntries(final IndexType kind) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), kind, VersioningType.DIFFERENTIAL)) {
      trie.put(key("40"), value(20_000, 1));
      trie.put(key("41"), value(20_000, 2));
      trie.put(key("40"), value(LARGEST_VALUE - 20_004, 3));
      trie.check();
      trie.put(key("41"), value(30_000, 4));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PROJECTION", "TEMPORAL_AGGREGATE", "CHANGE_LOG"})
  void aValueWhichNeedsMoreThanAPageIsRefusedAndNothingChanges(final IndexType kind) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), kind, VersioningType.FULL)) {
      trie.refuse(key("40"), value(LARGEST_VALUE + 1, 1));
      trie.put(key("40"), value(10, 1));
      trie.refuse(key("41"), value(LARGEST_VALUE + 1, 2));
      trie.refuse(key("40"), value(LARGEST_VALUE + 1, 3));
      trie.put(key("41"), value(60_000, 4));
      trie.refuse(key("ff"), value(LARGEST_VALUE + 1, 5));
      trie.refuse(key("41"), value(LARGEST_VALUE + 4, 6));
    }
  }

  /**
   * Postings are united with the ones which are there. What a page has to hold is the union, and FMT-269 bounds it:
   * no union of two lists of a chunk is longer than a bitmap of 8,195 bytes, which any page holds.
   */
  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "CAS", "NAME"})
  void theUnionOfPostingsAlwaysFitsAPage(final IndexType kind) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), kind, VersioningType.FULL)) {
      final byte[] first = scatteredPostings(40_000, 1);
      final byte[] second = scatteredPostings(40_000, 2);
      assertEquals(8_195, first.length);
      trie.put(key("40"), first);
      trie.check();
      trie.put(key("40"), second);
      trie.check();
      trie.commit();
      trie.put(key("40"), scatteredPostings(40_000, 3));
      trie.commit();
      trie.reopen();
    }
  }

  /** Random ordinals of one chunk. */
  private static byte[] scatteredPostings(final int count, final long seed) {
    final NodeReferences references = new NodeReferences();
    new Random(seed).ints(0, 1 << 16).distinct().limit(count).forEach(references::addNodeKey);
    return NodeReferencesSerializer.serialize(references);
  }
}
