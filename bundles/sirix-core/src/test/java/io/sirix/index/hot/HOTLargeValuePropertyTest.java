/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import net.jqwik.api.lifecycle.AddLifecycleHook;

/**
 * FMT-309 over generated histories: an index of any kind holds what a sorted map holds and is a
 * valid trie after every operation, for values from nothing to the largest a page can hold.
 *
 * <p>
 * A key is made from a key which is there by turning one or two of a few chosen bits around. That
 * keeps the bits at which the keys differ few and spread out, so nodes at several levels compete
 * for them and leaves get keys on both sides of a bit. Half of the indexes split a leaf at a limit
 * of their own, in front of the end of its page (FMT-237, FMT-604).
 * </p>
 */
@Verifies("FMT-309")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class HOTLargeValuePropertyTest {

  enum Action {
    PUT, DELETE, COMMIT, REOPEN
  }

  /**
   * @param leafLimit how many bytes the slots of a leaf may take, or 0 if the page is the limit
   * @param bits the bits of a key in which two keys can differ
   */
  record Store(IndexType kind, VersioningType versioning, int consolidationInterval, int leafLimit, int keyLength,
      List<Integer> bits) {
  }

  /**
   * @param base which of the keys written so far the key is made from
   * @param flips the chosen bits which are turned around; equal ones name the base itself
   */
  record Step(Action action, int base, int firstFlip, int secondFlip, int size, int fill) {
  }

  @Provide
  Arbitrary<Store> stores() {
    final Arbitrary<IndexType> kinds = Arbitraries.of(IndexType.PATH, IndexType.NAME, IndexType.CAS,
        IndexType.VALIDTIME, IndexType.PROJECTION, IndexType.TEMPORAL_AGGREGATE, IndexType.CHANGE_LOG);
    final Arbitrary<Integer> keyLengths = Arbitraries.integers().between(1, 64);
    return keyLengths.flatMap(length -> {
      final Arbitrary<Set<Integer>> bits =
          Arbitraries.integers().between(0, 8 * length - 1).set().ofMinSize(5).ofMaxSize(Math.min(8 * length, 20));
      final Arbitrary<Integer> limits =
          Arbitraries.oneOf(Arbitraries.just(0), Arbitraries.integers().between(1, 65_536));
      return Combinators.combine(kinds, Arbitraries.of(VersioningType.class), Arbitraries.of(0, 5), limits, bits)
                        .as((kind, versioning, interval, limit, chosen) -> new Store(kind, versioning, interval, limit,
                            length, chosen.stream().sorted().toList()));
    });
  }

  @Provide
  Arbitrary<Step> steps() {
    final Arbitrary<Action> actions = Arbitraries.frequency(Tuple.of(60, Action.PUT), Tuple.of(6, Action.DELETE),
        Tuple.of(2, Action.COMMIT), Tuple.of(1, Action.REOPEN));
    final Arbitrary<Integer> sizes = Arbitraries.frequencyOf(Tuple.of(3, Arbitraries.just(0)),
        Tuple.of(6, Arbitraries.just(20_000)), Tuple.of(3, Arbitraries.integers().between(1, 8_000)),
        Tuple.of(3, Arbitraries.integers().between(8_000, HOTRawTrie.LARGEST_VALUE)),
        Tuple.of(1, Arbitraries.just(HOTRawTrie.LARGEST_VALUE)));
    final Arbitrary<Integer> flips = Arbitraries.integers().between(0, 19);
    return Combinators.combine(actions, Arbitraries.integers().between(0, 1_000), flips, flips, sizes,
        Arbitraries.integers().between(0, 0xFFFF)).as(Step::new);
  }

  @Property(tries = 150)
  @Verifies("FMT-237")
  @Verifies("FMT-306")
  @Verifies("FMT-604")
  void theIndexHoldsWhatASortedMapHolds(@ForAll("stores") final Store store,
      @ForAll @Size(min = 20, max = 150) final List<@From("steps") Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-hot-large-values-");
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(store.consolidationInterval);
    try (HOTRawTrie trie =
        new HOTRawTrie(directory.resolve("database"), store.kind, store.versioning, store.leafLimit)) {
      final List<byte[]> keys = new ArrayList<>();
      keys.add(new byte[store.keyLength]);
      for (final Step step : steps) {
        final byte[] key = keys.get(step.base % keys.size());
        switch (step.action) {
          case PUT -> {
            final byte[] made = key.clone();
            flip(made, store.bits.get(step.firstFlip % store.bits.size()));
            flip(made, store.bits.get(step.secondFlip % store.bits.size()));
            keys.add(made);
            trie.put(made, value(store.kind, step));
          }
          case DELETE -> trie.delete(key);
          case COMMIT -> trie.commit();
          case REOPEN -> {
            trie.commit();
            trie.reopen();
          }
          default -> throw new AssertionError(step);
        }
        trie.check();
      }
      trie.commit();
      trie.reopen();
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void flip(final byte[] key, final int bit) {
    key[bit >>> 3] ^= (byte) (0x80 >>> (bit & 7));
  }

  /** Postings of one key have at most 8 KiB, so a size stands for an eighth of it there. */
  private static byte[] value(final IndexType kind, final Step step) {
    return kind.hasOpaqueValues()
        ? HOTRawTrie.value(step.size, step.fill)
        : HOTRawTrie.postings(1 + step.size / 16, step.fill, 7);
  }
}
