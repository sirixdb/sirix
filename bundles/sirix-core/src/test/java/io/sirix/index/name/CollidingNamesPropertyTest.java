/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.access.Databases;
import io.sirix.index.name.CollidingNamesHistory.Edit;
import io.sirix.index.name.CollidingNamesHistory.Step;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/**
 * FMT-504 for random histories of XML documents whose element names, attribute names, prefixes and
 * namespaces have the same or neighbouring hash values.
 */
final class CollidingNamesPropertyTest {

  /** Three names with one hash, two with the next one, and one behind them. */
  private static final List<String> CHAIN = List.of("AaAa", "AaBB", "BBAa", "AaAb", "BBBC", "AaAc");

  /**
   * The hashes 0, which is where the key of the hash -1 begins as well, 1, -2, the largest and the
   * smallest.
   */
  private static final List<String> EDGES = List.of("f5a5a608", "bmgkAEr", "bmgkAEt", "bmgkAEq", "aAgaAXp", "aAgaAXq");

  private record Names(List<String> prefixes, List<String> uris, List<String> locals) {
  }

  @Example
  void theNamesHaveTheHashesTheyWereChosenFor() {
    assertEquals(List.of(2031744, 2031744, 2031744, 2031745, 2031745, 2031746),
        CHAIN.stream().map(String::hashCode).toList());
    assertEquals(List.of(0, -1, 1, -2, Integer.MAX_VALUE, Integer.MIN_VALUE),
        EDGES.stream().map(String::hashCode).toList());
  }

  @Provide
  Arbitrary<Names> names() {
    return Arbitraries.of(CHAIN, EDGES)
                      .flatMap(pool -> Combinators
                                                  .combine(Arbitraries.shuffle(pool), Arbitraries.shuffle(pool),
                                                      Arbitraries.shuffle(pool), Arbitraries.of(true, false))
                                                  .as((prefixes, uris, locals, none) -> {
                                                    final List<String> bound = new ArrayList<>(List.of(""));
                                                    bound.addAll(prefixes.subList(0, 3));
                                                    final List<String> namespaces = new ArrayList<>(uris.subList(0, 4));
                                                    if (none) {
                                                      namespaces.set(0, "");
                                                    }
                                                    return new Names(bound, namespaces, locals.subList(0, 4));
                                                  }));
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return step().list().ofMinSize(1).ofMaxSize(25);
  }

  /** Renames and the nodes that take the names they leave. */
  @Provide
  Arbitrary<List<Step>> renames() {
    return step(Arbitraries.of(Edit.CHILD, Edit.SIBLING, Edit.ATTRIBUTE, Edit.RENAME, Edit.RENAME,
        Edit.RENAME_ATTRIBUTE, Edit.COMMIT, Edit.REOPEN)).list().ofMinSize(1).ofMaxSize(25);
  }

  @Provide
  Arbitrary<Step> step() {
    return step(Arbitraries.of(Edit.class));
  }

  private static Arbitrary<Step> step(final Arbitrary<Edit> edits) {
    return Combinators.combine(edits, Arbitraries.integers().between(0, 0xffff),
        Arbitraries.integers().between(0, 0xffff), Arbitraries.integers().between(0, 0xffff)).as(Step::new);
  }

  @Property(tries = 200)
  @Verifies("FMT-504")
  void everyRevisionAnswersWithTheNamesOfItsNodes(@ForAll("names") final Names names, @ForAll("step") final Step first,
      @ForAll("steps") final List<Step> steps, @ForAll final VersioningType versioning) {
    replay(names, first, steps, versioning);
  }

  @Property(tries = 200)
  @Verifies("FMT-504")
  void aRenamedNodeLeavesItsClass(@ForAll("names") final Names names, @ForAll("step") final Step first,
      @ForAll("renames") final List<Step> steps, @ForAll final VersioningType versioning) {
    replay(names, first, steps, versioning);
  }

  private static void replay(final Names names, final Step first, final List<Step> steps,
      final VersioningType versioning) {
    final Path directory = temporaryDirectory();
    try {
      new CollidingNamesHistory(directory, names.prefixes(), names.uris(), names.locals()).replay(versioning, first,
          steps);
    } finally {
      Databases.removeDatabase(directory);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("colliding-names").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
