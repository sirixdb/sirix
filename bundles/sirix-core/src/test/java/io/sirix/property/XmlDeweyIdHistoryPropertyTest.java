package io.sirix.property;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.xml.XmlDeweyIdHistory;
import io.sirix.access.trx.node.xml.XmlDeweyIdHistory.Edit;
import io.sirix.access.trx.node.xml.XmlDeweyIdHistory.Place;
import io.sirix.access.trx.node.xml.XmlDeweyIdHistory.Step;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * JAPI-305: after every step of a random history of inserts, removals, moves, copies, commits,
 * rollbacks and reverts, the document equals a plain tree the same steps were applied to, its
 * DeweyIDs rise in document order below their parents, and only a moved subtree got new ones.
 */
class XmlDeweyIdHistoryPropertyTest {

  @Property(tries = 100)
  @Verifies("JAPI-305")
  void deweyIdsFollowTheDocument(@ForAll("histories") final List<Step> steps, @ForAll final VersioningType versioning,
      @ForAll final boolean hashes) {
    replay(steps, versioning, hashes, 0);
  }

  @Property(tries = 40)
  @Verifies("JAPI-305")
  void deweyIdsFollowTheDocumentWithAutomaticCommits(@ForAll("histories") final List<Step> steps,
      @ForAll final VersioningType versioning, @ForAll("thresholds") final int maxNodes) {
    replay(steps, versioning, true, maxNodes);
  }

  private static void replay(final List<Step> steps, final VersioningType versioning, final boolean hashes,
      final int maxNodes) {
    final Path directory = temporaryDirectory();
    try {
      XmlDeweyIdHistory.replay(directory, versioning, hashes
          ? HashType.ROLLING
          : HashType.NONE, maxNodes, steps);
    } finally {
      discard(directory);
    }
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    return Combinators.combine(Arbitraries.of(Edit.weighted()), Arbitraries.of(Place.class),
        Arbitraries.integers().between(0, 0xffff), Arbitraries.integers().between(0, 0xffff))
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(80);
  }

  @Provide
  Arbitrary<Integer> thresholds() {
    return Arbitraries.integers().between(1, 12);
  }

  private static void discard(final Path directory) {
    Databases.removeDatabase(directory);
    try {
      Files.deleteIfExists(directory.getParent());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("xml-dewey-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
