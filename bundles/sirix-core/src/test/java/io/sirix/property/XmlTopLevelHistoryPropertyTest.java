package io.sirix.property;

import io.sirix.access.Databases;
import io.sirix.access.node.xml.XmlTopLevelHistory;
import io.sirix.access.node.xml.XmlTopLevelHistory.Edit;
import io.sirix.access.node.xml.XmlTopLevelHistory.Place;
import io.sirix.access.node.xml.XmlTopLevelHistory.Step;
import io.sirix.access.node.xml.XmlTopLevelHistory.Storage;
import io.sirix.access.trx.node.HashType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * JAPI-304 and JAPI-314 for random histories of a document with comments and processing
 * instructions around its root element: after every step, failed ones included, and in every stored
 * revision, the document equals a plain tree with at most one root element, and its DeweyIDs, path
 * summary, indexes, hashes and counts equal those of a new build.
 */
class XmlTopLevelHistoryPropertyTest {

  @Property(tries = 120)
  @Verifies("JAPI-304")
  @Verifies("JAPI-314")
  void aHistoryKeepsOneRootElementAndItsIndexes(@ForAll("histories") final List<Step> steps,
      @ForAll final VersioningType versioning, @ForAll final boolean hashes,
      @ForAll @IntRange(max = 6) final int autoCommit) {
    replay(steps, versioning, hashes, autoCommit, false);
  }

  @Property(tries = 80)
  @Verifies("JAPI-304")
  @Verifies("JAPI-314")
  void aHistoryWithRenamesKeepsOneRootElement(@ForAll("histories") final List<Step> steps,
      @ForAll final VersioningType versioning, @ForAll final boolean hashes,
      @ForAll @IntRange(max = 6) final int autoCommit) {
    replay(steps, versioning, hashes, autoCommit, true);
  }

  private static void replay(final List<Step> steps, final VersioningType versioning, final boolean hashes,
      final int autoCommit, final boolean renames) {
    final Path directory = temporaryDirectory();
    try {
      XmlTopLevelHistory.replay(directory.toString(), new Storage(versioning, hashes
          ? HashType.ROLLING
          : HashType.NONE, autoCommit), renames, steps);
    } finally {
      discard(directory);
    }
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    return Combinators.combine(Arbitraries.of(Edit.class), Arbitraries.of(Place.class),
        Arbitraries.integers().between(0, 0xffff), Arbitraries.integers().between(0, 0xffff))
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(50);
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
      return Files.createTempDirectory("xml-top-level").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
