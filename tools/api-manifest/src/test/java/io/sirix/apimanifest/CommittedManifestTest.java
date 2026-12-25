package io.sirix.apimanifest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.apimanifest.ApiClasses.Root;
import io.sirix.spec.Verifies;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The two checks of default CI: the committed manifest and the frozen releases against this build.
 */
final class CommittedManifestTest {

  private static final Path REPOSITORY = Path.of(System.getProperty("sirix.api.repository"));

  private static List<String> paths(final String property) {
    return Arrays.asList(System.getProperty(property).split(File.pathSeparator));
  }

  private static ApiClasses engine() throws IOException {
    final List<Root> roots = Main.roots(paths("sirix.api.roots"));
    return ApiClasses.read(roots);
  }

  private static void assertNone(final String advice, final List<String> problems) {
    assertEquals("", String.join("\n", problems), advice);
  }

  @Test
  @Verifies("JAPI-115")
  @Verifies("JAPI-101")
  @DisplayName("JAPI-115: the committed manifest is the one the compiled engine gives")
  void manifestIsUpToDate() throws IOException {
    final String generated = Manifest.generate(ApiInventory.of(engine(), Main.tiers(REPOSITORY)));
    assertNone(
        "spec/JAPI-stable-api-manifest.md differs from the code. A new member is a question to the maintainer:"
            + " give it a tier in " + Main.TIERS + " or leave it undecided, then run " + Manifest.UPDATE,
        Manifest.differences(Files.readString(REPOSITORY.resolve(Main.MANIFEST)), generated));
  }

  @Test
  @Verifies("JAPI-110")
  @Verifies("JAPI-116")
  @DisplayName("JAPI-116: this build breaks no frozen release")
  void frozenReleasesAreKept() throws IOException {
    assertNone(
        "The build breaks a stable declaration of a frozen release. Keep it, or have the maintainer approve the"
            + " line in approved.txt of that release",
        CompatibilityGate.check(REPOSITORY.resolve(Main.BASELINES), engine(), Main.tiers(REPOSITORY),
            paths("sirix.api.libraries").stream().map(Path::of).toList()));
  }
}
