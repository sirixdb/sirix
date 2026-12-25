package io.sirix.apimanifest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** The frozen API of the released versions, one directory per version (JAPI-116). */
final class ApiBaseline {

  /** The declarations of a release, without code. */
  static final String JAR = "api.jar";
  /** The tier file of a release. */
  static final String TIERS = "tiers.txt";
  /** The breaks of a release that the maintainer approved; there is none until one is needed. */
  static final String APPROVED = "approved.txt";

  private static final Pattern VERSION = Pattern.compile("(0|[1-9]\\d*)\\.(0|[1-9]\\d*)\\.(0|[1-9]\\d*)");

  private ApiBaseline() {}

  /**
   * Freezes the API of the current build as release {@code version}.
   *
   * @param baselines the directory that holds the baselines
   * @param version {@code major.minor.patch}
   * @param classes the classes of the build
   * @param tiers the tiers of the build
   * @param manifest the content of the committed manifest
   * @return the directory of the new baseline
   * @throws IllegalArgumentException when the API cannot be frozen, naming every reason; nothing is
   *         written then
   */
  static Path freeze(final Path baselines, final String version, final ApiClasses classes, final Tiers tiers,
      final String manifest) throws IOException {
    final Path directory = baselines.resolve(version.replace('/', '_'));
    final List<String> problems = new ArrayList<>();
    if (!VERSION.matcher(version).matches()) {
      problems.add("Not a release version (major.minor.patch): " + version);
    } else if (Files.exists(directory)) {
      problems.add("The baseline " + version + " exists; a frozen release is never frozen again");
    }
    final ApiInventory inventory = ApiInventory.of(classes, tiers);
    inventory.undecided().forEach(place -> problems.add("Undecided: " + place));
    inventory.exposed().forEach((name, exposure) -> {
      if (exposure.tier() == Tier.STABLE && inventory.lacksTier(name)) {
        problems.add("A stable signature exposes " + name + ", which is in no tier: " + exposure.places().first());
      }
    });
    if (!Manifest.differences(manifest, Manifest.generate(inventory)).isEmpty()) {
      problems.add("The manifest is not up to date; run " + Manifest.UPDATE);
    }
    Tiers.refuse(problems);

    final ByteArrayOutputStream jar = new ByteArrayOutputStream();
    ApiJar.write(classes, inventory.types().keySet(), jar);
    Files.createDirectories(directory);
    Files.write(directory.resolve(JAR), jar.toByteArray());
    Files.writeString(directory.resolve(TIERS), tiers.text);
    return directory;
  }

  /** The directories of the frozen releases, sorted by name; none when nothing is frozen yet. */
  static List<Path> all(final Path baselines) throws IOException {
    if (!Files.isDirectory(baselines)) {
      return List.of();
    }
    try (Stream<Path> children = Files.list(baselines)) {
      return children.filter(Files::isDirectory).sorted().toList();
    }
  }
}
