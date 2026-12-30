package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiClasses.Root;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** The two commands of a maintainer: bring the manifest up to date, and freeze a release. */
public final class Main {

  static final String MANIFEST = "spec/JAPI-stable-api-manifest.md";
  static final String TIERS = "spec/JAPI-api-tiers.txt";
  static final String BASELINES = "spec/api-baseline";

  private Main() {}

  /**
   * Runs one command.
   *
   * @param arguments {@code update <repository> <root>...} or
   *        {@code freeze <version> <repository> <root>...}, a root being
   *        {@code <source directory>=<class directory>}
   */
  public static void main(final String[] arguments) throws IOException {
    final List<String> remaining = new ArrayList<>(List.of(arguments));
    final String command = remaining.removeFirst();
    switch (command) {
      case "update" -> update(Path.of(remaining.removeFirst()), roots(remaining));
      case "freeze" -> {
        final String version = remaining.removeFirst();
        freeze(version, Path.of(remaining.removeFirst()), roots(remaining));
      }
      default -> throw new IllegalArgumentException("Unknown command: " + command);
    }
  }

  static void update(final Path repository, final List<Root> roots) throws IOException {
    final Path manifest = repository.resolve(MANIFEST);
    final ApiInventory inventory = ApiInventory.of(ApiClasses.read(roots), tiers(repository));
    Files.writeString(manifest, Manifest.merge(Files.readString(manifest), Manifest.generate(inventory)));
  }

  static void freeze(final String version, final Path repository, final List<Root> roots) throws IOException {
    ApiBaseline.freeze(repository.resolve(BASELINES), version, ApiClasses.read(roots), tiers(repository),
        Files.readString(repository.resolve(MANIFEST)));
  }

  static Tiers tiers(final Path repository) throws IOException {
    return Tiers.parse(Files.readString(repository.resolve(TIERS)), TIERS);
  }

  /** Reads {@code <source directory>=<class directory>} arguments. */
  static List<Root> roots(final List<String> arguments) {
    return arguments.stream()
                    .map(argument -> argument.split("=", 2))
                    .map(parts -> new Root(Path.of(parts[1]), parts[0]))
                    .toList();
  }
}
