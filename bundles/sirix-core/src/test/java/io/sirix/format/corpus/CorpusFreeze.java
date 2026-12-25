package io.sirix.format.corpus;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Writes the archives of a release, once (FMT-408).
 *
 * <p>
 * Every check of the corpus runs on the stores that go into the archives, before the first file
 * reaches the repository. Afterwards nothing here can change them.
 */
final class CorpusFreeze {

  /** The directory with one directory for each frozen release, below the root of the repository. */
  static final Path RELEASES = Path.of("bundles", "sirix-core", "src", "test", "resources", "format", "corpus");

  /** The size of all archives of a release: 8 MiB. */
  static final long MAX_BYTES = 8L << 20;

  private CorpusFreeze() {}

  /** The members of the release directories that exist, each with its archive. */
  static List<Path> archives(final Path releases) throws IOException {
    if (!Files.isDirectory(releases)) {
      return List.of();
    }
    try (Stream<Path> files = Files.walk(releases)) {
      return files.filter(file -> file.toString().endsWith(CorpusFiles.ARCHIVE_SUFFIX)).sorted().toList();
    }
  }

  static String memberOf(final Path archive) {
    final String name = archive.getFileName().toString();
    return name.substring(0, name.length() - CorpusFiles.ARCHIVE_SUFFIX.length());
  }

  /**
   * Generates, checks and packs members.
   *
   * @param release the directory of the release, which must not exist
   * @param inventory what the members have to hold
   * @param members the members to freeze
   * @param maxBytes how large all archives together may be
   * @throws IllegalStateException if the inventory has an open row or a check fails; no file is left
   *         behind
   */
  static void freeze(final Path release, final CorpusInventory inventory, final List<CorpusMember> members,
      final long maxBytes) throws IOException, InterruptedException {
    if (Files.exists(release)) {
      throw new FileAlreadyExistsException(release.toString(), null, "the corpus of this release is frozen");
    }
    final List<String> open = inventory.forms(CorpusInventory.Status.OPEN);
    if (!open.isEmpty()) {
      throw new IllegalStateException("The inventory has open rows: " + open);
    }
    if (members.isEmpty()) {
      throw new IllegalStateException("Every member is frozen already");
    }
    final Path work = Files.createTempDirectory("sirix-corpus-freeze");
    try {
      final Set<String> names = members.stream().map(CorpusMember::name).collect(Collectors.toSet());
      final Path stores = work.resolve("stores");
      CorpusGenerator.generate(stores, member -> names.contains(member.name()));
      final Path packed = Files.createDirectory(work.resolve("packed"));
      final DeclaredForms declared = DeclaredForms.ofRunningEngine();
      final List<String> problems = new ArrayList<>();
      for (final CorpusMember member : members) {
        final Path store = stores.resolve(member.name());
        problems.addAll(inventory.check(member.name(), StoredForms.ofMember(declared, store)));
        problems.addAll(CorpusReader.check(store));
        // The place on this machine is nobody's business.
        CorpusFiles.relocate(store, "/corpus/" + member.name());
        final Path archive = packed.resolve(member.name() + CorpusFiles.ARCHIVE_SUFFIX);
        CorpusFiles.pack(store, archive);
        final Path unpacked = work.resolve("unpacked").resolve(member.name());
        CorpusFiles.unpack(archive, unpacked);
        CorpusFiles.relocate(unpacked, unpacked.toString());
        problems.addAll(CorpusReader.check(unpacked));
        CorpusFiles.delete(unpacked);
      }
      if (!problems.isEmpty()) {
        throw new IllegalStateException("The corpus is not ready:\n" + String.join("\n", problems));
      }
      CorpusFiles.writeSums(packed);
      long bytes = 0;
      for (final String file : CorpusFiles.files(packed)) {
        bytes += Files.size(packed.resolve(file));
      }
      if (bytes > maxBytes) {
        throw new IllegalStateException("The archives have " + bytes + " bytes, more than " + maxBytes);
      }
      publish(packed, release);
    } finally {
      CorpusFiles.delete(work);
    }
  }

  /** Copies beside the target first, so that a release directory is complete or absent. */
  private static void publish(final Path packed, final Path release) throws IOException {
    Files.createDirectories(release.getParent());
    final Path beside = Files.createTempDirectory(release.getParent(), "freezing");
    try {
      for (final String file : CorpusFiles.files(packed)) {
        Files.copy(packed.resolve(file), beside.resolve(file));
      }
      Files.move(beside, release, StandardCopyOption.ATOMIC_MOVE);
    } catch (final IOException e) {
      CorpusFiles.delete(beside);
      throw e;
    }
  }

  /**
   * The command of the maintainer.
   *
   * @param arguments the release, for example {@code 1.0}
   */
  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 1 || !arguments[0].matches("[1-9][0-9]*\\.[0-9]+")) {
      throw new IllegalArgumentException("Name the release as major.minor, for example 1.0");
    }
    final Path releases = CorpusInventory.repository().resolve(RELEASES);
    final Set<String> frozen =
        archives(releases).stream().map(CorpusFreeze::memberOf).collect(Collectors.toUnmodifiableSet());
    final CorpusInventory inventory = CorpusInventory.ofRepository();
    final List<String> problems = inventory.check(DeclaredForms.ofRunningEngine().names(),
        CorpusMembers.all().stream().map(CorpusMember::name).collect(Collectors.toSet()));
    if (!problems.isEmpty()) {
      throw new IllegalStateException("The inventory does not fit the code:\n" + String.join("\n", problems));
    }
    final Path release = releases.resolve(arguments[0]);
    freeze(release, inventory, CorpusMembers.all().stream().filter(member -> !frozen.contains(member.name())).toList(),
        MAX_BYTES);
    System.out.println("Frozen: " + release);
    // Cleaner threads of the engine would keep the process alive.
    System.exit(0);
  }
}
