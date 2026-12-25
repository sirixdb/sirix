package io.sirix.format.corpus;

import io.sirix.access.Databases;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Writes the stores of the corpus (FMT-406), each into a directory of its own.
 *
 * <p>
 * The engine reads its process properties once, so the members of every {@link CorpusProfile} are
 * written by a process of their own. A member directory holds the database in
 * {@value CorpusHistory#STORE}, the content the model expects of every revision in
 * {@value CorpusHistory#EXPECTED}, the operations of its script in
 * {@value CorpusHistory#OPERATIONS} and what the writer itself reads back in
 * {@value CorpusReader#ANSWERS}.
 */
final class CorpusGenerator {

  private static final long TIMEOUT_SECONDS = 600;

  private CorpusGenerator() {}

  /**
   * Writes all chosen members and returns when they are complete.
   *
   * @param directory a directory that is empty or does not exist
   * @param chosen which members to write
   * @throws IllegalStateException if a writer process fails; its output is part of the message
   */
  static void generate(final Path directory, final Predicate<CorpusMember> chosen)
      throws IOException, InterruptedException {
    Objects.requireNonNull(chosen);
    Files.createDirectories(directory);
    try (Stream<Path> entries = Files.list(directory)) {
      if (entries.findAny().isPresent()) {
        throw new DirectoryNotEmptyException(directory.toString());
      }
    }
    for (final CorpusProfile profile : CorpusProfile.values()) {
      final List<String> names = CorpusMembers.all()
                                              .stream()
                                              .filter(member -> member.profile() == profile && chosen.test(member))
                                              .map(CorpusMember::name)
                                              .toList();
      if (!names.isEmpty()) {
        write(directory, profile, names);
      }
    }
  }

  private static void write(final Path directory, final CorpusProfile profile, final List<String> names)
      throws IOException, InterruptedException {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.addAll(List.of("-Xmx1g", "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules",
        "jdk.incubator.vector", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
        "-Dsirix.allocator.maxSize=256M"));
    command.addAll(profile.jvmArguments());
    command.addAll(List.of("-cp", System.getProperty("java.class.path"), CorpusGenerator.class.getName(),
        directory.toAbsolutePath().toString()));
    command.addAll(names);
    final Path log = Files.createTempFile("sirix-corpus", ".log");
    try {
      final Process process =
          new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
      final boolean finished = process.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      if (!finished) {
        process.destroyForcibly().waitFor();
      }
      if (!finished || process.exitValue() != 0) {
        throw new IllegalStateException("The writer of profile " + profile + " failed:\n"
        // A process writes in the encoding of its platform; an unknown byte must not hide the reason.
            + new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
      }
    } finally {
      Files.delete(log);
    }
  }

  /**
   * A writer process.
   *
   * @param arguments the output directory and the names of the members to write
   */
  public static void main(final String[] arguments) throws Exception {
    // Without aliases: the engine makes a key only for an encryption handler that names the resolved
    // path.
    final Path directory = Path.of(arguments[0]).toRealPath();
    final List<String> names = List.of(arguments).subList(1, arguments.length);
    for (final CorpusMember member : CorpusMembers.all()) {
      if (names.contains(member.name())) {
        final Path home = Files.createDirectory(directory.resolve(member.name()));
        member.script().write(home);
        // What the engine that wrote the store answers after closing it. Every later reader has to say the
        // same.
        Databases.clearGlobalCaches();
        final StringBuilder answers = new StringBuilder();
        CorpusReader.answers(home).forEach(answer -> answers.append(answer).append('\n'));
        Files.writeString(home.resolve(CorpusReader.ANSWERS), answers);
      }
    }
    // Cleaner threads of the engine would keep the process alive.
    System.exit(0);
  }
}
