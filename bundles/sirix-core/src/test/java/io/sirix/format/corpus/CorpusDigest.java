package io.sirix.format.corpus;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Writes the whole corpus and the digests of its files (FMT-406). Two platforms that write the same
 * digest file wrote the same corpus.
 */
final class CorpusDigest {

  private CorpusDigest() {}

  /**
   * @param arguments the file to write; the stores go into a directory that is deleted afterwards
   */
  public static void main(final String[] arguments) throws Exception {
    if (arguments.length != 1) {
      throw new IllegalArgumentException("Name the file that gets the digests");
    }
    final Path stores = Files.createTempDirectory("sirix-corpus-digest");
    try {
      CorpusGenerator.generate(stores, member -> true);
      final StringBuilder lines = new StringBuilder();
      for (final CorpusMember member : CorpusMembers.all()) {
        for (final String line : CorpusFiles.digest(member, stores.resolve(member.name()))) {
          lines.append(line).append('\n');
        }
      }
      Files.writeString(Path.of(arguments[0]), lines);
    } finally {
      CorpusFiles.delete(stores);
    }
  }
}
