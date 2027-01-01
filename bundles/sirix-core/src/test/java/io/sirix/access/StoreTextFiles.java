package io.sirix.access;

import io.sirix.io.TextFileChecksum;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;

/**
 * Writes changed text files of a store with the checksum a writer would give them (CONF-114), for
 * tests of what a reader does with the content behind a checksum that holds.
 */
public final class StoreTextFiles {

  private static final Pattern MEMBER = Pattern.compile(",\"checksum\":\"[0-9a-f]{16}\"");

  private static final Pattern INSTRUCTION = Pattern.compile("<\\?checksum [0-9a-f]{16}\\?>");

  private StoreTextFiles() {}

  /**
   * Replace a settings file; a checksum member the text still holds from an earlier read is dropped.
   */
  public static void writeSettings(final Path file, final String object) throws IOException {
    Files.write(file, TextFileChecksum.sealJson(MEMBER.matcher(object).replaceAll("")));
  }

  /** The object of a settings file without its checksum, which must hold. */
  public static String readSettings(final Path file) throws IOException {
    return TextFileChecksum.openJson(Files.readAllBytes(file), file);
  }

  /** Replace an index catalogue; a checksum the text still holds from an earlier read is dropped. */
  public static void writeCatalogue(final Path file, final String document) throws IOException {
    Files.write(file,
        TextFileChecksum.sealXml(INSTRUCTION.matcher(document).replaceAll("").getBytes(StandardCharsets.UTF_8)));
  }
}
