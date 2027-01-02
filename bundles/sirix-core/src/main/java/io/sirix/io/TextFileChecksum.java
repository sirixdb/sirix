package io.sirix.io;

import io.sirix.exception.SirixIOException;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;

import static java.util.Objects.requireNonNull;

/**
 * The checksum at the end of the text files of a store (CONF-114): the settings of a resource and
 * of a database, and the index catalogues. It is the XXH3-64 of every byte before it, as 16
 * lowercase hexadecimal digits, and always the last thing in the file.
 */
public final class TextFileChecksum {

  private static final HexFormat HEX = HexFormat.of();

  private static final int DIGITS = 16;

  /** The length of {@code {"":0}}, the shortest object with a member. */
  private static final int SHORTEST_OBJECT = 6;

  private static final Frame JSON = new Frame(",\"checksum\":\"", "\"}", "a last member 'checksum'");

  private static final Frame XML = new Frame("<?checksum ", "?>", "a last processing instruction 'checksum'");

  private TextFileChecksum() {}

  /**
   * The file content of a JSON settings object.
   *
   * @param object the text of an object with at least one member and nothing after its closing brace
   * @return the UTF-8 bytes of the object with its checksum as last member
   */
  public static byte[] sealJson(final String object) {
    if (object.length() < SHORTEST_OBJECT || object.charAt(object.length() - 1) != '}') {
      throw new IllegalArgumentException("not the text of an object with a member");
    }
    // The checksum brings the closing brace.
    return JSON.seal(object.substring(0, object.length() - 1).getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Checks a JSON settings file.
   *
   * @param content the bytes of the file
   * @param file its name, for the message of a refusal
   * @return the object without its checksum
   * @throws SirixIOException if the checksum is missing or is not that of the bytes before it
   */
  public static String openJson(final byte[] content, final Path file) {
    return new String(content, 0, JSON.verifiedLength(content, file), StandardCharsets.UTF_8) + '}';
  }

  /**
   * The file content of an index catalogue.
   *
   * @param document the UTF-8 bytes of the catalogue
   * @return the bytes with their checksum behind them
   */
  public static byte[] sealXml(final byte[] document) {
    return XML.seal(document);
  }

  /**
   * Checks an index catalogue.
   *
   * @param content the bytes of the file
   * @param file its name, for the message of a refusal
   * @return the catalogue without its checksum
   * @throws SirixIOException if the checksum is missing or is not that of the bytes before it
   */
  public static byte[] openXml(final byte[] content, final Path file) {
    return Arrays.copyOf(content, XML.verifiedLength(content, file));
  }

  /** What stands around the digits. */
  // Sonar S6218: a private carrier that is never compared, hashed or printed.
  @SuppressWarnings("java:S6218")
  private record Frame(byte[] before, byte[] after, String description) {

    Frame(final String before, final String after, final String description) {
      this(before.getBytes(StandardCharsets.US_ASCII), after.getBytes(StandardCharsets.US_ASCII), description);
    }

    int length() {
      return before.length + DIGITS + after.length;
    }

    byte[] seal(final byte[] content) {
      final byte[] sealed = Arrays.copyOf(content, content.length + length());
      System.arraycopy(before, 0, sealed, content.length, before.length);
      final byte[] digits =
          HEX.toHexDigits(PageHasher.computeLong(content, HashAlgorithm.XXH3)).getBytes(StandardCharsets.US_ASCII);
      System.arraycopy(digits, 0, sealed, content.length + before.length, DIGITS);
      System.arraycopy(after, 0, sealed, sealed.length - after.length, after.length);
      return sealed;
    }

    int verifiedLength(final byte[] sealed, final Path file) {
      requireNonNull(file);
      final int length = sealed.length - length();
      if (length <= 0 || !Arrays.equals(sealed, length, length + before.length, before, 0, before.length)
          || !Arrays.equals(sealed, sealed.length - after.length, sealed.length, after, 0, after.length)) {
        throw new SirixIOException(file + ": the file does not end with " + description
            + "; it is incomplete, or was changed outside SirixDB or written by a development version before 1.0");
      }
      final String expected = HEX.toHexDigits(PageHasher.computeLong(sealed, 0, length, HashAlgorithm.XXH3));
      final String stored = new String(sealed, length + before.length, DIGITS, StandardCharsets.US_ASCII);
      if (!expected.equals(stored)) {
        throw new SirixIOException(file + ": the checksum of the file does not match its content (stored '" + stored
            + "', computed '" + expected + "'); the file is damaged or was changed outside SirixDB");
      }
      return length;
    }
  }
}
