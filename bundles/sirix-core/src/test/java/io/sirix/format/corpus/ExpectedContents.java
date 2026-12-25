package io.sirix.format.corpus;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The file that says what every revision of a member contains (FMT-407).
 *
 * <p>
 * A content is a list of pieces, each one line of text: the start of the document and its records.
 * The file names the number of distinct pieces, lists each of them once and then has one line a
 * revision with the numbers of its pieces, {@code 4-9} for a run that counts up and {@code 4*9} for
 * nine times the same. A revision that changes one record so costs a few bytes.
 */
final class ExpectedContents {

  private ExpectedContents() {}

  /** @throws IllegalArgumentException if a piece holds a line break */
  static void write(final Path file, final List<List<String>> revisions) throws IOException {
    final Map<String, Integer> numbers = new LinkedHashMap<>();
    final List<String> lines = new ArrayList<>();
    for (final List<String> pieces : revisions) {
      final StringBuilder line = new StringBuilder();
      int at = 0;
      while (at < pieces.size()) {
        final int first = number(numbers, pieces.get(at));
        int same = 1;
        while (at + same < pieces.size() && number(numbers, pieces.get(at + same)) == first) {
          same++;
        }
        int up = 1;
        while (at + up < pieces.size() && number(numbers, pieces.get(at + up)) == first + up) {
          up++;
        }
        line.append(line.isEmpty()
            ? ""
            : " ").append(first);
        if (same > 1) {
          line.append('*').append(same);
        } else if (up > 1) {
          line.append('-').append(first + up - 1);
        }
        at += Math.max(same, up);
      }
      lines.add(line.toString());
    }
    final List<String> all = new ArrayList<>(numbers.size() + lines.size() + 1);
    all.add(Integer.toString(numbers.size()));
    all.addAll(numbers.keySet());
    all.addAll(lines);
    // Line feeds on every platform.
    Files.writeString(file, String.join("\n", all) + '\n');
  }

  private static int number(final Map<String, Integer> numbers, final String piece) {
    if (piece.indexOf('\n') >= 0 || piece.indexOf('\r') >= 0) {
      throw new IllegalArgumentException("A piece of a content must be one line: " + piece);
    }
    final Integer known = numbers.putIfAbsent(piece, numbers.size());
    return known == null
        ? numbers.size() - 1
        : known;
  }

  /** @return the pieces of every revision; index 0 is revision 1 */
  static List<List<String>> read(final Path file) throws IOException {
    final List<String> lines = List.of(Files.readString(file).split("\n", -1));
    final int pieces = Integer.parseInt(lines.getFirst());
    final List<List<String>> revisions = new ArrayList<>();
    for (final String line : lines.subList(1 + pieces, lines.size() - 1)) {
      final List<String> content = new ArrayList<>();
      for (final String run : line.isEmpty()
          ? new String[0]
          : line.split(" ")) {
        final int mark = Math.max(run.indexOf('-'), run.indexOf('*'));
        final int first = Integer.parseInt(mark < 0
            ? run
            : run.substring(0, mark));
        final int length = mark < 0
            ? 1
            : Integer.parseInt(run.substring(mark + 1)) - (run.charAt(mark) == '-'
                ? first - 1
                : 0);
        for (int i = 0; i < length; i++) {
          content.add(lines.get(1 + first + (run.indexOf('-') < 0
              ? 0
              : i)));
        }
      }
      revisions.add(content);
    }
    return revisions;
  }
}
