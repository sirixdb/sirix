package io.sirix.format.corpus;

import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The inventory of FMT-405 as the specification lists it: what the corpus has to contain and which
 * member holds it.
 */
final class CorpusInventory {

  /** The inventory, below the root of the repository. */
  static final Path FILE = Path.of("spec", "FMT-corpus-inventory.md");

  private static final Pattern ROW = Pattern.compile("\\| `([^`]+)` \\| (.+) \\|");
  private static final Pattern QUOTED = Pattern.compile("`([^`]+)`");
  private static final Pattern MEMBERS = Pattern.compile("`[^`]+`(, `[^`]+`)*");
  private static final Pattern PART = Pattern.compile("part of `([^`]+)`(: \\S.*)?");
  private static final Pattern REASON = Pattern.compile("(not stored|left out|open): \\S.*");

  /** What the inventory says about a form. */
  enum Status {
    /** Members hold it. */
    HELD,
    /** It is a detail of another form that a member holds. */
    PART,
    /** No writer puts it into a store. */
    NOT_STORED,
    /** A writer can store it, no member does, and the corpus is frozen without it. */
    LEFT_OUT,
    /** A member is missing; the corpus cannot be frozen. */
    OPEN
  }

  /**
   * One row.
   *
   * @param form the form, or a class and {@code .*} for all its constants
   * @param status what the row says
   * @param references the members that hold the form, or the form it is part of
   */
  record Row(String form, Status status, List<String> references) {
  }

  private final Map<String, Row> rows;

  private CorpusInventory(final Map<String, Row> rows) {
    this.rows = rows;
  }

  /** Reads the inventory of the repository the tests run in. */
  static CorpusInventory ofRepository() throws IOException {
    return parse(Files.readAllLines(repository().resolve(FILE)));
  }

  /** The root of the repository, found from the working directory upwards. */
  static Path repository() {
    Path directory = Path.of("").toAbsolutePath();
    while (directory != null && !Files.isRegularFile(directory.resolve(FILE))) {
      directory = directory.getParent();
    }
    return Objects.requireNonNull(directory, "No " + FILE + " above the working directory");
  }

  /**
   * Reads every table row whose first column is a form.
   *
   * @throws IllegalArgumentException if a row says nothing the inventory defines, or a form has two
   */
  static CorpusInventory parse(final List<String> lines) {
    final Map<String, Row> rows = new LinkedHashMap<>();
    for (final String line : lines) {
      final Matcher matcher = ROW.matcher(line);
      if (matcher.matches() && rows.put(matcher.group(1), row(matcher.group(1), matcher.group(2))) != null) {
        throw new IllegalArgumentException("Two rows for " + matcher.group(1));
      }
    }
    return new CorpusInventory(rows);
  }

  private static Row row(final String form, final String statement) {
    if (MEMBERS.matcher(statement).matches()) {
      return new Row(form, Status.HELD, QUOTED.matcher(statement).results().map(name -> name.group(1)).toList());
    }
    final Matcher part = PART.matcher(statement);
    if (part.matches()) {
      return new Row(form, Status.PART, List.of(part.group(1)));
    }
    final Matcher reason = REASON.matcher(statement);
    if (!reason.matches()) {
      throw new IllegalArgumentException("The row of " + form + " gives no status: " + statement);
    }
    return new Row(form, switch (reason.group(1)) {
      case "not stored" -> Status.NOT_STORED;
      case "left out" -> Status.LEFT_OUT;
      default -> Status.OPEN;
    }, List.of());
  }

  /** The forms with a status, in the order of the inventory. */
  List<String> forms(final Status status) {
    return rows.values().stream().filter(row -> row.status() == status).map(Row::form).toList();
  }

  /**
   * Compares the inventory with the code alone.
   *
   * @param declared the names of all forms the code declares
   * @param members the names of all members
   * @return every contradiction, empty when there is none
   */
  List<String> check(final Set<String> declared, final Set<String> members) {
    final List<String> problems = new ArrayList<>();
    for (final String form : declared) {
      if (find(form) == null) {
        problems.add("The code declares " + form + ", the inventory does not list it");
      }
    }
    for (final Row row : rows.values()) {
      if (row.form().endsWith(".*")) {
        final String type = row.form().substring(0, row.form().length() - 1);
        if (declared.stream().noneMatch(form -> form.startsWith(type))) {
          problems.add("The inventory lists " + row.form() + ", the code declares nothing there");
        }
        if (row.status() != Status.NOT_STORED) {
          problems.add("The inventory lists " + row.form() + " as one, but each stored form needs a row");
        }
      } else if (constant(row.form()) && !declared.contains(row.form())) {
        problems.add("The inventory lists " + row.form() + ", the code does not declare it");
      }
      for (final String reference : row.references()) {
        if (row.status() == Status.HELD && !members.contains(reference)) {
          problems.add("The inventory names " + reference + " for " + row.form() + ", there is no such member");
        } else if (row.status() == Status.PART) {
          final Row target = find(reference);
          if (target == null || target.status() != Status.HELD) {
            problems.add("The inventory calls " + row.form() + " a part of " + reference + ", which no member holds");
          }
        }
      }
    }
    final Set<String> needed = members();
    for (final String member : members) {
      if (!needed.contains(member)) {
        problems.add("The corpus has " + member + ", no row needs it");
      }
    }
    return problems;
  }

  /**
   * Compares the inventory with what one member holds.
   *
   * @param member the name of the member
   * @param held the forms found in its store
   * @return every contradiction, empty when there is none
   */
  List<String> check(final String member, final Set<String> held) {
    final List<String> problems = new ArrayList<>();
    for (final String form : held) {
      final Row row = find(form);
      if (row == null) {
        problems.add(member + " holds " + form + ", the inventory does not list it");
      } else if (row.status() != Status.HELD) {
        problems.add(member + " holds " + form + ", the inventory says " + row.status());
      }
      if (form.endsWith("=true") || form.endsWith("=false")) {
        final String other = form.endsWith("=true")
            ? form.replace("=true", "=false")
            : form.replace("=false", "=true");
        if (find(other) == null) {
          problems.add(member + " holds " + form + ", the inventory does not list " + other);
        }
      }
    }
    for (final Row row : rows.values()) {
      if (row.status() == Status.HELD && row.references().contains(member) && !held.contains(row.form())) {
        problems.add("The inventory says " + member + " holds " + row.form() + ", its store does not");
      }
    }
    return problems;
  }

  private Set<String> members() {
    final Set<String> members = new HashSet<>();
    rows.values().stream().filter(row -> row.status() == Status.HELD).forEach(row -> members.addAll(row.references()));
    return members;
  }

  private @Nullable Row find(final String form) {
    final Row row = rows.get(form);
    if (row != null) {
      return row;
    }
    for (int dot = form.lastIndexOf('.'); dot > 0; dot = form.lastIndexOf('.', dot - 1)) {
      final Row type = rows.get(form.substring(0, dot) + ".*");
      if (type != null) {
        return type;
      }
    }
    return null;
  }

  /** Whether a form is a constant of the code; the others are named by the scanner or the scripts. */
  private static boolean constant(final String form) {
    return form.indexOf(':') < 0;
  }
}
