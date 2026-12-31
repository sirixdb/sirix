package io.sirix.index.path;

import static java.util.Objects.requireNonNull;

import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.Path.Axis;
import io.brackit.query.util.path.Path.Step;
import io.brackit.query.util.path.PathException;
import io.brackit.query.util.path.PathParser;
import java.util.List;

/**
 * The text of a JSON path, with a form for a member whose name is empty (CONF-116).
 *
 * <p>
 * The path parser of the query processor has no such form: a step without a name fails there, and
 * {@code //b} is a descendant, whether or not the path was printed from an empty name with
 * {@code b} behind it. Here a step without a name is written {@code .""}, and at the end of a path
 * simply left empty. The parser refuses both, so every other text and every other path keep their
 * meaning.
 * </p>
 */
public final class JsonPathText {

  /** A step with the empty name in front of another step. */
  private static final String EMPTY_NAME = ".\"\"";

  private JsonPathText() {}

  /**
   * Read a JSON path.
   *
   * @param text the text of the path
   * @return the path
   * @throws PathException if the text is not a path
   */
  public static Path<QNm> parse(final String text) {
    requireNonNull(text, "text");
    final int end = text.length();
    Path<QNm> path = null;
    int start = 0;
    for (int slash = nextSlash(text, 0); slash >= 0; slash = nextSlash(text, slash + 1)) {
      final boolean descendant = slash + 1 < end && text.charAt(slash + 1) == '/';
      final int name = descendant
          ? slash + 2
          : slash + 1;
      if (name < end && text.charAt(name) == '/') {
        throw new PathException("A step with the empty name in front of another step is written .\"\": '%s'", text);
      }
      final int behind = behindEmptyName(text, name);
      if (behind >= 0) {
        if (path == null) {
          path = new Path<>();
        }
        appendNamed(path, text, start, slash);
        if (descendant) {
          path.descendantObjectField(new QNm(""));
        } else {
          path.childObjectField(new QNm(""));
        }
        start = behind;
      }
      slash = name - 1;
    }
    if (path == null) {
      return Path.parse(text, PathParser.Type.JSON);
    }
    appendNamed(path, text, start, end);
    return path;
  }

  /**
   * Print a JSON path so that {@link #parse(String)} reads the same member names back.
   *
   * @param path the path
   * @return its text, {@link Path#toString()} unless an empty name stands in front of another step
   */
  public static String print(final Path<QNm> path) {
    final List<Step<QNm>> steps = path.steps();
    final int last = steps.size() - 1;
    if (!hasEmptyNameBefore(steps, last)) {
      return path.toString();
    }
    final StringBuilder text = new StringBuilder();
    boolean behindDots = false;
    for (int i = 0; i <= last; i++) {
      final Step<QNm> step = steps.get(i);
      final boolean dots = step.getAxis() == Axis.SELF || step.getAxis() == Axis.PARENT;
      if (dots && behindDots) {
        text.append('/');
      }
      text.append(step);
      if (i < last && isEmptyName(step)) {
        text.append(EMPTY_NAME);
      }
      behindDots = dots;
    }
    return text.toString();
  }

  /**
   * The text of the path that descends one step for each of the given names, array layers being the
   * name {@code []}.
   *
   * @param names the names, from the root on
   * @return the text {@link #print(Path)} gives for the path of these steps
   */
  public static String printNames(final String[] names) {
    final StringBuilder text = new StringBuilder(16);
    final int last = names.length - 1;
    for (int i = 0; i <= last; i++) {
      final String name = names[i];
      text.append('/')
          .append(i < last && name != null && name.isEmpty()
              ? EMPTY_NAME
              : name);
    }
    return text.toString();
  }

  /**
   * The names of a dereference chain in the form they have in a printed path. A query joins them with
   * slashes, so that an empty name in front of another one reads like a descendant step.
   *
   * @param joined the names joined with slashes
   * @return the text of the path behind its first slash
   */
  public static String chain(final String joined) {
    if (!joined.contains("//") && !joined.startsWith("/")) {
      return joined;
    }
    return printNames(joined.split("/", -1)).substring(1);
  }

  private static boolean hasEmptyNameBefore(final List<Step<QNm>> steps, final int last) {
    for (int i = 0; i < last; i++) {
      if (isEmptyName(steps.get(i))) {
        return true;
      }
    }
    return false;
  }

  private static boolean isEmptyName(final Step<QNm> step) {
    final QNm name = step.getValue();
    return name != null && name.getLocalName().isEmpty();
  }

  private static void appendNamed(final Path<QNm> path, final String text, final int from, final int to) {
    if (from < to) {
      path.append(Path.parse(text.substring(from, to), PathParser.Type.JSON));
    }
  }

  /** The position behind the empty name at {@code name}, or -1 if the step has a name. */
  private static int behindEmptyName(final String text, final int name) {
    if (name == text.length()) {
      return name;
    }
    final int behind = name + EMPTY_NAME.length();
    return text.startsWith(EMPTY_NAME, name) && (behind == text.length() || text.charAt(behind) == '/')
        ? behind
        : -1;
  }

  /** The next slash that starts a step; one behind a backslash belongs to a name. */
  private static int nextSlash(final String text, final int from) {
    int slash = text.indexOf('/', from);
    while (slash > 0 && text.charAt(slash - 1) == '\\') {
      slash = text.indexOf('/', slash + 1);
    }
    return slash;
  }
}
