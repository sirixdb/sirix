package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiInventory.Exposure;
import io.sirix.apimanifest.ApiInventory.ListedMember;
import io.sirix.apimanifest.ApiInventory.ListedType;
import java.lang.classfile.Attributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The generated part of {@code spec/JAPI-stable-api-manifest.md} and its comparison with the code.
 */
final class Manifest {

  /** The command that brings the committed manifest up to date. */
  static final String UPDATE = "./gradlew :sirix-api-manifest:updateApiManifest";

  private static final String BEGIN = "<!-- BEGIN GENERATED: " + UPDATE + " -->\n";
  private static final String END = "<!-- END GENERATED -->\n";
  private static final Pattern NAME = Pattern.compile("([\\w$]+)\\(|([\\w$]+)(?: = .*)?;|enum ([\\w$]+)");

  private static final Pattern ANNOTATION = Pattern.compile("@[\\w.]+(\\([^)]*\\))?");

  private Manifest() {}

  // --- writing -------------------------------------------------------------------------------

  /** The generated part for {@code inventory}, without its markers. */
  static String generate(final ApiInventory inventory) {
    final StringBuilder text = new StringBuilder();
    openQuestions(inventory, text);
    typeTable(inventory, text);
    text.append("## Declared API signatures (JAPI-115)\n\n");
    inventory.types().forEach((name, type) -> signatures(name, type, text));
    exposedTypes(inventory, text);
    unlistedTypes(inventory, text);
    return text.toString();
  }

  /**
   * Puts {@code generated} in the place of the generated part of {@code committed}.
   *
   * @throws IllegalArgumentException when {@code committed} has no generated part
   */
  static String merge(final String committed, final String generated) {
    final int begin = committed.indexOf(BEGIN);
    final int end = committed.indexOf(END, begin);
    if (begin == -1 || end == -1) {
      throw new IllegalArgumentException("The manifest has no generated part between its markers");
    }
    return committed.substring(0, begin + BEGIN.length()) + '\n' + generated + committed.substring(end);
  }

  private static void openQuestions(final ApiInventory inventory, final StringBuilder text) {
    text.append("## Undecided declarations (JAPI-109)\n\n");
    final List<String> undecided = inventory.undecided();
    if (undecided.isEmpty()) {
      text.append("None.\n");
    }
    undecided.forEach(place -> text.append("- `").append(place).append("`\n"));
    text.append('\n');
  }

  private static void typeTable(final ApiInventory inventory, final StringBuilder text) {
    text.append("## Explicit type inventory (JAPI-101, JAPI-109)\n\n");
    text.append("| Type | Tier | Source | Reason |\n|---|---|---|---|\n");
    inventory.types()
             .forEach((name, type) -> text.append("| `")
                                          .append(name)
                                          .append("` | ")
                                          .append(type.tier().label())
                                          .append(" | ")
                                          .append(source(type))
                                          .append(" | ")
                                          .append(type.why())
                                          .append(" |\n"));
    text.append('\n');
  }

  private static String source(final ListedType type) {
    final String file = type.type()
                            .model()
                            .findAttribute(Attributes.sourceFile())
                            .map(found -> found.sourceFile().stringValue())
                            .orElse("");
    return '[' + file + "](../" + type.type().sources() + '/' + type.type().packageName().replace('.', '/') + '/' + file
        + ')';
  }

  private static void signatures(final String name, final ListedType type, final StringBuilder text) {
    text.append("### ").append(name).append("\n\n```text\n");
    type.imports().forEach(imported -> text.append("import ").append(imported).append(";\n"));
    line(type.tier(), type.declaration().signature(), "", text);
    for (final ListedMember member : type.members()) {
      final List<String> remarks = new ArrayList<>();
      if (!member.member().declaring().equals(name)) {
        remarks.add("from " + member.member().declaring());
      }
      if (!member.note().isEmpty()) {
        remarks.add(member.note());
      }
      line(member.tier(), member.member().signature(), String.join("; ", remarks), text);
    }
    text.append("```\n\n");
  }

  private static void line(final Tier tier, final String signature, final String remark, final StringBuilder text) {
    text.append('[').append(tier.label()).append("] ").append(signature);
    if (!remark.isEmpty()) {
      text.append(" // ").append(remark);
    }
    text.append('\n');
  }

  private static void exposedTypes(final ApiInventory inventory, final StringBuilder text) {
    text.append("## Types exposed by the signatures (JAPI-115)\n\n");
    text.append("### Engine types in no tier or in a weaker tier than a signature that exposes them\n\n");
    text.append("| Type | Its tier | Strongest exposing tier | Exposed by |\n|---|---|---|---|\n");
    final SortedSet<String> library = new TreeSet<>();
    final SortedSet<String> jdk = new TreeSet<>();
    for (final Map.Entry<String, Exposure> entry : inventory.exposed().entrySet()) {
      final String name = entry.getKey();
      if (inventory.isEngineType(name)) {
        final Tier own = inventory.tierOf(name);
        final Exposure exposure = entry.getValue();
        if (own == null || own == Tier.INTERNAL || (own == Tier.EXPERT && exposure.tier() == Tier.STABLE)) {
          text.append("| `")
              .append(name)
              .append("` | ")
              .append(own == null
                  ? "none"
                  : own.label())
              .append(" | ")
              .append(exposure.tier().label())
              .append(" | ")
              .append(exposure.places().stream().map(place -> '`' + place + '`').collect(Collectors.joining(", ")))
              .append(" |\n");
        }
      } else {
        (name.startsWith("java.")
            ? jdk
            : library).add(name);
      }
    }
    list("Library types", library, text);
    list("JDK types", jdk, text);
  }

  private static void list(final String title, final SortedSet<String> names, final StringBuilder text) {
    text.append("\n### ").append(title).append("\n\n");
    names.forEach(name -> text.append("- `").append(name).append("`\n"));
  }

  private static void unlistedTypes(final ApiInventory inventory, final StringBuilder text) {
    text.append("\n## Public types in no tier (JAPI-115)\n");
    inventory.unlisted().forEach((packageName, names) -> {
      text.append("\n### Package ").append(packageName).append("\n\n");
      text.append("Import package: ").append(inventory.importReason(packageName)).append(".\n\n");
      names.forEach(name -> text.append("- `").append(name).append("`\n"));
    });
    text.append('\n');
  }

  // --- comparing -----------------------------------------------------------------------------

  /**
   * Compares the committed manifest with the generated part for the current classes.
   *
   * @return one line per type or member that differs, empty when the manifest is up to date
   */
  static List<String> differences(final String committed, final String generated) {
    final String expected = merge(committed, generated);
    if (committed.equals(expected)) {
      return List.of();
    }
    final Map<String, List<String>> before = sections(committed);
    final Map<String, List<String>> after = sections(expected);
    final SortedSet<String> titles = new TreeSet<>(before.keySet());
    titles.addAll(after.keySet());
    final List<String> differences = new ArrayList<>();
    for (final String title : titles) {
      if (!before.containsKey(title)) {
        differences.add(title + ": not in the manifest");
      } else if (!after.containsKey(title)) {
        differences.add(title + ": in the manifest and no longer in the code");
      }
      compare(title, before.getOrDefault(title, List.of()), after.getOrDefault(title, List.of()), differences);
    }
    if (differences.isEmpty()) {
      differences.add("The order or the layout of the generated part differs");
    }
    return differences;
  }

  private static void compare(final String title, final List<String> before, final List<String> after,
      final List<String> differences) {
    final List<String> removed = new ArrayList<>(before);
    removed.removeAll(after);
    final List<String> added = new ArrayList<>(after);
    added.removeAll(before);
    for (final String line : removed) {
      // An overload has the same name: only a single line on each side is one member that changed.
      final List<String> successors = sameName(added, line);
      if (sameName(removed, line).size() == 1 && successors.size() == 1) {
        added.remove(successors.getFirst());
        differences.add(title + ": changed: " + line + "  ->  " + successors.getFirst());
      } else {
        differences.add(title + ": in the manifest and not in the code: " + line);
      }
    }
    added.forEach(line -> differences.add(title + ": in the code and not in the manifest: " + line));
  }

  private static List<String> sameName(final List<String> lines, final String line) {
    return lines.stream().filter(other -> nameIn(other).equals(nameIn(line))).toList();
  }

  /** The name of the member a manifest line declares, or the whole line for any other line. */
  private static String nameIn(final String line) {
    if (!line.startsWith("[")) {
      return line;
    }
    final Matcher matcher = NAME.matcher(ANNOTATION.matcher(line).replaceAll(""));
    if (!matcher.find()) {
      return "";
    }
    return matcher.group(1) != null
        ? matcher.group(1)
        : matcher.group(2) != null
            ? matcher.group(2)
            : matcher.group(3);
  }

  /** The lines of each section, by its heading, with every imported type written with its package. */
  private static Map<String, List<String>> sections(final String manifest) {
    final Map<String, List<String>> sections = new HashMap<>();
    List<String> lines = new ArrayList<>();
    final Map<String, String> imports = new HashMap<>();
    for (final String line : manifest.substring(manifest.indexOf(BEGIN), manifest.indexOf(END)).split("\n")) {
      if (line.startsWith("#")) {
        lines = new ArrayList<>();
        imports.clear();
        sections.put(line.replaceFirst("^#+ ", ""), lines);
      } else if (line.startsWith("import ")) {
        final String name = line.substring("import ".length(), line.length() - 1);
        imports.put(name.substring(name.lastIndexOf('.') + 1), name);
      } else if (!line.isBlank() && !line.startsWith("```")) {
        lines.add(qualified(line, imports));
      }
    }
    return sections;
  }

  private static String qualified(final String line, final Map<String, String> imports) {
    return line.startsWith("[")
        ? Pattern.compile("(?<![\\w.$])[A-Z]\\w*")
                 .matcher(line)
                 .replaceAll(found -> Matcher.quoteReplacement(imports.getOrDefault(found.group(), found.group())))
        : line;
  }
}
