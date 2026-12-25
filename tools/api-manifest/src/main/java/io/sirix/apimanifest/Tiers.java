package io.sirix.apimanifest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.SortedMap;
import java.util.TreeMap;
import org.jspecify.annotations.Nullable;

/**
 * The part of the manifest that a person writes: the tier of every listed type and member, the
 * reason, and notes. The format is documented at the top of {@code spec/JAPI-api-tiers.txt}.
 */
final class Tiers {

  /** Separates a member from its note. */
  private static final String NOTE = " -- ";

  /** The tier of one member with its note, empty when there is none. */
  record MemberTier(Tier tier, String note, int line) {
  }

  /** The entry of one type. */
  static final class TypeTier {
    final String name;
    final Tier tier;
    final int line;
    String why = "";
    final SortedMap<String, MemberTier> members = new TreeMap<>();

    private TypeTier(final String name, final Tier tier, final int line) {
      this.name = name;
      this.tier = tier;
      this.line = line;
    }
  }

  /** The text the tiers were read from, byte for byte what a baseline keeps. */
  final String text;
  private final String file;
  private final SortedMap<String, TypeTier> types = new TreeMap<>();
  private final SortedMap<String, String> packages = new TreeMap<>();

  private Tiers(final String text, final String file) {
    this.text = text;
    this.file = file;
  }

  /**
   * Reads the tiers.
   *
   * @param text the content of the tier file
   * @param file its name, for messages
   * @throws IllegalArgumentException naming every line that is malformed, repeated or gives a member
   *         a stronger tier than its type
   */
  static Tiers parse(final String text, final String file) {
    final Tiers tiers = new Tiers(text, file);
    final List<String> problems = new ArrayList<>();
    final List<String> lines = text.lines().toList();
    TypeTier type = null;
    String importedPackage = null;
    for (int index = 0; index < lines.size(); index++) {
      final String line = lines.get(index).strip();
      if (line.isEmpty() || line.startsWith("#")) {
        continue;
      }
      final int number = index + 1;
      final String[] words = line.split(" ", 2);
      final String rest = words.length == 2
          ? words[1].strip()
          : "";
      final String problem;
      if (rest.isEmpty()) {
        problem = "incomplete";
      } else if (words[0].equals("package")) {
        type = null;
        importedPackage = rest;
        problem = tiers.packages.putIfAbsent(rest, "") == null
            ? null
            : "repeated";
      } else if (words[0].equals("type")) {
        importedPackage = null;
        final String[] named = rest.split(" ", 2);
        final Tier tier = named.length == 2
            ? tierOf(named[1])
            : null;
        type = new TypeTier(named[0], tier == null
            ? Tier.INTERNAL
            : tier, number);
        problem = tier == null
            ? "names no tier"
            : tiers.types.putIfAbsent(named[0], type) == null
                ? null
                : "repeated";
      } else if (words[0].equals("why") && importedPackage != null) {
        problem = tiers.packages.put(importedPackage, rest).isEmpty()
            ? null
            : "repeated";
      } else if (words[0].equals("why") && type != null) {
        problem = type.why.isEmpty()
            ? null
            : "repeated";
        type.why = rest;
      } else {
        problem = type == null
            ? "belongs to no type"
            : member(type, words[0], rest, number);
      }
      if (problem != null) {
        problems.add(file + ':' + number + ": " + problem + ": " + line);
      }
    }
    refuse(problems);
    return tiers;
  }

  private static @Nullable String member(final TypeTier type, final String label, final String rest, final int line) {
    final Tier tier = tierOf(label);
    if (tier == null) {
      return "unknown keyword";
    }
    if (tier != Tier.UNDECIDED && (type.tier == Tier.UNDECIDED || tier.compareTo(type.tier) > 0)) {
      return "stronger than its type, which is " + type.tier.label();
    }
    final String[] parts = rest.split(NOTE, 2);
    final MemberTier entry = new MemberTier(tier, parts.length == 2
        ? parts[1].strip()
        : "", line);
    return type.members.putIfAbsent(parts[0].strip(), entry) == null
        ? null
        : "repeated";
  }

  /** The tiers alone: a frozen release holds no class of a package without a listed type. */
  Tiers withoutPackages() {
    packages.clear();
    return this;
  }

  private static @Nullable Tier tierOf(final String label) {
    for (final Tier tier : Tier.values()) {
      if (tier.label().equals(label.strip().toLowerCase(Locale.ROOT))) {
        return tier;
      }
    }
    return null;
  }

  /** Throws when there are {@code problems}, with all of them in the message. */
  static void refuse(final List<String> problems) {
    if (!problems.isEmpty()) {
      throw new IllegalArgumentException(String.join("\n", problems));
    }
  }

  /** The message prefix of a line of the tier file. */
  String at(final int line) {
    return file + ':' + line + ": ";
  }

  /** The entries by type name. */
  SortedMap<String, TypeTier> types() {
    return Collections.unmodifiableSortedMap(types);
  }

  /** The packages users are told to import, with the reason. */
  SortedMap<String, String> packages() {
    return Collections.unmodifiableSortedMap(packages);
  }
}
