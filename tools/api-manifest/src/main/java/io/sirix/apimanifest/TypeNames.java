package io.sirix.apimanifest;

import java.lang.constant.ClassDesc;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.SortedSet;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * How the types that one manifest section mentions are written: with their simple names, as a
 * source file with one import per type would. A nested type keeps the name of its outer type unless
 * the section's own type encloses it.
 */
final class TypeNames {

  private final String owner;
  private final String ownerPackage;
  private final Map<String, String> written = new HashMap<>();
  private final SortedSet<String> imports = new TreeSet<>();

  /**
   * Chooses the names for one section.
   *
   * @param owner the type of the section
   * @param mentioned every type the section mentions
   */
  TypeNames(final ClassDesc owner, final Collection<ClassDesc> mentioned) {
    this.owner = ApiClasses.sourceName(owner);
    this.ownerPackage = owner.packageName();
    final Map<String, SortedSet<String>> importsBySimpleName = new HashMap<>();
    for (final ClassDesc type : mentioned) {
      if (scoped(type) == null) {
        importsBySimpleName.computeIfAbsent(topLevel(type), _ -> new TreeSet<>()).add(type.packageName());
      }
    }
    for (final ClassDesc type : mentioned) {
      final String name = ApiClasses.sourceName(type);
      final String scoped = scoped(type);
      final String shortName = type.displayName().replace('$', '.');
      if (scoped != null) {
        written.put(name, scoped);
      } else if (importsBySimpleName.getOrDefault(topLevel(type), Collections.emptySortedSet()).size() > 1
          || shadowed(type, mentioned)) {
        written.put(name, name);
      } else {
        written.put(name, shortName);
        if (!type.packageName().equals("java.lang")) {
          imports.add(type.packageName() + '.' + topLevel(type));
        }
      }
    }
  }

  String of(final ClassDesc type) {
    final String name = ApiClasses.sourceName(type);
    return Objects.requireNonNull(written.get(name), name);
  }

  /** The imports the names need, sorted. */
  SortedSet<String> imports() {
    return imports;
  }

  /** Whether a type in the scope of the section has the simple name of {@code type}. */
  private boolean shadowed(final ClassDesc type, final Collection<ClassDesc> mentioned) {
    return mentioned.stream().anyMatch(other -> topLevel(type).equals(scoped(other)));
  }

  /** The name of a type that the section's type, or a type around it, is or encloses; else null. */
  private @Nullable String scoped(final ClassDesc type) {
    if (!type.packageName().equals(ownerPackage)) {
      return null;
    }
    final String name = ApiClasses.sourceName(type);
    for (String scope = owner; !scope.equals(ownerPackage); scope = scope.substring(0, scope.lastIndexOf('.'))) {
      if (name.equals(scope)) {
        return scope.substring(scope.lastIndexOf('.') + 1);
      }
      if (name.startsWith(scope + '.')) {
        return name.substring(scope.length() + 1);
      }
    }
    return null;
  }

  private static String topLevel(final ClassDesc type) {
    return type.displayName().split("\\$", 2)[0];
  }
}
