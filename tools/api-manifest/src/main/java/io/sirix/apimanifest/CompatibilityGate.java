package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiClasses.ApiClass;
import io.sirix.apimanifest.ApiClasses.Root;
import io.sirix.apimanifest.ApiInventory.ListedMember;
import io.sirix.apimanifest.ApiInventory.ListedType;
import japicmp.cmp.JApiCmpArchive;
import japicmp.cmp.JarArchiveComparator;
import japicmp.cmp.JarArchiveComparatorOptions;
import japicmp.model.AbstractModifier;
import japicmp.model.JApiBehavior;
import japicmp.model.JApiChangeStatus;
import japicmp.model.JApiClass;
import japicmp.model.JApiCompatibility;
import japicmp.model.JApiCompatibilityChangeType;
import japicmp.model.JApiConstructor;
import japicmp.model.JApiField;
import japicmp.model.JApiHasChangeStatus;
import japicmp.model.JApiMethod;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.classfile.Attributes;
import java.lang.classfile.Signature;
import java.lang.classfile.attribute.SignatureAttribute;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.constant.ClassDesc;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Compares the current API with every frozen release (JAPI-110, JAPI-116). japicmp finds the
 * changes; the tiers of the release decide which of them break a promise.
 */
final class CompatibilityGate {

  /**
   * What japicmp reports on a type because a supertype changed. A listed supertype is judged itself,
   * and a member inherited from any other is judged by the tier it has in the listed type.
   */
  private static final Set<JApiCompatibilityChangeType> INHERITED = EnumSet.of(
      JApiCompatibilityChangeType.METHOD_REMOVED_IN_SUPERCLASS, JApiCompatibilityChangeType.FIELD_REMOVED_IN_SUPERCLASS,
      JApiCompatibilityChangeType.METHOD_ABSTRACT_ADDED_IN_SUPERCLASS,
      JApiCompatibilityChangeType.METHOD_ABSTRACT_ADDED_IN_IMPLEMENTED_INTERFACE,
      JApiCompatibilityChangeType.METHOD_DEFAULT_ADDED_IN_IMPLEMENTED_INTERFACE);

  /**
   * What japicmp reports on generics. It overlooks a type variable replaced by another, nested type
   * arguments, and those of supertypes and additional bounds, so the generic signatures that the
   * class files hold are compared instead.
   */
  private static final Set<JApiCompatibilityChangeType> GENERICS =
      EnumSet.of(JApiCompatibilityChangeType.CLASS_GENERIC_TEMPLATE_CHANGED,
          JApiCompatibilityChangeType.CLASS_GENERIC_TEMPLATE_GENERICS_CHANGED,
          JApiCompatibilityChangeType.FIELD_GENERICS_CHANGED);

  private static final String GENERICS_CHANGED = "GENERICS_CHANGED";
  private static final String DEMOTED = "no longer listed as stable";

  private final ApiInventory frozen;
  private final ApiInventory current;
  private final Map<String, JApiClass> compared = new HashMap<>();
  private final Set<String> breaks = new LinkedHashSet<>();

  private CompatibilityGate(final ApiInventory frozen, final ApiInventory current) {
    this.frozen = frozen;
    this.current = current;
  }

  /**
   * Compares {@code classes} with the frozen releases.
   *
   * @param baselines the directory that holds the baselines
   * @param classes the classes of the current build
   * @param tiers the current tiers
   * @param libraries the jars that hold the library types of the signatures
   * @return one line per break that is not approved and per approval without a break; empty when the
   *         build is compatible or nothing is frozen yet
   */
  static List<String> check(final Path baselines, final ApiClasses classes, final Tiers tiers,
      final List<Path> libraries) throws IOException {
    final List<String> problems = new ArrayList<>();
    final ApiInventory current = ApiInventory.of(classes, tiers);
    for (final Path baseline : ApiBaseline.all(baselines)) {
      final Path jar = baseline.resolve(ApiBaseline.JAR);
      final Path tierFile = baseline.resolve(ApiBaseline.TIERS);
      final ApiInventory frozen = ApiInventory.of(ApiClasses.read(List.of(new Root(jar, ""))),
          Tiers.parse(Files.readString(tierFile), tierFile.toString()).withoutPackages());
      final CompatibilityGate gate = new CompatibilityGate(frozen, current);
      gate.compare(jar, classes, libraries);
      gate.judge();
      problems.addAll(unapproved(baseline, gate.breaks));
    }
    return problems;
  }

  private static List<String> unapproved(final Path baseline, final Set<String> breaks) throws IOException {
    final Path file = baseline.resolve(ApiBaseline.APPROVED);
    final Set<String> open = new LinkedHashSet<>(breaks);
    final List<String> problems = new ArrayList<>();
    for (final String line : Files.exists(file)
        ? Files.readAllLines(file)
        : List.<String>of()) {
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      final String[] approval = line.split(" -- ", 2);
      if (approval.length < 2 || approval[1].isBlank()) {
        problems.add(file.getFileName() + ": approval without a reason: " + line);
      } else if (!open.remove(approval[0].strip())) {
        problems.add(file.getFileName() + ": approves nothing: " + line);
      }
    }
    problems.addAll(open);
    return problems.stream().map(problem -> baseline.getFileName() + ": " + problem).toList();
  }

  private void compare(final Path baseline, final ApiClasses classes, final List<Path> libraries) throws IOException {
    final Set<String> names = new TreeSet<>(current.types().keySet());
    names.addAll(frozen.types().keySet());
    final ByteArrayOutputStream candidate = new ByteArrayOutputStream();
    ApiJar.write(classes, names, candidate);
    final JarArchiveComparatorOptions options = new JarArchiveComparatorOptions();
    options.getClassPathEntries().addAll(libraries.stream().map(Path::toString).toList());
    new JarArchiveComparator(options)
                                     .compare(new JApiCmpArchive(Files.readAllBytes(baseline), "frozen.jar", "frozen"),
                                         new JApiCmpArchive(candidate.toByteArray(), "current.jar", "current"))
                                     .forEach(
                                         type -> compared.put(type.getFullyQualifiedName().replace('$', '.'), type));
  }

  private void judge() {
    frozen.types().forEach((name, type) -> {
      if (type.tier() == Tier.STABLE) {
        judge(name, type);
      }
    });
    current.undecided().forEach(place -> breaks.add(place + ": undecided after the freeze"));
  }

  private void judge(final String name, final ListedType type) {
    final JApiClass changes = compared.get(name);
    if (changes == null || changes.getChangeStatus() == JApiChangeStatus.REMOVED) {
      breaks.add(name + ": " + JApiCompatibilityChangeType.CLASS_REMOVED);
      return;
    }
    report(name, changes);
    report(name, changes.getSuperclass());
    changes.getInterfaces().forEach(implemented -> report(name, implemented));

    final ListedType now = current.types().get(name);
    if (now == null || now.tier() != Tier.STABLE) {
      breaks.add(name + ": " + DEMOTED);
    }
    if (now != null && genericsChanged(type.type(), now.type())) {
      breaks.add(name + ": " + GENERICS_CHANGED);
    }
    final Map<String, ListedMember> members = now == null
        ? Map.of()
        : byKey(now);
    final Map<String, ListedMember> known = byKey(type);
    known.forEach((key, member) -> {
      if (member.tier() == Tier.STABLE) {
        judge(name + '#' + key, member.member(), members.get(key));
      }
    });
    members.forEach((key, member) -> {
      if (member.tier() == Tier.STABLE && !known.containsKey(key)) {
        judgeNew(name, member.member());
      }
    });
  }

  private void judge(final String place, final ApiMember member, final @Nullable ListedMember now) {
    final JApiCompatibility change = change(member);
    if (change != null && !moved(change, member, now)) {
      report(place, change);
    }
    if (now != null && now.member().descriptor().equals(member.descriptor())
        && !now.member().generics().equals(member.generics())) {
      breaks.add(place + ": " + GENERICS_CHANGED);
    }
    if (now != null && now.tier() != Tier.STABLE) {
      breaks.add(place + ": " + DEMOTED);
    }
  }

  /** Whether the declaring type lost the member while the listed type has it as before. */
  private static boolean moved(final JApiCompatibility change, final ApiMember member,
      final @Nullable ListedMember now) {
    return change instanceof final JApiHasChangeStatus status && status.getChangeStatus() == JApiChangeStatus.REMOVED
        && now != null && now.member().signature().equals(member.signature())
        && now.member().exposed().equals(member.exposed());
  }

  /** A new member can break whoever implements or extends the type. */
  private void judgeNew(final String name, final ApiMember member) {
    final JApiCompatibility change = change(member);
    if (change == null) {
      return;
    }
    final String place = name + '#' + member.key();
    if (member.declaring().equals(name)) {
      report(place, change);
    } else if (change instanceof final JApiMethod method
        && method.getAbstractModifier().getNewModifier().orElse(null) == AbstractModifier.ABSTRACT) {
      breaks.add(place + ": " + JApiCompatibilityChangeType.METHOD_ABSTRACT_ADDED_IN_IMPLEMENTED_INTERFACE);
    }
  }

  private @Nullable JApiCompatibility change(final ApiMember member) {
    final JApiClass declaring = compared.get(member.declaring());
    return declaring == null
        ? null
        : members(declaring).get(member.key());
  }

  private static Map<String, ListedMember> byKey(final ListedType type) {
    final Map<String, ListedMember> members = new TreeMap<>();
    type.members().forEach(member -> members.put(member.member().key(), member));
    return members;
  }

  /** Whether a type parameter changed, or a type argument of a supertype that the type still has. */
  private static boolean genericsChanged(final ApiClass frozen, final ApiClass current) {
    final Map<ClassDesc, String> before = supertypes(frozen);
    final Map<ClassDesc, String> now = supertypes(current);
    before.keySet().retainAll(now.keySet());
    now.keySet().retainAll(before.keySet());
    return !typeParameters(frozen).equals(typeParameters(current)) || !before.equals(now);
  }

  private static List<Signature.TypeParam> typeParameters(final ApiClass type) {
    return type.model()
               .findAttribute(Attributes.signature())
               .map(signature -> signature.asClassSignature().typeParameters())
               .orElse(List.of());
  }

  /** The direct supertypes, each with its signature. */
  private static Map<ClassDesc, String> supertypes(final ApiClass type) {
    final Map<ClassDesc, String> supertypes = new HashMap<>();
    // A class without generics has no signature; a signature then replaces what the raw names say.
    type.model().superclass().map(ClassEntry::asSymbol).ifPresent(raw -> supertypes.put(raw, raw.descriptorString()));
    type.model().interfaces().forEach(entry -> supertypes.put(entry.asSymbol(), entry.asSymbol().descriptorString()));
    type.model()
        .findAttribute(Attributes.signature())
        .map(SignatureAttribute::asClassSignature)
        .ifPresent(signature -> {
          supertypes.put(signature.superclassSignature().classDesc(),
              signature.superclassSignature().signatureString());
          signature.superinterfaceSignatures()
                   .forEach(supertype -> supertypes.put(supertype.classDesc(), supertype.signatureString()));
        });
    return supertypes;
  }

  private void report(final String place, final JApiCompatibility element) {
    element.getCompatibilityChanges()
           .stream()
           .filter(change -> !change.isBinaryCompatible() || !change.isSourceCompatible())
           .filter(change -> !INHERITED.contains(change.getType()) && !GENERICS.contains(change.getType()))
           .forEach(change -> breaks.add(place + ": " + change.getType()));
  }

  /** The members of a compared type by the key the manifest gives them. */
  private static Map<String, JApiCompatibility> members(final JApiClass type) {
    final Map<String, JApiCompatibility> members = new HashMap<>();
    for (final JApiField field : type.getFields()) {
      members.put(field.getName(), field);
    }
    for (final JApiMethod method : type.getMethods()) {
      members.merge(key(method), method, CompatibilityGate::changed);
    }
    for (final JApiConstructor constructor : type.getConstructors()) {
      members.merge(key(constructor), constructor, CompatibilityGate::changed);
    }
    return members;
  }

  /**
   * Of a removed and a new member with one key, the removed one is the promise. That happens when a
   * parameter type is replaced by another of the same simple name.
   */
  private static JApiCompatibility changed(final JApiCompatibility one, final JApiCompatibility other) {
    return ((JApiHasChangeStatus) one).getChangeStatus() == JApiChangeStatus.REMOVED
        ? one
        : other;
  }

  private static String key(final JApiBehavior behavior) {
    return simpleName(behavior.getName()) + behavior.getParameters()
                                                    .stream()
                                                    .map(parameter -> simpleName(parameter.getType()))
                                                    .collect(Collectors.joining(", ", "(", ")"));
  }

  private static String simpleName(final String type) {
    return type.substring(Math.max(type.lastIndexOf('.'), type.lastIndexOf('$')) + 1);
  }
}
