package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiClasses.ApiClass;
import java.lang.classfile.AttributedElement;
import java.lang.classfile.Attributes;
import java.lang.classfile.FieldModel;
import java.lang.classfile.MethodModel;
import java.lang.classfile.attribute.InnerClassInfo;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.constant.ClassDesc;
import java.lang.reflect.AccessFlag;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * The public API as the compiled classes declare it, with the tier of every declaration (JAPI-115).
 */
final class ApiInventory {

  /** A member with what the tier file says about it. */
  record ListedMember(ApiMember member, Tier tier, String note) {
  }

  /**
   * A listed type.
   *
   * @param type its class
   * @param tier its tier
   * @param why the reason a person wrote, empty when there is none
   * @param imports the types the section mentions, as imports
   * @param declaration the header of the type
   * @param members its members, sorted
   */
  record ListedType(ApiClass type, Tier tier, String why, SortedSet<String> imports, ApiMember declaration,
      List<ListedMember> members) {
  }

  /**
   * A type that a signature outside the internal tier mentions.
   *
   * @param tier the strongest tier of a signature that exposes it
   * @param places the types and members that do
   */
  record Exposure(Tier tier, SortedSet<String> places) {
  }

  private static final Comparator<ApiMember> ORDER =
      Comparator.comparing(ApiMember::kind).thenComparing(ApiMember::key).thenComparing(ApiMember::signature);

  private final ApiClasses classes;
  private final Tiers tiers;
  private final SortedMap<String, ListedType> types = new TreeMap<>();
  private final SortedMap<String, Exposure> exposed = new TreeMap<>();
  private final SortedMap<String, SortedSet<String>> unlisted = new TreeMap<>();

  private ApiInventory(final ApiClasses classes, final Tiers tiers) {
    this.classes = classes;
    this.tiers = tiers;
  }

  /**
   * Builds the inventory.
   *
   * @throws IllegalArgumentException naming every line of the tier file for which there is no type,
   *         member or package
   */
  static ApiInventory of(final ApiClasses classes, final Tiers tiers) {
    final ApiInventory inventory = new ApiInventory(classes, tiers);
    final List<String> problems = new ArrayList<>();
    final SortedMap<String, Tier> listed = inventory.listedTypes(problems);
    listed.forEach((name, tier) -> inventory.types.put(name, inventory.list(name, tier, listed, problems)));
    inventory.collectExposed();
    inventory.collectUnlisted(problems);
    Tiers.refuse(problems);
    return inventory;
  }

  /** The listed types by name. */
  SortedMap<String, ListedType> types() {
    return Collections.unmodifiableSortedMap(types);
  }

  /** The types exposed by a declaration outside the internal tier. */
  SortedMap<String, Exposure> exposed() {
    return Collections.unmodifiableSortedMap(exposed);
  }

  /** The accessible types in no tier, by package, for the packages users import from. */
  SortedMap<String, SortedSet<String>> unlisted() {
    return Collections.unmodifiableSortedMap(unlisted);
  }

  /** The reason why a package is one that users import from. */
  String importReason(final String packageName) {
    return tiers.packages().getOrDefault(packageName, "holds a listed type");
  }

  /** The tier of a type, or null when no tier lists it. */
  @Nullable
  Tier tierOf(final String name) {
    final ListedType type = types.get(name);
    return type == null
        ? null
        : type.tier();
  }

  /** Whether {@code name} is a type of the engine rather than of a library or the JDK. */
  boolean isEngineType(final String name) {
    return classes.find(name) != null;
  }

  /** Whether the tier file can give {@code name} a tier and does not. */
  boolean lacksTier(final String name) {
    final ApiClass type = classes.find(name);
    return type != null && !types.containsKey(name) && classes.accessible(type);
  }

  /** Every declaration that nobody has classified, as {@code type} or {@code type#member}. */
  List<String> undecided() {
    final List<String> undecided = new ArrayList<>();
    types.forEach((name, type) -> {
      if (type.tier() == Tier.UNDECIDED) {
        undecided.add(name);
      }
      type.members()
          .stream()
          .filter(member -> member.tier() == Tier.UNDECIDED)
          .forEach(member -> undecided.add(name + '#' + member.member().key()));
    });
    return undecided;
  }

  private SortedMap<String, Tier> listedTypes(final List<String> problems) {
    final SortedMap<String, Tier> listed = new TreeMap<>();
    tiers.types().forEach((name, entry) -> {
      final ApiClass type = classes.find(name);
      if (type == null || !classes.accessible(type)) {
        problems.add(tiers.at(entry.line) + "there is no public or protected type " + name);
      } else {
        listed.put(name, entry.tier);
      }
    });
    // Sorted by name, so an outer type is seen before the types nested in it.
    for (final ApiClass type : classes.all()) {
      final InnerClassInfo nesting = type.nesting();
      if (nesting != null && !listed.containsKey(type.name()) && classes.accessible(type)) {
        final Tier outer = listed.get(ApiClasses.sourceName(nesting.outerClass().orElseThrow().asSymbol()));
        if (outer != null) {
          listed.put(type.name(), outer == Tier.INTERNAL
              ? Tier.INTERNAL
              : Tier.UNDECIDED);
        }
      }
    }
    return listed;
  }

  private ListedType list(final String name, final Tier typeTier, final SortedMap<String, Tier> listed,
      final List<String> problems) {
    final ApiClass type = classes.find(name);
    if (type == null) {
      throw new IllegalStateException(name);
    }
    final Set<ClassDesc> mentioned = new LinkedHashSet<>();
    collect(type, listed, mentionedType -> {
      mentioned.add(mentionedType);
      return "";
    });
    final TypeNames names = new TypeNames(type.desc(), mentioned);
    final List<ApiMember> members = collect(type, listed, names::of);
    final ApiMember declaration = members.removeFirst();
    members.sort(ORDER);

    final Tiers.TypeTier entry = tiers.types().get(name);
    final Set<String> keys = new HashSet<>();
    final List<ListedMember> listedMembers = new ArrayList<>();
    for (final ApiMember member : members) {
      if (!keys.add(member.key())) {
        problems.add(name + ": two members share the key " + member.key());
      }
      final Tiers.MemberTier tier = entry == null
          ? null
          : entry.members.get(member.key());
      listedMembers.add(tier == null
          ? new ListedMember(member, tierWithoutLine(type, typeTier, member.key()), "")
          : new ListedMember(member, tier.tier(), tier.note()));
    }
    if (entry != null) {
      entry.members.forEach((key, tier) -> {
        if (!keys.contains(key)) {
          problems.add(tiers.at(tier.line()) + name + " has no public or protected member " + key);
        }
      });
    }
    return new ListedType(type, typeTier, entry == null
        ? ""
        : entry.why, names.imports(), declaration, listedMembers);
  }

  private static Tier tierWithoutLine(final ApiClass type, final Tier tier, final String key) {
    final boolean comesWithEnum =
        type.model().flags().has(AccessFlag.ENUM) && (key.equals("values()") || key.equals("valueOf(String)"));
    return tier == Tier.INTERNAL || comesWithEnum
        ? tier
        : Tier.UNDECIDED;
  }

  // --- members -------------------------------------------------------------------------------

  /** The declaration of {@code type}, followed by its own and its inherited members. */
  private List<ApiMember> collect(final ApiClass type, final SortedMap<String, Tier> listed,
      final Function<ClassDesc, String> names) {
    final List<ApiMember> members = new ArrayList<>();
    final SignatureRenderer renderer = new SignatureRenderer(type, names);
    members.add(new ApiMember(ApiMember.Kind.CONSTRUCTOR, "", renderer.typeDeclaration(), type.name(), "", "",
        renderer.takeExposed()));
    collectMembers(type, type, listed, names, new HashSet<>(), members);
    return members;
  }

  private void collectMembers(final ApiClass owner, final ApiClass declaring, final SortedMap<String, Tier> listed,
      final Function<ClassDesc, String> names, final Set<String> hidden, final List<ApiMember> members) {
    final boolean inherited = owner != declaring;
    final SignatureRenderer renderer = new SignatureRenderer(declaring, names);
    for (final FieldModel field : declaring.model().fields()) {
      final String name = field.fieldName().stringValue();
      if (hidden.add(name) && isApi(field.flags().flags())) {
        members.add(new ApiMember(field.flags().has(AccessFlag.ENUM)
            ? ApiMember.Kind.ENUM_CONSTANT
            : ApiMember.Kind.FIELD, name, renderer.field(field), declaring.name(), field.fieldType().stringValue(),
            generics(field), renderer.takeExposed()));
      }
    }
    final boolean isInterface = declaring.model().flags().has(AccessFlag.INTERFACE);
    for (final MethodModel method : declaring.model().methods()) {
      final boolean constructor = SignatureRenderer.isConstructor(method);
      if (inherited && (constructor || (isInterface && method.flags().has(AccessFlag.STATIC)))) {
        continue;
      }
      if (ApiClasses.isVisibilityBridge(method)) {
        continue;
      }
      // Any other synthetic bridge is no member of its own, but hides the inherited method it overrides.
      if (hidden.add(method.methodName().stringValue() + method.methodTypeSymbol().parameterList())
          && isApi(method.flags().flags())) {
        members.add(new ApiMember(constructor
            ? ApiMember.Kind.CONSTRUCTOR
            : ApiMember.Kind.METHOD, SignatureRenderer.key(declaring.model(), method), renderer.method(method),
            declaring.name(), method.methodType().stringValue(), generics(method), renderer.takeExposed()));
      }
    }
    if (listed.get(owner.name()) == Tier.INTERNAL) {
      return;
    }
    for (final ApiClass supertype : supertypes(declaring)) {
      if (listed.getOrDefault(supertype.name(), Tier.INTERNAL) == Tier.INTERNAL) {
        collectMembers(owner, supertype, listed, names, hidden, members);
      }
    }
  }

  private static String generics(final AttributedElement member) {
    return member.findAttribute(Attributes.signature())
                 .map(signature -> signature.signature().stringValue())
                 .orElse("");
  }

  private static boolean isApi(final Set<AccessFlag> flags) {
    return !flags.contains(AccessFlag.SYNTHETIC)
        && (flags.contains(AccessFlag.PUBLIC) || flags.contains(AccessFlag.PROTECTED));
  }

  /** The direct supertypes of {@code type} that belong to the engine. */
  private List<ApiClass> supertypes(final ApiClass type) {
    final List<ApiClass> supertypes = new ArrayList<>();
    final List<ClassEntry> entries = new ArrayList<>(type.model().interfaces());
    type.model().superclass().ifPresent(entries::addFirst);
    for (final ClassEntry entry : entries) {
      final ApiClass supertype = classes.find(entry.asSymbol());
      if (supertype != null) {
        supertypes.add(supertype);
      }
    }
    return supertypes;
  }

  // --- exposed and unlisted types ------------------------------------------------------------

  private void collectExposed() {
    types.forEach((name, type) -> {
      expose(type.declaration(), type.tier(), name);
      type.members().forEach(member -> expose(member.member(), member.tier(), name + '#' + member.member().key()));
    });
  }

  private void expose(final ApiMember declaration, final Tier tier, final String place) {
    if (tier == Tier.INTERNAL) {
      return;
    }
    for (final ClassDesc type : declaration.exposed()) {
      exposed.merge(ApiClasses.sourceName(type), new Exposure(tier, new TreeSet<>(Set.of(place))), (one, other) -> {
        final SortedSet<String> places = new TreeSet<>(one.places());
        places.addAll(other.places());
        return new Exposure(strongest(one.tier(), other.tier()), places);
      });
    }
  }

  /**
   * Of two tiers outside the internal one; an open question counts for more than an expert promise.
   */
  private static Tier strongest(final Tier one, final Tier other) {
    if (one == Tier.STABLE || other == Tier.STABLE) {
      return Tier.STABLE;
    }
    return one == Tier.EXPERT
        ? other
        : one;
  }

  private void collectUnlisted(final List<String> problems) {
    final SortedSet<String> packages = new TreeSet<>(tiers.packages().keySet());
    for (final ListedType type : types.values()) {
      if (type.tier() != Tier.INTERNAL) {
        packages.add(type.type().packageName());
      }
    }
    final Set<String> found = new HashSet<>();
    for (final ApiClass type : classes.all()) {
      final String packageName = type.packageName();
      if (packages.contains(packageName)) {
        found.add(packageName);
        if (classes.accessible(type) && !types.containsKey(type.name())) {
          unlisted.computeIfAbsent(packageName, _ -> new TreeSet<>()).add(type.name());
        }
      }
    }
    for (final String packageName : packages) {
      if (!found.contains(packageName)) {
        problems.add("package " + packageName + " has no class");
      }
    }
  }
}
