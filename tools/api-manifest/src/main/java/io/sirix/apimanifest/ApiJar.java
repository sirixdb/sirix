package io.sirix.apimanifest;

import io.sirix.apimanifest.ApiClasses.ApiClass;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.classfile.Attribute;
import java.lang.classfile.Attributes;
import java.lang.classfile.ClassElement;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassTransform;
import java.lang.classfile.CodeModel;
import java.lang.classfile.FieldModel;
import java.lang.classfile.MethodModel;
import java.lang.classfile.MethodTransform;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.constant.ClassDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.reflect.AccessFlag;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * A jar with the declarations of the listed types and nothing else: no code, no private member, no
 * debug information. It also holds the supertypes of these types, whose members they inherit, and
 * an empty declaration of every other engine type that a signature mentions, so that a comparison
 * can resolve each name. Equal classes give equal bytes.
 */
final class ApiJar {

  /** Drops the constants that only code needs, too. */
  private static final ClassFile CLASS_FILE =
      ClassFile.of(ClassFile.ConstantPoolSharingOption.NEW_POOL, ClassFile.StackMapsOption.DROP_STACK_MAPS);

  /** The attributes of a class that belong to its declaration. */
  private static final Set<String> DECLARATION = Set.of(Attributes.NAME_SIGNATURE, Attributes.NAME_INNER_CLASSES,
      Attributes.NAME_PERMITTED_SUBCLASSES, Attributes.NAME_RECORD, Attributes.NAME_RUNTIME_VISIBLE_ANNOTATIONS,
      Attributes.NAME_RUNTIME_INVISIBLE_ANNOTATIONS, Attributes.NAME_RUNTIME_VISIBLE_TYPE_ANNOTATIONS,
      Attributes.NAME_RUNTIME_INVISIBLE_TYPE_ANNOTATIONS);

  private ApiJar() {}

  /** Writes the declarations of the types {@code names}; a name without a class is left out. */
  static void write(final ApiClasses classes, final Collection<String> names, final OutputStream target)
      throws IOException {
    final Map<String, byte[]> entries = new TreeMap<>();
    final Set<String> complete = closure(classes, names);
    final Set<String> mentioned = new TreeSet<>();
    for (final String name : complete) {
      final ApiClass type = require(classes, name);
      mentioned.addAll(mentioned(classes, type));
      entries.put(entry(type), CLASS_FILE.transformClass(type.model(), declarations(true)));
    }
    for (final String name : closure(classes, mentioned)) {
      if (!complete.contains(name)) {
        final ApiClass type = require(classes, name);
        entries.put(entry(type), CLASS_FILE.transformClass(type.model(), declarations(false)));
      }
    }
    try (ZipOutputStream jar = new ZipOutputStream(target)) {
      for (final Map.Entry<String, byte[]> entry : entries.entrySet()) {
        final ZipEntry file = new ZipEntry(entry.getKey());
        file.setTime(0);
        jar.putNextEntry(file);
        jar.write(entry.getValue());
      }
    }
  }

  private static ApiClass require(final ApiClasses classes, final String name) {
    final ApiClass type = classes.find(name);
    if (type == null) {
      throw new IllegalStateException(name);
    }
    return type;
  }

  private static String entry(final ApiClass type) {
    return type.model().thisClass().asInternalName() + ".class";
  }

  /**
   * The types {@code names} with every supertype and enclosing type of theirs that is an engine type.
   */
  private static Set<String> closure(final ApiClasses classes, final Collection<String> names) {
    final Set<String> closure = new TreeSet<>();
    final Deque<String> pending = new ArrayDeque<>(names);
    while (!pending.isEmpty()) {
      final ApiClass type = classes.find(pending.pop());
      if (type != null && closure.add(type.name())) {
        type.model().superclass().map(ClassEntry::asSymbol).map(ApiClasses::sourceName).ifPresent(pending::add);
        type.model().interfaces().forEach(entry -> pending.add(ApiClasses.sourceName(entry.asSymbol())));
        if (type.nesting() != null) {
          type.nesting().outerClass().ifPresent(outer -> pending.add(ApiClasses.sourceName(outer.asSymbol())));
        }
      }
    }
    return closure;
  }

  private static Set<String> mentioned(final ApiClasses classes, final ApiClass type) {
    final Set<String> mentioned = new TreeSet<>();
    type.model()
        .fields()
        .stream()
        .filter(field -> isApi(field.flags().flags()))
        .forEach(field -> add(classes, field.fieldTypeSymbol(), mentioned));
    for (final MethodModel method : type.model().methods()) {
      if (isApi(method.flags().flags())) {
        final MethodTypeDesc descriptor = method.methodTypeSymbol();
        add(classes, descriptor.returnType(), mentioned);
        descriptor.parameterList().forEach(parameter -> add(classes, parameter, mentioned));
        method.findAttribute(Attributes.exceptions())
              .ifPresent(thrown -> thrown.exceptions().forEach(entry -> add(classes, entry.asSymbol(), mentioned)));
      }
    }
    return mentioned;
  }

  private static void add(final ApiClasses classes, final ClassDesc type, final Set<String> mentioned) {
    ClassDesc element = type;
    while (element.isArray()) {
      element = element.componentType();
    }
    if (element.isClassOrInterface() && classes.find(element) != null) {
      mentioned.add(ApiClasses.sourceName(element));
    }
  }

  private static boolean isApi(final Set<AccessFlag> flags) {
    return flags.contains(AccessFlag.PUBLIC) || flags.contains(AccessFlag.PROTECTED);
  }

  private static ClassTransform declarations(final boolean withMembers) {
    final MethodTransform withoutCode = MethodTransform.dropping(CodeModel.class::isInstance);
    return (builder, element) -> {
      switch (element) {
        case FieldModel field -> {
          if (withMembers && isApi(field.flags().flags())) {
            builder.with(field);
          }
        }
        case MethodModel method -> {
          if (withMembers && isApi(method.flags().flags()) && !ApiClasses.isVisibilityBridge(method)) {
            builder.transformMethod(method, withoutCode);
          }
        }
        case Attribute<?> attribute when !DECLARATION.contains(attribute.attributeName().stringValue()) -> {
        }
        case ClassElement kept -> builder.with(kept);
      }
    };
  }
}
