package io.sirix.apimanifest;

import java.lang.classfile.Annotation;
import java.lang.classfile.AnnotationElement;
import java.lang.classfile.AnnotationValue;
import java.lang.classfile.AttributedElement;
import java.lang.classfile.Attributes;
import java.lang.classfile.ClassModel;
import java.lang.classfile.ClassSignature;
import java.lang.classfile.FieldModel;
import java.lang.classfile.MethodModel;
import java.lang.classfile.MethodSignature;
import java.lang.classfile.Signature;
import java.lang.classfile.TypeAnnotation;
import java.lang.classfile.attribute.InnerClassInfo;
import java.lang.classfile.attribute.RecordComponentInfo;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDesc;
import java.lang.reflect.AccessFlag;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Writes declarations of a class file as Java source would, without bodies and parameter names.
 * What a caller cannot observe is left out: {@code synchronized}, {@code native}, {@code strictfp}
 * and, in an interface, the implied {@code public} and {@code abstract}.
 */
final class SignatureRenderer {

  private static final String OBJECT = "java.lang.Object";

  private final ClassModel type;
  private final @Nullable InnerClassInfo nesting;
  private final Function<ClassDesc, String> names;
  private final Set<ClassDesc> exposed = new LinkedHashSet<>();

  /**
   * A renderer for the declarations of one class file.
   *
   * @param type the class
   * @param names writes the name of a type
   */
  SignatureRenderer(final ApiClasses.ApiClass type, final Function<ClassDesc, String> names) {
    this.type = type.model();
    this.nesting = type.nesting();
    this.names = names;
  }

  /** The types exposed by everything rendered since the last call. */
  Set<ClassDesc> takeExposed() {
    final Set<ClassDesc> taken = Set.copyOf(exposed);
    exposed.clear();
    return taken;
  }

  // --- the type ------------------------------------------------------------------------------

  /** The header of the type: modifiers, kind, name, type parameters, supertypes. */
  String typeDeclaration() {
    final Marks marks = new Marks(type);
    final ClassSignature signature = type.findAttribute(Attributes.signature())
                                         .map(found -> found.asClassSignature())
                                         .orElseGet(this::plainClassSignature);
    final boolean isInterface = has(AccessFlag.INTERFACE);
    final boolean isEnum = has(AccessFlag.ENUM);
    final var record = type.findAttribute(Attributes.record());
    final var permitted = type.findAttribute(Attributes.permittedSubclasses());
    final StringBuilder text = new StringBuilder(declared(type));
    text.append(has(AccessFlag.PROTECTED)
        ? "protected "
        : "public ");
    if (!isInterface && !isEnum && record.isEmpty()) {
      append(text, nesting != null && has(AccessFlag.STATIC), "static ");
      append(text, has(AccessFlag.ABSTRACT), "abstract ");
      append(text, has(AccessFlag.FINAL), "final ");
    }
    append(text, permitted.isPresent() && !isEnum, "sealed ");
    text.append(has(AccessFlag.ANNOTATION)
        ? "@interface "
        : isInterface
            ? "interface "
            : isEnum
                ? "enum "
                : record.isPresent()
                    ? "record "
                    : "class ");
    text.append(names.apply(type.thisClass().asSymbol()));
    text.append(typeParameters(signature.typeParameters(), marks));
    record.ifPresent(found -> text.append(
        found.components().stream().map(this::component).collect(Collectors.joining(", ", "(", ")"))));
    if (!isInterface && !isEnum && record.isEmpty() && !isObject(signature.superclassSignature())) {
      text.append(" extends ").append(type(signature.superclassSignature(), marks, "extends -1", ""));
    }
    final List<String> interfaces = new ArrayList<>();
    for (int index = 0; index < signature.superinterfaceSignatures().size(); index++) {
      interfaces.add(type(signature.superinterfaceSignatures().get(index), marks, "extends " + index, ""));
    }
    if (!interfaces.isEmpty() && !has(AccessFlag.ANNOTATION)) {
      text.append(isInterface
          ? " extends "
          : " implements ").append(String.join(", ", interfaces));
    }
    permitted.filter(_ -> !isEnum)
             .ifPresent(found -> text.append(found.permittedSubclasses()
                                                  .stream()
                                                  .map(ClassEntry::asSymbol)
                                                  .map(this::name)
                                                  .sorted()
                                                  .collect(Collectors.joining(", ", " permits ", ""))));
    return text.toString();
  }

  private boolean has(final AccessFlag flag) {
    return nesting == null
        ? type.flags().has(flag)
        : nesting.has(flag);
  }

  private ClassSignature plainClassSignature() {
    return ClassSignature.of(
        Signature.ClassTypeSig.of(type.superclass().map(ClassEntry::asSymbol).orElse(ClassDesc.of(OBJECT))),
        type.interfaces()
            .stream()
            .map(entry -> Signature.ClassTypeSig.of(entry.asSymbol()))
            .toArray(Signature.ClassTypeSig[]::new));
  }

  private String component(final RecordComponentInfo component) {
    final Signature signature = component.findAttribute(Attributes.signature())
                                         .map(found -> found.asTypeSignature())
                                         .orElseGet(() -> Signature.of(component.descriptorSymbol()));
    return declared(component) + type(signature, new Marks(component), "type", "") + ' '
        + component.name().stringValue();
  }

  // --- members -------------------------------------------------------------------------------

  String field(final FieldModel field) {
    if (field.flags().has(AccessFlag.ENUM)) {
      return declared(field) + "enum " + field.fieldName().stringValue();
    }
    final StringBuilder text = new StringBuilder(declared(field));
    append(text, !type.flags().has(AccessFlag.INTERFACE), access(field.flags().has(AccessFlag.PROTECTED)));
    append(text, field.flags().has(AccessFlag.STATIC), "static ");
    append(text, field.flags().has(AccessFlag.FINAL), "final ");
    append(text, field.flags().has(AccessFlag.VOLATILE), "volatile ");
    append(text, field.flags().has(AccessFlag.TRANSIENT), "transient ");
    final Signature signature = field.findAttribute(Attributes.signature())
                                     .map(found -> found.asTypeSignature())
                                     .orElseGet(() -> Signature.of(field.fieldTypeSymbol()));
    text.append(type(signature, new Marks(field), "type", "")).append(' ').append(field.fieldName().stringValue());
    field.findAttribute(Attributes.constantValue())
         .ifPresent(value -> text.append(" = ")
                                 .append(constant(value.constant().constantValue(),
                                     field.fieldTypeSymbol().descriptorString().charAt(0))));
    return text.append(';').toString();
  }

  String method(final MethodModel method) {
    final Marks marks = new Marks(method);
    final MethodSignature signature = signature(method);
    final boolean constructor = isConstructor(method);
    final boolean isInterface = type.flags().has(AccessFlag.INTERFACE);
    final boolean isStatic = method.flags().has(AccessFlag.STATIC);
    final boolean isAbstract = method.flags().has(AccessFlag.ABSTRACT);
    final StringBuilder text = new StringBuilder(declared(method));
    append(text, !isInterface, access(method.flags().has(AccessFlag.PROTECTED)));
    append(text, isStatic, "static ");
    append(text, isInterface && !isStatic && !isAbstract, "default ");
    append(text, !isInterface && isAbstract, "abstract ");
    append(text, method.flags().has(AccessFlag.FINAL), "final ");
    final String typeParameters = typeParameters(signature.typeParameters(), marks);
    append(text, !typeParameters.isEmpty(), typeParameters + ' ');
    if (constructor) {
      text.append(simpleName(type.thisClass().asSymbol()));
    } else {
      text.append(type(signature.result(), marks, "type", "")).append(' ').append(method.methodName().stringValue());
    }
    text.append(parameters(method, signature, marks));
    final List<String> thrown = thrown(method, signature, marks);
    append(text, !thrown.isEmpty(), " throws " + String.join(", ", thrown));
    method.findAttribute(Attributes.annotationDefault())
          .ifPresent(found -> text.append(" default ").append(value(found.defaultValue())));
    return text.append(';').toString();
  }

  private String parameters(final MethodModel method, final MethodSignature signature, final Marks marks) {
    final List<String> parameters = new ArrayList<>();
    for (int index = 0; index < signature.arguments().size(); index++) {
      final String parameter = type(signature.arguments().get(index), marks, "parameter " + index, "");
      final boolean open = method.flags().has(AccessFlag.VARARGS) && index == signature.arguments().size() - 1;
      parameters.add(marks.ofParameter(index) + (open
          ? parameter.substring(0, parameter.length() - "[]".length()) + "..."
          : parameter));
    }
    return '(' + String.join(", ", parameters) + ')';
  }

  private List<String> thrown(final MethodModel method, final MethodSignature signature, final Marks marks) {
    // The signature names exceptions only when one of them is a type variable.
    final List<? extends Signature> types = signature.throwableSignatures().isEmpty()
        ? method.findAttribute(Attributes.exceptions())
                .map(found -> found.exceptions().stream().map(entry -> Signature.of(entry.asSymbol())).toList())
                .orElse(List.of())
        : signature.throwableSignatures();
    final List<String> thrown = new ArrayList<>();
    for (int index = 0; index < types.size(); index++) {
      thrown.add(type(types.get(index), marks, "throws " + index, ""));
    }
    return thrown;
  }

  private static MethodSignature signature(final MethodModel method) {
    return method.findAttribute(Attributes.signature())
                 .map(found -> found.asMethodSignature())
                 .orElseGet(() -> MethodSignature.of(method.methodTypeSymbol()));
  }

  /** The key of a method: its name and the simple names of its erased parameter types. */
  static String key(final ClassModel owner, final MethodModel method) {
    return (isConstructor(method)
        ? simpleName(owner.thisClass().asSymbol())
        : method.methodName().stringValue())
        + method.methodTypeSymbol()
                .parameterList()
                .stream()
                .map(SignatureRenderer::simpleName)
                .collect(Collectors.joining(", ", "(", ")"));
  }

  static boolean isConstructor(final MethodModel method) {
    return method.methodName().equalsString("<init>");
  }

  /** The name of a type without its package and the types around it. */
  static String simpleName(final ClassDesc type) {
    final String name = type.displayName();
    return name.substring(name.lastIndexOf('$') + 1);
  }

  private static String access(final boolean isProtected) {
    return isProtected
        ? "protected "
        : "public ";
  }

  private static void append(final StringBuilder text, final boolean applies, final String part) {
    if (applies) {
      text.append(part);
    }
  }

  // --- types ---------------------------------------------------------------------------------

  private String typeParameters(final List<Signature.TypeParam> parameters, final Marks marks) {
    final List<String> written = new ArrayList<>();
    for (int index = 0; index < parameters.size(); index++) {
      final Signature.TypeParam parameter = parameters.get(index);
      final List<String> bounds = new ArrayList<>();
      final String place = "bound " + index + ' ';
      if (parameter.classBound().isPresent()) {
        final String bound = type(parameter.classBound().get(), marks, place + 0, "");
        if (!bound.equals("Object")) {
          bounds.add(bound);
        }
      }
      for (int bound = 0; bound < parameter.interfaceBounds().size(); bound++) {
        bounds.add(type(parameter.interfaceBounds().get(bound), marks, place + (bound + 1), ""));
      }
      written.add(marks.at("parameterized " + index, "") + parameter.identifier() + (bounds.isEmpty()
          ? ""
          : " extends " + String.join(" & ", bounds)));
    }
    return written.isEmpty()
        ? ""
        : '<' + String.join(", ", written) + '>';
  }

  /**
   * Writes {@code signature}, whose type annotations are those at {@code place} below {@code path}.
   */
  private String type(final Signature signature, final Marks marks, final String place, final String path) {
    return switch (signature) {
      case Signature.BaseTypeSig base ->
        marks.at(place, path) + ClassDesc.ofDescriptor(base.signatureString()).displayName();
      case Signature.TypeVarSig variable -> marks.at(place, path) + variable.identifier();
      case Signature.ClassTypeSig type -> marks.at(place, path) + classType(type, marks, place, path);
      case Signature.ArrayTypeSig _ -> array(signature, marks, place, path);
    };
  }

  private String array(final Signature signature, final Marks marks, final String place, final String path) {
    final StringBuilder dimensions = new StringBuilder();
    final StringBuilder elementPath = new StringBuilder(path);
    Signature element = signature;
    while (element instanceof final Signature.ArrayTypeSig array) {
      final String annotations = marks.at(place, elementPath.toString());
      dimensions.append(annotations.isEmpty()
          ? ""
          : ' ' + annotations).append("[]");
      elementPath.append('[');
      element = array.componentSignature();
    }
    return type(element, marks, place, elementPath.toString()) + dimensions;
  }

  private String classType(final Signature.ClassTypeSig type, final Marks marks, final String place,
      final String path) {
    final List<String> arguments = new ArrayList<>();
    for (int index = 0; index < type.typeArgs().size(); index++) {
      arguments.add(argument(type.typeArgs().get(index), marks, place, path + index + ';'));
    }
    final Signature.ClassTypeSig outer = type.outerType().orElse(null);
    final String written = name(type.classDesc());
    return (outer != null && !outer.typeArgs().isEmpty()
        ? classType(outer, marks, place, path) + '.' + simpleName(type.classDesc())
        : written)
        + (arguments.isEmpty()
            ? ""
            : '<' + String.join(", ", arguments) + '>');
  }

  private String argument(final Signature.TypeArg argument, final Marks marks, final String place, final String path) {
    return switch (argument) {
      case Signature.TypeArg.Unbounded _ -> marks.at(place, path) + '?';
      case Signature.TypeArg.Bounded bounded -> switch (bounded.wildcardIndicator()) {
        case NONE -> type(bounded.boundType(), marks, place, path);
        case EXTENDS -> marks.at(place, path) + "? extends " + type(bounded.boundType(), marks, place, path + '*');
        case SUPER -> marks.at(place, path) + "? super " + type(bounded.boundType(), marks, place, path + '*');
      };
    };
  }

  private static boolean isObject(final Signature.ClassTypeSig type) {
    return ApiClasses.sourceName(type.classDesc()).equals(OBJECT);
  }

  private String name(final ClassDesc type) {
    exposed.add(type);
    return names.apply(type);
  }

  // --- annotations ---------------------------------------------------------------------------

  private String declared(final AttributedElement element) {
    final List<Annotation> annotations = new ArrayList<>();
    element.findAttribute(Attributes.runtimeVisibleAnnotations())
           .ifPresent(found -> annotations.addAll(found.annotations()));
    element.findAttribute(Attributes.runtimeInvisibleAnnotations())
           .ifPresent(found -> annotations.addAll(found.annotations()));
    return annotations(annotations);
  }

  private String annotations(final List<Annotation> annotations) {
    return annotations.stream().map(this::annotation).sorted().map(text -> text + ' ').collect(Collectors.joining());
  }

  private String annotation(final Annotation annotation) {
    final String elements =
        annotation.elements().stream().map(this::element).sorted().collect(Collectors.joining(", "));
    return '@' + names.apply(annotation.classSymbol()) + (elements.isEmpty()
        ? ""
        : '(' + elements + ')');
  }

  private String element(final AnnotationElement element) {
    return element.name().stringValue() + " = " + value(element.value());
  }

  private String value(final AnnotationValue value) {
    return switch (value) {
      case AnnotationValue.OfConstant constant -> constant(constant.resolvedValue() instanceof ConstantDesc described
          ? described
          : String.valueOf(constant.resolvedValue()), (char) constant.tag());
      case AnnotationValue.OfClass type -> names.apply(type.classSymbol()) + ".class";
      case AnnotationValue.OfEnum constant ->
        names.apply(constant.classSymbol()) + '.' + constant.constantName().stringValue();
      case AnnotationValue.OfAnnotation nested -> annotation(nested.annotation());
      case AnnotationValue.OfArray array ->
        array.values().stream().map(this::value).collect(Collectors.joining(", ", "{", "}"));
    };
  }

  /** Writes a constant; {@code kind} is the first character of its type's descriptor. */
  private static String constant(final Object constant, final char kind) {
    return switch (constant) {
      case String text when kind != 'Z' && kind != 'C' -> quoted(text, '"');
      case Integer number when kind == 'Z' -> number == 0
          ? "false"
          : "true";
      case Integer number when kind == 'C' -> quoted(String.valueOf((char) number.intValue()), '\'');
      case String text when kind == 'C' -> quoted(text, '\'');
      case Long number -> number + "L";
      case Float number -> number + "f";
      default -> constant.toString();
    };
  }

  private static String quoted(final String text, final char quote) {
    final StringBuilder quoted = new StringBuilder().append(quote);
    for (final char character : text.toCharArray()) {
      if (character == quote || character == '\\') {
        quoted.append('\\').append(character);
      } else if (character < ' ' || character > '~') {
        quoted.append(String.format("\\u%04x", (int) character));
      } else {
        quoted.append(character);
      }
    }
    return quoted.append(quote).toString();
  }

  /** The type and parameter annotations of one declaration, by the place they stand at. */
  private final class Marks {
    private final Map<String, List<Annotation>> byPlace = new HashMap<>();

    Marks(final AttributedElement element) {
      element.findAttribute(Attributes.runtimeVisibleTypeAnnotations())
             .ifPresent(found -> found.annotations().forEach(this::add));
      element.findAttribute(Attributes.runtimeInvisibleTypeAnnotations())
             .ifPresent(found -> found.annotations().forEach(this::add));
      element.findAttribute(Attributes.runtimeVisibleParameterAnnotations())
             .ifPresent(found -> addParameters(found.parameterAnnotations()));
      element.findAttribute(Attributes.runtimeInvisibleParameterAnnotations())
             .ifPresent(found -> addParameters(found.parameterAnnotations()));
    }

    private void addParameters(final List<List<Annotation>> annotations) {
      for (int index = 0; index < annotations.size(); index++) {
        byPlace.computeIfAbsent("declared " + index, _ -> new ArrayList<>()).addAll(annotations.get(index));
      }
    }

    private void add(final TypeAnnotation annotation) {
      final String place = switch (annotation.targetInfo()) {
        case TypeAnnotation.SupertypeTarget target -> "extends " + (target.supertypeIndex() == 0xFFFF
            ? -1
            : target.supertypeIndex());
        case TypeAnnotation.TypeParameterBoundTarget target ->
          "bound " + target.typeParameterIndex() + ' ' + target.boundIndex();
        case TypeAnnotation.TypeParameterTarget target -> "parameterized " + target.typeParameterIndex();
        case TypeAnnotation.FormalParameterTarget target -> "parameter " + target.formalParameterIndex();
        case TypeAnnotation.ThrowsTarget target -> "throws " + target.throwsTargetIndex();
        default -> annotation.targetInfo().targetType() == TypeAnnotation.TargetType.METHOD_RECEIVER
            ? "receiver"
            : "type";
      };
      final StringBuilder path = new StringBuilder();
      for (final TypeAnnotation.TypePathComponent step : annotation.targetPath()) {
        switch (step.typePathKind()) {
          case ARRAY -> path.append('[');
          case WILDCARD -> path.append('*');
          case TYPE_ARGUMENT -> path.append(step.typeArgumentIndex()).append(';');
          case INNER_TYPE -> {
            // A class type is written as one name, so an annotation on either part stands before it.
          }
        }
      }
      byPlace.computeIfAbsent(place + ' ' + path, _ -> new ArrayList<>()).add(annotation.annotation());
    }

    /** The annotations at {@code place}, each followed by a blank. */
    String at(final String place, final String path) {
      return annotations(byPlace.getOrDefault(place + ' ' + path, List.of()));
    }

    /** The annotations declared on a parameter, each followed by a blank. */
    String ofParameter(final int index) {
      return annotations(byPlace.getOrDefault("declared " + index, List.of()));
    }
  }
}
