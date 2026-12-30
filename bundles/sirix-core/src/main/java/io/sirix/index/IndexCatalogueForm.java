package io.sirix.index;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.Node;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The names an index catalogue may hold (CONF-115). A catalogue is checked once, when it is read
 * from its file; the copies made of its definitions afterwards come from this process.
 */
final class IndexCatalogueForm {
  /** The element of one index definition. */
  private static final String INDEX = "index";

  /** The version of the form, as the root element carries it. */
  static final String VERSION = "1";

  static final QNm VERSION_ATTRIBUTE = new QNm("version");

  private static final QNm TYPE = new QNm("type");

  private static final Element NAME = element("name").with(text("uri"), text("prefix"), text("local"));

  private static final Element EXCLUDING = element("excluding").holding(many(NAME));

  private static final Element INCLUDING = element("including").holding(many(NAME));

  private static final Element STEP =
      element("step").with(text("axis"), text("uri").optional(), text("prefix").optional(), text("local").optional());

  /** The steps of an XML path; a JSON path is text. */
  private static final Element PATH = new Element(new QNm("path"), new Attribute[0], List.of(many(STEP)), true);

  private static final Element PROJECTION_FIELD =
      new Element(new QNm("projectionField"), new Attribute[] {text("contentType")}, List.of(many(STEP)), true);

  private static final Element PROJECTION_FIELDS = element("projectionFields").holding(many(PROJECTION_FIELD));

  private static final Element PROJECTION_SORT =
      element("projectionSort").holding(many(element("keyColumn").with(number("column"))));

  private static final Element TEMPORAL_AGGREGATE =
      element("temporalAggregate").with(number("projection"))
                                  .holding(many(element("group").with(number("left"))), many(
                                      element("lane").with(number("left"), integer("right"), number("operations"))));

  private IndexCatalogueForm() {}

  /**
   * Checks a catalogue.
   *
   * @param root the element {@code indexes}
   * @throws DocumentException if the version is missing or another one, if an element or attribute is
   *         not one of the form, or if a required one is missing
   */
  static void requireKnown(final Node<?> root) {
    final Node<?> version = root.getAttribute(VERSION_ATTRIBUTE);
    if (version == null || !VERSION.equals(value(version))) {
      throw new DocumentException("Unsupported index catalogue: expected version '%s' but found %s", VERSION,
          version == null
              ? "none"
              : '\'' + value(version) + '\'');
    }
    requireAttributes(root, "indexes", new Attribute[] {text("version")});
    try (Stream<? extends Node<?>> children = root.getChildren()) {
      Node<?> child;
      while ((child = children.next()) != null) {
        if (!IndexDef.INDEX_TAG.equals(child.getName())) {
          throw new DocumentException("Expected tag '%s' but found '%s'", IndexDef.INDEX_TAG, describe(child));
        }
        definition(child).require(child);
      }
    }
  }

  /** The form of a definition depends on the type of its index. */
  private static Element definition(final Node<?> index) {
    final Node<?> type = index.getAttribute(TYPE);
    if (type == null) {
      throw new DocumentException("The element 'index' has no attribute 'type'");
    }
    final Attribute id = number("id");
    final Attribute dbType = text("dbType");
    return switch (value(type)) {
      case "PATH" -> element(INDEX).with(id, text("type"), dbType).holding(many(PATH));
      case "CAS" ->
        element(INDEX)
                      .with(id, text("type"), dbType, text("keyType"), truth("unique").optional(),
                          truth("numericValuesOnly").optional(), truth("completeNumericCoverage").optional())
                      .holding(many(PATH));
      case "NAME" -> element(INDEX).with(id, text("type"), dbType).holding(one(EXCLUDING), one(INCLUDING));
      // Without its format, or with another one, the index exists but is not used (IndexDef).
      case "VALIDTIME" ->
        element(INDEX).with(id, text("type"), dbType, text("keyType"), text("validTimeFormat").optional())
                      .holding(many(PATH));
      case "VECTOR" -> element(INDEX)
                                     .with(id, text("type"), dbType, number("dimension"), text("distanceType"),
                                         number("hnswM"), number("hnswEfConstruction"), number("hnswEfSearch"))
                                     .holding(many(PATH));
      case "PROJECTION" ->
        element(INDEX).with(id, text("type"), dbType).holding(one(PATH), one(PROJECTION_FIELDS), one(PROJECTION_SORT));
      case "TEMPORAL_AGGREGATE" ->
        element(INDEX).with(id, text("type"), dbType).holding(one(PATH), one(TEMPORAL_AGGREGATE));
      default -> throw new DocumentException("Unknown index type '%s'", value(type));
    };
  }

  private static void requireAttributes(final Node<?> node, final String name, final Attribute[] known) {
    try (Stream<? extends Node<?>> attributes = node.getAttributes()) {
      Node<?> attribute;
      while ((attribute = attributes.next()) != null) {
        final QNm attributeName = attribute.getName();
        if (Arrays.stream(known).noneMatch(form -> form.name.equals(attributeName))) {
          throw new DocumentException("Unknown attribute '%s' of the element '%s'", attributeName, name);
        }
      }
    }
    for (final Attribute form : known) {
      final Node<?> attribute = node.getAttribute(form.name);
      if (attribute == null) {
        if (form.required) {
          throw new DocumentException("The element '%s' has no attribute '%s'", name, form.name);
        }
      } else if (!form.kind.accepts(value(attribute))) {
        throw new DocumentException("The attribute '%s' of the element '%s' must be %s, not '%s'", form.name, name,
            form.kind.description, value(attribute));
      }
    }
  }

  private static String value(final Node<?> attribute) {
    return attribute.getValue().stringValue();
  }

  private static String describe(final Node<?> node) {
    return node.getName() == null
        ? node.getKind().toString().toLowerCase(Locale.ROOT)
        : node.getName().toString();
  }

  private static Element element(final String name) {
    return new Element(new QNm(name), new Attribute[0], List.of(), false);
  }

  private static Attribute text(final String name) {
    return new Attribute(new QNm(name), ValueKind.TEXT, true);
  }

  private static Attribute number(final String name) {
    return new Attribute(new QNm(name), ValueKind.NUMBER, true);
  }

  /** A lane without a second operand has the number -1 for it. */
  private static Attribute integer(final String name) {
    return new Attribute(new QNm(name), ValueKind.INTEGER, true);
  }

  private static Attribute truth(final String name) {
    return new Attribute(new QNm(name), ValueKind.TRUTH, true);
  }

  private static Child many(final Element element) {
    return new Child(element, true);
  }

  private static Child one(final Element element) {
    return new Child(element, false);
  }

  private enum ValueKind {
    TEXT("a text"), TRUTH("'true' or 'false'"), INTEGER("a decimal number of 32 bits without a leading zero"), NUMBER(
        "a decimal number from 0 to 2147483647 without a leading zero");

    private final String description;

    ValueKind(final String description) {
      this.description = description;
    }

    boolean accepts(final String value) {
      return switch (this) {
        case TEXT -> true;
        case TRUTH -> value.equals("true") || value.equals("false");
        case INTEGER -> isInteger(value);
        case NUMBER -> isInteger(value) && value.charAt(0) != '-';
      };
    }

    private static boolean isInteger(final String value) {
      try {
        return Integer.toString(Integer.parseInt(value)).equals(value);
      } catch (final NumberFormatException _) {
        return false;
      }
    }
  }

  private record Attribute(QNm name, ValueKind kind, boolean required) {
    Attribute optional() {
      return new Attribute(name, kind, false);
    }
  }

  private record Child(Element element, boolean repeats) {
  }

  // Sonar S6218: a private carrier that is never compared, hashed or printed.
  @SuppressWarnings("java:S6218")
  private record Element(QNm name, Attribute[] attributes, List<Child> children, boolean text) {

    Element with(final Attribute... required) {
      return new Element(name, required, children, text);
    }

    Element holding(final Child... elements) {
      return new Element(name, attributes, List.of(elements), text);
    }

    void require(final Node<?> node) {
      requireAttributes(node, name.toString(), attributes);
      final Set<QNm> seen = new HashSet<>();
      try (Stream<? extends Node<?>> nodes = node.getChildren()) {
        Node<?> child;
        while ((child = nodes.next()) != null) {
          if (child.getKind() == Kind.TEXT) {
            if (!text) { // the parser has dropped the line breaks between elements
              throw new DocumentException("Unexpected text in the element '%s'", name);
            }
            continue;
          }
          final Child form = form(child);
          if (!seen.add(form.element.name) && !form.repeats) {
            throw new DocumentException("The element '%s' holds '%s' more than once", name, form.element.name);
          }
          form.element.require(child);
        }
      }
    }

    private Child form(final Node<?> node) {
      for (final Child child : children) {
        if (child.element.name.equals(node.getName())) {
          return child;
        }
      }
      throw new DocumentException("Unknown element '%s' in the element '%s'", describe(node), name);
    }
  }
}
