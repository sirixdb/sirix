package io.sirix.service.xml.content;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;

import java.util.Random;

/**
 * Random documents with an internal subset. Few names meet often: what one declaration says about
 * an element, an attribute or an entity is used, overruled by an earlier one, or stands inside a
 * parameter entity. Many documents are not well-formed; the parsers have to agree about that too.
 */
final class RandomDeclarations {

  private static final String[] ELEMENTS = {"p", "q", "x:p", "x:q", "r"};

  private static final String[] ATTRIBUTES = {"a", "b", "c", "y:a", "y:b", "z:a", "xml:space", "xml:id"};

  private static final String[] VALUE_PARTS =
      {"a", " ", "  ", "b", "\n", "\t", "&#32;", "&#10;", "&#9;", "&lt;", "&amp;", "&e;", "&f;", "\u00E9"};

  private static final String[] REPLACEMENTS = {"x", " ", "", "<q0>t</q0>", " <q1/> ", "a&#38;b", "&#60;b/>", "&g;",
      "<x:p0 xmlns:x=\"u:x\"/>", "<![CDATA[ ]]>", "t\n u"};

  private final Random random;

  private RandomDeclarations(final Random random) {
    this.random = random;
  }

  static Arbitrary<String> documents() {
    return Arbitraries.randomValue(random -> new RandomDeclarations(random).document());
  }

  private String document() {
    final StringBuilder document = new StringBuilder();
    if (one(3)) {
      document.append("<?xml version='1.0'").append(any("", " standalone='yes'", " standalone='no'")).append("?>");
    }
    document.append(any("", "\n", "<!-- <!DOCTYPE -->", "<?x <a?>"));
    if (!one(8)) {
      document.append("<!DOCTYPE p [");
      for (int i = random.nextInt(10); i > 0; i--) {
        document.append(declaration(true));
      }
      document.append("]>");
    }
    document.append(any("", "\n", "<!--x-->"));
    element(document, 3, true);
    return document.append(any("", "\n<!--y--> ")).toString();
  }

  private String declaration(final boolean outermost) {
    return switch (random.nextInt(outermost
        ? 8
        : 7)) {
      case 0 -> "<!ELEMENT " + element() + " "
          + any("(q0|x:q1)*", "(#PCDATA)", "ANY", "EMPTY", "(#PCDATA|q0)*", "(p0,q0?)+") + ">";
      case 1, 2, 3 -> attributes();
      case 4 -> "<!ENTITY " + any("e", "f", "g", "h") + " '" + any(REPLACEMENTS) + "'>";
      case 5 -> any("<!-- c -->", "<?pi x?>", "<!NOTATION n SYSTEM 'n'>", "<!ENTITY u SYSTEM 'file:///no'>",
          "<!ENTITY img SYSTEM 'x' NDATA n>", "<!ENTITY % ex SYSTEM 'file:///no'>");
      case 6 -> any(" ", "\n");
      default -> {
        final String name = any("d1", "d2", "d3");
        final String held = declaration(false).replace("&", "&#38;").replace("\"", "&#34;").replace("%", "&#37;");
        yield "<!ENTITY % " + name + " \"" + held + "\">%" + name + ";";
      }
    };
  }

  private String attributes() {
    final StringBuilder declaration = new StringBuilder("<!ATTLIST ").append(element());
    for (int i = 1 + random.nextInt(3); i > 0; i--) {
      final String type = any("CDATA", "CDATA", "NMTOKENS", "ID", "IDREFS", "(a|b)");
      final String quote = any("'", "\"");
      final String value = quote + (type.equals("CDATA")
          ? value()
          : any("a", "b", " a ")) + quote;
      final String presence = type.equals("ID")
          ? "#IMPLIED"
          : any("#IMPLIED", "#REQUIRED", value, value, value, "#FIXED " + value);
      declaration.append(' ').append(any(ATTRIBUTES)).append(' ').append(type).append(' ').append(presence);
    }
    return declaration.append('>').toString();
  }

  private void element(final StringBuilder document, final int depth, final boolean root) {
    final String name = element();
    document.append('<').append(name);
    if (root || one(5)) {
      document.append(" xmlns:x='u:x' xmlns:y='u:y'");
    }
    if (root && one(2) || one(9)) {
      document.append(" xmlns:z='").append(any("u:z", "u:y")).append('\'');
    }
    if (one(6)) {
      document.append(" xmlns='").append(any("u:d", "")).append('\'');
    }
    for (final String attribute : ATTRIBUTES) {
      if (one(6)) {
        document.append(' ').append(attribute).append("=\"").append(value()).append('"');
      }
    }
    if (one(4)) {
      document.append("/>");
      return;
    }
    document.append('>');
    for (int i = random.nextInt(5); i > 0; i--) {
      content(document, depth);
    }
    document.append("</").append(name).append('>');
  }

  private void content(final StringBuilder document, final int depth) {
    switch (random.nextInt(9)) {
      case 0, 1 -> document.append(any(" ", "\n", "  \t"));
      case 2 -> document.append(any("&e;", "&f;", "&g;", "&h;", "&#32;"));
      case 3 -> document.append(any("<![CDATA[ ]]>", "<![CDATA[]]>", "<![CDATA[x]]>"));
      case 4 -> document.append(any("<!--c-->", "<?i d?>"));
      case 5 -> document.append(any("t", " t ", "\u00E9"));
      default -> {
        if (depth > 0) {
          element(document, depth - 1, false);
        }
      }
    }
  }

  private String value() {
    final StringBuilder value = new StringBuilder();
    for (int i = random.nextInt(4); i > 0; i--) {
      value.append(any(VALUE_PARTS));
    }
    return value.toString();
  }

  private String element() {
    return any(ELEMENTS) + random.nextInt(3);
  }

  private boolean one(final int in) {
    return random.nextInt(in) == 0;
  }

  private String any(final String... choices) {
    return choices[random.nextInt(choices.length)];
  }
}
