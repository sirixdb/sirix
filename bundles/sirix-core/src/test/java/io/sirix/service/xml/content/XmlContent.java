package io.sirix.service.xml.content;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.XMLReader;
import org.xml.sax.ext.DefaultHandler2;

import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * The content of an XML document as JAPI-318 defines it: one line per item, in document order. It
 * is read here from the text of a document, by the SAX parser of the JDK, and from a resource, node
 * by node. No loader and no serializer of SirixDB takes part, so a test can compare what is stored
 * with what was given.
 */
public final class XmlContent {

  /** A sentence of a law that runs through an element, with items around the root element. */
  public static final String LAW =
      "<?audit start?><!-- head --><p>see <b>section 5</b> of</p><!--tail--><?audit done?>";

  private XmlContent() {}

  /** Documents that hold each item of the content at each place where it was lost once. */
  public static Stream<String> documents() {
    return Stream.of(LAW,
        // white space at the ends of a text, between words, alone in an element, as indentation
        "<p> a </p>", "<p><b>a</b> <i>b</i></p>", "<p><b>  </b></p>", "<p>\n  <b>a</b>\n\t<b>b</b>\n</p>",
        // no other character is white space or is touched
        "<p>\u00A0a\u2003</p>", "<p>\u0085</p>",
        // outside the root element
        "\n<!-- a -->\n<?b c?>\n<p/>\n<?d e?>\n<!-- f -->\n", "<p/><!---->",
        // comments and processing instructions inside
        "<p><!-- c --></p>", "<p>a<!---->b</p>", "<p><!--a--><!--b--></p>", "<p> <!--a--> <?b?> </p>",
        "<p><?t  a  b ?><?e?></p>",
        // sections and references
        "<p><![CDATA[ a<b ]]></p>", "<p>a <![CDATA[ b ]]> c<![CDATA[]]></p>", "<p> <![CDATA[ ]]>&#32;</p>",
        "<p><![CDATA[]]></p>", "<p>&#32;a&#13;b&#10;c&#x1F600;&#9;</p>", "<p> &amp; &lt; &gt; &quot; &apos; </p>",
        // attribute values
        "<p a=' x&#10;y&#9;z&#13;w '/>", "<p a='x\ny\tz\r\nw'/>", "<p a=''/>",
        // line endings
        "<p>a\r\nb\rc\n</p>", "<p>\r\n</p>",
        // namespaces, in use and not
        "<p xmlns='u:a' xmlns:q='u:q' xmlns:unused='u:n' q:a='1'> <c xmlns=''/> <q:d/> </p>",
        // the same content in other words
        "<p></p>", "<?xml version='1.0' encoding='UTF-8' standalone='yes'?>\n<p> \u00e4 </p>", "<!DOCTYPE p><p> a </p>",
        // what a document type definition decides (JAPI-320)
        DECLARED, "<!DOCTYPE p [<!ELEMENT p (b)*><!ELEMENT b (#PCDATA)>]><p>\n <b> </b>\n</p>",
        "<!DOCTYPE p [<!ENTITY % more \"<!ATTLIST p a CDATA 'd'><!ENTITY e 'x'>\">%more;]><p>&e;</p>");
  }

  /**
   * A document that says little itself: its declarations supply attributes, texts and an element, and
   * change a value. They say too that the root holds elements only; its white space is content all
   * the same.
   */
  public static final String DECLARED = """
      <!DOCTYPE law [<!-- not content --><?not content?>
        <!ELEMENT law (part)*><!NOTATION gif SYSTEM "gif"><!ENTITY logo SYSTEM "logo.gif" NDATA gif>
        <!ATTLIST law lang CDATA "de" x:kind (act|bill) "act" date NMTOKEN #IMPLIED>
        <!ENTITY para "&#167;"><!ENTITY five "&para; 5 <i>old</i>"><!ENTITY five "not this one">
      ]><law date=" 2026  " xmlns:x="u:x">
        <part title="&para;">see &five; of</part>
      </law>""";

  /** The items of {@link #DECLARED}, written down without the help of a parser. */
  public static final List<String> DECLARED_ITEMS =
      List.of("element law {} [xmlns:x=|u:x|] [date {}=|2026|, lang {}=|de|, x:kind {u:x}=|act|]", "text |\\n  |",
          "element part {} [] [title {}=|\u00A7|]", "text |see \u00A7 5 |", "element i {} [] []", "text |old|", "end",
          "text | of|", "end", "text |\\n|", "end");

  /** What {@code dropWhitespaceOnlyText} leaves of them. */
  public static final List<String> DECLARED_ITEMS_WITHOUT_WHITE_SPACE =
      DECLARED_ITEMS.stream().filter(item -> !item.equals("text |\\n  |") && !item.equals("text |\\n|")).toList();

  /**
   * A document that every way in must refuse unless it is asked to leave the external definitions
   * out.
   *
   * @param document the document
   * @param named what the refusal must name
   * @param withoutDefinitions the document whose content is stored with
   *        {@code ignoreExternalDefinitions}, or null if it is refused then too
   * @param stillNamed what the refusal with that option must name
   */
  public record Refused(String document, String named, @Nullable String withoutDefinitions, String stillNamed) {

    private Refused(final String document, final String named) {
      this(document, named, null, named);
    }

    private static Refused loadable(final String document, final String named, final String withoutDefinitions) {
      return new Refused(document, named, withoutDefinitions, "");
    }

    private static Refused eitherWay(final String document, final String named, final String stillNamed) {
      return new Refused(document, named, null, stillNamed);
    }
  }

  /** The name of the option that loads a document without its external definitions (JAPI-320). */
  public static final String OPTION = "ignoreExternalDefinitions";

  /**
   * Documents that ask for something outside themselves, for an expansion without bound, or for
   * something SirixDB does not store (JAPI-320).
   *
   * @param outside what an external identifier names: something that exists and must not be read
   */
  public static List<Refused> refusedDocuments(final String outside) {
    final String half = "x".repeat(MAXIMUM_REPLACEMENT_CHARACTERS / 2);
    final StringBuilder laughs = new StringBuilder("<!ENTITY l0 'ha'>");
    for (int i = 1; i < 10; i++) {
      laughs.append("<!ENTITY l").append(i).append(" '").append(("&l" + (i - 1) + ";").repeat(10)).append("'>");
    }
    final StringBuilder defaults = new StringBuilder();
    for (int i = 0; i < 150; i++) {
      defaults.append(" a").append(i).append(" CDATA ''");
    }
    return List.of(
        // outside the document
        Refused.loadable("<!DOCTYPE p SYSTEM \"" + outside + "\"><p/>", outside, "<p/>"),
        Refused.loadable(
            "<!DOCTYPE p PUBLIC \"-//p\" \"" + outside + "\" [<!ENTITY e 'x'>]><p>&e;</p>", OPTION, "<p>x</p>"),
        Refused.loadable("""
            <?xml version="1.0" encoding="UTF-8"?>
            <!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN"
              '%s'>
            <html xmlns="http://www.w3.org/1999/xhtml" xml:lang="de"><head><title>&#167; 5</title></head>
              <body><p>a <b>b</b> c</p></body></html>""".formatted(outside), outside, """
            <html xmlns="http://www.w3.org/1999/xhtml" xml:lang="de"><head><title>&#167; 5</title></head>
              <body><p>a <b>b</b> c</p></body></html>"""),
        Refused.loadable("""
            <!DOCTYPE book PUBLIC "-//OASIS//DTD DocBook XML V4.5//EN" "%1$s" [
              <!ENTITY %% common SYSTEM "%1$s"> %%common;
              <!ENTITY product "SirixDB"><!ATTLIST book lang CDATA "en">
            ]><book><title>&product;</title><para> </para></book>""".formatted(outside), outside,
            "<book lang='en'><title>SirixDB</title><para> </para></book>"),
        Refused.eitherWay("<!DOCTYPE p SYSTEM \"" + outside + "\"><p>a&unknown;b</p>", outside, "unknown"),
        Refused.eitherWay("<!DOCTYPE p SYSTEM \"" + outside + "\"><p a='&unknown;'/>", outside, "unknown"),
        Refused.eitherWay("<!DOCTYPE p SYSTEM \"" + outside + "\" [<!ATTLIST p a CDATA '&unknown;'>]><p/>", outside,
            "unknown"),
        Refused.eitherWay("<!DOCTYPE p SYSTEM \"" + outside + "\" [<!ENTITY e '&unknown;'>]><p>&e;</p>", outside,
            "unknown"),
        Refused.eitherWay("<!DOCTYPE p SYSTEM \"" + outside + "\" [%unknown;]><p/>", outside, "unknown"),
        Refused.eitherWay(
            "<!DOCTYPE p SYSTEM \"" + outside + "\" [<!ENTITY secret SYSTEM \"" + outside + "\">]><p>&secret;</p>",
            OPTION, "secret"),
        Refused.eitherWay(typed("<!ENTITY % more SYSTEM \"" + outside + "\">%more;", "<p>&unknown;</p>"), "more",
            "unknown"),
        Refused.eitherWay(
            typed("<!ENTITY % more SYSTEM \"" + outside + "\">%more;%unknown;", "<p/>"), OPTION, "unknown"),
        new Refused(typed("<!ENTITY secret SYSTEM \"" + outside + "\">", "<p>&secret;</p>"), "secret"),
        new Refused(typed("<!ENTITY secret SYSTEM \"" + outside + "\"><!ENTITY e 'x&secret;'>", "<p>&e;</p>"),
            "secret"),
        new Refused(typed("<!ENTITY secret SYSTEM \"" + outside + "\">", "<p a='&secret;'/>"), "secret"),
        Refused.loadable(typed("<!ENTITY % secret SYSTEM \"" + outside + "\">%secret;", "<p/>"), "secret", "<p/>"),
        Refused.loadable(
            "<?xml version='1.0' standalone='yes'?>"
                + typed("<!ENTITY % secret SYSTEM \"" + outside + "\">%secret;<!ATTLIST p a CDATA 'd'>", "<p/>"),
            OPTION, "<p a='d'/>"),
        // not declared
        new Refused("<!DOCTYPE p><p>a&unknown;b</p>", "unknown"),
        new Refused(typed("<!ENTITY % none ''>%none;", "<p>a&unknown;b</p>"), "unknown"),
        new Refused(typed("%unknown;<!ATTLIST p a CDATA 'd'>", "<p/>"), "unknown"),
        new Refused("<?xml version='1.0' standalone='yes'?><!DOCTYPE p SYSTEM \"" + outside + "\"><p>&unknown;</p>",
            "unknown"),
        // without bound
        new Refused(typed("<!ENTITY ping '&pong;'><!ENTITY pong '&ping;'>", "<p>&ping;</p>"), "ping"),
        new Refused(typed("<!ENTITY ping '&pong;'><!ENTITY pong '&ping;'>", "<p a='&ping;'/>"), "ping"),
        new Refused(typed("<!ENTITY % ping '&#37;pong;'><!ENTITY % pong '&#37;ping;'>%ping;", "<p/>"), "ping"),
        new Refused(typed(laughs.toString(), "<p>&l9;</p>"), "entity expansions"),
        new Refused(typed(laughs.toString(), "<p a='&l9;'/>"), "entity expansions"),
        new Refused(typed(laughs + "<!ATTLIST p a CDATA '&l9;'>", "<p/>"), "entity expansions"),
        new Refused(typed("<!ENTITY half '" + half + "'>", "<p>&half;&half;&half;</p>"), "size of entities"),
        new Refused(typed("<!ENTITY half '" + half + "'>", "<p a='&half;&half;&half;'/>"), "size of entities"),
        new Refused(typed("<!ENTITY % half '<!--" + half + "-->'>%half;%half;%half;", "<p/>"), "parameter entities"),
        new Refused(typed("<!ENTITY wide '<b" + half.replace('x', ' ') + "/>'>", "<p>&wide;</p>"), "wide"),
        new Refused(typed("<!ATTLIST b" + defaults + ">", "<p>" + "<b/>".repeat(1_000) + "</p>"), "supplies"),
        // stands for something that is not stored
        new Refused(
            typed("<!NOTATION gif SYSTEM 'g'><!ENTITY logo SYSTEM 'l' NDATA gif><!ATTLIST p src ENTITY #IMPLIED>",
                "<p src='logo'/>"),
            "src"),
        new Refused(typed("<!NOTATION gif SYSTEM 'g'><!ATTLIST p kind NOTATION (gif) 'gif'>", "<p/>"), "kind"),
        new Refused(typed("<!ATTLIST p xmlns CDATA #FIXED 'u:p'>", "<p/>"), "xmlns"),
        new Refused(typed("<!ATTLIST p x:a CDATA 'd'>", "<p/>"), "x:a"));
  }

  private static final int MAXIMUM_REPLACEMENT_CHARACTERS = 1_000_000;

  private static String typed(final String declarations, final String content) {
    return "<!DOCTYPE p [" + declarations + "]>" + content;
  }

  /** The items of a document. */
  public static List<String> of(final String document) {
    try {
      return parsed(document);
    } catch (final SAXException | IOException failure) {
      throw new AssertionError("The document is no XML: " + document, failure);
    }
  }

  /** The items of a text, or null if it is no document or names something outside itself. */
  static @Nullable List<String> orNull(final String text) {
    try {
      return parsed(text);
    } catch (final SAXException | IOException _) {
      return null;
    }
  }

  private static List<String> parsed(final String document) throws SAXException, IOException {
    final Collector collector = new Collector();
    try {
      final SAXParserFactory factory = SAXParserFactory.newInstance();
      factory.setNamespaceAware(true);
      final XMLReader reader = factory.newSAXParser().getXMLReader();
      reader.setContentHandler(collector);
      reader.setErrorHandler(collector);
      reader.setProperty("http://xml.org/sax/properties/lexical-handler", collector);
      reader.parse(new InputSource(new StringReader(document)));
    } catch (final ParserConfigurationException failure) {
      throw new AssertionError(failure);
    }
    return collector.items;
  }

  /** The items of the newest revision of a resource. */
  public static List<String> of(final XmlResourceSession session) {
    return of(session, session.getMostRecentRevisionNumber());
  }

  /** The items of a revision of a resource. */
  public static List<String> of(final XmlResourceSession session, final int revision) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      return childrenOf(reader);
    }
  }

  /** The items below the current node, which must be an element or the document node. */
  public static List<String> childrenOf(final XmlNodeReadOnlyTrx reader) {
    final List<String> items = new ArrayList<>();
    final long parent = reader.getNodeKey();
    if (reader.moveToFirstChild()) {
      do {
        addTree(reader, items);
      } while (reader.moveToRightSibling());
      reader.moveTo(parent);
    }
    return items;
  }

  private static void addTree(final XmlNodeReadOnlyTrx reader, final List<String> items) {
    switch (reader.getKind()) {
      case ELEMENT -> {
        items.add(element(reader));
        items.addAll(childrenOf(reader));
        items.add("end");
      }
      case TEXT -> items.add(text(reader.getValue()));
      case COMMENT -> items.add(comment(reader.getValue()));
      case PROCESSING_INSTRUCTION -> items.add(instruction(reader.getName().getLocalName(), reader.getValue()));
      default -> throw new AssertionError("Unexpected child: " + reader.getKind());
    }
  }

  private static String element(final XmlNodeReadOnlyTrx reader) {
    final long element = reader.getNodeKey();
    final QNm name = reader.getName();
    final TreeSet<String> bindings = new TreeSet<>();
    for (int i = 0, count = reader.getNamespaceCount(); i < count; i++) {
      reader.moveToNamespace(i);
      final QNm binding = reader.getName();
      bindings.add(binding(binding.getPrefix(), binding.getNamespaceURI()));
      reader.moveTo(element);
    }
    final TreeSet<String> attributes = new TreeSet<>();
    for (int i = 0, count = reader.getAttributeCount(); i < count; i++) {
      reader.moveToAttribute(i);
      final QNm attribute = reader.getName();
      attributes.add(attribute(qualified(attribute.getPrefix(), attribute.getLocalName()), attribute.getNamespaceURI(),
          reader.getValue()));
      reader.moveTo(element);
    }
    assert reader.getKind() == NodeKind.ELEMENT;
    return start(qualified(name.getPrefix(), name.getLocalName()), name.getNamespaceURI(), bindings, attributes);
  }

  private static String qualified(final String prefix, final String local) {
    return prefix == null || prefix.isEmpty()
        ? local
        : prefix + ":" + local;
  }

  static String start(final String name, final String uri, final TreeSet<String> bindings,
      final TreeSet<String> attributes) {
    return "element " + name + " {" + nullToEmpty(uri) + "} " + bindings + " " + attributes;
  }

  static String binding(final String prefix, final String uri) {
    return "xmlns:" + nullToEmpty(prefix) + "=" + visible(nullToEmpty(uri));
  }

  static String attribute(final String name, final String uri, final String value) {
    return name + " {" + nullToEmpty(uri) + "}=" + visible(value);
  }

  static String text(final String value) {
    return "text " + visible(value);
  }

  static String comment(final String value) {
    return "comment " + visible(value);
  }

  static String instruction(final String target, final String data) {
    return "pi " + target + " " + visible(nullToEmpty(data));
  }

  private static String nullToEmpty(final String value) {
    return value == null
        ? ""
        : value;
  }

  /** The value between bars, with line breaks and tabs that can be seen in a failed comparison. */
  private static String visible(final String value) {
    return "|" + value.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t") + "|";
  }

  /** Gathers the items a parser reports. The parser may divide a text; an item is the whole run. */
  static class Collector extends DefaultHandler2 {

    final List<String> items = new ArrayList<>();

    private final StringBuilder run = new StringBuilder();

    private final TreeSet<String> bindings = new TreeSet<>();

    private boolean inDocumentType;

    private void endRun() {
      if (!run.isEmpty()) {
        items.add(text(run.toString()));
      }
      run.setLength(0);
    }

    @Override
    public void startPrefixMapping(final String prefix, final String uri) {
      bindings.add(binding(prefix, uri));
    }

    @Override
    public void startElement(final String uri, final String local, final String name, final Attributes attributes) {
      endRun();
      final TreeSet<String> values = new TreeSet<>();
      for (int i = 0; i < attributes.getLength(); i++) {
        final String attribute = attributes.getQName(i);
        if (!attribute.equals("xmlns") && !attribute.startsWith("xmlns:")) {
          values.add(attribute(attribute, attributes.getURI(i), attributes.getValue(i)));
        }
      }
      items.add(start(name, uri, bindings, values));
      bindings.clear();
    }

    @Override
    public void endElement(final String uri, final String local, final String name) {
      endRun();
      items.add("end");
    }

    @Override
    public void characters(final char[] characters, final int start, final int length) {
      run.append(characters, start, length);
    }

    /** The parser names white space in declared element content; it is a text all the same. */
    @Override
    public void ignorableWhitespace(final char[] characters, final int start, final int length) {
      run.append(characters, start, length);
    }

    @Override
    public void skippedEntity(final String name) throws SAXException {
      throw new SAXException("The entity '" + name + "' is not declared.");
    }

    @Override
    public void processingInstruction(final String target, final String data) {
      endRun();
      items.add(instruction(target, data));
    }

    @Override
    public void startDTD(final String name, final String publicId, final String systemId) {
      inDocumentType = true;
    }

    @Override
    public void endDTD() {
      inDocumentType = false;
    }

    @Override
    public void comment(final char[] characters, final int start, final int length) {
      if (!inDocumentType) {
        endRun();
        items.add(XmlContent.comment(new String(characters, start, length)));
      }
    }

    @Override
    public void endDocument() {
      endRun();
    }
  }
}
