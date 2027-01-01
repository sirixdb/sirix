package io.sirix.service.xml.content;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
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
        "<p></p>", "<?xml version='1.0' encoding='UTF-8' standalone='yes'?>\n<p> \u00e4 </p>",
        "<!DOCTYPE p><p> a </p>");
  }

  /** The items of a document. */
  public static List<String> of(final String document) {
    final Collector collector = new Collector();
    try {
      final SAXParserFactory factory = SAXParserFactory.newInstance();
      factory.setNamespaceAware(true);
      final XMLReader reader = factory.newSAXParser().getXMLReader();
      reader.setContentHandler(collector);
      reader.setProperty("http://xml.org/sax/properties/lexical-handler", collector);
      reader.parse(new InputSource(new StringReader(document)));
    } catch (final IOException | SAXException | ParserConfigurationException failure) {
      throw new AssertionError("The document is no XML: " + document, failure);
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
        run.setLength(0);
      }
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
