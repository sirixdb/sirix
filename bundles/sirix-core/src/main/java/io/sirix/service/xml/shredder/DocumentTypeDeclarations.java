package io.sirix.service.xml.shredder;

import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import it.unimi.dsi.fastutil.objects.ObjectArrays;
import org.jspecify.annotations.Nullable;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.Locator;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.XMLReader;
import org.xml.sax.ext.DefaultHandler2;
import org.xml.sax.ext.Locator2;

import javax.xml.XMLConstants;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import javax.xml.stream.XMLStreamException;
import java.io.IOException;
import java.io.StringReader;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * What the internal subset of a document type definition declares about elements and their
 * attributes (JAPI-320).
 *
 * <p>
 * The stream parser of the JDK replaces entities rightly, but it adds declared attributes to some
 * elements only, gives them no namespace, and does not see a declaration that a parameter entity
 * holds. The SAX parser of the JDK reports every declaration, so one pass over the characters
 * before the root element gathers them, and {@link DeclaredContentReader} applies them.
 * </p>
 */
final class DocumentTypeDeclarations {

  /** Entity replacements in one document. */
  static final int MAXIMUM_REPLACEMENTS = 64_000;

  /** Characters of replacement text in one document. */
  static final int MAXIMUM_REPLACEMENT_CHARACTERS = 1_000_000;

  /** Declared attributes of one element type. */
  static final int MAXIMUM_ATTRIBUTES = 1_000;

  /** Attributes of one element type that have a default value. */
  static final int MAXIMUM_DEFAULTS = 200;

  /** Characters of supplied attributes that a document may have whatever its size. */
  static final long SUPPLIED_CHARACTERS = 1_000_000;

  /** Characters of supplied attributes that each element of a document adds to the allowance. */
  static final long SUPPLIED_CHARACTERS_PER_ELEMENT = 500;

  /** What a supplied attribute counts beside the characters of its name and its value. */
  static final long SUPPLIED_CHARACTERS_PER_ATTRIBUTE = 16;

  /** White space that an entity with markup may have whatever else it holds. */
  static final int ENTITY_WHITE_SPACE = 1_000;

  /** White space that each other character of an entity with markup adds to it. */
  static final int ENTITY_WHITE_SPACE_PER_CHARACTER = 16;

  private static final String LIMITS = "jdk.xml.";

  /**
   * The bounds of the parser, as names and values of its properties; the JVM does not move them. The
   * parser counts the document itself as a replacement.
   */
  static final Map<String, Object> PARSER_BOUNDS = Map.of(LIMITS + "entityExpansionLimit", MAXIMUM_REPLACEMENTS + 1,
      LIMITS + "entityReplacementLimit", MAXIMUM_REPLACEMENT_CHARACTERS, LIMITS + "totalEntitySizeLimit",
      MAXIMUM_REPLACEMENT_CHARACTERS, LIMITS + "maxGeneralEntitySizeLimit", MAXIMUM_REPLACEMENT_CHARACTERS,
      LIMITS + "maxParameterEntitySizeLimit", MAXIMUM_REPLACEMENT_CHARACTERS, LIMITS + "dtd.support", "allow");

  /** An attribute of an element type as its first declaration says. */
  static final class DeclaredAttribute {

    final String prefix;

    final String local;

    final String type;

    /** Whether spaces at the ends are left out and runs of them become one (XML 1.0, 3.3.3). */
    final boolean tokenized;

    /** What the attribute counts where it is supplied. */
    final long characters;

    /** Whether the value names something that stands only in the declarations. */
    final boolean refersToDeclaration;

    final @Nullable String defaultValue;

    private DeclaredAttribute(final String name, final String type, final @Nullable String defaultValue) {
      final int colon = name.indexOf(':');
      prefix = colon == -1
          ? ""
          : name.substring(0, colon);
      local = name.substring(colon + 1);
      this.type = type;
      tokenized = !"CDATA".equals(type);
      refersToDeclaration = "ENTITY".equals(type) || "ENTITIES".equals(type) || type.startsWith("NOTATION");
      this.defaultValue = defaultValue;
      characters = SUPPLIED_CHARACTERS_PER_ATTRIBUTE + name.length() + (defaultValue == null
          ? 0
          : defaultValue.length());
    }

    boolean isNamed(final @Nullable String otherPrefix, final String otherLocal) {
      return local.equals(otherLocal) && prefix.equals(otherPrefix == null
          ? ""
          : otherPrefix);
    }

    boolean isNamespaceDeclaration() {
      return prefix.isEmpty()
          ? local.equals(XMLConstants.XMLNS_ATTRIBUTE)
          : prefix.equals(XMLConstants.XMLNS_ATTRIBUTE);
    }

    String name() {
      return prefix.isEmpty()
          ? local
          : prefix + ':' + local;
    }
  }

  /** An element type. Types with the same local name and another prefix are a chain. */
  static final class DeclaredElement {

    private static final DeclaredAttribute[] NO_ATTRIBUTES = {};

    private final String prefix;

    private final @Nullable DeclaredElement next;

    private DeclaredAttribute[] attributes = NO_ATTRIBUTES;

    private int attributeCount;

    /** The attributes with a default value, in the order of their declarations. */
    DeclaredAttribute[] defaults = NO_ATTRIBUTES;

    int defaultCount;

    private DeclaredElement(final String prefix, final @Nullable DeclaredElement next) {
      this.prefix = prefix;
      this.next = next;
    }

    @Nullable
    DeclaredAttribute attribute(final @Nullable String attributePrefix, final String local) {
      for (int i = 0; i < attributeCount; i++) {
        if (attributes[i].isNamed(attributePrefix, local)) {
          return attributes[i];
        }
      }
      return null;
    }

    private void add(final String element, final DeclaredAttribute attribute) throws SAXException {
      if (attribute(attribute.prefix, attribute.local) != null) {
        return;
      }
      if (attributeCount == MAXIMUM_ATTRIBUTES) {
        throw new SAXException("The document type definition declares more than " + MAXIMUM_ATTRIBUTES
            + " attributes for the element '" + element + "'.");
      }
      if (attribute.defaultValue != null) {
        if (defaultCount == MAXIMUM_DEFAULTS) {
          throw new SAXException("The document type definition declares more than " + MAXIMUM_DEFAULTS
              + " attributes with a default value for the element '" + element + "'.");
        }
        defaults = ObjectArrays.grow(defaults, defaultCount + 1);
        defaults[defaultCount++] = attribute;
      }
      attributes = ObjectArrays.grow(attributes, attributeCount + 1);
      attributes[attributeCount++] = attribute;
    }
  }

  private final Map<String, DeclaredElement> elements = new HashMap<>();

  private final Map<String, String> externalEntities = new HashMap<>();

  /** Whether the document names an external subset that is left aside. */
  boolean externalSubsetIgnored;

  /** The encoding of the document, if it was read from bytes and names such a subset. */
  String encoding = "";

  /** Whether the parser is behind the start of the root element, where definitions end. */
  boolean inContent;

  private DocumentTypeDeclarations() {}

  /**
   * Reads the declarations of a document, and nothing behind them.
   *
   * @param document the document from its start
   * @param ignoreExternalDefinitions whether an external subset and external parameter entities are
   *        read as if they were empty; they are refused otherwise
   * @return the declarations, or {@code null} if the document has no document type declaration
   * @throws XMLStreamException if the document is not well-formed there, or has a document type
   *         definition that is refused
   */
  static @Nullable DocumentTypeDeclarations read(final InputSource document, final boolean ignoreExternalDefinitions)
      throws XMLStreamException {
    final Scan scan = new Scan(ignoreExternalDefinitions);
    try {
      final XMLReader parser = SAXParserFactory.newDefaultNSInstance().newSAXParser().getXMLReader();
      for (final Map.Entry<String, Object> bound : PARSER_BOUNDS.entrySet()) {
        parser.setProperty(bound.getKey(), bound.getValue());
      }
      parser.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
      // The identifiers as they are written: they are named in messages and compared with each other.
      parser.setFeature("http://xml.org/sax/features/resolve-dtd-uris", false);
      parser.setProperty("http://xml.org/sax/properties/lexical-handler", scan);
      parser.setProperty("http://xml.org/sax/properties/declaration-handler", scan);
      parser.setEntityResolver(scan);
      parser.setContentHandler(scan);
      parser.setErrorHandler(scan);
      scan.parser = parser;
      parser.parse(document);
    } catch (final EndOfDeclarations _) {
      // Everything that decides the content has been read.
    } catch (final SAXException | IOException | ParserConfigurationException failure) {
      throw new XMLStreamException(failure.getMessage(), failure);
    }
    return scan.declarations;
  }

  /** The declaration of an element type, or {@code null} if it has none. */
  @Nullable
  DeclaredElement element(final @Nullable String prefix, final String local) {
    final String elementPrefix = prefix == null
        ? ""
        : prefix;
    DeclaredElement element = elements.get(local);
    while (element != null && !element.prefix.equals(elementPrefix)) {
      element = element.next;
    }
    return element;
  }

  /** The message that refuses what stands outside the document, with the name of the entity. */
  String refusal(final @Nullable String systemId) {
    final String entity = systemId == null
        ? null
        : externalEntities.get(systemId);
    return "The document refers to " + (entity == null
        ? "an external entity"
        : "the external entity '" + entity + "'")
        + (systemId == null
            ? ""
            : " (\"" + systemId + "\")")
        + ". SirixDB reads nothing outside the document, so it cannot store the content.";
  }

  private DeclaredElement elementToDeclare(final String name) {
    final int colon = name.indexOf(':');
    final String prefix = colon == -1
        ? ""
        : name.substring(0, colon);
    final String local = name.substring(colon + 1);
    DeclaredElement element = element(prefix, local);
    if (element == null) {
      element = new DeclaredElement(prefix, elements.get(local));
      elements.put(local, element);
    }
    return element;
  }

  /** Ends the pass where the declarations end. */
  private static final class EndOfDeclarations extends SAXException {

    private static final long serialVersionUID = 1L;

    @Override
    public Throwable fillInStackTrace() {
      return this;
    }
  }

  private static final class Scan extends DefaultHandler2 {

    /** Behind the identifier of a definition that is refused. */
    private static final String NOT_READ = ". SirixDB reads nothing outside the document, so it cannot tell which "
        + "attributes and entities are declared there. The option " + XmlLoadOptions.IGNORE_EXTERNAL_DEFINITIONS
        + " (--ignore-external-definitions on a command line) loads the document without them.";

    private final boolean ignoreExternalDefinitions;

    private @Nullable Locator2 locator;

    private @Nullable DocumentTypeDeclarations declarations;

    private XMLReader parser;

    /** The lengths of the parameter entities by their names; what is not read is empty. */
    private final Object2IntOpenHashMap<String> parameterEntities = new Object2IntOpenHashMap<>();

    private long parameterCharacters;

    private Scan(final boolean ignoreExternalDefinitions) {
      this.ignoreExternalDefinitions = ignoreExternalDefinitions;
    }

    @Override
    public void setDocumentLocator(final Locator documentLocator) {
      locator = (Locator2) documentLocator;
    }

    private DocumentTypeDeclarations declared() {
      if (declarations == null) {
        throw new IllegalStateException("A declaration stands inside a document type declaration.");
      }
      return declarations;
    }

    @Override
    public void startDTD(final String name, final @Nullable String publicId, final @Nullable String systemId)
        throws SAXException {
      declarations = new DocumentTypeDeclarations();
      if ((publicId != null || systemId != null) && !parser.getFeature("http://xml.org/sax/features/is-standalone")) {
        if (ignoreExternalDefinitions) {
          declarations.externalSubsetIgnored = true;
          declarations.encoding = Objects.requireNonNullElse(Objects.requireNonNull(locator).getEncoding(), "");
          return;
        }
        throw new SAXException("The document type declaration of '" + name + "' has an external subset (\""
            + (systemId == null
                ? publicId
                : systemId)
            + "\")" + NOT_READ + " A document that says standalone=\"yes\" is loaded without it.");
      }
    }

    @Override
    public void attributeDecl(final String elementName, final String name, final String type,
        final @Nullable String mode, final @Nullable String value) throws SAXException {
      declared().elementToDeclare(elementName).add(elementName, new DeclaredAttribute(name, type, value));
    }

    @Override
    public void externalEntityDecl(final String name, final @Nullable String publicId, final String systemId) {
      if (name.startsWith("%")) {
        parameterEntities.putIfAbsent(name, 0);
      }
      declared().externalEntities.putIfAbsent(systemId, name);
    }

    @Override
    public void internalEntityDecl(final String name, final String value) throws SAXException {
      if (name.startsWith("%")) {
        parameterEntities.putIfAbsent(name, value.length());
      } else if (value.indexOf('<') != -1) {
        refuseHiddenWhitespace(name, value);
      }
    }

    /** The parser does not count white space between the attributes of a tag. */
    private static void refuseHiddenWhitespace(final String name, final String value) throws SAXException {
      int whitespace = 0;
      final int length = value.length();
      for (int i = 0; i < length; i++) {
        if (WhitespaceOnlyTextFilter.isWhitespace(value.charAt(i))) {
          whitespace++;
        }
      }
      if (whitespace > ENTITY_WHITE_SPACE + (long) ENTITY_WHITE_SPACE_PER_CHARACTER * (length - whitespace)) {
        throw new SAXException("The entity '" + name + "' holds markup and " + whitespace
            + " characters of white space among only " + (length - whitespace) + " others.");
      }
    }

    /** The parser counts neither comments nor white space of a parameter entity. */
    @Override
    public void startEntity(final String name) throws SAXException {
      if (!name.startsWith("%")) {
        return;
      }
      if (!parameterEntities.containsKey(name)) {
        throw new SAXException("The document type definition refers to the parameter entity '" + name
            + "', which it does not declare, so what it stands for is unknown.");
      }
      parameterCharacters += parameterEntities.getInt(name);
      if (parameterCharacters > MAXIMUM_REPLACEMENT_CHARACTERS) {
        throw new SAXException("The references to parameter entities stand for more than "
            + MAXIMUM_REPLACEMENT_CHARACTERS + " characters.");
      }
    }

    @Override
    public InputSource resolveEntity(final @Nullable String name, final @Nullable String publicId,
        final @Nullable String baseUri, final @Nullable String systemId) throws SAXException {
      if (ignoreExternalDefinitions) {
        return new InputSource(new StringReader(""));
      }
      throw new SAXException("The document type definition refers to the external parameter entity '"
          + declared().externalEntities.get(systemId) + "' (\"" + systemId + "\")" + NOT_READ);
    }

    @Override
    public void endDTD() throws SAXException {
      throw new EndOfDeclarations();
    }

    @Override
    public void startElement(final String uri, final String local, final String name, final Attributes attributes)
        throws SAXException {
      throw new EndOfDeclarations();
    }

    @Override
    public void fatalError(final SAXParseException failure) throws SAXException {
      throw failure;
    }
  }
}
