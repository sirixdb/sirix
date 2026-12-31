package io.sirix.service.xml.shredder;

import io.sirix.service.xml.shredder.DocumentTypeDeclarations.DeclaredAttribute;
import io.sirix.service.xml.shredder.DocumentTypeDeclarations.DeclaredElement;
import it.unimi.dsi.fastutil.booleans.BooleanArrayList;
import org.jspecify.annotations.Nullable;

import javax.xml.XMLConstants;
import javax.xml.namespace.QName;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.util.StreamReaderDelegate;
import java.util.Arrays;
import java.util.Objects;

/**
 * Reports the content of a document as its document type definition decides it (JAPI-320): with the
 * declared attributes that a start tag does not write, with attribute values normalized by their
 * declared type, and without the white space of elements that hold elements only.
 *
 * <p>
 * Only a document with a document type declaration is read through this class.
 * </p>
 */
final class DeclaredContentReader extends StreamReaderDelegate {

  private final DocumentTypeDeclarations declarations;

  /** For each open element whether it holds elements only. */
  private final BooleanArrayList elementContent = new BooleanArrayList();

  /** The number of attributes the start tag writes. */
  private int written;

  /** For each written attribute its declaration, or {@code null}. */
  private @Nullable DeclaredAttribute[] declaredTypes = new DeclaredAttribute[8];

  /** The number of attributes that only the document type definition gives the element. */
  private int supplied;

  private @Nullable DeclaredAttribute[] suppliedAttributes = new DeclaredAttribute[8];

  private @Nullable String[] suppliedNamespaces = new String[8];

  /** A run of text in an element that holds elements only; the parser stands behind it already. */
  private @Nullable String run;

  private long allowance = DocumentTypeDeclarations.SUPPLIED_CHARACTERS;

  DeclaredContentReader(final XMLStreamReader parser, final DocumentTypeDeclarations declarations) {
    super(parser);
    this.declarations = declarations;
  }

  @Override
  public int next() throws XMLStreamException {
    int event;
    if (run == null) {
      event = super.next();
    } else {
      run = null;
      event = super.getEventType();
    }
    if (isText(event) && !elementContent.isEmpty() && elementContent.topBoolean()) {
      event = gatherRun(event);
    }
    if (event == XMLStreamConstants.START_ELEMENT) {
      startElement();
    } else if (event == XMLStreamConstants.END_ELEMENT) {
      elementContent.popBoolean();
    }
    return reported(event);
  }

  /** Text is text for the consumer, whatever the parser takes it for. */
  private static int reported(final int event) {
    return isText(event)
        ? XMLStreamConstants.CHARACTERS
        : event;
  }

  private static boolean isText(final int event) {
    return event == XMLStreamConstants.CHARACTERS || event == XMLStreamConstants.CDATA
        || event == XMLStreamConstants.SPACE;
  }

  /** Reads a whole run of text. Returns the event behind it if the run is no content. */
  private int gatherRun(final int first) throws XMLStreamException {
    final StringBuilder text = new StringBuilder();
    boolean content = false;
    int event = first;
    do {
      final String part = super.getText();
      content |= event == XMLStreamConstants.CDATA || !WhitespaceOnlyTextFilter.isWhitespace(part);
      text.append(part);
      event = super.next();
    } while (isText(event));
    if (!content) {
      return event;
    }
    run = text.toString();
    return XMLStreamConstants.CHARACTERS;
  }

  private void startElement() throws XMLStreamException {
    final DeclaredElement element = declarations.element(super.getPrefix(), super.getLocalName());
    elementContent.push(element != null && element.elementContent);
    allowance += DocumentTypeDeclarations.SUPPLIED_CHARACTERS_PER_ELEMENT;
    supplied = 0;
    // The parser adds declared attributes of its own behind the written ones, not always and without
    // their namespace.
    written = super.getAttributeCount();
    while (written > 0 && !super.isAttributeSpecified(written - 1)) {
      written--;
    }
    if (written > declaredTypes.length) {
      declaredTypes = new DeclaredAttribute[Math.max(written, 2 * declaredTypes.length)];
    }
    if (element == null) {
      Arrays.fill(declaredTypes, 0, written, null);
      return;
    }
    for (int i = 0; i < written; i++) {
      final DeclaredAttribute attribute =
          element.attribute(super.getAttributePrefix(i), super.getAttributeLocalName(i));
      declaredTypes[i] = attribute;
      if (attribute != null) {
        refuseReference(attribute);
      }
    }
    refuseChangedBindings(element);
    if (element.defaults > 0) {
      supplyAttributes(element);
    }
  }

  /** The parser binds a prefix to the characters that are written, whatever their declared type. */
  private void refuseChangedBindings(final DeclaredElement element) throws XMLStreamException {
    for (int i = 0, count = getNamespaceCount(); i < count; i++) {
      final String prefix = super.getNamespacePrefix(i);
      final String namespace = super.getNamespaceURI(i);
      if (namespace == null || namespace.indexOf(' ') == -1) {
        continue;
      }
      final DeclaredAttribute attribute = prefix == null
          ? element.attribute("", XMLConstants.XMLNS_ATTRIBUTE)
          : element.attribute(XMLConstants.XMLNS_ATTRIBUTE, prefix);
      if (attribute != null && attribute.tokenized && !normalized(namespace).equals(namespace)) {
        throw refused("The namespace declaration '" + attribute.name() + "' of the element '" + elementName()
            + "' has the declared type " + attribute.type + ", which changes its value \"" + namespace
            + "\". SirixDB does not apply it. Write it without the spaces.");
      }
    }
  }

  private void refuseReference(final DeclaredAttribute attribute) throws XMLStreamException {
    if (attribute.refersToDeclaration) {
      throw refused(
          "The attribute '" + attribute.name() + "' of the element '" + elementName() + "' has the declared type "
              + attribute.type + ". Its value refers to the document type definition, which SirixDB does not store.");
    }
  }

  private void supplyAttributes(final DeclaredElement element) throws XMLStreamException {
    for (int i = 0; i < element.attributeCount; i++) {
      final DeclaredAttribute attribute = element.attributes[i];
      if (attribute.defaultValue == null) {
        continue;
      }
      if (attribute.isNamespaceDeclaration()) {
        refuseUnlessBound(attribute);
      } else if (!isWritten(attribute)) {
        refuseReference(attribute);
        supply(attribute);
      }
    }
  }

  private boolean isWritten(final DeclaredAttribute attribute) {
    for (int i = 0; i < written; i++) {
      if (declaredTypes[i] == attribute) {
        return true;
      }
    }
    return false;
  }

  /** A binding that the start tag writes with another value counts: it is not a default then. */
  private void refuseUnlessBound(final DeclaredAttribute attribute) throws XMLStreamException {
    final String prefix = attribute.prefix.isEmpty()
        ? ""
        : attribute.local;
    for (int i = 0, count = getNamespaceCount(); i < count; i++) {
      if (prefix.equals(Objects.requireNonNullElse(super.getNamespacePrefix(i), ""))) {
        return;
      }
    }
    final String bound = Objects.requireNonNullElse(super.getNamespaceURI(prefix), "");
    if (!bound.equals(attribute.defaultValue)) {
      throw refused("The namespace declaration '" + attribute.name() + "' of the element '" + elementName()
          + "' stands only in the document type definition (\"" + attribute.defaultValue
          + "\"). SirixDB does not apply it. Write it in the element.");
    }
  }

  private void supply(final DeclaredAttribute attribute) throws XMLStreamException {
    final String namespace;
    if (attribute.prefix.isEmpty()) {
      namespace = null;
    } else {
      namespace = super.getNamespaceURI(attribute.prefix);
      if (namespace == null || namespace.isEmpty()) {
        throw refused("The document type definition gives the element '" + elementName() + "' the attribute '"
            + attribute.name() + "', whose prefix is not bound there.");
      }
      refuseDuplicate(attribute, namespace);
    }
    allowance -= attribute.characters;
    if (allowance < 0) {
      throw refused("The attributes that the document type definition supplies count more than "
          + DocumentTypeDeclarations.SUPPLIED_CHARACTERS + " characters and "
          + DocumentTypeDeclarations.SUPPLIED_CHARACTERS_PER_ELEMENT + " for each element.");
    }
    if (supplied == suppliedAttributes.length) {
      suppliedAttributes = Arrays.copyOf(suppliedAttributes, 2 * supplied);
      suppliedNamespaces = Arrays.copyOf(suppliedNamespaces, 2 * supplied);
    }
    suppliedAttributes[supplied] = attribute;
    suppliedNamespaces[supplied++] = namespace;
  }

  private void refuseDuplicate(final DeclaredAttribute attribute, final String namespace) throws XMLStreamException {
    for (int i = 0, count = written + supplied; i < count; i++) {
      if (attribute.local.equals(getAttributeLocalName(i)) && namespace.equals(getAttributeNamespace(i))) {
        throw refused("The document type definition gives the element '" + elementName() + "' the attribute '"
            + attribute.name() + "', which it has already under another prefix.");
      }
    }
  }

  private String elementName() {
    final String prefix = super.getPrefix();
    return prefix == null || prefix.isEmpty()
        ? super.getLocalName()
        : prefix + ':' + super.getLocalName();
  }

  private XMLStreamException refused(final String reason) {
    return new XMLStreamException(reason, super.getLocation());
  }

  // ---------------------------------------------------------------- attributes and namespaces

  private DeclaredAttribute suppliedAttribute(final int index) {
    return Objects.requireNonNull(suppliedAttributes[Objects.checkIndex(index - written, supplied)]);
  }

  @Override
  public int getAttributeCount() {
    // The parser refuses the call where the reader is at no start tag.
    return Math.min(super.getAttributeCount(), written) + supplied;
  }

  @Override
  public QName getAttributeName(final int index) {
    if (index < written) {
      return super.getAttributeName(index);
    }
    final DeclaredAttribute attribute = suppliedAttribute(index);
    return new QName(suppliedNamespaces[index - written], attribute.local, attribute.prefix);
  }

  @Override
  public String getAttributePrefix(final int index) {
    return index < written
        ? super.getAttributePrefix(index)
        : suppliedAttribute(index).prefix;
  }

  @Override
  public String getAttributeLocalName(final int index) {
    return index < written
        ? super.getAttributeLocalName(index)
        : suppliedAttribute(index).local;
  }

  @Override
  public @Nullable String getAttributeNamespace(final int index) {
    if (index < written) {
      return super.getAttributeNamespace(index);
    }
    return suppliedNamespaces[Objects.checkIndex(index - written, supplied)];
  }

  @Override
  public String getAttributeType(final int index) {
    final DeclaredAttribute attribute = index < written
        ? declaredTypes[index]
        : suppliedAttribute(index);
    return attribute == null
        ? "CDATA"
        : attribute.type;
  }

  @Override
  public String getAttributeValue(final int index) {
    if (index >= written) {
      return Objects.requireNonNull(suppliedAttribute(index).defaultValue);
    }
    final DeclaredAttribute attribute = declaredTypes[index];
    final String value = super.getAttributeValue(index);
    return attribute != null && attribute.tokenized
        ? normalized(value)
        : value;
  }

  @Override
  public @Nullable String getAttributeValue(final @Nullable String namespace, final String local) {
    for (int i = 0, count = getAttributeCount(); i < count; i++) {
      if (getAttributeLocalName(i).equals(local) && (namespace == null
          || namespace.equals(Objects.requireNonNullElse(getAttributeNamespace(i), XMLConstants.NULL_NS_URI)))) {
        return getAttributeValue(i);
      }
    }
    return null;
  }

  @Override
  public boolean isAttributeSpecified(final int index) {
    return index < written;
  }

  /** Leaves out the spaces at the ends and all but one of each run of them (XML 1.0, 3.3.3). */
  private static String normalized(final String value) {
    final StringBuilder tokens = new StringBuilder(value.length());
    for (int i = 0, length = value.length(); i < length; i++) {
      final char character = value.charAt(i);
      if (character != ' ' || !tokens.isEmpty() && tokens.charAt(tokens.length() - 1) != ' ') {
        tokens.append(character);
      }
    }
    if (!tokens.isEmpty() && tokens.charAt(tokens.length() - 1) == ' ') {
      tokens.setLength(tokens.length() - 1);
    }
    return tokens.length() == value.length()
        ? value
        : tokens.toString();
  }

  /** The parser counts a declared namespace declaration as a binding of the prefix xmlns. */
  @Override
  public int getNamespaceCount() {
    int count = super.getNamespaceCount();
    while (count > 0 && XMLConstants.XMLNS_ATTRIBUTE.equals(super.getNamespacePrefix(count - 1))) {
      count--;
    }
    return count;
  }

  // ---------------------------------------------------------------- the gathered run

  @Override
  public int getEventType() {
    return run == null
        ? reported(super.getEventType())
        : XMLStreamConstants.CHARACTERS;
  }

  @Override
  public boolean hasNext() throws XMLStreamException {
    return run != null || super.hasNext();
  }

  @Override
  public String getText() {
    return run == null
        ? super.getText()
        : run;
  }

  @Override
  public char[] getTextCharacters() {
    return run == null
        ? super.getTextCharacters()
        : run.toCharArray();
  }

  @Override
  public int getTextCharacters(final int sourceStart, final char[] target, final int targetStart, final int length)
      throws XMLStreamException {
    if (run == null) {
      return super.getTextCharacters(sourceStart, target, targetStart, length);
    }
    final int copied = Math.min(length, run.length() - sourceStart);
    run.getChars(sourceStart, sourceStart + copied, target, targetStart);
    return copied;
  }

  @Override
  public int getTextStart() {
    return run == null
        ? super.getTextStart()
        : 0;
  }

  @Override
  public int getTextLength() {
    return run == null
        ? super.getTextLength()
        : run.length();
  }

  @Override
  public boolean hasText() {
    return run != null || super.hasText();
  }

  @Override
  public boolean hasName() {
    return run == null && super.hasName();
  }

  @Override
  public boolean isCharacters() {
    return getEventType() == XMLStreamConstants.CHARACTERS;
  }

  @Override
  public boolean isStartElement() {
    return run == null && super.isStartElement();
  }

  @Override
  public boolean isEndElement() {
    return run == null && super.isEndElement();
  }

  @Override
  public boolean isWhiteSpace() {
    return run == null
        ? super.isWhiteSpace()
        : WhitespaceOnlyTextFilter.isWhitespace(run);
  }

  @Override
  public int nextTag() throws XMLStreamException {
    int event = next();
    while (isText(event) && isWhiteSpace() || event == XMLStreamConstants.COMMENT
        || event == XMLStreamConstants.PROCESSING_INSTRUCTION) {
      event = next();
    }
    if (event != XMLStreamConstants.START_ELEMENT && event != XMLStreamConstants.END_ELEMENT) {
      throw new XMLStreamException("Expected a start tag or an end tag.", super.getLocation());
    }
    return event;
  }

  @Override
  public String getElementText() throws XMLStreamException {
    if (getEventType() != XMLStreamConstants.START_ELEMENT) {
      throw new XMLStreamException("The text of an element is read from its start tag.", super.getLocation());
    }
    final StringBuilder text = new StringBuilder();
    for (int event = next(); event != XMLStreamConstants.END_ELEMENT; event = next()) {
      if (isText(event)) {
        text.append(getText());
      } else if (event != XMLStreamConstants.COMMENT && event != XMLStreamConstants.PROCESSING_INSTRUCTION) {
        throw new XMLStreamException("The element holds more than text.", super.getLocation());
      }
    }
    return text.toString();
  }
}
