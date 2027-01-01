/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.service.xml.shredder;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.NodeKind;
import io.sirix.node.xml.ElementNode;
import io.sirix.service.InsertPosition;
import io.sirix.service.ShredderCommit;
import io.sirix.service.ShredderTarget;
import io.sirix.settings.Fixed;
import io.sirix.utils.LogWrapper;
import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

import javax.xml.namespace.QName;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.events.Attribute;
import javax.xml.stream.events.Comment;
import javax.xml.stream.events.EntityReference;
import javax.xml.stream.events.Namespace;
import javax.xml.stream.events.ProcessingInstruction;
import javax.xml.stream.events.StartElement;
import javax.xml.stream.events.XMLEvent;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Iterator;
import java.util.Queue;
import java.util.concurrent.Callable;

import static java.util.Objects.requireNonNull;

/**
 * This class appends a given {@link XMLStreamReader} to a {@link XmlNodeTrx} . The content of the
 * stream is added as a subtree. Based on an enum which identifies the point of insertion, the
 * subtree is either added as first child or as right sibling.
 *
 * @author Marc Kramis, Seabix
 * @author Sebastian Graf, University of Konstanz
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public final class XmlShredder extends AbstractShredder implements Callable<Long> {

  /** {@link LogWrapper} reference. */
  private static final LogWrapper LOGWRAPPER = new LogWrapper(LoggerFactory.getLogger(XmlShredder.class));

  /** {@link XmlNodeTrx}. */
  private final XmlNodeTrx wtx;

  /** {@link XMLEventReader}. */
  private final XMLEventReader reader;

  /** Determines if changes are going to be commit right after shredding. */
  private final ShredderCommit commit;

  /** Insertion position. */
  private final InsertPosition insert;

  /** Determines if comments should be included. */
  private final boolean includeComments;

  /** Determines if processing instructions should be included. */
  private final boolean includePIs;

  /**
   * Builder to build an {@link XmlShredder} instance.
   */
  public static class Builder {

    /** {@link XmlNodeTrx} implementation. */
    private final XmlNodeTrx wtx;

    /** {@link XMLEventReader} implementation. */
    private final XMLEventReader reader;

    /** Insertion position. */
    private final InsertPosition insert;

    /** Determines if comments should be included. */
    private boolean includeComments = true;

    /** Determines if processing instructions should be included. */
    private boolean includePIs = true;

    /**
     * Determines if after shredding the transaction should be immediately commited.
     */
    private ShredderCommit commit = ShredderCommit.NOCOMMIT;

    /**
     * Constructor.
     *
     * @param wtx {@link XmlNodeTrx} implementation
     * @param reader {@link XMLEventReader} implementation
     * @param insert insertion position
     */
    public Builder(final XmlNodeTrx wtx, final XMLEventReader reader, final InsertPosition insert) {
      this.wtx = requireNonNull(wtx);
      this.reader = requireNonNull(reader);
      this.insert = requireNonNull(insert);
    }

    /**
     * Include comments or not (default: yes).
     *
     * @param include include comments
     * @return this builder instance
     */
    public Builder includeComments(final boolean include) {
      includeComments = include;
      return this;
    }

    /**
     * Include processing instructions or not (default: yes).
     *
     * @param include processing instructions
     * @return this builder instance
     */
    public Builder includePIs(final boolean include) {
      includePIs = include;
      return this;
    }

    /**
     * Commit afterwards.
     *
     * @return this builder instance
     */
    public Builder commitAfterwards() {
      commit = ShredderCommit.COMMIT;
      return this;
    }

    /**
     * Build an instance.
     *
     * @return {@link XmlShredder} instance
     */
    public XmlShredder build() {
      return new XmlShredder(this);
    }
  }

  /**
   * Private constructor.
   *
   * @param builder builder reference
   */
  private XmlShredder(final Builder builder) {
    super(builder.wtx, builder.insert);
    wtx = builder.wtx;
    reader = builder.reader;
    insert = builder.insert;
    includeComments = builder.includeComments;
    includePIs = builder.includePIs;
    commit = builder.commit;
  }

  /**
   * Invoking the shredder.
   *
   * @throws SirixException if any kind of sirix exception which has occured
   * @return revision of file
   */
  @Override
  public Long call() {
    final long revision = wtx.getRevisionNumber();
    // One change, however many records follow; a close that waits goes first between two (TXN-506).
    final InternalNodeTrx<?> writer = wtx instanceof final InternalNodeTrx<?> internal
        ? internal
        : null;
    if (writer != null) {
      writer.beginChange();
    }
    try {
      final long previousBoundary = beginContent();
      final long mutationSequence = wtx.getMutationSequence();
      boolean success = false;
      try {
        insertNewContent(writer);
        success = true;
      } finally {
        endContent(previousBoundary, mutationSequence, success);
      }
    } finally {
      if (writer != null) {
        writer.endChange();
      }
    }
    commit.commit(wtx);
    return revision;
  }

  /**
   * Stores the items of a document in document order (JAPI-318). From a reader that starts at the
   * start of a document this reads to its end; from any other it ends behind the first element.
   *
   * @throws SirixException if something went wrong while inserting
   */
  private void insertNewContent(final @Nullable InternalNodeTrx<?> writer) {
    try {
      final boolean documentTarget = insert == InsertPosition.AS_FIRST_CHILD
          ? wtx.getKind() == NodeKind.XML_DOCUMENT
          : wtx.getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty();
      boolean wholeDocument = false;
      boolean finished = false;
      int level = 0;
      final StringBuilder run = new StringBuilder();
      long insertedRootNodeKey = -1;

      while (!finished && reader.hasNext()) {
        final XMLEvent event = reader.nextEvent();
        if (writer != null) {
          writer.letWaitingGoFirst();
        }

        switch (event.getEventType()) {
          case XMLStreamConstants.START_DOCUMENT:
            wholeDocument = true;
            break;
          case XMLStreamConstants.START_ELEMENT:
            level++;
            addNewElement(event.asStartElement());
            if (insertedRootNodeKey == -1) {
              insertedRootNodeKey = wtx.getNodeKey();
            }
            break;
          case XMLStreamConstants.END_ELEMENT:
            level--;
            final QName name = event.asEndElement().getName();
            processEndTag(new QNm(name.getNamespaceURI(), name.getPrefix(), name.getLocalPart()));
            finished = level == 0 && !wholeDocument;
            break;
          case XMLStreamConstants.CHARACTERS:
          case XMLStreamConstants.CDATA:
            // A parser may divide one run of text anywhere. The text is the whole run.
            final String part = event.asCharacters().getData();
            if (isText(reader.peek())) {
              run.append(part);
            } else if (run.isEmpty()) {
              addText(part, level == 0 && (wholeDocument || documentTarget));
            } else {
              addText(run.append(part).toString(), level == 0 && (wholeDocument || documentTarget));
              run.setLength(0);
            }
            break;
          case XMLStreamConstants.COMMENT:
            if (includeComments) {
              processComment(((Comment) event).getText());
            }
            break;
          case XMLStreamConstants.PROCESSING_INSTRUCTION:
            if (includePIs) {
              final ProcessingInstruction pi = (ProcessingInstruction) event;
              processPI(pi.getData(), pi.getTarget());
            }
            break;
          case XMLStreamConstants.ENTITY_REFERENCE:
            throw new SirixUsageException("The parser did not replace the reference to the entity '"
                + ((EntityReference) event).getName() + "', so its text cannot be stored.");
          default:
            // The end of the document, its type declaration, and white space the declaration calls none
            // of the content.
        }
      }

      wtx.moveTo(insertedRootNodeKey);
    } catch (final XMLStreamException e) {
      throw new SirixIOException(e);
    }
  }

  private static boolean isText(final @Nullable XMLEvent event) {
    if (event == null) {
      return false;
    }
    final int type = event.getEventType();
    return type == XMLStreamConstants.CHARACTERS || type == XMLStreamConstants.CDATA;
  }

  private void addText(final String text, final boolean outsideDocumentElement) {
    if (!outsideDocumentElement || !WhitespaceOnlyTextFilter.isWhitespace(text)) {
      processText(text);
    }
  }

  /**
   * Add a new element node.
   *
   * @param event the current event from the StAX parser
   * @throws SirixException if adding {@link ElementNode} fails
   */
  private void addNewElement(final StartElement event) throws SirixException {
    assert event != null;
    final QName qName = event.getName();
    final QNm name = new QNm(qName.getNamespaceURI(), qName.getPrefix(), qName.getLocalPart());
    processStartTag(name);

    // Parse namespaces.
    for (final Iterator<?> it = event.getNamespaces(); it.hasNext();) {
      final Namespace namespace = (Namespace) it.next();
      wtx.insertNamespace(new QNm(namespace.getNamespaceURI(), namespace.getPrefix(), ""));
      wtx.moveToParent();
    }

    // Parse attributes.
    for (final Iterator<?> it = event.getAttributes(); it.hasNext();) {
      final Attribute attribute = (Attribute) it.next();
      final QName attName = attribute.getName();
      wtx.insertAttribute(new QNm(attName.getNamespaceURI(), attName.getPrefix(), attName.getLocalPart()),
          attribute.getValue());
      wtx.moveToParent();
    }
  }

  /**
   * Main method.
   *
   * @param args input and output files
   * @throws XMLStreamException if the XML stream isn't valid
   * @throws IOException if an I/O error occurs
   * @throws SirixException if a Sirix error occurs
   */
  public static void main(final String... args) throws SirixException, IOException, XMLStreamException {
    if (args.length != 2 && args.length != 3) {
      throw new IllegalArgumentException(
          "Usage: XMLShredder XMLFile Database [true/false] (store comments and PIs, default true)");
    }
    LOGWRAPPER.info("Shredding '" + args[0] + "' to '" + args[1] + "' ... ");
    final long time = System.nanoTime();
    final Path target = Paths.get(args[1]);
    final DatabaseConfiguration config = new DatabaseConfiguration(target);
    final boolean includeCoPI = args.length == 2 || Boolean.parseBoolean(args[2]);
    // spec: JAPI-311 -- a taken target is refused before the input is opened
    ShredderTarget.<XmlResourceSession, IOException>fill(target, Databases.createAndOpenXmlDatabase(config),
        database -> shredFile(Paths.get(args[0]), database, includeCoPI));

    LOGWRAPPER.info(" done [" + (System.nanoTime() - time) / 1000000 + " ms].");
  }

  private static void shredFile(final Path file, final Database<XmlResourceSession> db, final boolean includeCoPI)
      throws IOException {
    db.createResource(new ResourceConfiguration.Builder("shredded").build());
    try (final XmlResourceSession resourceSession = db.beginResourceSession("shredded");
        final XmlNodeTrx wtx = resourceSession.beginNodeTrx();
        final FileInputStream fis = new FileInputStream(file.toFile())) {
      final XMLEventReader reader = createFileReader(fis);
      final XmlShredder shredder =
          new XmlShredder.Builder(wtx, reader, InsertPosition.AS_FIRST_CHILD).commitAfterwards()
                                                                             .includeComments(includeCoPI)
                                                                             .includePIs(includeCoPI)
                                                                             .build();
      shredder.call();
    }
  }

  /**
   * Create a new {@link XMLEventReader} instance on a file.
   *
   * @param fis the file input stream
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createFileReader(final FileInputStream fis) {
    return createStreamReader(fis);
  }

  /**
   * Create a new {@link XMLEventReader} instance on a file.
   *
   * @param fis the file input stream
   * @param options what the caller chooses for the load
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createFileReader(final FileInputStream fis, final XmlLoadOptions options) {
    return createStreamReader(fis, options);
  }

  /**
   * Create a new {@link XMLEventReader} instance on the bytes of a document, which are decoded as the
   * document declares. A document type definition has the meaning JAPI-320 gives it.
   *
   * @param in the bytes; the caller closes them
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createStreamReader(final InputStream in) {
    return createStreamReader(in, XmlLoadOptions.DEFAULT);
  }

  /**
   * Create a new {@link XMLEventReader} instance on the bytes of a document as
   * {@link #createStreamReader(InputStream)} does.
   *
   * @param in the bytes; the caller closes them
   * @param options what the caller chooses for the load
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createStreamReader(final InputStream in, final XmlLoadOptions options) {
    requireNonNull(in);
    try {
      return chosen(XmlDocumentReaders.open(in, options.ignoreExternalDefinitions()), options);
    } catch (XMLStreamException e) {
      throw new SirixException(e.getMessage(), e);
    }
  }

  /**
   * Create a new {@link XMLEventReader} instance on a string. Its characters are the document: an
   * encoding it declares does not change them, and a byte order mark at its start is skipped. A
   * document type definition has the meaning JAPI-320 gives it.
   *
   * @param xmlString the XML file as a string to parse
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createStringReader(final String xmlString) {
    return createStringReader(xmlString, XmlLoadOptions.DEFAULT);
  }

  /**
   * Create a new {@link XMLEventReader} instance on a string as {@link #createStringReader(String)}
   * does.
   *
   * @param xmlString the XML file as a string to parse
   * @param options what the caller chooses for the load
   * @return an {@link XMLEventReader}
   * @throws SirixException if creating the xml event reader fails.
   */
  public static XMLEventReader createStringReader(final String xmlString, final XmlLoadOptions options) {
    requireNonNull(xmlString);
    try {
      return chosen(XmlDocumentReaders.open(xmlString, options.ignoreExternalDefinitions()), options);
    } catch (XMLStreamException e) {
      throw new SirixException(e.getMessage(), e);
    }
  }

  private static XMLEventReader chosen(final XMLStreamReader document, final XmlLoadOptions options)
      throws XMLStreamException {
    final XMLEventReader events = XmlDocumentReaders.events(document);
    return options.dropWhitespaceOnlyText()
        ? dropWhitespaceOnlyText(events)
        : events;
  }

  /**
   * A reader that leaves out text of white space only, such as the indentation between elements
   * (JAPI-318). Every other text keeps all of its characters, and so does everything below an element
   * with {@code xml:space="preserve"}. Every method that takes an {@link XMLEventReader} takes this
   * one.
   *
   * @param reader the reader of the document
   * @return the reader without text of white space only
   */
  public static XMLEventReader dropWhitespaceOnlyText(final XMLEventReader reader) {
    return new WhitespaceOnlyTextFilter(requireNonNull(reader));
  }

  /**
   * Create a new StAX reader based on a List of {@link XMLEvent}s.
   *
   * @param events {@link XMLEvent}s
   * @return an {@link XMLEventReader}
   * @throws IOException if I/O operation fails
   * @throws XMLStreamException if any parsing error occurs
   */
  public static XMLEventReader createQueueReader(final Queue<XMLEvent> events) throws IOException, XMLStreamException {
    return new QueueEventReader(requireNonNull(events));
  }
}
