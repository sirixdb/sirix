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

package io.sirix.service.xml.serialize;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static io.sirix.service.xml.serialize.XmlSerializerProperties.S_ID;
import static io.sirix.service.xml.serialize.XmlSerializerProperties.S_INDENT;
import static io.sirix.service.xml.serialize.XmlSerializerProperties.S_INDENT_SPACES;
import static io.sirix.service.xml.serialize.XmlSerializerProperties.S_REST;
import static io.sirix.service.xml.serialize.XmlSerializerProperties.S_XMLDECL;
import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.io.UnsupportedEncodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentMap;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.AbstractSerializer;
import io.sirix.settings.CharsForSerializing;
import io.sirix.settings.Constants;
import io.sirix.utils.SirixFiles;
import io.sirix.utils.LogWrapper;
import io.brackit.query.util.serialize.Serializer;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.ints.IntSet;
import org.slf4j.LoggerFactory;

/**
 *
 * <p>
 * Most efficient way to serialize a subtree into an OutputStream. The encoding always is UTF-8.
 * Note that the OutputStream internally is wrapped by a BufferedOutputStream. There is no need to
 * buffer it again outside of this class.
 * </p>
 */
public final class XmlSerializer extends AbstractSerializer<XmlNodeReadOnlyTrx, XmlNodeTrx> {

  /** {@link LogWrapper} reference. */
  private static final LogWrapper LOGWRAPPER = new LogWrapper(LoggerFactory.getLogger(XmlSerializer.class));

  private static final byte[] AMPERSAND_ESCAPE = "&amp;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] LESS_THAN_ESCAPE = "&lt;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] GREATER_THAN_ESCAPE = "&gt;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] DOUBLE_QUOTE_ESCAPE = "&quot;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] SINGLE_QUOTE_ESCAPE = "&apos;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] TAB_ESCAPE = "&#x9;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] LINE_FEED_ESCAPE = "&#xA;".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] CARRIAGE_RETURN_ESCAPE = "&#xD;".getBytes(Constants.DEFAULT_ENCODING);

  /** OutputStream to write to. */
  private final OutputStream out;

  /** Indent output. */
  private final boolean indent;

  /**
   * The outermost open element that has a text among its children, or {@code NO_MIXED_ELEMENT}. White
   * space added below it would be text of the document (JAPI-319).
   */
  private long mixedElementKey = NO_MIXED_ELEMENT;

  private static final long NO_MIXED_ELEMENT = -1;

  /** Serialize XML declaration. */
  private final boolean serializeXMLDeclaration;

  /** Serialize rest header and closer and rest:id. */
  private final boolean serializeRest;

  /** Serialize a rest-sequence element for the start-document. */
  private final boolean serializeRestSequence;

  /** Serialize id. */
  private final boolean serializeId;

  /** Number of spaces to indent. */
  private final int indentSpaces;

  /** Determines if serializing with initial indentation. */
  private final boolean withInitialIndent;

  private final boolean emitXQueryResultSequence;

  private final boolean serializeTimestamp;

  private final boolean metaData;
  private static final byte[] LAST_MODIFIED = "lastModifiedRevision".getBytes(Constants.DEFAULT_ENCODING);
  private static final byte[] PREVIOUS = "previousRevision".getBytes(Constants.DEFAULT_ENCODING);
  private static final String METADATA_URI = "https://sirix.io/rest";
  private static final byte[] METADATA_DECLARATION = "=\"https://sirix.io/rest\"".getBytes(Constants.DEFAULT_ENCODING);
  private final List<String> metadataPrefixes = new ArrayList<>();
  private final List<byte[]> metadataPrefixBytes = new ArrayList<>();
  private byte[] metadataPrefix;
  private boolean declareMetadataPrefix;
  private final Int2LongOpenHashMap namespaceScope = new Int2LongOpenHashMap();
  private final IntArrayList namespaceUndoPrefixes = new IntArrayList();
  private final LongArrayList namespaceUndoValues = new LongArrayList();
  private final IntArrayList namespaceFrames = new IntArrayList();
  private boolean namespaceScopeInitialized;

  /**
   * Initialize XMLStreamReader implementation with transaction. The cursor points to the node the
   * XMLStreamReader starts to read.
   *
   * @param resourceMgr resource session to read the resource
   * @param nodeKey start node key
   * @param builder builder of XML Serializer
   * @param revision revision to serialize
   * @param revsions further revisions to serialize
   */
  private XmlSerializer(final XmlResourceSession resourceMgr, final long nodeKey, final XmlSerializerBuilder builder,
      final boolean initialIndent, final int revision, final int... revsions) {
    super(resourceMgr, builder.maxLevel == -1
        ? null
        : new XmlMaxLevelVisitor(builder.maxLevel), nodeKey, revision, revsions);
    out = new BufferedOutputStream(builder.stream, 4096);
    indent = builder.indent;
    serializeXMLDeclaration = builder.declaration;
    serializeRest = builder.rest;
    serializeRestSequence = builder.restSequence;
    serializeId = builder.id;
    indentSpaces = builder.indentSpaces;
    withInitialIndent = builder.initialIndent;
    emitXQueryResultSequence = builder.emitXQueryResultSequence;
    serializeTimestamp = builder.serializeTimestamp;
    metaData = builder.metaData;
  }

  /**
   * Emit node (start element or characters).
   *
   * @param rtx Sirix {@link XmlNodeReadOnlyTrx}
   */
  @Override
  // S3776: Per-node dispatch stays in one compiled unit to preserve the measured serialization path.
  @SuppressWarnings("java:S3776")
  protected void emitNode(final XmlNodeReadOnlyTrx rtx) {
    try {
      switch (rtx.getKind()) {
        case XML_DOCUMENT:
          break;
        case ATTRIBUTE:
          if (!serializeRest) {
            throw new IllegalStateException("A standalone attribute requires REST serialization");
          }
          write("<rest:attribute name=\"");
          writeQName(rtx);
          write("\" namespace=\"");
          writeEscaped(rtx.getNamespaceURI().getBytes(Constants.DEFAULT_ENCODING), true);
          write("\" value=\"");
          writeEscaped(rtx.getRawValue(), true);
          write("\"/>");
          break;
        case NAMESPACE:
          if (!serializeRest) {
            throw new IllegalStateException("A standalone namespace requires REST serialization");
          }
          write("<rest:namespace prefix=\"");
          if (rtx.getPrefixKey() != -1) {
            out.write(rtx.rawNameForKey(rtx.getPrefixKey()));
          }
          write("\" uri=\"");
          writeEscaped(rtx.getNamespaceURI().getBytes(Constants.DEFAULT_ENCODING), true);
          write("\"/>");
          break;
        case ELEMENT:
          if (metaData) {
            prepareMetadata(rtx);
          }
          // Emit start element.
          indent();
          out.write(CharsForSerializing.OPEN.getBytes());
          writeQName(rtx);
          final long key = rtx.getNodeKey();
          // A standalone subtree needs its inherited bindings. Nearest declarations win,
          // including default-namespace undeclarations; ordinary elements emit only local ones.
          final IntSet emittedPrefixes = key == startNodeKey
              ? new IntOpenHashSet()
              : null;
          do {
            final long namespaceOwnerKey = rtx.getNodeKey();
            for (int index = 0, nspCount = rtx.getNamespaceCount(); index < nspCount; index++) {
              rtx.moveToNamespace(index);
              if (emittedPrefixes == null || emittedPrefixes.add(rtx.getPrefixKey())) {
                if (rtx.getPrefixKey() == -1) {
                  out.write(CharsForSerializing.XMLNS.getBytes());
                  writeEscaped(rtx.rawNameForKey(rtx.getURIKey()), true);
                  out.write(CharsForSerializing.QUOTE.getBytes());
                } else {
                  out.write(CharsForSerializing.XMLNS_COLON.getBytes());
                  out.write(rtx.rawNameForKey(rtx.getPrefixKey()));
                  out.write(CharsForSerializing.EQUAL_QUOTE.getBytes());
                  writeEscaped(rtx.rawNameForKey(rtx.getURIKey()), true);
                  out.write(CharsForSerializing.QUOTE.getBytes());
                }
              }
              rtx.moveTo(namespaceOwnerKey);
            }
          } while (emittedPrefixes != null && rtx.moveToParent());
          if (emittedPrefixes != null) {
            rtx.moveTo(key);
          }
          if (metaData && declareMetadataPrefix) {
            out.write(CharsForSerializing.XMLNS_COLON.getBytes());
            out.write(metadataPrefix);
            out.write(METADATA_DECLARATION);
          }
          // Emit attributes.
          // Add virtual rest:id attribute.
          if (serializeId || metaData) {
            writeMetadataAttribute(CharsForSerializing.ID.getBytes(), key);
            if (metaData) {
              writeRevisions(rtx);
            }
          }

          // Iterate over all persistent attributes.
          for (int index = 0, attCount = rtx.getAttributeCount(); index < attCount; index++) {
            rtx.moveToAttribute(index);
            out.write(CharsForSerializing.SPACE.getBytes());
            writeQName(rtx);
            out.write(CharsForSerializing.EQUAL_QUOTE.getBytes());
            writeEscaped(rtx.getRawValue(), true);
            out.write(CharsForSerializing.QUOTE.getBytes());
            rtx.moveTo(key);
          }
          if (rtx.hasFirstChild() && (visitor == null || currentLevel() + 1 < maxLevel())) {
            out.write(CharsForSerializing.CLOSE.getBytes());
            if (isIndenting() && hasTextChild(rtx)) {
              mixedElementKey = key;
            }
          } else {
            out.write(CharsForSerializing.SLASH_CLOSE.getBytes());
            if (metaData) {
              leaveNamespaceScope();
            }
          }
          newline();
          break;
        case COMMENT:
          indent();
          out.write(CharsForSerializing.OPENCOMMENT.getBytes());
          // Comments are emitted VERBATIM (XSLT/XQuery serialization): escaping changed the
          // value ('a & b' round-tripped as 'a &amp; b'), and the old indent-NEWLINE was
          // written INSIDE the comment before -->, altering its content.
          out.write(rtx.getValue().getBytes(Constants.DEFAULT_ENCODING));
          out.write(CharsForSerializing.CLOSECOMMENT.getBytes());
          newline();
          break;
        case TEXT:
          writeEscaped(rtx.getRawValue(), false);
          break;
        case PROCESSING_INSTRUCTION:
          indent();
          out.write(CharsForSerializing.OPENPI.getBytes());
          writeQName(rtx);
          out.write(CharsForSerializing.SPACE.getBytes());
          // PI content is emitted VERBATIM (see COMMENT above) and the newline belongs
          // OUTSIDE the ?> terminator.
          out.write(rtx.getValue().getBytes(Constants.DEFAULT_ENCODING));
          out.write(CharsForSerializing.CLOSEPI.getBytes());
          newline();
          break;
        // $CASES-OMITTED$
        default:
          throw new IllegalStateException("Node kind not known!");
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  protected void emitEndNode(final XmlNodeReadOnlyTrx rtx, final boolean lastEndNode) {
    try {
      indent();
      if (metaData) {
        leaveNamespaceScope();
      }
      out.write(CharsForSerializing.OPEN_SLASH.getBytes());
      writeQName(rtx);
      out.write(CharsForSerializing.CLOSE.getBytes());
      if (rtx.getNodeKey() == mixedElementKey) {
        mixedElementKey = NO_MIXED_ELEMENT;
      }
      newline();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Escape decoded UTF-8 only at the output boundary. ASCII delimiters cannot occur inside a
   * multibyte UTF-8 character, so unchanged spans can be copied without decoding or allocating an
   * escaped string. Attribute whitespace and text CR need references to survive XML normalization.
   */
  private void writeEscaped(final byte[] value, final boolean attributeValue) throws IOException {
    int start = 0;
    for (int index = 0; index < value.length; index++) {
      final byte[] replacement = switch (value[index]) {
        case '&' -> AMPERSAND_ESCAPE;
        case '<' -> LESS_THAN_ESCAPE;
        case '>' -> GREATER_THAN_ESCAPE;
        case '"' -> attributeValue
            ? DOUBLE_QUOTE_ESCAPE
            : null;
        case '\'' -> attributeValue
            ? SINGLE_QUOTE_ESCAPE
            : null;
        case '\t' -> attributeValue
            ? TAB_ESCAPE
            : null;
        case '\n' -> attributeValue
            ? LINE_FEED_ESCAPE
            : null;
        case '\r' -> CARRIAGE_RETURN_ESCAPE;
        default -> null;
      };
      if (replacement != null) {
        if (index > start) {
          out.write(value, start, index - start);
        }
        out.write(replacement);
        start = index + 1;
      }
    }
    if (start < value.length) {
      out.write(value, start, value.length - start);
    }
  }

  // Write a QName.
  private void writeQName(final XmlNodeReadOnlyTrx rtx) throws IOException {
    if (rtx.getPrefixKey() != -1) {
      out.write(rtx.rawNameForKey(rtx.getPrefixKey()));
      out.write(CharsForSerializing.COLON.getBytes());
    }
    out.write(rtx.rawNameForKey(rtx.getLocalNameKey()));
  }

  @Override
  protected void emitStartDocument() {
    try {
      if (serializeXMLDeclaration) {
        write("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>");
        if (indent) {
          out.write(CharsForSerializing.NEWLINE.getBytes());
        }
      }

      final int length = (revisions.length == 1 && revisions[0] < 0)
          ? session.getMostRecentRevisionNumber()
          : revisions.length;

      if (serializeRestSequence || length > 1) {
        if (serializeRestSequence) {
          write("<rest:sequence xmlns:rest=\"https://sirix.io/rest\">");
        } else {
          write("<sdb:sirix xmlns:sdb=\"https://sirix.io/rest\">");
        }

        if (indent) {
          out.write(CharsForSerializing.NEWLINE.getBytes());
          stack.push(Constants.NULL_ID_LONG);
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  protected void emitEndDocument() {
    try {
      final int length = (revisions.length == 1 && revisions[0] < 0)
          ? session.getMostRecentRevisionNumber()
          : revisions.length;

      if (serializeRestSequence || length > 1) {
        if (indent) {
          stack.popLong();
        }
        indent();

        if (serializeRestSequence) {
          write("</rest:sequence>");
        } else {
          write("</sdb:sirix>");
        }
      }

      out.flush();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void writeRevisions(final XmlNodeReadOnlyTrx rtx) throws IOException {
    writeMetadataAttribute(LAST_MODIFIED, rtx.getLastModifiedRevisionNumber());
    writeMetadataAttribute(PREVIOUS, rtx.getPreviousRevisionNumber());
  }

  private void writeMetadataAttribute(final byte[] name, final long value) throws IOException {
    if (metaData) {
      out.write(' ');
      out.write(metadataPrefix);
      out.write(':');
    } else if (serializeRest) {
      out.write(CharsForSerializing.REST_PREFIX.getBytes());
    } else if (revisions.length > 1 || revisions[0] == -1) {
      out.write(CharsForSerializing.SID_PREFIX.getBytes());
    } else {
      out.write(CharsForSerializing.SPACE.getBytes());
    }
    out.write(name);
    out.write(CharsForSerializing.EQUAL_QUOTE.getBytes());
    writeSignedDecimal(value);
    out.write(CharsForSerializing.QUOTE.getBytes());
  }

  private void writeSignedDecimal(final long value) throws IOException {
    if (value < 0) {
      out.write('-');
    }
    writeNegativeDigits(value > 0
        ? -value
        : value);
  }

  private void writeNegativeDigits(final long value) throws IOException {
    if (value <= -10) {
      writeNegativeDigits(value / 10);
    }
    out.write((int) ('0' - value % 10));
  }

  private int revisionCount() {
    return revisions.length == 1 && revisions[0] == -1
        ? session.getMostRecentRevisionNumber()
        : revisions.length;
  }

  private String preferredMetadataPrefix() {
    return serializeRest || serializeRestSequence || revisionCount() == 1
        ? "rest"
        : "sdb";
  }

  private byte[] prefixBytes(final int index) {
    while (metadataPrefixes.size() <= index) {
      final int next = metadataPrefixes.size();
      final String prefix = next == 0
          ? preferredMetadataPrefix()
          : "rest" + next;
      metadataPrefixes.add(prefix);
      metadataPrefixBytes.add(prefix.getBytes(Constants.DEFAULT_ENCODING));
    }
    return metadataPrefixBytes.get(index);
  }

  /**
   * The key of a name in its dictionary; its hash is the key of another name when the two collide
   * ("rest", "sFst").
   */
  private static int keyOf(final XmlNodeReadOnlyTrx rtx, final String name, final NodeKind kind) {
    return rtx.getStorageEngineReader().keyForName(name, kind);
  }

  private void prepareMetadata(final XmlNodeReadOnlyTrx rtx) {
    final long key = rtx.getNodeKey();
    final int uriKey = keyOf(rtx, METADATA_URI, NodeKind.NAMESPACE);
    final int idKey = keyOf(rtx, "id", NodeKind.ATTRIBUTE);
    final int lastKey = keyOf(rtx, "lastModifiedRevision", NodeKind.ATTRIBUTE);
    final int previousKey = keyOf(rtx, "previousRevision", NodeKind.ATTRIBUTE);
    try {
      for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
        rtx.moveToAttribute(i);
        final int local = rtx.getLocalNameKey();
        if (rtx.getURIKey() == uriKey && (local == idKey || local == lastKey || local == previousKey)) {
          throw new IllegalStateException(
              "Stored attribute conflicts with generated REST metadata: " + rtx.nameForKey(local));
        }
        rtx.moveTo(key);
      }
      enterNamespaceScope(rtx);
      for (int candidate = 0;; candidate++) {
        final byte[] bytes = prefixBytes(candidate);
        final int prefixKey = keyOf(rtx, metadataPrefixes.get(candidate), NodeKind.NAMESPACE);
        final long binding = namespaceScope.get(prefixKey);
        if (binding == Long.MIN_VALUE || binding == uriKey) {
          metadataPrefix = bytes;
          declareMetadataPrefix = binding == Long.MIN_VALUE;
          if (declareMetadataPrefix) {
            bindNamespace(prefixKey, uriKey);
          }
          return;
        }
      }
    } finally {
      rtx.moveTo(key);
    }
  }

  private void enterNamespaceScope(final XmlNodeReadOnlyTrx rtx) {
    final long key = rtx.getNodeKey();
    if (!namespaceScopeInitialized) {
      namespaceScope.defaultReturnValue(Long.MIN_VALUE);
      try {
        while (rtx.moveToParent()) {
          if (rtx.getKind() != NodeKind.ELEMENT) {
            continue;
          }
          final long owner = rtx.getNodeKey();
          for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
            rtx.moveToNamespace(i);
            namespaceScope.putIfAbsent(rtx.getPrefixKey(), (long) rtx.getURIKey());
            rtx.moveTo(owner);
          }
        }
      } finally {
        rtx.moveTo(key);
      }
      final int uriKey = keyOf(rtx, METADATA_URI, NodeKind.NAMESPACE);
      if (serializeRest || serializeRestSequence) {
        namespaceScope.putIfAbsent(keyOf(rtx, "rest", NodeKind.NAMESPACE), uriKey);
      }
      if (!serializeRestSequence && revisionCount() != 1) {
        namespaceScope.putIfAbsent(keyOf(rtx, "sdb", NodeKind.NAMESPACE), uriKey);
      }
      namespaceScopeInitialized = true;
    }
    namespaceFrames.add(namespaceUndoPrefixes.size());
    try {
      for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
        rtx.moveToNamespace(i);
        bindNamespace(rtx.getPrefixKey(), rtx.getURIKey());
        rtx.moveTo(key);
      }
    } finally {
      rtx.moveTo(key);
    }
  }

  private void bindNamespace(final int prefix, final long uri) {
    namespaceUndoPrefixes.add(prefix);
    namespaceUndoValues.add(namespaceScope.put(prefix, uri));
  }

  private void leaveNamespaceScope() {
    final int start = namespaceFrames.removeInt(namespaceFrames.size() - 1);
    while (namespaceUndoPrefixes.size() > start) {
      final int prefix = namespaceUndoPrefixes.removeInt(namespaceUndoPrefixes.size() - 1);
      final long previous = namespaceUndoValues.removeLong(namespaceUndoValues.size() - 1);
      if (previous == Long.MIN_VALUE) {
        namespaceScope.remove(prefix);
      } else {
        namespaceScope.put(prefix, previous);
      }
    }
  }

  @Override
  protected void emitRevisionStartNode(final XmlNodeReadOnlyTrx rtx) {
    namespaceScope.clear();
    namespaceScopeInitialized = false;
    try {
      final int length = (revisions.length == 1 && revisions[0] < 0)
          ? session.getMostRecentRevisionNumber()
          : revisions.length;

      if (serializeRest || length > 1) {
        // Match emitRevisionEndNode even when metadata moves the cursor to a leaf.
        final boolean documentHasChildren = rtx.hasFirstChild();
        indent();
        if (serializeRest) {
          write("<rest:item");
          if (metaData) {
            metadataPrefix = prefixBytes(0);
            if (!serializeRestSequence) {
              write(" xmlns:rest=\"https://sirix.io/rest\"");
            }
          }
          if (metaData && rtx.moveTo(startNodeKey) && rtx.getKind() != NodeKind.ELEMENT
              && rtx.getKind() != NodeKind.XML_DOCUMENT) {
            writeRevisions(rtx);
          }
        } else {
          write("<sdb:sirix-item");
        }

        if (length > 1 || emitXQueryResultSequence) {
          if (serializeRest) {
            write(" rest:revision=\"");
          } else {
            write(" sdb:revision=\"");
          }
          write(Integer.toString(rtx.getRevisionNumber()));
          write("\"");

          if (serializeTimestamp) {
            if (serializeRest) {
              write(" rest:revisionTimestamp=\"");
            } else {
              write(" sdb:revisionTimestamp=\"");
            }

            write(DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC).format(rtx.getRevisionTimestamp()));
            write("\"");
          }

          write(">");
        } else {
          write(">");
        }

        if (documentHasChildren)
          stack.push(Constants.NULL_ID_LONG);

        if (indent) {
          out.write(CharsForSerializing.NEWLINE.getBytes());
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  protected void emitRevisionEndNode(final XmlNodeReadOnlyTrx rtx) {
    try {
      final int length = (revisions.length == 1 && revisions[0] < 0)
          ? session.getMostRecentRevisionNumber()
          : revisions.length;

      if (serializeRest || length > 1) {
        if (rtx.moveToDocumentRoot() && rtx.hasFirstChild())
          stack.popLong();
        indent();
        if (serializeRest) {
          write("</rest:item>");
        } else {
          write("</sdb:sirix-item>");
        }
      }

      if (indent) {
        out.write(CharsForSerializing.NEWLINE.getBytes());
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  protected void setTrxForVisitor(XmlNodeReadOnlyTrx rtx) {
    castVisitor().setTrx(rtx);
  }

  @Override
  protected boolean areSiblingNodesGoingToBeSkipped(XmlNodeReadOnlyTrx rtx) {
    return false;
  }

  @Override
  protected boolean isSubtreeGoingToBeVisited(final XmlNodeReadOnlyTrx rtx) {
    return visitor == null || currentLevel() + 1 < maxLevel();
  }

  private long maxLevel() {
    return castVisitor().getMaxLevel();
  }

  private XmlMaxLevelVisitor castVisitor() {
    return (XmlMaxLevelVisitor) visitor;
  }

  private long currentLevel() {
    return castVisitor().getCurrentLevel();
  }

  /** Whether white space may be added at the current place. */
  private boolean isIndenting() {
    return indent && mixedElementKey == NO_MIXED_ELEMENT;
  }

  private void newline() throws IOException {
    if (isIndenting()) {
      out.write(CharsForSerializing.NEWLINE.getBytes());
    }
  }

  /**
   * Whether the element the cursor stands on has a text among its children. The walk ends at the
   * first one. The cursor stays where it is.
   */
  private static boolean hasTextChild(final XmlNodeReadOnlyTrx rtx) {
    final long key = rtx.getNodeKey();
    boolean text = false;
    for (boolean found = rtx.moveToFirstChild(); found && !text; found = rtx.moveToRightSibling()) {
      text = rtx.getKind() == NodeKind.TEXT;
    }
    rtx.moveTo(key);
    return text;
  }

  /**
   * Indentation of output.
   *
   * @throws IOException if can't indent output
   */
  private void indent() throws IOException {
    if (isIndenting()) {
      final int indentSpaces = withInitialIndent
          ? (stack.size() + 1) * this.indentSpaces
          : stack.size() * this.indentSpaces;
      for (int i = 0; i < indentSpaces; i++) {
        out.write(" ".getBytes(Constants.DEFAULT_ENCODING));
      }
    }
  }

  /**
   * Write characters of string.
   *
   * @param value value to write
   * @throws IOException if can't write to string
   * @throws UnsupportedEncodingException if unsupport encoding
   */
  private void write(final String value) throws UnsupportedEncodingException, IOException {
    out.write(value.getBytes(Constants.DEFAULT_ENCODING));
  }

  /**
   * Main method.
   *
   * @param args args[0] specifies the input-TT file/folder; args[1] specifies the output XML file.
   * @throws Exception any exception
   */
  public static void main(final String... args) throws Exception {
    if (args.length < 2 || args.length > 3) {
      throw new IllegalArgumentException("Usage: XMLSerializer input-TT output.xml");
    }

    LOGWRAPPER.info("Serializing '" + args[0] + "' to '" + args[1] + "' ... ");
    final long time = System.nanoTime();
    final Path target = Paths.get(args[1]);
    SirixFiles.recursiveRemove(target);
    Files.createDirectories(target.getParent());
    Files.createFile(target);
    Files.deleteIfExists(target);

    final Path databaseFile = Paths.get(args[0]);
    final DatabaseConfiguration config = new DatabaseConfiguration(databaseFile);
    Databases.createXmlDatabase(config);
    try (final var db = Databases.openXmlDatabase(databaseFile)) {
      db.createResource(ResourceConfiguration.newBuilder("shredded").build());

      try (final XmlResourceSession resMgr = db.beginResourceSession("shredded");
          final FileOutputStream outputStream = new FileOutputStream(target.toFile())) {
        final XmlSerializer serializer = XmlSerializer.newBuilder(resMgr, outputStream).emitXMLDeclaration().build();
        serializer.call();
      }
    }

    LOGWRAPPER.info(" done [" + (System.nanoTime() - time) / 1_000_000 + "ms].");
  }

  /**
   * Constructor, setting the necessary stuff.
   *
   * @param resMgr Sirix {@link ResourceSession}
   * @param stream {@link OutputStream} to write to
   * @param revisions revisions to serialize
   */
  public static XmlSerializerBuilder newBuilder(final XmlResourceSession resMgr, final OutputStream stream,
      final int... revisions) {
    return new XmlSerializerBuilder(resMgr, stream, revisions);
  }

  /**
   * Constructor.
   *
   * @param resMgr Sirix {@link ResourceSession}
   * @param nodeKey root node key of subtree to shredder
   * @param stream {@link OutputStream} to write to
   * @param properties {@link XmlSerializerProperties} to use
   * @param revisions revisions to serialize
   */
  public static XmlSerializerBuilder newBuilder(final XmlResourceSession resMgr, final long nodeKey,
      final OutputStream stream, final XmlSerializerProperties properties, final int... revisions) {
    return new XmlSerializerBuilder(resMgr, nodeKey, stream, properties, revisions);
  }

  /**
   * XMLSerializerBuilder to setup the XMLSerializer.
   */
  public static final class XmlSerializerBuilder {
    public boolean restSequence;

    /**
     * Intermediate boolean for indendation, not necessary.
     */
    private boolean indent;

    /**
     * Intermediate boolean for rest serialization, not necessary.
     */
    private boolean rest;

    /**
     * Intermediate boolean for XML-Decl serialization, not necessary.
     */
    private boolean declaration;

    /**
     * Intermediate boolean for ids, not necessary.
     */
    private boolean id;

    /**
     * Intermediate number of spaces to indent, not necessary.
     */
    private int indentSpaces = 2;

    /** Stream to pipe to. */
    private final OutputStream stream;

    /** Resource session to use. */
    private final XmlResourceSession session;

    /** Further revisions to serialize. */
    private int[] versions;

    /** Revision to serialize. */
    private int version;

    /** Node key of subtree to shredder. */
    private long nodeKey;

    private boolean initialIndent;

    private boolean emitXQueryResultSequence;

    private boolean serializeTimestamp;

    private boolean metaData;

    private long maxLevel;

    /**
     * Constructor, setting the necessary stuff.
     *
     * @param resourceSession Sirix {@link ResourceSession}
     * @param stream {@link OutputStream} to write to
     * @param revisions revisions to serialize
     */
    public XmlSerializerBuilder(final XmlResourceSession resourceSession, final OutputStream stream,
        final int... revisions) {
      maxLevel = -1;
      nodeKey = 0;
      this.session = requireNonNull(resourceSession);
      this.stream = requireNonNull(stream);
      if (revisions == null || revisions.length == 0) {
        version = this.session.getMostRecentRevisionNumber();
      } else {
        version = revisions[0];
        versions = new int[revisions.length - 1];
        System.arraycopy(revisions, 1, versions, 0, revisions.length - 1);
      }
    }

    /**
     * Constructor.
     *
     * @param resourceSession Sirix {@link ResourceSession}
     * @param nodeKey root node key of subtree to shredder
     * @param stream {@link OutputStream} to write to
     * @param properties {@link XmlSerializerProperties} to use
     * @param revisions revisions to serialize
     */
    public XmlSerializerBuilder(final XmlResourceSession resourceSession, final long nodeKey, final OutputStream stream,
        final XmlSerializerProperties properties, final int... revisions) {
      checkArgument(nodeKey >= 0, "nodeKey must be >= 0!");
      maxLevel = -1;
      this.session = requireNonNull(resourceSession);
      this.nodeKey = nodeKey;
      this.stream = requireNonNull(stream);
      if (revisions == null || revisions.length == 0) {
        version = this.session.getMostRecentRevisionNumber();
      } else {
        version = revisions[0];
        versions = new int[revisions.length - 1];
        System.arraycopy(revisions, 1, versions, 0, revisions.length - 1);
      }
      final ConcurrentMap<?, ?> map = requireNonNull(properties.getProps());
      indent = requireNonNull((Boolean) map.get(S_INDENT[0]));
      rest = requireNonNull((Boolean) map.get(S_REST[0]));
      id = requireNonNull((Boolean) map.get(S_ID[0]));
      indentSpaces = requireNonNull((Integer) map.get(S_INDENT_SPACES[0]));
      declaration = requireNonNull((Boolean) map.get(S_XMLDECL[0]));
    }

    /**
     * Specify the start node key.
     *
     * @param nodeKey node key to start serialization from (the root of the subtree to serialize)
     * @return this XMLSerializerBuilder reference
     */
    public XmlSerializerBuilder startNodeKey(final long nodeKey) {
      this.nodeKey = nodeKey;
      return this;
    }

    /**
     * Sets an initial indentation.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder withInitialIndent() {
      initialIndent = true;
      return this;
    }

    /**
     * Sets if the serialization is used for XQuery result sets.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder isXQueryResultSequence() {
      emitXQueryResultSequence = true;
      return this;
    }

    /**
     * Sets if the serialization of timestamps of the revision(s) is used or not.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder serializeTimestamp(boolean serializeTimestamp) {
      this.serializeTimestamp = serializeTimestamp;
      return this;
    }

    /**
     * Pretty prints the output.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder prettyPrint() {
      indent = true;
      return this;
    }

    /**
     * Emit RESTful output.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder emitRESTful() {
      rest = true;
      return this;
    }

    /**
     * Emit a rest-sequence start-tag/end-tag in startDocument()/endDocument() method.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder emitRESTSequence() {
      restSequence = true;
      return this;
    }

    /**
     * Emit an XML declaration.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder emitXMLDeclaration() {
      declaration = true;
      return this;
    }

    /**
     * Emit the unique nodeKeys / IDs of element-nodes.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder emitIDs() {
      id = true;
      return this;
    }

    /**
     * Emit full node metadata. Namespace and collision rules are defined by REST-222 in
     * {@code spec/REST-api.md}.
     *
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder emitMetaData() {
      metaData = true;
      return this;
    }

    /**
     * The maximum level.
     *
     * @param maxLevel the maximum level
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder maxLevel(final long maxLevel) {
      this.maxLevel = maxLevel;
      return this;
    }

    /**
     * The versions to serialize.
     *
     * @param revisions the versions to serialize
     * @return this {@link XmlSerializerBuilder} instance
     */
    public XmlSerializerBuilder revisions(final int[] revisions) {
      requireNonNull(revisions);

      version = revisions[0];

      versions = new int[revisions.length - 1];
      System.arraycopy(revisions, 1, versions, 0, revisions.length - 1);

      return this;
    }

    /**
     * Building new {@link Serializer} instance.
     *
     * @return a new {@link Serializer} instance
     */
    public XmlSerializer build() {
      return new XmlSerializer(session, nodeKey, this, initialIndent, version, versions);
    }
  }
}
