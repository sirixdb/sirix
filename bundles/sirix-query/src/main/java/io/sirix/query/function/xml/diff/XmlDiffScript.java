/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.diff.DiffObserver;
import io.sirix.diff.DiffTuple;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Writes the XQuery update script that turns one revision of an XML resource into another
 * (QRY-901).
 *
 * <p>
 * Every operation addresses a node of the old revision, because that is the document the script
 * runs on. A node <em>stays</em> when both revisions hold it under the same parent and in the same
 * order among the nodes that stay. Inserted siblings that stand next to each other are written as
 * one insertion, whose position is given by a neighbour that stays, or by the parent when there is
 * none to the left. All operations of a script are applied together, in the phases of the XQuery
 * Update Facility: attribute insertions, new values and new names first, then insertions,
 * replacements and deletions. A neighbour that is itself replaced is therefore still a valid
 * position.
 */
final class XmlDiffScript implements DiffObserver {

  private static final long NONE = Fixed.NULL_NODE_KEY.getStandardProperty();

  private static final String NEW_LINE = System.lineSeparator();

  private final List<DiffTuple> diffs = new ArrayList<>();

  /** Structural nodes and attributes the old revision does not hold at their place. */
  private final LongOpenHashSet inserted = new LongOpenHashSet();

  /** Structural nodes and attributes the new revision does not hold at their place. */
  private final LongOpenHashSet removed = new LongOpenHashSet();

  /** Node of the new revision to the node of the old revision it takes the place of. */
  private final Long2LongOpenHashMap replaced = new Long2LongOpenHashMap();

  /** Elements that stay but are written anew, because no update expression can change them. */
  private final LongOpenHashSet rewritten = new LongOpenHashSet();

  /** Elements that stay and whose attributes, or that as a whole, have been written. */
  private final LongOpenHashSet written = new LongOpenHashSet();

  private final List<String> operations = new ArrayList<>();

  private final XmlNodeReadOnlyTrx oldRtx;

  private final XmlNodeReadOnlyTrx newRtx;

  private XmlDiffScript(final XmlNodeReadOnlyTrx oldRtx, final XmlNodeReadOnlyTrx newRtx) {
    this.oldRtx = oldRtx;
    this.newRtx = newRtx;
  }

  /**
   * Writes the script from {@code oldRevision} to {@code newRevision}. The session stays open and
   * holds no transaction of this call afterwards.
   *
   * @return the script; {@code null} when the revisions do not differ
   */
  static @Nullable String write(final XmlResourceSession session, final String database, final String resource,
      final int oldRevision, final int newRevision) {
    try (final XmlNodeReadOnlyTrx oldRtx = session.beginNodeReadOnlyTrx(oldRevision);
        final XmlNodeReadOnlyTrx newRtx = session.beginNodeReadOnlyTrx(newRevision)) {
      final XmlDiffScript script = new XmlDiffScript(oldRtx, newRtx);
      // The diff compares every node by itself when the resource stores no hashes.
      DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<>(session, newRevision, oldRevision, DiffOptimized.HASHED,
          Set.of(script)).skipSubtrees(true));
      script.writeOperations();
      if (script.operations.isEmpty()) {
        return null;
      }
      return "let $doc := " + XMLFun.XML_PREFIX + ":doc(" + singleQuoted(database) + "," + singleQuoted(resource) + ", "
          + oldRevision + ")" + NEW_LINE + "return (" + NEW_LINE + String.join("," + NEW_LINE, script.operations)
          + NEW_LINE + ")" + NEW_LINE;
    }
  }

  @Override
  public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
      final DiffDepth depth) {
    switch (diffType) {
      case INSERTED -> inserted.add(newNodeKey);
      case DELETED -> removed.add(oldNodeKey);
      case REPLACEDNEW -> replaced.put(newNodeKey, oldNodeKey);
      case UPDATED -> {
        // Nothing to look up later.
      }
      default -> {
        // Equal nodes need no operation, and REPLACEDOLD is reported together with REPLACEDNEW.
        return;
      }
    }
    diffs.add(new DiffTuple(diffType, newNodeKey, oldNodeKey, depth));
  }

  @Override
  public void diffDone() {
    // The diff is invoked synchronously.
  }

  private void writeOperations() {
    replaceRootElement();
    for (final DiffTuple diff : diffs) {
      final long element = changedNamespaceOwner(diff);
      if (element != NONE) {
        rewritten.add(element);
      }
    }
    for (final DiffTuple diff : diffs) {
      switch (diff.getDiff()) {
        case INSERTED -> writeInserted(diff.getNewNodeKey());
        case DELETED -> writeDeleted(diff.getOldNodeKey());
        case REPLACEDNEW -> writeReplaced(diff.getNewNodeKey(), diff.getOldNodeKey());
        case UPDATED -> writeUpdated(diff.getNewNodeKey());
        default -> throw new AssertionError(diff.getDiff());
      }
    }
  }

  /**
   * Turns the differences beside the document node into the replacement of the root element, if both
   * revisions have one and it does not stay. Insertions are applied before deletions, so a script
   * that inserts the new root element and deletes the old one would ask for two at a time. The new
   * one takes the place of the old one; a neighbour stays only where it is on the same side of both.
   */
  private void replaceRootElement() {
    final long newRoot = rootElement(newRtx);
    final long oldRoot = rootElement(oldRtx);
    if (newRoot == NONE || oldRoot == NONE
        || newRoot == oldRoot && !inserted.contains(newRoot) && !removed.contains(oldRoot)) {
      return;
    }
    final LongArrayList newNodes = documentChildren(newRtx);
    final LongArrayList oldNodes = documentChildren(oldRtx);
    final Long2IntOpenHashMap oldPositions = new Long2IntOpenHashMap(oldNodes.size());
    oldPositions.defaultReturnValue(-1);
    for (int i = 0; i < oldNodes.size(); i++) {
      oldPositions.put(oldNodes.getLong(i), i);
    }
    final LongOpenHashSet newNodeKeys = new LongOpenHashSet(newNodes);
    final LongOpenHashSet moving = new LongOpenHashSet(replaced.values());
    final int newPlace = newNodes.indexOf(newRoot);
    final int oldPlace = oldPositions.get(oldRoot);
    diffs.removeIf(diff -> switch (diff.getDiff()) {
      case INSERTED, REPLACEDNEW -> newNodeKeys.contains(diff.getNewNodeKey());
      case DELETED -> oldPositions.containsKey(diff.getOldNodeKey());
      default -> false;
    });

    final LongOpenHashSet staying = new LongOpenHashSet();
    for (int i = 0; i < newNodes.size(); i++) {
      final long node = newNodes.getLong(i);
      final int place = oldPositions.get(node);
      final boolean stays = i != newPlace && place >= 0
          && Integer.signum(i - newPlace) == Integer.signum(place - oldPlace) && !inserted.contains(node)
          && !removed.contains(node) && !replaced.containsKey(node) && !moving.contains(node);
      if (stays) {
        staying.add(node);
      } else if (i != newPlace) {
        inserted.add(node);
        diffs.add(new DiffTuple(DiffType.INSERTED, node, oldRoot, null));
      }
    }
    for (int i = 0; i < oldNodes.size(); i++) {
      final long node = oldNodes.getLong(i);
      if (i != oldPlace && !staying.contains(node)) {
        removed.add(node);
        diffs.add(new DiffTuple(DiffType.DELETED, newRoot, node, null));
      }
    }
    inserted.remove(newRoot);
    removed.remove(oldRoot);
    replaced.put(newRoot, oldRoot);
    diffs.add(new DiffTuple(DiffType.REPLACEDNEW, newRoot, oldRoot, null));
    // The replacement brings the whole element, so nothing inside it is written by itself.
    rewritten.add(newRoot);
    rewritten.add(oldRoot);
    written.add(newRoot);
    written.add(oldRoot);
  }

  private static LongArrayList documentChildren(final XmlNodeReadOnlyTrx rtx) {
    final LongArrayList nodes = new LongArrayList();
    rtx.moveToDocumentRoot();
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
      nodes.add(rtx.getNodeKey());
    }
    return nodes;
  }

  private static long rootElement(final XmlNodeReadOnlyTrx rtx) {
    rtx.moveToDocumentRoot();
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
      if (rtx.isElement()) {
        return rtx.getNodeKey();
      }
    }
    return NONE;
  }

  /**
   * The element that stays and whose own namespace nodes this difference changes. The update facility
   * has no expression for them.
   */
  private long changedNamespaceOwner(final DiffTuple diff) {
    if (diff.getDiff() == DiffType.DELETED) {
      oldRtx.moveTo(diff.getOldNodeKey());
      return oldRtx.isNamespace() && !removed.contains(oldRtx.getParentKey())
          ? oldRtx.getParentKey()
          : NONE;
    }
    newRtx.moveTo(diff.getNewNodeKey());
    return newRtx.isNamespace() && !inserted.contains(newRtx.getParentKey())
        ? newRtx.getParentKey()
        : NONE;
  }

  /** Whether the element at {@code key}, or one around it, is written anew as a whole. */
  private boolean isWrittenAnew(final XmlNodeReadOnlyTrx rtx, final long key) {
    if (rewritten.isEmpty()) {
      return false;
    }
    final long position = rtx.getNodeKey();
    boolean anew = false;
    boolean more = rtx.moveTo(key);
    while (more && !anew) {
      anew = rewritten.contains(rtx.getNodeKey());
      more = rtx.hasParent() && rtx.moveToParent();
    }
    rtx.moveTo(position);
    return anew;
  }

  private void writeInserted(final long newKey) {
    newRtx.moveTo(newKey);
    final long parent = newRtx.getParentKey();
    if (newRtx.isNamespace()) {
      writeAnew(parent);
    } else if (newRtx.isAttribute()) {
      writeAttributes(parent);
    } else if (!isWrittenAnew(newRtx, parent)) {
      writeInsertion(parent);
    }
  }

  /** Writes the run of inserted siblings that begins at the current node of the new revision. */
  private void writeInsertion(final long parent) {
    final long left = newRtx.getLeftSiblingKey();
    if (inserted.contains(left)) {
      // The run has been written from its first node on.
      return;
    }
    final List<String> nodes = new ArrayList<>();
    nodes.add(constructor(newRtx));
    while (newRtx.moveToRightSibling() && inserted.contains(newRtx.getNodeKey())) {
      nodes.add(constructor(newRtx));
    }
    final long right = inserted.contains(newRtx.getNodeKey())
        ? NONE
        : newRtx.getNodeKey();
    final String position;
    if (left == NONE) {
      position = " as first into " + select(parent);
    } else if (right == NONE) {
      position = " after " + select(replaced.getOrDefault(left, left));
    } else {
      position = " before " + select(replaced.getOrDefault(right, right));
    }
    operations.add("  insert nodes " + (nodes.size() == 1
        ? nodes.get(0)
        : "(" + String.join(", ", nodes) + ")") + position);
  }

  private void writeDeleted(final long oldKey) {
    oldRtx.moveTo(oldKey);
    final long parent = oldRtx.getParentKey();
    if (removed.contains(parent)) {
      return;
    }
    if (oldRtx.isNamespace()) {
      writeAnew(parent);
    } else if (oldRtx.isAttribute()) {
      writeAttributes(parent);
    } else if (!isWrittenAnew(oldRtx, parent)) {
      operations.add("  delete nodes " + select(oldKey));
    }
  }

  private void writeReplaced(final long newKey, final long oldKey) {
    newRtx.moveTo(newKey);
    if (!isWrittenAnew(newRtx, newRtx.getParentKey())) {
      operations.add("  replace node " + select(oldKey) + " with " + constructor(newRtx));
    }
  }

  private void writeUpdated(final long key) {
    newRtx.moveTo(key);
    oldRtx.moveTo(key);
    if (newRtx.isNamespace()) {
      writeAnew(newRtx.getParentKey());
    } else if (newRtx.isAttribute()) {
      writeAttributes(newRtx.getParentKey());
    } else if (!isWrittenAnew(newRtx, key)) {
      writeNameAndValue(key);
    }
  }

  /** Writes the new name and the new value of a node, of which both transactions stand on. */
  private void writeNameAndValue(final long key) {
    final QNm name = newRtx.getName();
    if (name != null
        && (!name.equals(oldRtx.getName()) || !Objects.equals(name.getPrefix(), oldRtx.getName().getPrefix()))) {
      operations.add("  rename node " + select(key) + " as " + nameExpression(name));
    }
    if (newRtx.isValueNode() && !Objects.equals(oldRtx.getValue(), newRtx.getValue())) {
      operations.add(newRtx.isComment() && isRefusedAsCommentValue(newRtx.getValue())
          ? "  replace node " + select(key) + " with " + constructor(newRtx)
          : "  replace value of node " + select(key) + " with " + literal(newRtx.getValue()));
    }
  }

  /**
   * Brackit's {@code replace value of node} looks for apostrophes where XQuery forbids hyphens in a
   * comment, and refuses these legal values. A new comment node does not pass that check.
   */
  private static boolean isRefusedAsCommentValue(final String value) {
    return value.contains("''") || value.endsWith("'");
  }

  private void writeAnew(final long element) {
    if (!rewritten.contains(element) || !written.add(element)) {
      return;
    }
    newRtx.moveTo(element);
    if (!isWrittenAnew(newRtx, newRtx.getParentKey())) {
      operations.add("  replace node " + select(element) + " with " + constructor(newRtx));
    }
  }

  /**
   * Writes the attributes of an element that stays. The script identifies them by name, not by node:
   * insertions run before renames and deletions, so an attribute that was removed and set again, or a
   * name that passed from one attribute to another, must become a new value of the attribute that
   * holds the name in the old revision.
   */
  private void writeAttributes(final long element) {
    if (inserted.contains(element) || isWrittenAnew(newRtx, element) || !written.add(element)) {
      return;
    }
    newRtx.moveTo(element);
    oldRtx.moveTo(element);
    final List<Long> newKeys = newRtx.getAttributeKeys();
    final List<Long> oldKeys = oldRtx.getAttributeKeys();
    final LongOpenHashSet matched = new LongOpenHashSet();
    for (final long oldKey : oldKeys) {
      oldRtx.moveTo(element);
      newRtx.moveTo(element);
      oldRtx.moveTo(oldKey);
      if (newRtx.moveToAttributeByName(oldRtx.getName()) || isRenamed(element, oldKey)) {
        matched.add(newRtx.getNodeKey());
        writeNameAndValue(oldKey);
      } else {
        operations.add("  delete nodes " + select(oldKey));
      }
    }
    for (final long newKey : newKeys) {
      if (!matched.contains(newKey)) {
        newRtx.moveTo(newKey);
        operations.add("  insert node " + constructor(newRtx) + " into sdb:select-item($doc," + element + ")");
      }
    }
  }

  /**
   * Moves the new revision to the attribute {@code key} if it holds it under a name the old element
   * did not use.
   */
  private boolean isRenamed(final long element, final long key) {
    if (!newRtx.moveTo(key) || newRtx.getParentKey() != element) {
      return false;
    }
    oldRtx.moveTo(element);
    final boolean nameWasUsed = oldRtx.moveToAttributeByName(newRtx.getName());
    oldRtx.moveTo(key);
    return !nameWasUsed;
  }

  private static String select(final long key) {
    return "sdb:select-item($doc, " + key + ")";
  }

  private static String nameExpression(final QNm name) {
    return name.getNamespaceURI().isEmpty()
        ? literal(name.toString())
        : "QName(" + literal(name.getNamespaceURI()) + ", " + literal(name.toString()) + ")";
  }

  /** The expression that constructs a copy of the current node. */
  private static String constructor(final XmlNodeReadOnlyTrx rtx) {
    return switch (rtx.getKind()) {
      case ELEMENT -> elementConstructor(serialize(rtx));
      case ATTRIBUTE -> "attribute " + (rtx.getName().getNamespaceURI().isEmpty()
          ? rtx.getName().toString()
          : "{ " + nameExpression(rtx.getName()) + " }") + " { " + literal(rtx.getValue()) + " }";
      case COMMENT -> commentConstructor(rtx.getValue());
      case PROCESSING_INSTRUCTION -> instructionConstructor(rtx.getName().toString(), rtx.getValue());
      // $CASES-OMITTED$
      default -> literal(rtx.getValue());
    };
  }

  private static String serialize(final XmlNodeReadOnlyTrx rtx) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(rtx.getResourceSession(), out, rtx.getRevisionNumber())
                 .startNodeKey(rtx.getNodeKey())
                 .build()
                 .call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String commentConstructor(final String value) {
    return isReadUnchanged(value)
        ? "<!--" + value + "-->"
        : "comment { " + literal(value) + " }";
  }

  private static String instructionConstructor(final String target, final String data) {
    return isReadUnchanged(data)
        ? "<?" + target + " " + data + "?>"
        : "processing-instruction " + target + " { " + literal(data) + " }";
  }

  /**
   * Whether a comment or processing instruction with this content is read back as it is. The parser
   * knows no character there that takes two UTF-16 units, and it changes line ends.
   */
  private static boolean isReadUnchanged(final String value) {
    for (int i = 0; i < value.length(); i++) {
      final char current = value.charAt(i);
      if (isChangedLineEnd(current) || Character.isSurrogate(current)) {
        return false;
      }
    }
    return true;
  }

  /** The line ends that the query compiler turns into a line feed, written as a reference or not. */
  private static boolean isChangedLineEnd(final char character) {
    return character == '\r' || character == '\u0085' || character == '\u2028';
  }

  /** An expression for the string {@code value}: a literal, unless the value has such a line end. */
  private static String literal(final String value) {
    final List<String> parts = new ArrayList<>(1);
    int start = 0;
    for (int i = 0; i < value.length(); i++) {
      if (isChangedLineEnd(value.charAt(i))) {
        parts.add(plainLiteral(value.substring(start, i)));
        parts.add("codepoints-to-string(" + (int) value.charAt(i) + ")");
        start = i + 1;
      }
    }
    parts.add(plainLiteral(value.substring(start)));
    return parts.size() == 1
        ? parts.get(0)
        : "concat(" + String.join(", ", parts) + ")";
  }

  /**
   * A string literal. Between double quotes a backslash starts a JSON escape, whose spelling the
   * parser keeps, and only between single quotes does each ampersand need to be a reference (XQuery
   * 3.1 §3.1.1), so a value with one of the two stands between single quotes.
   */
  private static String plainLiteral(final String value) {
    return value.indexOf('\\') < 0 && value.indexOf('&') < 0
        ? '"' + value.replace("\"", "\"\"") + '"'
        : singleQuoted(value);
  }

  private static String singleQuoted(final String value) {
    return "'" + value.replace("&", "&amp;").replace("'", "''") + "'";
  }

  /**
   * Turns serialized XML into a direct element constructor. The two differ in text and attribute
   * values: a constructor evaluates what stands between braces, and it drops text that consists of
   * white space only.
   */
  private static String elementConstructor(final String xml) {
    final StringBuilder constructor = new StringBuilder(xml.length() + 16);
    int position = 0;
    while (position < xml.length()) {
      final int end;
      if (xml.startsWith("<!--", position)) {
        end = xml.indexOf("-->", position) + 3;
        appendNode(constructor, commentConstructor(xml.substring(position + 4, end - 3)));
      } else if (xml.startsWith("<?", position)) {
        end = xml.indexOf("?>", position) + 2;
        final int data = xml.indexOf(' ', position) + 1;
        appendNode(constructor,
            instructionConstructor(xml.substring(position + 2, data - 1), xml.substring(data, end - 2)));
      } else if (xml.charAt(position) == '<') {
        // The serializer writes a '>' in a value as a reference.
        end = xml.indexOf('>', position) + 1;
        appendEscaped(constructor, xml, position, end, false);
      } else {
        end = xml.indexOf('<', position);
        appendEscaped(constructor, xml, position, end, xml.substring(position, end).isBlank());
      }
      position = end;
    }
    return constructor.toString();
  }

  /** Appends a node inside an element; a computed constructor stands between braces there. */
  private static void appendNode(final StringBuilder constructor, final String node) {
    if (node.charAt(0) == '<') {
      constructor.append(node);
    } else {
      constructor.append("{ ").append(node).append(" }");
    }
  }

  /**
   * Appends markup or text with doubled braces. A character the parser would drop or not read is
   * written as a reference: white space if {@code whiteSpaceOnly}, and what takes two UTF-16 units.
   */
  private static void appendEscaped(final StringBuilder constructor, final String xml, final int start, final int end,
      final boolean whiteSpaceOnly) {
    int position = start;
    while (position < end) {
      final int current = xml.codePointAt(position);
      if (whiteSpaceOnly || Character.isSupplementaryCodePoint(current)) {
        constructor.append("&#").append(current).append(';');
      } else {
        constructor.append((char) current);
        if (current == '{' || current == '}') {
          constructor.append((char) current);
        }
      }
      position += Character.charCount(current);
    }
  }
}
