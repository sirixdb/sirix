package io.sirix.diff.algorithm.fmse;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Reads XML nodes for a {@link TreeSnapshot}. The order of attributes and namespaces does not
 * count.
 */
final class XmlNodeContent implements NodeContent {

  private final XmlNodeReadOnlyTrx rtx;

  private final @Nullable QNm idName;

  /** Hashes of names, by the keys the resource stores for them: few names are read as strings. */
  private final Long2LongOpenHashMap names = new Long2LongOpenHashMap();

  private long label;

  private long content;

  private int letters;

  private long id;

  XmlNodeContent(final XmlNodeReadOnlyTrx rtx, final @Nullable QNm idName) {
    this.rtx = requireNonNull(rtx);
    this.idName = idName;
  }

  @Override
  public void read() {
    final NodeKind kind = rtx.getKind();
    content = 0;
    letters = 0;
    id = 0;
    long name = 0;
    switch (kind) {
      case ELEMENT -> {
        name = name(kind);
        readElement();
      }
      case PROCESSING_INSTRUCTION -> {
        name = name(kind);
        addValue(0);
      }
      case TEXT, COMMENT -> addValue(0);
      // $CASES-OMITTED$
      default -> {
        // The document node has no content of its own.
      }
    }
    label = WordHashes.mix(name) << 8 | kind.getId() & 0xFF;
  }

  private void readElement() {
    final long element = rtx.getNodeKey();
    for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
      rtx.moveToNamespace(i);
      content ^= WordHashes.mix(name(NodeKind.NAMESPACE));
      rtx.moveTo(element);
    }
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      final long value = addValue(name(NodeKind.ATTRIBUTE));
      if (idName != null && rtx.getName().equals(idName)) {
        id = value | 1;
      }
      rtx.moveTo(element);
    }
  }

  private long addValue(final long name) {
    final String value = rtx.getValue();
    final long hash = WordHashes.hash(value);
    // Their order is no part of a document, and no two of one element have the same name.
    content ^= WordHashes.mix(name ^ hash);
    letters = Math.min(WordHashes.MAX_LETTERS, letters + WordHashes.letters(value));
    return hash;
  }

  private long name(final NodeKind kind) {
    final long key = WordHashes.mix(WordHashes.mix((long) rtx.getLocalNameKey() << 32 | rtx.getURIKey() & 0xFFFFFFFFL)
        ^ ((long) rtx.getPrefixKey() << 8 | kind.getId() & 0xFF));
    long hash = names.get(key);
    if (hash == 0) {
      final QNm name = rtx.getName();
      hash = WordHashes.hash(name.getPrefix() + ' ' + name.getNamespaceURI() + ' ' + name.getLocalName()) | 1;
      names.put(key, hash);
    }
    return hash;
  }

  @Override
  public long label() {
    return label;
  }

  @Override
  public long content() {
    return content;
  }

  @Override
  public int letters() {
    return letters;
  }

  @Override
  public long id() {
    return id;
  }

  @Override
  public void words(final long key, final IntArrayList words) {
    rtx.moveTo(key);
    if (rtx.getKind() != NodeKind.ELEMENT) {
      WordHashes.words(rtx.getValue(), words);
      return;
    }
    for (int i = rtx.getAttributeCount() - 1; i >= 0; i--) {
      rtx.moveToAttribute(i);
      WordHashes.words(rtx.getValue(), words);
      rtx.moveTo(key);
    }
  }
}
