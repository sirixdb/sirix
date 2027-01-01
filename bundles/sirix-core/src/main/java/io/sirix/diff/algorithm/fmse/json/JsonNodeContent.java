package io.sirix.diff.algorithm.fmse.json;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.diff.algorithm.fmse.NodeContent;
import io.sirix.diff.algorithm.fmse.TreeSnapshot;
import io.sirix.diff.algorithm.fmse.WordHashes;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import static java.util.Objects.requireNonNull;

/** Reads JSON nodes for a {@link TreeSnapshot}. */
final class JsonNodeContent implements NodeContent {

  private final JsonNodeReadOnlyTrx rtx;

  /** Hashes of member names, by the keys the resource stores for them. */
  private final Int2LongOpenHashMap names = new Int2LongOpenHashMap();

  private long label;

  private long content;

  private int letters;

  JsonNodeContent(final JsonNodeReadOnlyTrx rtx) {
    this.rtx = requireNonNull(rtx);
  }

  @Override
  public void read() {
    final NodeKind kind = rtx.getKind();
    content = 0;
    letters = 0;
    long name = 0;
    if (kind.isFusedAnyNamed()) {
      final int nameKey = rtx.getNameKey();
      name = names.get(nameKey);
      if (name == 0) {
        name = WordHashes.hash(rtx.getName().getLocalName()) | 1;
        names.put(nameKey, name);
      }
    }
    switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> {
        final String value = rtx.getValue();
        content = WordHashes.hash(value);
        letters = WordHashes.letters(value);
      }
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> content = WordHashes.hash(rtx.getNumberValue().toString());
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> content = WordHashes.hash(Boolean.toString(rtx.getBooleanValue()));
      // $CASES-OMITTED$
      default -> {
        // The document, an object, an array and null have no content of their own.
      }
    }
    label = WordHashes.mix(name) << 8 | kind.getId() & 0xFF;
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
    return 0;
  }

  @Override
  public void words(final long key, final IntArrayList words) {
    rtx.moveTo(key);
    switch (rtx.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> WordHashes.words(rtx.getValue(), words);
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> WordHashes.words(rtx.getNumberValue().toString(), words);
      // $CASES-OMITTED$
      default -> {
        // No text.
      }
    }
  }
}
