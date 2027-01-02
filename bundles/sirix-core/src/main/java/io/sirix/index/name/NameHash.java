package io.sirix.index.name;

import io.sirix.api.StorageEngineReader;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import net.openhft.hashing.LongHashFunction;

/**
 * What the name of a record adds to its own hash (TXN-909 clause 7).
 *
 * <p>
 * A record stores the keys of its name, and a key can belong to another name in another revision
 * (FMT-503), so the hash covers the text. The part is added to the hash of the record's fields: a
 * change that keeps the name has the same part before and after, and never reads the name.
 */
public final class NameHash {

  private static final LongHashFunction TEXT_HASH = LongHashFunction.xx3();

  /** The key of a part that a name does not have. */
  private static final int NO_NAME_KEY = -1;

  private static final int PREFIX_ROTATION = 21;
  private static final int URI_ROTATION = 42;

  /** How many places {@link #place} tells apart. */
  public static final int PLACES = 32;

  private NameHash() {
    throw new AssertionError("no instances");
  }

  /**
   * The hash of one text of a name.
   *
   * @param utf8 the bytes of the text
   * @return its XXH3-64
   */
  static long ofText(final byte[] utf8) {
    return TEXT_HASH.hashBytes(utf8);
  }

  /**
   * The name part of a named record. It allocates nothing.
   *
   * @param reader the reader of the record's revision
   * @param node the record; each of its names has an entry in the dictionary
   * @return the part
   */
  public static long part(final StorageEngineReader reader, final ImmutableNameNode node) {
    return part(reader, node, node.getKind());
  }

  /**
   * {@link #part(StorageEngineReader, ImmutableNameNode)} for a caller that knows the kind.
   *
   * @param reader the reader of the record's revision
   * @param node the record; each of its names has an entry in the dictionary
   * @param kind the kind of the record
   * @return the part
   */
  public static long part(final StorageEngineReader reader, final ImmutableNameNode node, final NodeKind kind) {
    if (kind.isFusedAnyNamed()) {
      // A JSON member has neither a prefix nor a namespace.
      return mix(node.getNodeKey(), reader.getNameHash(node.getLocalNameKey(), kind));
    }
    final long words = textHash(reader, node.getLocalNameKey(), kind)
        + Long.rotateLeft(textHash(reader, node.getPrefixKey(), kind), PREFIX_ROTATION)
        + Long.rotateLeft(textHash(reader, node.getURIKey(), NodeKind.NAMESPACE), URI_ROTATION);
    return mix(node.getNodeKey(), words);
  }

  /**
   * What the name of a record adds to its own hash, if it has one.
   *
   * @param reader the reader of the record's revision
   * @param record any record of a document
   * @return the name part, or 0 for a record without a name
   */
  public static long partOf(final StorageEngineReader reader, final DataRecord record) {
    return record instanceof ImmutableNameNode named
        ? part(reader, named)
        : 0L;
  }

  /**
   * The place of a name key in a small table that remembers something of names. Keys are hash codes
   * of strings, whose low bits are those of the last letter, so they are spread over the places
   * first.
   *
   * @param nameKey the key
   * @return a place from 0 to {@link #PLACES} - 1
   */
  public static int place(final int nameKey) {
    return nameKey * 0x9E3779B9 >>> 27;
  }

  private static long textHash(final StorageEngineReader reader, final int key, final NodeKind kind) {
    return key == NO_NAME_KEY
        ? 0L
        : reader.getNameHash(key, kind);
  }

  private static long mix(final long nodeKey, final long words) {
    long mixed = words ^ nodeKey * 0x9E3779B97F4A7C15L;
    mixed = (mixed ^ mixed >>> 30) * 0xBF58476D1CE4E5B9L;
    mixed = (mixed ^ mixed >>> 27) * 0x94D049BB133111EBL;
    return mixed ^ mixed >>> 31;
  }
}
