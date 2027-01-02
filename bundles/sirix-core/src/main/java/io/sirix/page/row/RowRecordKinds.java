/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.NodeKind;

/**
 * What each record kind of a row has (FMT-261), one bit per field. This is all that tells a kind of JSON from one of XML:
 * whoever reads or writes a record asks for its fields and not for its kind.
 */
final class RowRecordKinds {

  static final int REMOVED = NodeKind.DELETE.getId();
  static final int DOCUMENT_ROOT = NodeKind.JSON_DOCUMENT.getId();
  static final int OBJECT = NodeKind.OBJECT.getId();
  static final int NAMED_ARRAY = NodeKind.OBJECT_NAMED_ARRAY.getId();
  static final int ELEMENT = NodeKind.ELEMENT.getId();

  /** The kind can stand in a row. */
  static final int KNOWN = 1;
  /** Parent, right and left sibling. */
  static final int SIBLINGS = 1 << 1;
  /** First and last child, child count and descendant count. */
  static final int CONTAINER = 1 << 2;
  static final int NAME = 1 << 3;
  static final int PATH = 1 << 4;
  static final int BOOLEAN = 1 << 5;
  static final int NUMBER = 1 << 6;
  static final int TEXT = 1 << 7;
  /** A value that is no field of an object: rule 6 of FMT-261 divides long runs of them. */
  static final int PLAIN = 1 << 8;
  /** The record is always the first one of its row: rule 2 of FMT-261. */
  static final int STARTS_ROW = 1 << 9;

  /** A parent and no siblings: an attribute, a namespace. */
  static final int PARENT_ONLY = 1 << 10;
  /** The name has a prefix and a URI, and the path node key stands in front of it in the slotted form. */
  static final int QUALIFIED = 1 << 11;
  /** The largest number of a kind that has {@link #QUALIFIED}. */
  private static final int LAST_QUALIFIED = NodeKind.NAMESPACE.getId();
  /** The keys of the namespaces and attributes: an element, to which rule 8 of FMT-261 applies. */
  static final int KEYS = 1 << 12;
  /** The slotted form has the fields of a container, all of them empty: a processing instruction. */
  static final int NO_CHILDREN = 1 << 13;
  /** The slotted form has a hash behind everything else: a namespace. */
  static final int HASH_LAST = 1 << 14;
  /** A text of XML, whose column is that of the path of its parent. */
  static final int PATH_OF_PARENT = 1 << 15;

  static final int VALUE = BOOLEAN | NUMBER | TEXT;
  /** The slotted form has a hash of the record, and a row page has one behind flag 0x20. */
  static final int HASH = CONTAINER | HASH_LAST;
  /** What a shape has of a kind of XML and of no kind of JSON, which answers all of that with one look. */
  static final int ONLY_XML = PARENT_ONLY | QUALIFIED | PATH_OF_PARENT;

  private static final int BOOLEAN_CLASSES = 1 << ValueClass.BOOLEAN;
  private static final int NUMBER_CLASSES = 1 << ValueClass.INTEGER | 1 << ValueClass.LONG
      | 1 << ValueClass.NUMBER_BYTES | 1 << ValueClass.DOUBLE | 1 << ValueClass.OVERFLOW_NUMBER;
  private static final int TEXT_CLASSES = 1 << ValueClass.TEXT | 1 << ValueClass.DATE | 1 << ValueClass.TIME_T
      | 1 << ValueClass.TIME_SPACE | 1 << ValueClass.TIME_Z | 1 << ValueClass.TIME_MILLIS
      | 1 << ValueClass.OVERFLOW_TEXT;

  private static final int[] FIELDS = new int[256];

  static {
    final int leaf = KNOWN | SIBLINGS;
    FIELDS[REMOVED] = KNOWN;
    FIELDS[DOCUMENT_ROOT] = KNOWN | CONTAINER | STARTS_ROW;
    FIELDS[OBJECT] = leaf | CONTAINER | STARTS_ROW;
    FIELDS[NodeKind.ARRAY.getId()] = leaf | CONTAINER | PATH;
    FIELDS[NodeKind.STRING_VALUE.getId()] = leaf | TEXT | PLAIN;
    FIELDS[NodeKind.NUMBER_VALUE.getId()] = leaf | NUMBER | PLAIN;
    FIELDS[NodeKind.BOOLEAN_VALUE.getId()] = leaf | BOOLEAN | PLAIN;
    FIELDS[NodeKind.NULL_VALUE.getId()] = leaf | PLAIN;
    final int field = leaf | NAME | PATH;
    FIELDS[NodeKind.OBJECT_NAMED_BOOLEAN.getId()] = field | BOOLEAN;
    FIELDS[NodeKind.OBJECT_NAMED_NUMBER.getId()] = field | NUMBER;
    FIELDS[NodeKind.OBJECT_NAMED_STRING.getId()] = field | TEXT;
    FIELDS[NodeKind.OBJECT_NAMED_NULL.getId()] = field;
    FIELDS[NodeKind.OBJECT_NAMED_OBJECT.getId()] = field | CONTAINER;
    FIELDS[NodeKind.OBJECT_NAMED_ARRAY.getId()] = field | CONTAINER;
    FIELDS[NodeKind.XML_DOCUMENT.getId()] = KNOWN | CONTAINER | STARTS_ROW;
    FIELDS[ELEMENT] = field | CONTAINER | QUALIFIED | KEYS;
    FIELDS[NodeKind.ATTRIBUTE.getId()] = KNOWN | PARENT_ONLY | NAME | PATH | QUALIFIED | TEXT;
    FIELDS[NodeKind.NAMESPACE.getId()] = KNOWN | PARENT_ONLY | NAME | PATH | QUALIFIED | HASH_LAST;
    FIELDS[NodeKind.TEXT.getId()] = leaf | TEXT | PATH_OF_PARENT;
    FIELDS[NodeKind.COMMENT.getId()] = leaf | TEXT | PATH_OF_PARENT;
    FIELDS[NodeKind.PROCESSING_INSTRUCTION.getId()] = field | QUALIFIED | NO_CHILDREN | TEXT;
  }

  private static final byte[] FIELD_COUNTS = new byte[256];

  static {
    for (int kind = 0; kind < FIELDS.length; kind++) {
      final int fields = FIELDS[kind];
      if (fields != 0 && kind != REMOVED) {
        // Two revisions, and what the bits add; a container also has a hash. Without children there are two links and two counts.
        FIELD_COUNTS[kind] = (byte) (2 + 3 * bit(fields, SIBLINGS) + 5 * bit(fields, CONTAINER) + bit(fields, NAME)
            + bit(fields, PATH) + bit(fields, VALUE) + bit(fields, PARENT_ONLY) + 2 * bit(fields, QUALIFIED)
            + bit(fields, KEYS) + 4 * bit(fields, NO_CHILDREN) + bit(fields, HASH_LAST));
      }
    }
  }

  private static final byte[] VARINTS_IN_SHAPE = new byte[256];

  static {
    for (int kind = 0; kind < FIELDS.length; kind++) {
      final int fields = FIELDS[kind];
      // A value class takes one byte, as a small varint does.
      VARINTS_IN_SHAPE[kind] = (byte) (fields == 0
          ? -1
          : 3 * bit(fields, SIBLINGS) + 4 * bit(fields, CONTAINER) + bit(fields, NAME) + bit(fields, PATH)
              + bit(fields, VALUE) + bit(fields, PARENT_ONLY) + 2 * bit(fields, QUALIFIED));
    }
  }

  private static final byte[] LINKS_OF_ROOT = new byte[256];

  static {
    for (int kind = 0; kind < FIELDS.length; kind++) {
      LINKS_OF_ROOT[kind] = (byte) (3 * bit(FIELDS[kind], SIBLINGS) + bit(FIELDS[kind], PARENT_ONLY));
    }
  }

  private static int bit(final int fields, final int field) {
    return (fields & field) != 0
        ? 1
        : 0;
  }

  private RowRecordKinds() {}

  /** The bits of a kind, 0 for one that no row holds. */
  static int fields(final int kind) {
    return FIELDS[kind];
  }

  static boolean has(final int kind, final int field) {
    return (FIELDS[kind] & field) != 0;
  }

  /** Whether the kind has {@link #QUALIFIED}. One comparison for a kind of JSON, all of which have larger numbers. */
  static boolean isQualified(final int kind) {
    return kind <= LAST_QUALIFIED && has(kind, QUALIFIED);
  }

  /** The fields of a record image of the kind, 0 for a removed marker, which has one byte. */
  static int fieldCount(final int kind) {
    return FIELD_COUNTS[kind];
  }

  /**
   * How many varints a record of the kind has behind its kind in a stored shape (FMT-266), if it is not the first of the shape, its value class
   * counted as one; -1 for a kind that no row holds. An element has the numbers of its namespaces and attributes and their keys besides.
   */
  static int varintsInShape(final int kind) {
    return VARINTS_IN_SHAPE[kind];
  }

  /** How many links the first record of a shape has in the lanes of its page and not in the shape. */
  static int linksOfRoot(final int kind) {
    return LINKS_OF_ROOT[kind];
  }

  /** Whether a record of the kind, which has a value, can have one of the class, which is a known one. */
  static boolean allows(final int kind, final int valueClass) {
    final int fields = FIELDS[kind];
    final int classes = (fields & BOOLEAN) != 0
        ? BOOLEAN_CLASSES
        : (fields & NUMBER) != 0
            ? NUMBER_CLASSES
            : TEXT_CLASSES;
    return (classes >>> valueClass & 1) != 0;
  }
}
