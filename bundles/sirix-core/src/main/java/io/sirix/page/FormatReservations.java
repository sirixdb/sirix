/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import java.util.BitSet;

/**
 * The reservations of the 1.0 on-disk format: values that are reserved for a later release and
 * values that are retired. A 1.0 writer never emits either kind, and a 1.0 reader treats each as a
 * value it does not know, naming the reservation where that is a refusal.
 *
 * <p>
 * A reservation keeps a later, additive format change possible without a second format generation.
 * It is not support. Each constant states what it is reserved for and the requirement that owns it;
 * a reserved or retired value must never be given another meaning. Reserved header fields, which
 * hold zero and carry no identifier, are named at their layouts:
 * {@code Superblock#SPARE_BYTES_OFFSET},
 * {@code IOStorage#REVISION_RECORD_TAIL_LOG_RESERVED_WORD_OFFSET} and
 * {@link StoreFeatures#EXTENSION_FEATURE_BITS} (FMT-226). {@code GoldenFormatTest} pins every value
 * of this class, so reusing one fails a test.
 * </p>
 */
public final class FormatReservations {

  /**
   * Codec ID reserved for Zstandard in every page-local codec ID field (FMT-220): the monolith,
   * inline and chunked record-page bodies, region payloads and overflow payloads. No 1.0 codec field
   * assigns it.
   */
  public static final byte RESERVED_CODEC_ID_ZSTD = 5;

  /**
   * Envelope flag of an indirect page ({@link PageKind#INDIRECTPAGE}) reserved to announce a
   * reference form other than the 1.0 form, such as varint and delta encoded references (FMT-221).
   */
  public static final byte RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM = 0x01;

  /**
   * Bit of the {@code incompat} store feature word reserved to mark a store that holds content of
   * access-group encryption (FMT-222). It is reserved in that word only.
   */
  public static final int RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION = 0x00000001;

  /**
   * Shared required page-extension tag reserved for the key generation a page is encrypted under
   * (FMT-223).
   */
  public static final int RESERVED_PAGE_EXTENSION_KEY_GENERATION = 0x81;

  /**
   * Shared required page-extension tag reserved for the access group a page belongs to (FMT-223).
   */
  public static final int RESERVED_PAGE_EXTENSION_ACCESS_GROUP = 0x82;

  /**
   * Shared required page-extension tag reserved to mark a page that carries key IDs per record
   * (FMT-223).
   */
  public static final int RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS = 0x83;

  /**
   * Retired page-kind ID (FMT-224): no 1.0 page kind uses it and no release may assign it.
   */
  public static final byte RETIRED_PAGE_KIND_ID_7 = 7;

  /**
   * Retired page-kind ID (FMT-224): no 1.0 page kind uses it and no release may assign it.
   */
  public static final byte RETIRED_PAGE_KIND_ID_14 = 14;

  /**
   * Retired record-kind ID (FMT-224): no 1.0 record kind uses it and no release may assign it.
   */
  public static final byte RETIRED_NODE_KIND_ID_17 = 17;

  /**
   * Retired record-kind ID (FMT-224): no 1.0 record kind uses it and no release may assign it.
   */
  public static final byte RETIRED_NODE_KIND_ID_18 = 18;

  /**
   * Retired record-kind ID (FMT-224): no 1.0 record kind uses it and no release may assign it.
   */
  public static final byte RETIRED_NODE_KIND_ID_19 = 19;

  /**
   * Retired record-kind ID (FMT-224): no 1.0 record kind uses it and no release may assign it.
   */
  public static final byte RETIRED_NODE_KIND_ID_26 = 26;

  /**
   * Retired record-kind ID (FMT-224): no 1.0 record kind uses it and no release may assign it.
   */
  public static final byte RETIRED_NODE_KIND_ID_55 = 55;

  /**
   * FMT-224: the index-type ID of a tree of changed nodes that nothing filled. Retired; never assign
   * it.
   */
  public static final byte RETIRED_INDEX_TYPE_ID_2 = 2;

  /**
   * FMT-224: the reference slot of a revision root page that held this tree. Retired; never assign
   * it.
   */
  public static final int RETIRED_REVISION_ROOT_SLOT_1 = 1;

  /**
   * Page-kind ID reserved for a redirect page: a page that stands in for one an eraser rewrote
   * (FMT-225).
   */
  public static final byte RESERVED_PAGE_KIND_ID_REDIRECT = 20;

  /** Record-kind ID reserved for the tombstone left where a record was erased (FMT-225). */
  public static final byte RESERVED_NODE_KIND_ID_TOMBSTONE = 46;

  /**
   * Record-kind ID reserved for a protected value: a value kept under a key that can be destroyed
   * (FMT-225).
   */
  public static final byte RESERVED_NODE_KIND_ID_PROTECTED_VALUE = 47;

  /** Index-type ID reserved for the erasure log (FMT-225). */
  public static final byte RESERVED_INDEX_TYPE_ID_ERASURE_LOG = 14;

  /**
   * Reference slot of a revision root page reserved for the root of the erasure log (FMT-225). The
   * slot behind it is that of the shape table (FMT-266).
   */
  public static final int RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG = 13;

  /**
   * Hash form of a page reference reserved for a 32-byte digest (FMT-225). The forms 1.0 reads are
   * {@link SerializationType#HASH_FORM_NONE}, {@link SerializationType#HASH_FORM_CRC32C} for overflow
   * references and {@link SerializationType#HASH_FORM_XXH3_64_OF_HEAD} for reference blocks.
   */
  public static final int RESERVED_HASH_FORM_DIGEST_256 = 2;

  /**
   * Bit of the {@code incompat} store feature word reserved to mark a store that holds redacted pages
   * (FMT-225).
   */
  public static final int RESERVED_INCOMPAT_FEATURE_REDACTIONS = 0x00000002;

  /**
   * Bit of the {@code incompat} store feature word reserved to mark a store that holds protected
   * values (FMT-225).
   */
  public static final int RESERVED_INCOMPAT_FEATURE_PROTECTED_VALUES = 0x00000004;

  /**
   * Bit of the {@code incompat} store feature word reserved to mark a store whose page references
   * carry ledger hashes, the 32-byte digests of {@link #RESERVED_HASH_FORM_DIGEST_256} (FMT-225).
   */
  public static final int RESERVED_INCOMPAT_FEATURE_LEDGER_HASHES = 0x00000008;

  /**
   * Bit of the {@code incompat} store feature word reserved to mark a store that holds redirect pages
   * (FMT-225).
   */
  public static final int RESERVED_INCOMPAT_FEATURE_REDIRECT_PAGES = 0x00000010;

  /**
   * Bit of the {@code readOnlyCompat} store feature word reserved to mark a store whose node hashes
   * are blinded (FMT-225). It is reserved in that word only; bit 0 of the word is
   * {@link StoreFeatures#CONDITIONAL_WRITE_METADATA}.
   */
  public static final int RESERVED_READ_ONLY_COMPAT_FEATURE_BLINDED_NODE_HASHES = 0x00000002;

  /**
   * Bit of the {@code compat} store feature word reserved to mark a store that carries a retention
   * horizon (FMT-225).
   */
  public static final int RESERVED_COMPAT_FEATURE_RETENTION_HORIZON = 0x00000001;

  /**
   * Bit of the {@code compat} store feature word reserved to mark a store whose pages carry digests
   * (FMT-225).
   */
  public static final int RESERVED_COMPAT_FEATURE_PAGE_DIGESTS = 0x00000002;

  /** Shared required page-extension tag reserved for the redaction record of a page (FMT-225). */
  public static final int RESERVED_PAGE_EXTENSION_REDACTION_RECORD = 0x84;

  /**
   * Shared optional page-extension tag reserved for the digest of a page (FMT-225). It is optional,
   * so a 1.0 reader skips it; a 1.0 writer never writes it.
   */
  public static final int RESERVED_PAGE_EXTENSION_PAGE_DIGEST = 0x04;

  /** The predicate phrase of a retired identifier. */
  private static final String RETIRED = "permanently unassigned";

  /**
   * Envelope flag of a row page that is reserved for a compressed body (FMT-269). Behind it stand the
   * codec, the number of bytes of the body and the number of a trained dictionary (FMT-260).
   */
  public static final byte RESERVED_ROW_PAGE_FLAG_COMPRESSED_BODY = 0x04;

  /**
   * The bit of a text-column descriptor of a row page that is reserved for texts coded with a symbol
   * table (FMT-269).
   */
  public static final int RESERVED_ROW_PAGE_TEXT_CODED_BIT = 0x0001;

  /** Header flag of a row page that is reserved for the DeweyIDs of its records (FMT-269). */
  public static final int RESERVED_ROW_HEADER_FLAG_LABELS = 0x10;

  /** Header flag of a row page that is reserved for stored node hashes (FMT-269). */
  public static final int RESERVED_ROW_HEADER_FLAG_HASHES = 0x20;

  /** The listed value of a row page that is reserved for the key of an attribute or namespace (FMT-269). */
  public static final int RESERVED_LISTED_VALUE_ATTRIBUTE = 7;

  /** The record kinds of XML, which a shape of the row form cannot have yet (FMT-269). */
  public static final int RESERVED_SHAPE_KIND_ELEMENT = 1;
  public static final int RESERVED_SHAPE_KIND_ATTRIBUTE = 2;
  public static final int RESERVED_SHAPE_KIND_TEXT = 3;
  public static final int RESERVED_SHAPE_KIND_PROCESSING_INSTRUCTION = 7;
  public static final int RESERVED_SHAPE_KIND_COMMENT = 8;
  public static final int RESERVED_SHAPE_KIND_DOCUMENT_ROOT = 9;
  public static final int RESERVED_SHAPE_KIND_NAMESPACE = 13;

  /** Value class of a shape reserved for a time with microseconds (FMT-269). */
  public static final int RESERVED_VALUE_CLASS_TIME_MICROSECONDS = 14;

  /** Value class of a shape reserved for a time with a zone offset (FMT-269). */
  public static final int RESERVED_VALUE_CLASS_TIME_WITH_OFFSET = 15;

  /** Value class of a shape reserved for a field whose class is stated for each value (FMT-269). */
  public static final int RESERVED_VALUE_CLASS_PER_VALUE = 16;

  /** The reserved bits of the {@code incompat} word, in ascending order, and what each is for. */
  private static final int[] RESERVED_INCOMPAT_BITS = {RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION,
      RESERVED_INCOMPAT_FEATURE_REDACTIONS, RESERVED_INCOMPAT_FEATURE_PROTECTED_VALUES,
      RESERVED_INCOMPAT_FEATURE_LEDGER_HASHES, RESERVED_INCOMPAT_FEATURE_REDIRECT_PAGES};
  private static final String[] RESERVED_INCOMPAT_PURPOSES =
      {"access-group encryption", "redactions", "protected values", "ledger hashes", "redirect pages"};

  /** The reserved bits of the {@code readOnlyCompat} word and what each is for. */
  private static final int[] RESERVED_READ_ONLY_COMPAT_BITS = {RESERVED_READ_ONLY_COMPAT_FEATURE_BLINDED_NODE_HASHES};
  private static final String[] RESERVED_READ_ONLY_COMPAT_PURPOSES = {"blinded node hashes"};

  /** The reserved bits of the {@code compat} word and what each is for. */
  private static final int[] RESERVED_COMPAT_BITS =
      {RESERVED_COMPAT_FEATURE_RETENTION_HORIZON, RESERVED_COMPAT_FEATURE_PAGE_DIGESTS};
  private static final String[] RESERVED_COMPAT_PURPOSES = {"a retention horizon", "page digests"};

  private FormatReservations() {}

  /**
   * Whether a page-kind ID is retired or reserved, so that no page kind may be declared with it.
   *
   * @param id the page-kind ID, unsigned
   * @return whether the ID is one of the retired or reserved page-kind IDs
   */
  public static boolean isReservedPageKindId(final int id) {
    return !pageKindReservation(id).isEmpty();
  }

  /**
   * Whether a record-kind ID is retired or reserved, so that no record kind may be declared with it.
   *
   * @param id the record-kind ID, unsigned
   * @return whether the ID is one of the retired or reserved record-kind IDs
   */
  public static boolean isReservedNodeKindId(final int id) {
    return !nodeKindReservation(id).isEmpty();
  }

  /**
   * Whether an index-type ID is retired or reserved, so that no index type may be declared with it.
   *
   * @param id the index-type ID, unsigned
   * @return whether the ID is the retired or the reserved index-type ID
   */
  public static boolean isReservedIndexTypeId(final int id) {
    return !indexTypeReservation(id).isEmpty();
  }

  /**
   * The message of a refusal of a page-kind ID. Only the refusal calls this.
   *
   * @param id the refused ID, unsigned
   * @param unknownKindMessage the message for a page kind this version does not know
   * @return {@code unknownKindMessage}, followed by the reservation when {@code id} is retired or
   *         reserved
   */
  public static String refusedPageKindMessage(final int id, final String unknownKindMessage) {
    return withReservation(unknownKindMessage, "page kind ID " + id, pageKindReservation(id), "page");
  }

  /**
   * The message of a refusal of a record-kind ID. Only refusal branches call this.
   *
   * @param id the refused ID, unsigned
   * @param unknownKindMessage the message for a record kind this version does not know
   * @return {@code unknownKindMessage}, followed by the reservation when {@code id} is retired or
   *         reserved
   */
  public static String refusedNodeKindMessage(final int id, final String unknownKindMessage) {
    return withReservation(unknownKindMessage, "record kind ID " + id, nodeKindReservation(id), "record");
  }

  /**
   * The message of a refusal of an index-type ID. Only the refusal calls this.
   *
   * @param id the refused ID as read
   * @param unknownTypeMessage the message for an index type this version does not know
   * @return {@code unknownTypeMessage}, followed by the reservation when {@code id} is retired or
   *         reserved
   */
  public static String refusedIndexTypeMessage(final int id, final String unknownTypeMessage) {
    return withReservation(unknownTypeMessage, "index type ID " + id, indexTypeReservation(id), "page");
  }

  /**
   * The message of a refusal of a page-reference hash form. Only the refusal calls this.
   *
   * @param hashForm the refused form, unsigned
   * @param unknownFormMessage the message for a hash form this version does not know
   * @return {@code unknownFormMessage}, followed by the reservation when {@code hashForm} is
   *         {@link #RESERVED_HASH_FORM_DIGEST_256}
   */
  public static String refusedHashFormMessage(final int hashForm, final String unknownFormMessage) {
    return withReservation(unknownFormMessage, "hash form " + hashForm, hashForm == RESERVED_HASH_FORM_DIGEST_256
        ? "reserved for a 32-byte digest"
        : "", "page");
  }

  /**
   * Refuse a revision root page whose reference bitmap names the slot that is reserved for the erasure
   * log (FMT-225) or the retired one (FMT-224). Slots behind the known ones are refused by the reader
   * of the bitmap.
   *
   * @param slots the slots that the page names
   */
  public static void refuseUnassignedRevisionRootSlots(final BitSet slots) {
    refuseRevisionRootSlot(slots, RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG, "reserved for the erasure log");
    refuseRevisionRootSlot(slots, RETIRED_REVISION_ROOT_SLOT_1, RETIRED);
  }

  private static void refuseRevisionRootSlot(final BitSet slots, final int slot, final String reservation) {
    if (slots.get(slot)) {
      throw new IllegalStateException(withReservation("Unknown reference slot " + slot,
          "reference slot " + slot + " of a revision root page", reservation, "page"));
    }
  }

  /**
   * The message of a refusal of a row page whose body is compressed (FMT-269). Only the refusal calls
   * this.
   *
   * @return the message
   */
  public static String refusedCompressedRowPageMessage() {
    return withReservation("The body of the row page is compressed", "flag 0x04 of the envelope of a row page",
        "reserved for compressed bodies", "page");
  }

  /**
   * The message of a refusal of a text column of a row page with
   * {@link #RESERVED_ROW_PAGE_TEXT_CODED_BIT} (FMT-269). Only the refusal calls this.
   *
   * @return the message
   */
  public static String refusedTextColumnMessage() {
    return withReservation("A text column is coded", "bit 0 of a text descriptor of a row page",
        "reserved for texts coded with a symbol table", "page");
  }

  /**
   * The message of a refusal of a header of a row page with a bit that no flag has (FMT-262, FMT-269). Only the refusal
   * calls this.
   *
   * @param flags the lowest byte of the header
   * @return the message, with a reservation when its flag is set
   */
  public static String refusedRowHeaderMessage(final int flags) {
    final int reserved = Integer.lowestOneBit(flags & (RESERVED_ROW_HEADER_FLAG_LABELS | RESERVED_ROW_HEADER_FLAG_HASHES));
    return withReservation("its header has a bit that is not assigned",
        "flag 0x" + Integer.toHexString(reserved) + " of the header of a row page", switch (reserved) {
          case RESERVED_ROW_HEADER_FLAG_LABELS -> "reserved for labels";
          case RESERVED_ROW_HEADER_FLAG_HASHES -> "reserved for hashes";
          default -> "";
        }, "page");
  }

  /**
   * The message of a refusal of a list of a row page that has another value than its shapes ask for (FMT-262, FMT-269).
   * Only the refusal calls this.
   *
   * @param value what the entry says its value is, 0 to 7
   * @return the message, with the reservation when the value is reserved
   */
  public static String refusedListedValueMessage(final int value) {
    return withReservation("its list of values does not fit its shapes", "listed value " + value,
        value == RESERVED_LISTED_VALUE_ATTRIBUTE
            ? "reserved for the key of an attribute or namespace"
            : "", "page");
  }

  /**
   * The message of a refusal of a record kind in a shape (FMT-266, FMT-269). Only the refusal calls this.
   *
   * @param kind the refused kind, unsigned
   * @return the message, with the reservation when the kind is reserved
   */
  public static String refusedShapeKindMessage(final int kind) {
    return withReservation("a record of kind " + kind, "record kind " + kind + " in a shape", switch (kind) {
      case RESERVED_SHAPE_KIND_ELEMENT -> "reserved for elements of XML";
      case RESERVED_SHAPE_KIND_ATTRIBUTE -> "reserved for attributes of XML";
      case RESERVED_SHAPE_KIND_TEXT -> "reserved for texts of XML";
      case RESERVED_SHAPE_KIND_PROCESSING_INSTRUCTION -> "reserved for processing instructions of XML";
      case RESERVED_SHAPE_KIND_COMMENT -> "reserved for comments of XML";
      case RESERVED_SHAPE_KIND_DOCUMENT_ROOT -> "reserved for document roots of XML";
      case RESERVED_SHAPE_KIND_NAMESPACE -> "reserved for namespaces of XML";
      default -> "";
    }, "page");
  }

  /**
   * The message of a refusal of the value class of a shape (FMT-263, FMT-269). Only the refusal calls
   * this.
   *
   * @param valueClass the refused class, unsigned
   * @return the message, with the reservation when the class is reserved
   */
  public static String refusedValueClassMessage(final int valueClass) {
    return withReservation("Unknown value class " + valueClass, "value class " + valueClass, switch (valueClass) {
      case RESERVED_VALUE_CLASS_TIME_MICROSECONDS -> "reserved for times with microseconds";
      case RESERVED_VALUE_CLASS_TIME_WITH_OFFSET -> "reserved for times with a zone offset";
      case RESERVED_VALUE_CLASS_PER_VALUE -> "reserved for fields whose class is stated for each value";
      default -> "";
    }, "page");
  }

  /** The reservation of an index-type ID as a predicate phrase; empty for every other ID. */
  private static String indexTypeReservation(final int id) {
    return switch (id) {
      case RETIRED_INDEX_TYPE_ID_2 -> RETIRED;
      case RESERVED_INDEX_TYPE_ID_ERASURE_LOG -> "reserved for the erasure log";
      default -> "";
    };
  }

  /** The reservation of a page-kind ID as a predicate phrase; empty for every other ID. */
  private static String pageKindReservation(final int id) {
    return switch (id) {
      case RETIRED_PAGE_KIND_ID_7, RETIRED_PAGE_KIND_ID_14 -> RETIRED;
      case RESERVED_PAGE_KIND_ID_REDIRECT -> "reserved for redirect pages";
      default -> "";
    };
  }

  /** The reservation of a record-kind ID as a predicate phrase; empty for every other ID. */
  private static String nodeKindReservation(final int id) {
    return switch (id) {
      case RETIRED_NODE_KIND_ID_17, RETIRED_NODE_KIND_ID_18, RETIRED_NODE_KIND_ID_19, RETIRED_NODE_KIND_ID_26,
          RETIRED_NODE_KIND_ID_55 ->
        RETIRED;
      case RESERVED_NODE_KIND_ID_TOMBSTONE -> "reserved for erasure tombstones";
      case RESERVED_NODE_KIND_ID_PROTECTED_VALUE -> "reserved for protected values";
      default -> "";
    };
  }

  /**
   * Appends a reservation to the message of an unknown value.
   *
   * @param unknownMessage the message for a value this version does not know
   * @param subject the refused value, such as {@code "page kind ID 20"}
   * @param reservation the predicate phrase of the reservation, empty when the value has none
   * @param container what a newer version would have written, {@code "page"} or {@code "record"}
   * @return {@code unknownMessage} alone when {@code reservation} is empty
   */
  private static String withReservation(final String unknownMessage, final String subject, final String reservation,
      final String container) {
    if (reservation.isEmpty()) {
      return unknownMessage;
    }
    if (RETIRED.equals(reservation)) {
      return unknownMessage + " — " + subject + " is " + RETIRED + " in this format and is never written";
    }
    return unknownMessage + " — " + subject + " is " + reservation + " and is not supported in this version; the "
        + container + " was written by a newer version";
  }

  /**
   * The message of a codec refusal. Only refusal branches call this, so it costs a reader of valid
   * pages nothing.
   *
   * @param codec the refused ID as read from the codec field
   * @param unknownCodecMessage the field's message for an ID it does not know
   * @return {@code unknownCodecMessage}, followed by the reservation when {@code codec} is
   *         {@link #RESERVED_CODEC_ID_ZSTD}
   */
  public static String refusedCodecMessage(final int codec, final String unknownCodecMessage) {
    if (codec != RESERVED_CODEC_ID_ZSTD) {
      return unknownCodecMessage;
    }
    return unknownCodecMessage + " — codec ID " + RESERVED_CODEC_ID_ZSTD
        + " is reserved for Zstandard and is not supported in this version; the page was written by a newer version";
  }

  /**
   * Refuses an indirect page whose envelope sets the reserved reference-form flag. The kind-4 reader
   * calls this only for a nonzero flags byte, once per page and never per reference.
   *
   * @param flags the flags byte of the indirect page's envelope
   * @throws IllegalStateException if {@link #RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM} is set
   */
  public static void refuseReservedIndirectPageFlags(final byte flags) {
    if ((flags & RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM) != 0) {
      throw new IllegalStateException("Indirect page envelope flags 0x" + Integer.toHexString(flags & 0xFF)
          + " set flag 0x" + Integer.toHexString(RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM)
          + ", which is reserved for a later reference form and is not supported in this version;"
          + " the page was written by a newer version");
    }
  }

  /**
   * The message of a refusal of unknown {@code incompat} store feature bits. Only that refusal calls
   * this.
   *
   * @param incompat the refused {@code incompat} word
   * @param unknownFeaturesMessage the message for feature bits this version does not know
   * @return {@code unknownFeaturesMessage}, followed by the reservation of every reserved bit that is
   *         set
   */
  public static String refusedIncompatFeaturesMessage(final int incompat, final String unknownFeaturesMessage) {
    return withReservedBits(incompat, "incompat", RESERVED_INCOMPAT_BITS, RESERVED_INCOMPAT_PURPOSES,
        unknownFeaturesMessage);
  }

  /**
   * The message of a refusal of unknown {@code readOnlyCompat} store feature bits. Only that refusal
   * calls this.
   *
   * @param readOnlyCompat the refused bits of the {@code readOnlyCompat} word
   * @param unknownFeaturesMessage the message for feature bits this version does not know
   * @return {@code unknownFeaturesMessage}, followed by the reservation of every reserved bit that is
   *         set
   */
  public static String refusedReadOnlyCompatFeaturesMessage(final int readOnlyCompat,
      final String unknownFeaturesMessage) {
    return withReservedBits(readOnlyCompat, "readOnlyCompat", RESERVED_READ_ONLY_COMPAT_BITS,
        RESERVED_READ_ONLY_COMPAT_PURPOSES, unknownFeaturesMessage);
  }

  /**
   * The message of a refusal of unknown {@code compat} store feature bits. Only that refusal calls
   * this.
   *
   * @param compat the refused {@code compat} word
   * @param unknownFeaturesMessage the message for feature bits this version does not know
   * @return {@code unknownFeaturesMessage}, followed by the reservation of every reserved bit that is
   *         set
   */
  public static String refusedCompatFeaturesMessage(final int compat, final String unknownFeaturesMessage) {
    return withReservedBits(compat, "compat", RESERVED_COMPAT_BITS, RESERVED_COMPAT_PURPOSES, unknownFeaturesMessage);
  }

  /** Appends, for every reserved bit of one feature word that is set, what it is reserved for. */
  private static String withReservedBits(final int word, final String wordName, final int[] reservedBits,
      final String[] purposes, final String unknownFeaturesMessage) {
    StringBuilder message = null;
    for (int i = 0; i < reservedBits.length; i++) {
      if ((word & reservedBits[i]) == 0) {
        continue;
      }
      if (message == null) {
        message = new StringBuilder(unknownFeaturesMessage);
      }
      message.append(" — ")
             .append(wordName)
             .append(" bit 0x")
             .append(Integer.toHexString(reservedBits[i]))
             .append(" is reserved for ")
             .append(purposes[i])
             .append(" and is not supported in this version");
    }
    return message == null
        ? unknownFeaturesMessage
        : message.append("; the store was written by a newer version").toString();
  }

  /**
   * The message of a refusal of a required page-extension entry. Only refusal branches call this.
   *
   * @param tag the refused tag, unsigned
   * @param unknownTagMessage the message for a required tag this version does not know
   * @return {@code unknownTagMessage}, followed by the reservation when {@code tag} is one of the
   *         reserved required tags
   */
  public static String refusedPageExtensionMessage(final int tag, final String unknownTagMessage) {
    // A refusal is for a required entry; the reserved optional tag is skipped and has no message.
    final String purpose = tag == RESERVED_PAGE_EXTENSION_PAGE_DIGEST
        ? ""
        : reservedPageExtensionPurpose(tag);
    if (purpose.isEmpty()) {
      return unknownTagMessage;
    }
    // Both PageExtensions readers end their own text in "page written by a newer version", so the
    // suffix must not repeat it; the uber reader's text has no such clause and ends with this one.
    return unknownTagMessage + " — page extension 0x" + Integer.toHexString(tag) + " is reserved for " + purpose
        + " and is not supported in this version";
  }

  /**
   * Refuses to write a reserved page-extension tag. The extension-block builder calls this before it
   * changes its state.
   *
   * @param tag the tag a writer wants to add, unsigned
   * @throws IllegalArgumentException if {@code tag} is one of the reserved tags
   */
  public static void refuseWritingReservedPageExtension(final int tag) {
    final String purpose = reservedPageExtensionPurpose(tag);
    if (!purpose.isEmpty()) {
      throw new IllegalArgumentException("Page extension 0x" + Integer.toHexString(tag) + " is reserved for " + purpose
          + " and must not be written by this version");
    }
  }

  /**
   * What a reserved page-extension tag is reserved for; empty for every other tag. The optional tag
   * {@link #RESERVED_PAGE_EXTENSION_PAGE_DIGEST} is listed for the writer's refusal alone: a reader
   * skips an optional entry and never asks.
   */
  private static String reservedPageExtensionPurpose(final int tag) {
    return switch (tag) {
      case RESERVED_PAGE_EXTENSION_KEY_GENERATION -> "the key generation of access-group encryption";
      case RESERVED_PAGE_EXTENSION_ACCESS_GROUP -> "the access group of access-group encryption";
      case RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS -> "the per-record key IDs of access-group encryption";
      case RESERVED_PAGE_EXTENSION_REDACTION_RECORD -> "the redaction record of a page";
      case RESERVED_PAGE_EXTENSION_PAGE_DIGEST -> "the digest of a page";
      default -> "";
    };
  }
}
