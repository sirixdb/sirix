/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

/**
 * Values of the 1.0 on-disk format that are reserved for a later release: a 1.0 writer never emits
 * them and a 1.0 reader refuses them, naming the reservation.
 *
 * <p>
 * A reservation keeps a later, additive format change possible without a second format generation.
 * It is not support. Each constant states what it is reserved for and the requirement that owns it;
 * a reserved value must never be given another meaning.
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

  private FormatReservations() {}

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
   * @return {@code unknownFeaturesMessage}, followed by the reservation when
   *         {@link #RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION} is set
   */
  public static String refusedIncompatFeaturesMessage(final int incompat, final String unknownFeaturesMessage) {
    if ((incompat & RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION) == 0) {
      return unknownFeaturesMessage;
    }
    return unknownFeaturesMessage + " — incompat bit 0x"
        + Integer.toHexString(RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION)
        + " is reserved for access-group encryption and is not supported in this version;"
        + " the store was written by a newer version";
  }

  /**
   * The message of a refusal of a required page-extension entry. Only refusal branches call this.
   *
   * @param tag the refused tag, unsigned
   * @param unknownTagMessage the message for a required tag this version does not know
   * @return {@code unknownTagMessage}, followed by the reservation when {@code tag} is one of the
   *         reserved tags
   */
  public static String refusedPageExtensionMessage(final int tag, final String unknownTagMessage) {
    final String purpose = reservedPageExtensionPurpose(tag);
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

  /** What a reserved page-extension tag is reserved for; empty for every other tag. */
  private static String reservedPageExtensionPurpose(final int tag) {
    return switch (tag) {
      case RESERVED_PAGE_EXTENSION_KEY_GENERATION -> "the key generation of access-group encryption";
      case RESERVED_PAGE_EXTENSION_ACCESS_GROUP -> "the access group of access-group encryption";
      case RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS -> "the per-record key IDs of access-group encryption";
      default -> "";
    };
  }
}
