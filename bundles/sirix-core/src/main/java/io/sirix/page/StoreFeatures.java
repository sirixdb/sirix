package io.sirix.page;

import io.sirix.exception.UnsupportedStoreFeatureException;

/**
 * Active store requirements, published atomically with the uber beacon. Bits are unsigned u32
 * values. The only implemented bit is readOnlyCompat {@link #CONDITIONAL_WRITE_METADATA} (FMT-209);
 * reserving any other bit does not make it supported. The reserved bits of each word are constants
 * of {@link FormatReservations} (FMT-222, FMT-225); a refusal names every reserved bit it meets.
 */
public record StoreFeatures(int incompat, int readOnlyCompat, int compat) {
  public static final StoreFeatures NONE = new StoreFeatures(0, 0, 0);

  /**
   * FMT-209 readOnlyCompat bit 0: the store carries the revision-root last-revert entry, so an engine
   * that does not maintain it may read the store but must not write it.
   */
  public static final int CONDITIONAL_WRITE_METADATA = 0x00000001;

  /** Requirements of a store whose revision roots carry the FMT-209 last-revert entry. */
  public static final StoreFeatures CONDITIONAL_WRITE_METADATA_FEATURES =
      new StoreFeatures(0, CONDITIONAL_WRITE_METADATA, 0);

  /**
   * The bits of each feature word that the open-source core may assign (FMT-226). A 1.0 engine knows
   * {@link #CONDITIONAL_WRITE_METADATA} alone; this mask says where the core allocates, not what is
   * supported.
   */
  public static final int CORE_FEATURE_BITS = 0x00FFFFFF;

  /**
   * The bits of each feature word reserved for extensions outside the open-source core (FMT-226). The
   * core never assigns one, so an extension can allocate a bit without a core release.
   */
  public static final int EXTENSION_FEATURE_BITS = ~CORE_FEATURE_BITS;

  /** readOnlyCompat bits this engine maintains. */
  private static final int KNOWN_READ_ONLY_COMPAT = CONDITIONAL_WRITE_METADATA;

  public StoreFeatures union(final StoreFeatures added) {
    return new StoreFeatures(incompat | added.incompat, readOnlyCompat | added.readOnlyCompat, compat | added.compat);
  }

  public boolean isEmpty() {
    return (incompat | readOnlyCompat | compat) == 0;
  }

  /**
   * Whether the store carries a readOnlyCompat bit this engine does not maintain, which makes it
   * read-only here: no writes, healing or cleanup. Known bits such as
   * {@link #CONDITIONAL_WRITE_METADATA} do not count.
   */
  public boolean hasUnknownReadOnlyCompat() {
    return (readOnlyCompat & ~KNOWN_READ_ONLY_COMPAT) != 0;
  }

  public void requireReadable() {
    if (incompat != 0) {
      throw new UnsupportedStoreFeatureException(
          FormatReservations.refusedIncompatFeaturesMessage(incompat, unknownBits("incompat", incompat)));
    }
  }

  public void requireWritable() {
    requireReadable();
    final int unknown = readOnlyCompat & ~KNOWN_READ_ONLY_COMPAT;
    if (unknown != 0) {
      throw new UnsupportedStoreFeatureException(
          FormatReservations.refusedReadOnlyCompatFeaturesMessage(unknown, unknownBits("readOnlyCompat", unknown)));
    }
  }

  /** Maintenance tools must understand even features safe for ordinary readers/writers to ignore. */
  public void requireToolCompatible() {
    requireWritable();
    if (compat != 0) {
      throw new UnsupportedStoreFeatureException(
          FormatReservations.refusedCompatFeaturesMessage(compat, unknownBits("compat", compat)));
    }
  }

  private static String unknownBits(final String word, final int unknown) {
    return "Unknown store feature bits in " + word + ": 0x" + Integer.toHexString(unknown)
        + "; upgrade to a release supporting these bits before this operation";
  }
}
