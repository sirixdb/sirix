package io.sirix.access.trx.node;

/**
 * How node hashes of a resource are computed. 1.0 supports exactly two kinds (CONF-111, JAPI-113):
 * {@link #ROLLING} and {@link #NONE}.
 */
public enum HashType {
  /** Rolling hash, only nodes on ancestor axis are touched. */
  ROLLING,
  /** No hash structure after all. */
  NONE;

  /**
   * Parse a hash kind by name, ignoring case.
   *
   * @param string the name to parse
   * @return the hash kind with that name
   * @throws IllegalArgumentException if {@code string} names no supported kind; the message names the
   *         rejected input and the supported kinds
   */
  public static HashType fromString(final String string) {
    if (NONE.name().equalsIgnoreCase(string)) {
      return NONE;
    }
    if (ROLLING.name().equalsIgnoreCase(string)) {
      return ROLLING;
    }
    throw new IllegalArgumentException(
        "Unsupported hash kind '" + string + "': the supported kinds are NONE and ROLLING");
  }
}
