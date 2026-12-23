package io.sirix.access;

import static java.util.Objects.requireNonNull;

/**
 * The two valid-time paths of an XML resource, checked as a pair (CONF-112).
 *
 * @param from where a record's start is
 * @param to where a record's end is
 */
public record XmlValidTimePaths(XmlValidTimePath from, XmlValidTimePath to) {

  public XmlValidTimePaths {
    requireNonNull(from);
    requireNonNull(to);
  }

  /**
   * Parses the paths an XML resource is configured with.
   *
   * @param config the configuration of the resource
   * @return the parsed pair
   * @throws IllegalArgumentException if a path is not one step, or if the two paths are of different
   *         kinds or select the same node; the message names the path or the pair
   */
  public static XmlValidTimePaths of(final ValidTimeConfig config) {
    final XmlValidTimePath from = XmlValidTimePath.parse(config.getValidFromPath());
    final XmlValidTimePath to = XmlValidTimePath.parse(config.getValidToPath());
    if (from.attribute() != to.attribute()) {
      throw refused(config, "must both select attributes or both select child elements");
    }
    if (from.equals(to)) {
      throw refused(config, "must differ");
    }
    return new XmlValidTimePaths(from, to);
  }

  /**
   * Whether the bounds are attributes of the record.
   *
   * @return {@code false} if they are direct child elements
   */
  public boolean attributes() {
    return from.attribute();
  }

  private static IllegalArgumentException refused(final ValidTimeConfig config, final String rule) {
    return new IllegalArgumentException("Valid-time paths '" + config.getValidFromPath() + "' and '"
        + config.getValidToPath() + "' of an XML resource " + rule);
  }
}
