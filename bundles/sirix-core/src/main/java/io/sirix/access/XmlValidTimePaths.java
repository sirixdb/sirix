package io.sirix.access;

import static java.util.Objects.requireNonNull;

import org.jspecify.annotations.Nullable;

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
   * The paths an XML resource is configured with, parsed when the configuration was built.
   *
   * @param config the configuration of the resource
   * @return the parsed pair
   * @throws IllegalArgumentException if a path is not one step, or if the two paths are of different
   *         kinds or select the same node; the message names the path or the pair
   */
  public static XmlValidTimePaths of(final ValidTimeConfig config) {
    final XmlValidTimePaths paths = config.getXmlValidTimePaths();
    if (paths != null) {
      return paths;
    }
    // Only a configuration that is no pair gets here, so naming what is wrong may parse it again.
    final XmlValidTimePath from = XmlValidTimePath.parse(config.getValidFromPath());
    final XmlValidTimePath to = XmlValidTimePath.parse(config.getValidToPath());
    throw from.attribute() == to.attribute()
        ? refused(config, "must differ")
        : refused(config, "must both select attributes or both select child elements");
  }

  /**
   * The pair the two configured paths form, without raising for paths that form none. This is the
   * derived state {@link ValidTimeConfig} keeps, so that reading a bound parses no path.
   *
   * @param from the configured start path
   * @param to the configured end path
   * @return the parsed pair, or {@code null} if a path is not one step, or if the two are of
   *         different kinds or select the same node
   */
  static @Nullable XmlValidTimePaths parsedOrNull(final String from, final String to) {
    final XmlValidTimePath start = XmlValidTimePath.parseOrNull(from);
    final XmlValidTimePath end = XmlValidTimePath.parseOrNull(to);
    if (start == null || end == null || start.attribute() != end.attribute() || start.equals(end)) {
      return null;
    }
    return new XmlValidTimePaths(start, end);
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
