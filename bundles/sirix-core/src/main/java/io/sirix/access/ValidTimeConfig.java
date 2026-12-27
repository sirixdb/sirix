/*
 * Copyright (c) 2023, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Configuration for valid time support in bitemporal queries.
 *
 * <p>
 * Valid time represents when data is/was/will be true in the real world, as opposed to transaction
 * time (when data was recorded in the database).
 * </p>
 *
 * <p>
 * This configuration specifies the paths where valid time boundaries are stored, enabling optimized
 * bitemporal queries. The paths of an XML resource are those of {@link XmlValidTimePath}; the
 * methods that normalize or split a path are for JSON paths only.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public final class ValidTimeConfig {

  /**
   * Configured path to the start of the valid time interval.
   */
  private final String validFromPath;

  /**
   * Configured path to the end of the valid time interval.
   */
  private final String validToPath;

  /**
   * CONF-112: the two paths as an XML resource reads them, or {@code null} if they are no pair of
   * CONF-112. Derived from the two strings above, never persisted, so that the readers of a bound
   * parse no path per record.
   */
  private final @Nullable XmlValidTimePaths xmlValidTimePaths;

  /**
   * Creates a new valid time configuration.
   *
   * @param validFromPath path to the start bound; XML paths follow {@link XmlValidTimePath}
   * @param validToPath path to the end bound; XML paths follow {@link XmlValidTimePath}
   * @throws NullPointerException if any argument is null
   */
  public ValidTimeConfig(String validFromPath, String validToPath) {
    this.validFromPath = requireNonNull(validFromPath, "validFromPath must not be null");
    this.validToPath = requireNonNull(validToPath, "validToPath must not be null");
    // A JSON resource and one created before CONF-112 may hold paths that are no XML pair.
    this.xmlValidTimePaths = XmlValidTimePaths.parsedOrNull(this.validFromPath, this.validToPath);
  }

  /**
   * Creates a valid time configuration using convention-based field names.
   *
   * <p>
   * This uses the standard field names "_validFrom" and "_validTo".
   * </p>
   *
   * @return a new ValidTimeConfig using convention-based paths
   */
  public static ValidTimeConfig withConventionalPaths() {
    return new ValidTimeConfig("_validFrom", "_validTo");
  }

  /**
   * Creates a valid time configuration using the conventional paths of an XML resource: the
   * attributes "_validFrom" and "_validTo" of the record element (CONF-112).
   *
   * <p>
   * {@link #withConventionalPaths()} names JSON fields. In an XML resource those two paths select
   * child elements, because a path without {@code @} does.
   * </p>
   *
   * @return a new ValidTimeConfig using the conventional XML paths
   */
  public static ValidTimeConfig withConventionalXmlPaths() {
    return new ValidTimeConfig("@_validFrom", "@_validTo");
  }

  /**
   * Creates a valid time configuration with custom paths.
   *
   * @param validFromPath path to the start bound; XML paths follow {@link XmlValidTimePath}
   * @param validToPath path to the end bound; XML paths follow {@link XmlValidTimePath}
   * @return a new ValidTimeConfig
   */
  public static ValidTimeConfig withPaths(String validFromPath, String validToPath) {
    return new ValidTimeConfig(validFromPath, validToPath);
  }

  /**
   * Gets the path to the start bound; XML paths follow {@link XmlValidTimePath}.
   *
   * @return the validFrom path
   */
  public String getValidFromPath() {
    return validFromPath;
  }

  /**
   * Gets the path to the end bound; XML paths follow {@link XmlValidTimePath}.
   *
   * @return the validTo path
   */
  public String getValidToPath() {
    return validToPath;
  }

  /**
   * The two paths as an XML resource reads them (CONF-112), parsed once when this configuration was
   * built.
   *
   * @return the parsed pair, or {@code null} if the configured paths are no pair of CONF-112
   */
  public @Nullable XmlValidTimePaths getXmlValidTimePaths() {
    return xmlValidTimePaths;
  }

  /**
   * Normalizes a path by removing the "$." prefix if present.
   *
   * @param path the path to normalize
   * @return the normalized path
   */
  public static String normalizePath(String path) {
    if (path.startsWith("$.")) {
      return path.substring(2);
    }
    return path;
  }

  /**
   * Converts a (possibly dotted) valid-time path to slash-separated path-step form suitable for
   * {@link io.brackit.query.util.path.Path#parse(String)}: the "$." prefix is stripped and dots
   * become path separators (e.g. {@code "$.meta.validFrom"} → {@code "meta/validFrom"}).
   *
   * @param path the configured path
   * @return the slash-separated path steps
   */
  public static String toSlashSeparatedPath(String path) {
    requireNonNull(path, "path must not be null");
    final String normalized = normalizePath(path);
    final StringBuilder steps = new StringBuilder(normalized.length());
    for (final String segment : normalized.split("\\.")) {
      if (!segment.isEmpty()) {
        if (!steps.isEmpty()) {
          steps.append('/');
        }
        steps.append(segment);
      }
    }
    return steps.toString();
  }

  /**
   * Gets the normalized validFrom path (without "$." prefix).
   *
   * @return the normalized validFrom path
   */
  public String getNormalizedValidFromPath() {
    return normalizePath(validFromPath);
  }

  /**
   * Gets the normalized validTo path (without "$." prefix).
   *
   * @return the normalized validTo path
   */
  public String getNormalizedValidToPath() {
    return normalizePath(validToPath);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o)
      return true;
    if (!(o instanceof ValidTimeConfig that))
      return false;
    return Objects.equals(validFromPath, that.validFromPath) && Objects.equals(validToPath, that.validToPath);
  }

  @Override
  public int hashCode() {
    return Objects.hash(validFromPath, validToPath);
  }

  @Override
  public String toString() {
    return "ValidTimeConfig{" + "validFromPath='" + validFromPath + '\'' + ", validToPath='" + validToPath + '\'' + '}';
  }
}
