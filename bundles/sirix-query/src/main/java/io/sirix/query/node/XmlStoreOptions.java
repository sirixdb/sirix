package io.sirix.query.node;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.sirix.access.trx.node.HashType;
import io.sirix.query.function.DateTimeToInstant;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * What one {@code xn:store} or {@code xn:load} call chooses for the resources it creates: the
 * creation settings its options object overrides and the commit metadata
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "XML creation options").
 *
 * <p>
 * An instance is validated in full when it is built, so a store that receives one has nothing left
 * to refuse: an invalid options object fails before a database, a resource or a source is touched.
 * A setting the call does not choose is {@code null} and keeps the store's own setting.
 * </p>
 */
public final class XmlStoreOptions {
  private static final String HASH_TYPE = "hashType";
  private static final String COMMIT_MESSAGE = "commitMessage";
  private static final String COMMIT_TIMESTAMP = "commitTimestamp";

  private static final XmlStoreOptions NONE = new XmlStoreOptions(null, null, null);

  private static final DateTimeToInstant DATE_TIME_TO_INSTANT = new DateTimeToInstant();

  private final @Nullable HashType hashType;
  private final @Nullable String commitMessage;
  private final @Nullable Instant commitTimestamp;

  private XmlStoreOptions(final @Nullable HashType hashType, final @Nullable String commitMessage,
      final @Nullable Instant commitTimestamp) {
    this.hashType = hashType;
    this.commitMessage = commitMessage;
    this.commitTimestamp = commitTimestamp;
  }

  /**
   * The options of a call that chooses nothing: the store's settings and no commit metadata.
   *
   * @return the empty options
   */
  public static XmlStoreOptions none() {
    return NONE;
  }

  /**
   * The options of a call that passes its commit metadata as arguments.
   *
   * @param commitMessage the commit message, or {@code null}
   * @param commitTimestamp the commit timestamp, or {@code null}
   * @return options that keep every store setting
   */
  public static XmlStoreOptions ofCommit(final @Nullable String commitMessage,
      final @Nullable Instant commitTimestamp) {
    return commitMessage == null && commitTimestamp == null
        ? NONE
        : new XmlStoreOptions(null, commitMessage, commitTimestamp);
  }

  /**
   * Reads and validates an options object.
   *
   * @param options the fourth argument of the call
   * @param function the function the caller used, for example {@code xn:store}
   * @return the validated options
   * @throws QueryException if a member is unknown or its value is not one the member accepts; the
   *         message names the member
   */
  public static XmlStoreOptions of(final Object options, final String function) {
    HashType hashType = null;
    String commitMessage = null;
    Instant commitTimestamp = null;
    for (int i = 0, members = options.len(); i < members; i++) {
      final String name = options.name(i).getLocalName();
      final Sequence value = options.value(i);
      switch (name) {
        case HASH_TYPE -> hashType = hashType(string(value, name, function), function);
        case COMMIT_MESSAGE -> commitMessage = string(value, name, function);
        case COMMIT_TIMESTAMP -> commitTimestamp = timestamp(value, function);
        default -> throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
            "Unknown option %s of %s: the options are %s, %s and %s", name, function, HASH_TYPE, COMMIT_MESSAGE,
            COMMIT_TIMESTAMP);
      }
    }
    return hashType == null && commitMessage == null && commitTimestamp == null
        ? NONE
        : new XmlStoreOptions(hashType, commitMessage, commitTimestamp);
  }

  /** CONF-111: the domain is NONE and ROLLING; any other name is refused, never defaulted. */
  private static HashType hashType(final String value, final String function) {
    try {
      return HashType.fromString(value);
    } catch (final IllegalArgumentException unsupported) {
      throw new QueryException(unsupported, ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Option %s of %s: %s", HASH_TYPE,
          function, unsupported.getMessage());
    }
  }

  private static String string(final @Nullable Sequence value, final String name, final String function) {
    if (value instanceof Str string) {
      return string.stringValue();
    }
    throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Option %s of %s must be a string", name, function);
  }

  private static Instant timestamp(final @Nullable Sequence value, final String function) {
    try {
      if (value instanceof DateTime dateTime) {
        return DATE_TIME_TO_INSTANT.convert(dateTime);
      }
      if (value instanceof Str string) {
        return DATE_TIME_TO_INSTANT.convert(new DateTime(string.stringValue()));
      }
    } catch (final QueryException | IllegalArgumentException invalid) {
      throw new QueryException(invalid, ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
          "Option %s of %s is not a valid xs:dateTime: %s", COMMIT_TIMESTAMP, function, invalid.getMessage());
    }
    throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
        "Option %s of %s must be an xs:dateTime or its string form", COMMIT_TIMESTAMP, function);
  }

  /**
   * The hash kind the call chose.
   *
   * @return the kind, or {@code null} to keep the store's
   */
  public @Nullable HashType hashType() {
    return hashType;
  }

  /**
   * The commit message of the call.
   *
   * @return the message, or {@code null}
   */
  public @Nullable String commitMessage() {
    return commitMessage;
  }

  /**
   * The commit timestamp of the call.
   *
   * @return the timestamp, or {@code null}
   */
  public @Nullable Instant commitTimestamp() {
    return commitTimestamp;
  }
}
