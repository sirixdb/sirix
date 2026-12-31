package io.sirix.query.node;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.access.trx.node.DescendantCountSupport;
import io.sirix.access.trx.node.HashType;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

import static io.sirix.service.xml.shredder.XmlLoadOptions.DROP_WHITESPACE_ONLY_TEXT;
import static io.sirix.service.xml.shredder.XmlLoadOptions.IGNORE_EXTERNAL_DEFINITIONS;
import static java.util.Objects.requireNonNull;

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
  private static final String DESCENDANT_COUNTS = "descendantCounts";
  private static final String COMMIT_MESSAGE = "commitMessage";
  private static final String COMMIT_TIMESTAMP = "commitTimestamp";
  private static final String VALID_FROM_PATH = "validFromPath";
  private static final String VALID_TO_PATH = "validToPath";
  private static final String USE_CONVENTIONAL_VALID_TIME = "useConventionalValidTime";

  private static final List<String> CREATION_MEMBERS = List.of(HASH_TYPE, DESCENDANT_COUNTS, COMMIT_MESSAGE,
      COMMIT_TIMESTAMP, VALID_FROM_PATH, VALID_TO_PATH, USE_CONVENTIONAL_VALID_TIME);

  private static final List<String> LOAD_MEMBERS = Stream
                                                         .concat(CREATION_MEMBERS.stream(),
                                                             Stream.of(DROP_WHITESPACE_ONLY_TEXT,
                                                                 IGNORE_EXTERNAL_DEFINITIONS))
                                                         .toList();

  private static final List<String> REPLACEMENT_MEMBERS =
      List.of(DROP_WHITESPACE_ONLY_TEXT, IGNORE_EXTERNAL_DEFINITIONS, COMMIT_MESSAGE, COMMIT_TIMESTAMP);

  private static final List<String> IMPORT_MEMBERS = List.of(DROP_WHITESPACE_ONLY_TEXT, IGNORE_EXTERNAL_DEFINITIONS);

  private static final XmlStoreOptions NONE = new XmlStoreOptions(null, null, null, null, null, XmlLoadOptions.DEFAULT);

  private static final DateTimeToInstant DATE_TIME_TO_INSTANT = new DateTimeToInstant();

  private final @Nullable HashType hashType;
  private final @Nullable Boolean descendantCounts;
  private final @Nullable String commitMessage;
  private final @Nullable Instant commitTimestamp;
  private final @Nullable ValidTimeConfig validTimeConfig;
  private final XmlLoadOptions loadOptions;

  private XmlStoreOptions(final @Nullable HashType hashType, final @Nullable Boolean descendantCounts,
      final @Nullable ValidTimeConfig validTimeConfig, final @Nullable String commitMessage,
      final @Nullable Instant commitTimestamp, final XmlLoadOptions loadOptions) {
    this.hashType = hashType;
    this.descendantCounts = descendantCounts;
    this.validTimeConfig = validTimeConfig;
    this.commitMessage = commitMessage;
    this.commitTimestamp = commitTimestamp;
    this.loadOptions = loadOptions;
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
        : new XmlStoreOptions(null, null, null, commitMessage, commitTimestamp, XmlLoadOptions.DEFAULT);
  }

  /**
   * The options of a call that chooses only how the documents it stores are read.
   *
   * @param loadOptions the choice; it holds for the document parsers of the query library, a parser
   *        of SirixDB is given its own
   * @return options that keep every store setting
   */
  public static XmlStoreOptions ofLoad(final XmlLoadOptions loadOptions) {
    return new XmlStoreOptions(null, null, null, null, null, requireNonNull(loadOptions));
  }

  /**
   * Reads and validates the options object of a function that stores nodes.
   *
   * @param options the fourth argument of the call
   * @param function the function the caller used, for example {@code xn:store}
   * @return the validated options
   * @throws QueryException if a member is unknown or its value is not one the member accepts; the
   *         message names the member
   */
  public static XmlStoreOptions of(final Object options, final String function) {
    return of(options, function, CREATION_MEMBERS);
  }

  /**
   * As {@link #of(Object, String)}, for a function that creates resources from the text of documents:
   * the object may also have the members {@code dropWhitespaceOnlyText} (JAPI-318) and
   * {@code ignoreExternalDefinitions} (JAPI-320).
   */
  public static XmlStoreOptions ofLoad(final Object options, final String function) {
    return of(options, function, LOAD_MEMBERS);
  }

  /**
   * As {@link #ofLoad(Object, String)}, for a function that replaces the content of a resource: the
   * object may not choose how the resource is created.
   */
  public static XmlStoreOptions ofReplacement(final Object options, final String function) {
    return of(options, function, REPLACEMENT_MEMBERS);
  }

  /**
   * As {@link #ofLoad(Object, String)}, for an import, which has the members of
   * {@link XmlLoadOptions} only.
   */
  public static XmlStoreOptions ofImport(final Object options, final String function) {
    return of(options, function, IMPORT_MEMBERS);
  }

  private static XmlStoreOptions of(final Object options, final String function, final List<String> members) {
    HashType hashType = null;
    Boolean descendantCounts = null;
    String commitMessage = null;
    Instant commitTimestamp = null;
    String validFromPath = null;
    String validToPath = null;
    boolean conventionalValidTime = false;
    XmlLoadOptions loadOptions = XmlLoadOptions.DEFAULT;
    for (int i = 0, length = options.len(); i < length; i++) {
      final String name = options.name(i).getLocalName();
      if (!members.contains(name)) {
        throw unknownMember(name, function, members);
      }
      final Sequence value = options.value(i);
      switch (name) {
        case HASH_TYPE -> hashType = hashType(string(value, name, function), function);
        case DESCENDANT_COUNTS -> descendantCounts = strictBoolean(value, name, function);
        case COMMIT_MESSAGE -> commitMessage = string(value, name, function);
        case COMMIT_TIMESTAMP -> commitTimestamp = timestamp(value, function);
        case VALID_FROM_PATH -> validFromPath = string(value, name, function);
        case VALID_TO_PATH -> validToPath = string(value, name, function);
        case USE_CONVENTIONAL_VALID_TIME -> conventionalValidTime = bool(value, name, function);
        case DROP_WHITESPACE_ONLY_TEXT ->
          loadOptions = loadOptions.withDropWhitespaceOnlyText(strictBoolean(value, name, function));
        case IGNORE_EXTERNAL_DEFINITIONS ->
          loadOptions = loadOptions.withIgnoreExternalDefinitions(strictBoolean(value, name, function));
        default -> throw unknownMember(name, function, members);
      }
    }
    if (hashType != null && descendantCounts != null) {
      // Both chosen by the call: refused here, before the store or a source is touched. A call that
      // chooses one of them is checked against the store's other setting when the two are combined.
      requireCountsWithHashes(hashType, descendantCounts);
    }
    final ValidTimeConfig validTimeConfig = conventionalValidTime
        ? ValidTimeConfig.withConventionalXmlPaths()
        : validTimePaths(validFromPath, validToPath, function);
    return hashType == null && descendantCounts == null && validTimeConfig == null && commitMessage == null
        && commitTimestamp == null && loadOptions.equals(XmlLoadOptions.DEFAULT)
            ? NONE
            : new XmlStoreOptions(hashType, descendantCounts, validTimeConfig, commitMessage, commitTimestamp,
                loadOptions);
  }

  private static QueryException unknownMember(final String name, final String function, final List<String> members) {
    final int last = members.size() - 1;
    return new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Unknown option %s of %s: %s", name, function,
        last == 0
            ? "the only option is " + members.getFirst()
            : "the options are " + String.join(", ", members.subList(0, last)) + " and " + members.get(last));
  }

  /** CONF-112: the two paths come as a pair, and a path an XML resource cannot have is refused. */
  private static @Nullable ValidTimeConfig validTimePaths(final @Nullable String from, final @Nullable String to,
      final String function) {
    if (from == null && to == null) {
      return null;
    }
    if (from == null || to == null) {
      throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Options %s and %s of %s must be given together",
          VALID_FROM_PATH, VALID_TO_PATH, function);
    }
    final ValidTimeConfig config = new ValidTimeConfig(from, to);
    try {
      XmlValidTimePaths.of(config);
    } catch (final IllegalArgumentException refused) {
      throw new QueryException(refused, ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Options %s and %s of %s: %s",
          VALID_FROM_PATH, VALID_TO_PATH, function, refused.getMessage());
    }
    return config;
  }

  /** A boolean, or its text as {@code jn:store} reads it: the string "false" is false. */
  private static boolean bool(final @Nullable Sequence value, final String name, final String function) {
    if (value instanceof Bool chosen) {
      return chosen.bool;
    }
    if (value instanceof Str string) {
      final String text = string.stringValue();
      if ("true".equalsIgnoreCase(text)) {
        return true;
      }
      if ("false".equalsIgnoreCase(text)) {
        return false;
      }
    }
    throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Option %s of %s must be a boolean", name,
        function);
  }

  /**
   * CONF-110, JAPI-318: the value must be the boolean; a string, a number or an empty sequence is
   * refused and never read as one, because the choice fixes the record layout of the resource or its
   * content for good.
   */
  private static Boolean strictBoolean(final @Nullable Sequence value, final String name, final String function) {
    if (value instanceof Bool chosen) {
      return chosen.bool;
    }
    throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
        "Option %s of %s must be the boolean true() or false()", name, function);
  }

  /**
   * CONF-110: node hashes require descendant counts.
   *
   * @throws QueryException if {@code hashType} is ROLLING and {@code descendantCounts} is false; the
   *         message names both settings
   */
  static void requireCountsWithHashes(final HashType hashType, final boolean descendantCounts) {
    try {
      DescendantCountSupport.requireCountsWithHashes(hashType, descendantCounts);
    } catch (final IllegalArgumentException refused) {
      throw new QueryException(refused, ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Options %s and %s: %s", HASH_TYPE,
          DESCENDANT_COUNTS, refused.getMessage());
    }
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
   * Whether the call chose to store descendant counts.
   *
   * @return the choice, or {@code null} to keep the store's
   */
  public @Nullable Boolean descendantCounts() {
    return descendantCounts;
  }

  /**
   * The valid-time paths the call chose, valid for an XML resource (CONF-112).
   *
   * @return the paths, or {@code null} to keep the store's, which is none
   */
  public @Nullable ValidTimeConfig validTimeConfig() {
    return validTimeConfig;
  }

  /**
   * How the documents of the call are read.
   *
   * @return {@link XmlLoadOptions#DEFAULT} unless the call chose otherwise
   */
  public XmlLoadOptions loadOptions() {
    return loadOptions;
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
