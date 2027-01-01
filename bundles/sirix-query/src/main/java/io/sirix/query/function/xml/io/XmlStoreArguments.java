package io.sirix.query.function.xml.io;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.RetiredStoreFlag;
import io.sirix.query.node.XmlStoreOptions;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/**
 * Reads the fourth and fifth argument of {@code xn:store} and {@code xn:load}
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md): a string commit message with an optional timestamp, or one
 * options object. Everything is validated here, before the caller touches a store or an input.
 */
final class XmlStoreArguments {
  private XmlStoreArguments() {
    throw new AssertionError("No instances");
  }

  /**
   * The validated choices of a call.
   *
   * @param args the call's arguments
   * @param function the function the caller used, for example {@code xn:store}
   * @param loadsText whether the function reads the text of documents, not nodes
   * @param dateTimeToInstant the timestamp conversion of the function
   * @return the options; never {@code null}
   * @throws QueryException for the retired boolean flag, a fourth argument of another kind, an
   *         invalid options object and a fifth argument beside an options object
   */
  static XmlStoreOptions options(final Sequence[] args, final String function, final boolean loadsText,
      final DateTimeToInstant dateTimeToInstant) {
    final @Nullable Sequence fourth = args.length >= 4
        ? args[3]
        : null;
    if (fourth != null) {
      // The fourth argument used to be $create-new.
      RetiredStoreFlag.refuseBooleanOption(fourth, function);
      if (fourth instanceof Object object) {
        if (args.length >= 5) {
          throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
              "With an options object the commit timestamp of %s is its commitTimestamp member, not a fifth argument",
              function);
        }
        return loadsText
            ? XmlStoreOptions.ofLoad(object, function)
            : XmlStoreOptions.of(object, function);
      }
      if (!(fourth instanceof Str)) {
        throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
            "The fourth argument of %s is the string commit message or the options object", function);
      }
    }
    final String commitMessage = args.length >= 4
        ? FunUtil.getString(args, 3, "commitMessage", null, null, false)
        : null;
    final DateTime dateTime = args.length >= 5
        ? FunUtil.getDateTime(args[4])
        : null;
    final Instant commitTimestamp = dateTime == null
        ? null
        : dateTimeToInstant.convert(dateTime);
    return XmlStoreOptions.ofCommit(commitMessage, commitTimestamp);
  }
}
