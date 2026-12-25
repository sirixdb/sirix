package io.sirix.service.validtime;

import io.sirix.access.ValidTimeConfig;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;


/** The records of a JSON resource: objects in an array, at any depth. */
final class JsonValidTimeRecords extends ValidTimeRecords<InternalJsonNodeTrx, JsonNodeReadOnlyTrx> {
  private final MemberName validFrom;
  private final MemberName validTo;

  /**
   * @throws ValidTimeSplitException with {@code VTP0005} if a bound is not a direct member of a
   *         record
   */
  JsonValidTimeRecords(final InternalJsonNodeTrx wtx, final @Nullable ValidTimeConfig config) {
    super(wtx);
    if (config == null) {
      throw withoutPaths(null);
    }
    validFrom = directMember(config.getValidFromPath());
    validTo = directMember(config.getValidToPath());
  }

  private static MemberName directMember(final String path) {
    final String steps = ValidTimeConfig.toSlashSeparatedPath(path);
    if (steps.isEmpty() || steps.contains("/")) {
      throw withoutPaths("the valid-time path " + path + " of the resource is not a direct member of a record");
    }
    return new MemberName(steps);
  }

  @Override
  boolean isRecordThenMoveToParent() {
    final boolean isObject = wtx.getKind() == NodeKind.OBJECT;
    wtx.moveToParent();
    return isObject && wtx.isArray();
  }

  @Override
  String whatARecordIs() {
    return "an object in an array";
  }

  @Override
  void read(final long record, final StoredValidity validity) {
    String from = null;
    String to = null;
    boolean hasFrom = false;
    boolean hasTo = false;
    wtx.moveTo(record);
    for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
      if (validFrom.isAt(wtx)) {
        from = bound(record, validFrom, hasFrom);
        hasFrom = true;
      } else if (validTo.isAt(wtx)) {
        to = bound(record, validTo, hasTo);
        hasTo = true;
      }
    }
    validity.read(record, from, to);
  }

  private @Nullable String bound(final long record, final MemberName name, final boolean isRepeated) {
    if (isRepeated) {
      throw withoutStrictBounds(record, "has more than one " + name);
    }
    if (wtx.isNullValue()) {
      return null;
    }
    if (!wtx.isStringValue()) {
      throw withoutStrictBounds(record, "has a " + name + " that is neither a string nor null");
    }
    return wtx.getValue();
  }

  /** A member name needs nothing to be written. */
  @Override
  void requireWritable(final long record, final boolean needsStart, final boolean needsEnd) {}

  @Override
  JsonNodeReadOnlyTrx openBase(final int revision) {
    return wtx.getResourceSession().beginNodeReadOnlyTrx(revision);
  }

  @Override
  long copyBefore(final JsonNodeReadOnlyTrx base, final long record) {
    base.moveTo(record);
    wtx.moveTo(record);
    return wtx.copySubtreeAsLeftSibling(base).getNodeKey();
  }

  @Override
  long copyAfter(final JsonNodeReadOnlyTrx base, final long record) {
    base.moveTo(record);
    wtx.moveTo(record);
    return wtx.copySubtreeAsRightSibling(base).getNodeKey();
  }

  @Override
  void setStart(final long record, final long micros) {
    setBound(record, validFrom, micros);
  }

  @Override
  void setEnd(final long record, final long micros) {
    setBound(record, validTo, micros);
  }

  private void setBound(final long record, final MemberName name, final long micros) {
    final String text = ValidTimeBounds.format(micros);
    wtx.moveTo(record);
    for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
      if (name.isAt(wtx)) {
        wtx.replaceObjectRecordValue(new StringValue(text));
        return;
      }
    }
    wtx.moveTo(record);
    wtx.insertObjectRecordAsLastChild(name.toString(), new StringValue(text));
  }

  @Override
  void patch(final long record, final ValidTimeSplitPatch patch) {
    patch.applyTo(wtx, record);
  }

  @Override
  void remove(final long record) {
    wtx.moveTo(record);
    wtx.remove();
  }
}
