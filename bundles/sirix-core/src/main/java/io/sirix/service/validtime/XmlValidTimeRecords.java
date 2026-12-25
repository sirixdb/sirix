package io.sirix.service.validtime;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePath;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/** The records of an XML resource: elements inside an element, at any depth. */
final class XmlValidTimeRecords extends ValidTimeRecords<InternalXmlNodeTrx, XmlNodeReadOnlyTrx> {
  private final XmlValidTimePath validFrom;
  private final XmlValidTimePath validTo;

  /**
   * @throws ValidTimeSplitException with {@code VTP0005} if the paths are not two attributes or two
   *         child elements of a record, which a resource of an earlier version can have
   */
  XmlValidTimeRecords(final InternalXmlNodeTrx wtx, final @Nullable ValidTimeConfig config) {
    super(wtx);
    if (config == null) {
      throw withoutPaths(null);
    }
    final XmlValidTimePaths paths = config.getXmlValidTimePaths();
    if (paths == null) {
      throw withoutPaths("the valid-time paths " + config.getValidFromPath() + " and " + config.getValidToPath()
          + " of the resource are not two attributes or two child elements of a record");
    }
    validFrom = paths.from();
    validTo = paths.to();
  }

  @Override
  boolean isRecordThenMoveToParent() {
    final boolean isElement = wtx.isElement();
    wtx.moveToParent();
    return isElement && wtx.isElement();
  }

  @Override
  String whatARecordIs() {
    return "an element inside an element";
  }

  @Override
  void read(final long record, final StoredValidity validity) {
    wtx.moveTo(record);
    String from = null;
    String to = null;
    if (validFrom.attribute()) {
      // An attribute name occurs once on an element.
      for (int i = 0, count = wtx.getAttributeCount(); i < count; i++) {
        wtx.moveToAttribute(i);
        if (XmlNames.isNamed(wtx, validFrom)) {
          from = wtx.getValue();
        } else if (XmlNames.isNamed(wtx, validTo)) {
          to = wtx.getValue();
        }
        wtx.moveToParent();
      }
      validity.read(record, from, to);
      return;
    }
    for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
      if (!wtx.isElement()) {
        continue;
      }
      if (XmlNames.isNamed(wtx, validFrom)) {
        from = element(record, validFrom, from);
      } else if (XmlNames.isNamed(wtx, validTo)) {
        to = element(record, validTo, to);
      }
    }
    validity.read(record, from, to);
  }

  private String element(final long record, final XmlValidTimePath name, final @Nullable String other) {
    if (other != null) {
      throw withoutStrictBounds(record, "has more than one " + XmlPatchOperation.text(name));
    }
    final String text = wtx.getAttributeCount() == 0
        ? XmlNames.text(wtx)
        : null;
    if (text == null) {
      throw withoutStrictBounds(record, "has a " + XmlPatchOperation.text(name) + " that is not one text");
    }
    return text;
  }

  @Override
  void requireWritable(final long record, final boolean needsStart, final boolean needsEnd) {
    if (needsStart) {
      requireNameInScope(record, validFrom);
    }
    if (needsEnd) {
      requireNameInScope(record, validTo);
    }
  }

  private void requireNameInScope(final long record, final XmlValidTimePath name) {
    if (XmlNames.nameInScope(wtx, record, name) == null) {
      throw withoutStrictBounds(record,
          "has no " + XmlPatchOperation.text(name) + " and no prefix in scope to write one with");
    }
  }

  @Override
  XmlNodeReadOnlyTrx openBase(final int revision) {
    return wtx.getResourceSession().beginNodeReadOnlyTrx(revision);
  }

  @Override
  long copyBefore(final XmlNodeReadOnlyTrx base, final long record) {
    base.moveTo(record);
    wtx.moveTo(record);
    return wtx.copySubtreeAsLeftSibling(base).getNodeKey();
  }

  @Override
  long copyAfter(final XmlNodeReadOnlyTrx base, final long record) {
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

  private void setBound(final long record, final XmlValidTimePath name, final long micros) {
    final String text = ValidTimeBounds.format(micros);
    wtx.moveTo(record);
    if (name.attribute()) {
      if (XmlNames.moveToAttribute(wtx, name)) {
        wtx.setValue(text);
        return;
      }
    } else {
      for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
        if (wtx.isElement() && XmlNames.isNamed(wtx, name)) {
          XmlNames.setText(wtx, text);
          return;
        }
      }
    }
    // requireWritable has found a prefix, and neither a copy nor a patch changes what is in scope.
    final QNm qualified = Objects.requireNonNull(XmlNames.nameInScope(wtx, record, name));
    XmlNames.add(wtx, record, name, qualified, text);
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
