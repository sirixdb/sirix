package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.json.InternalJsonNodeReadOnlyTrx;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedNumberNode;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/** Exact endpoint comparison using request-owned integral scratch. */
final class DiffReadValues {
  private final long[] integers = new long[2];

  boolean changed(final NodeKind oldKind, final JsonNodeReadOnlyTrx oldReader,
      final JsonNodeReadOnlyTrx newReader) {
    if (oldKind != newReader.getKind()) {
      return true;
    }
    if (oldKind.isFusedAnyNamed() && !Arrays.equals(oldReader.getNameBytes(), newReader.getNameBytes())) {
      return true;
    }
    return switch (oldKind) {
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> numberChanged(oldReader, newReader);
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> oldReader.getBooleanValue() != newReader.getBooleanValue();
      case STRING_VALUE, OBJECT_NAMED_STRING -> !Arrays.equals(oldReader.getValueBytes(), newReader.getValueBytes());
      default -> false;
    };
  }

  private boolean numberChanged(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader) {
    final byte oldType = integral(oldReader, 0);
    final byte newType = integral(newReader, 1);
    if (oldType != PrimitiveNumberValue.NONE && newType != PrimitiveNumberValue.NONE) {
      // Preserve the existing type-sensitive Number.equals contract.
      return oldType != newType || integers[0] != integers[1];
    }
    return !Objects.equals(oldReader.getNumberValue(), newReader.getNumberValue());
  }

  void number(final JsonNodeReadOnlyTrx reader, final DiffReadJsonWriter writer) throws IOException {
    if (integral(reader, 0) != PrimitiveNumberValue.NONE) {
      writer.number(integers[0]);
    } else {
      writer.number(reader.getNumberValue());
    }
  }

  private byte integral(final JsonNodeReadOnlyTrx reader, final int slot) {
    if (reader instanceof InternalJsonNodeReadOnlyTrx internal) {
      final var node = internal.getStructuralNodeView();
      if (node instanceof NumberNode number) {
        return number.readPrimitiveNumber(integers, slot);
      }
      if (node instanceof ObjectNamedNumberNode number) {
        return number.readPrimitiveNumber(integers, slot);
      }
    }
    return PrimitiveNumberValue.NONE;
  }
}
