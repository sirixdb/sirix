package io.sirix.service.validtime;

import java.util.List;
import java.util.Locale;

/**
 * What a split did: the affected records and the pieces each of them became (VTP-305). It is not
 * stored; a caller that needs it later keeps it.
 */
public final class ValidTimeSplitResult {

  /** What a split does with the portion of a record's validity. */
  public enum Operation {
    /** The portion gets the patched content. */
    UPDATE,
    /** The record is no longer valid during the portion. */
    DELETE
  }

  /** What a piece is of the record it comes from. */
  public enum Role {
    /** The unchanged content before the portion; a new record. */
    LEADING,
    /** The patched content during the portion; the original record, which keeps its node key. */
    CHANGED,
    /** The unchanged content after the portion; a new record. */
    TRAILING
  }

  /** One record that a split left in the place of an original. */
  public static final class Piece {
    private final Role role;
    private final long nodeKey;
    private final ValidTimeRange validity;

    Piece(final Role role, final long nodeKey, final ValidTimeRange validity) {
      this.role = role;
      this.nodeKey = nodeKey;
      this.validity = validity;
    }

    public Role getRole() {
      return role;
    }

    public long getNodeKey() {
      return nodeKey;
    }

    public ValidTimeRange getValidity() {
      return validity;
    }

    private void appendTo(final StringBuilder json) {
      json.append("{\"role\":\"").append(lowerCase(role)).append("\",\"nodeKey\":").append(nodeKey).append(',');
      appendRange(json, validity);
      json.append('}');
    }
  }

  /** One selected record whose validity the portion overlapped. */
  public static final class AffectedRecord {
    private final long nodeKey;
    private final ValidTimeRange validity;
    private final ValidTimeRange portion;
    private final List<Piece> pieces;

    AffectedRecord(final long nodeKey, final ValidTimeRange validity, final ValidTimeRange portion,
        final List<Piece> pieces) {
      this.nodeKey = nodeKey;
      this.validity = validity;
      this.portion = portion;
      this.pieces = List.copyOf(pieces);
    }

    public long getNodeKey() {
      return nodeKey;
    }

    /** The validity of the record before the split. */
    public ValidTimeRange getValidity() {
      return validity;
    }

    /** The part of that validity that was changed or deleted. */
    public ValidTimeRange getPortion() {
      return portion;
    }

    /** The pieces in the order of their validity; none if a delete left nothing. */
    public List<Piece> getPieces() {
      return pieces;
    }

    private void appendTo(final StringBuilder json) {
      json.append("{\"nodeKey\":").append(nodeKey).append(',');
      appendRange(json, validity);
      json.append(",\"portion\":{");
      appendRange(json, portion);
      json.append("},\"pieces\":[");
      String separator = "";
      for (final Piece piece : pieces) {
        json.append(separator);
        piece.appendTo(json);
        separator = ",";
      }
      json.append("]}");
    }
  }

  private final Operation operation;
  private final int baseRevision;
  private final int revision;
  private final boolean committed;
  private final int selected;
  private final List<AffectedRecord> records;

  ValidTimeSplitResult(final Operation operation, final int baseRevision, final int revision, final boolean committed,
      final int selected, final List<AffectedRecord> records) {
    this.operation = operation;
    this.baseRevision = baseRevision;
    this.revision = revision;
    this.committed = committed;
    this.selected = selected;
    this.records = List.copyOf(records);
  }

  public Operation getOperation() {
    return operation;
  }

  /** The revision whose records were split. */
  public int getBaseRevision() {
    return baseRevision;
  }

  /** The revision that holds the pieces, or the base revision if no record was affected. */
  public int getRevision() {
    return revision;
  }

  /** Whether {@link #getRevision()} was committed when this result was made. */
  public boolean isCommitted() {
    return committed;
  }

  /** The number of different records the caller named. */
  public int getSelected() {
    return selected;
  }

  /** The number of new records. */
  public int getCreated() {
    int created = 0;
    for (final AffectedRecord record : records) {
      for (final Piece piece : record.pieces) {
        if (piece.role != Role.CHANGED) {
          created++;
        }
      }
    }
    return created;
  }

  /** The number of records that no longer exist. */
  public int getDeleted() {
    return operation == Operation.DELETE
        ? records.size()
        : 0;
  }

  /**
   * The affected records by ascending node key. A selected record that is missing was not affected.
   */
  public List<AffectedRecord> getRecords() {
    return records;
  }

  /**
   * This result for a caller that has committed the split. If no record was affected there was
   * nothing to commit, and the result stays as it is.
   */
  public ValidTimeSplitResult asCommitted() {
    return records.isEmpty()
        ? this
        : new ValidTimeSplitResult(operation, baseRevision, revision, true, selected, records);
  }

  /** The JSON object of VTP-305, with every bound in UTC. */
  public String toJson() {
    final StringBuilder json = new StringBuilder(160 + 512 * records.size());
    json.append("{\"operation\":\"")
        .append(lowerCase(operation))
        .append("\",\"baseRevision\":")
        .append(baseRevision)
        .append(",\"revision\":")
        .append(revision)
        .append(",\"committed\":")
        .append(committed)
        .append(",\"selected\":")
        .append(selected)
        .append(",\"affected\":")
        .append(records.size())
        .append(",\"created\":")
        .append(getCreated())
        .append(",\"deleted\":")
        .append(getDeleted())
        .append(",\"records\":[");
    String separator = "";
    for (final AffectedRecord record : records) {
      json.append(separator);
      record.appendTo(json);
      separator = ",";
    }
    return json.append("]}").toString();
  }

  @Override
  public String toString() {
    return toJson();
  }

  private static void appendRange(final StringBuilder json, final ValidTimeRange range) {
    json.append("\"from\":");
    appendBound(json, range.hasStart(), range.start());
    json.append(",\"to\":");
    appendBound(json, range.hasEnd(), range.end());
  }

  private static void appendBound(final StringBuilder json, final boolean isFinite, final long micros) {
    if (isFinite) {
      json.append('"').append(ValidTimeBounds.format(micros)).append('"');
    } else {
      json.append("null");
    }
  }

  private static String lowerCase(final Enum<?> name) {
    return name.name().toLowerCase(Locale.ROOT);
  }
}
