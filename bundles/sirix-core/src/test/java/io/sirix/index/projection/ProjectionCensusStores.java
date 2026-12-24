/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import static io.brackit.query.util.path.Path.parse;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;

import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Builds the two order stores {@link ProjectionColumnCensus} counts beside SH1: one JSON and one
 * XML resource with real times of day, sparse codes and wide identifiers, followed by small
 * commits.
 *
 * <pre>
 * java ... ProjectionCensusStores json|xml directory rows commits rowsPerCommit
 * </pre>
 */
public final class ProjectionCensusStores {

  static final String RESOURCE = "orders";
  private static final long FIRST_SECOND = Instant.parse("2024-01-01T06:13:07Z").getEpochSecond();
  private static final int SECONDS_PER_DAY = 86_400;
  private static final int[] STATUS = {100, 200, 201, 304, 404, 500, 503, 900};
  private static final DateTimeFormatter SECOND =
      DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

  /** Field name and type, in column order. */
  private static final String[] FIELDS =
      {"id", "created", "updated", "slot", "due", "amount", "price", "status", "customer", "qty"};

  private final SplittableRandom random = new SplittableRandom(20261224L);
  private final long[] customers = new long[200];
  private long clock = FIRST_SECOND;

  private ProjectionCensusStores() {
    for (int i = 0; i < customers.length; i++) {
      customers[i] = random.nextLong() >>> 1;
    }
  }

  public static void main(final String[] args) {
    if (args.length != 5) {
      throw new IllegalArgumentException("usage: json|xml directory rows commits rowsPerCommit");
    }
    final Path directory = Path.of(args[1]);
    final int rows = Integer.parseInt(args[2]);
    final int commits = Integer.parseInt(args[3]);
    final int perCommit = Integer.parseInt(args[4]);
    if (args[0].equals("json")) {
      new ProjectionCensusStores().json(directory, rows, commits, perCommit);
    } else {
      new ProjectionCensusStores().xml(directory, rows);
    }
  }

  private static Type type(final String field) {
    return switch (field) {
      case "created", "updated", "slot", "due" -> Type.DATI;
      default -> Type.LON;
    };
  }

  /** One row's values in {@link #FIELDS} order; every time keeps its second. */
  private String[] row(final int id) {
    clock += 1 + random.nextInt(75);
    final long updated = clock + random.nextInt(30 * SECONDS_PER_DAY);
    final long slot = (clock / 900 + random.nextInt(2_000)) * 900;
    final long due = (clock / SECONDS_PER_DAY + 14 + random.nextInt(60)) * SECONDS_PER_DAY;
    return new String[] {Integer.toString(id), SECOND.format(Instant.ofEpochSecond(clock)),
        SECOND.format(Instant.ofEpochSecond(updated)), SECOND.format(Instant.ofEpochSecond(slot)),
        SECOND.format(Instant.ofEpochSecond(due)), Integer.toString(100 + random.nextInt(500_000)),
        Integer.toString(50 * (20 + random.nextInt(4_000))), Integer.toString(STATUS[random.nextInt(STATUS.length)]),
        Long.toString(customers[random.nextInt(customers.length)]), Integer.toString(1 + random.nextInt(12))};
  }

  private static IndexDef definition(final String root, final PathParser.Type syntax, final IndexDef.DbType dbType) {
    final var paths = Arrays.stream(FIELDS).map(field -> parse(root + "/" + field, syntax)).toList();
    final List<Type> types = Arrays.stream(FIELDS).map(ProjectionCensusStores::type).toList();
    return IndexDefs.createProjectionIdxDef(parse(root, syntax), paths, types, 0, dbType);
  }

  private void json(final Path directory, final int rows, final int commits, final int perCommit) {
    final StringBuilder text = new StringBuilder(rows * 240).append('[');
    for (int id = 1; id <= rows; id++) {
      text.append(id == 1
          ? ""
          : ",").append(object(row(id)));
    }
    text.append(']');
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (var database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeDiffs(false).build());
      try (var session = database.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.toString()), JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(wtx.getRevisionNumber())
               .createIndexes(Set.of(definition("/[]", PathParser.Type.JSON, IndexDef.DbType.JSON)), wtx);
        wtx.commit();
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        final long array = wtx.getNodeKey();
        wtx.moveToFirstChild();
        final long[] keys = new long[rows];
        for (int i = 0; i < rows; i++) {
          keys[i] = wtx.getNodeKey();
          wtx.moveToRightSibling();
        }
        for (int commit = 0; commit < commits; commit++) {
          for (int change = 0; change < perCommit; change++) {
            wtx.moveTo(keys[random.nextInt(rows)]);
            wtx.moveToFirstChild();
            for (int field = 0; field < 5; field++) {
              wtx.moveToRightSibling();
            }
            wtx.setNumberValue(100 + random.nextInt(500_000));
          }
          wtx.moveTo(array);
          wtx.commit();
        }
      }
    }
  }

  private static String object(final String[] cells) {
    final StringBuilder text = new StringBuilder(240).append('{');
    for (int field = 0; field < FIELDS.length; field++) {
      final String quote = type(FIELDS[field]) == Type.DATI
          ? "\""
          : "";
      text.append(field == 0
          ? "\""
          : ",\"").append(FIELDS[field]).append("\":").append(quote).append(cells[field]).append(quote);
    }
    return text.append('}').toString();
  }

  private void xml(final Path directory, final int rows) {
    final StringBuilder text = new StringBuilder(rows * 300).append("<orders>");
    for (int id = 1; id <= rows; id++) {
      final String[] cells = row(id);
      text.append("<order>");
      for (int field = 0; field < FIELDS.length; field++) {
        text.append('<').append(FIELDS[field]).append('>').append(cells[field]);
        text.append("</").append(FIELDS[field]).append('>');
      }
      text.append("</order>");
    }
    text.append("</orders>");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (var session = database.beginResourceSession(RESOURCE); var wtx = session.beginNodeTrx()) {
        new XmlShredder.Builder(wtx, XmlShredder.createStringReader(text.toString()),
            InsertPosition.AS_FIRST_CHILD).build().call();
        session.getWtxIndexController(wtx.getRevisionNumber())
               .createIndexes(Set.of(definition("/orders/order", PathParser.Type.XML, IndexDef.DbType.XML)), wtx);
        wtx.commit();
      }
    }
  }
}
