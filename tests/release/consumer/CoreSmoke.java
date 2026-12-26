import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import java.io.StringWriter;
import java.nio.file.Path;

/**
 * The embedded round trip against the core API of a published jar (spec: OPS-104). The expected
 * output is in ../smoke-jars.sh. A second argument names the axis class that answers the query, so
 * the same steps cover the axes of sirix-kotlin-api.
 */
public final class CoreSmoke {
  private static final String RESOURCE = "products";
  private static final String ORIGINAL =
      "[{\"id\":1,\"name\":\"keyboard\",\"price\":49.9},{\"id\":2,\"name\":\"mouse\",\"price\":19.9}]";
  private static final String ADDED = "{\"id\":3,\"name\":\"monitor\",\"price\":199}";

  public static void main(final String[] args) throws Exception {
    final Path path = Path.of(args[0]);
    final String axis = args.length > 1
        ? args[1]
        : null;
    if (!Databases.createJsonDatabase(new DatabaseConfiguration(path))) {
      throw new IllegalStateException("The database exists already: " + path);
    }
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(ORIGINAL), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        System.out.println("store: revision " + session.getMostRecentRevisionNumber());
        System.out.println("query: " + lastString(session, axis));
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(ADDED), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        System.out.println("change: revision " + session.getMostRecentRevisionNumber());
        System.out.println("diff: " + new BasicJsonDiff(database.getName()).generateDiff(session, 1, 2));
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.revertTo(1);
          writer.commit("undo");
        }
        System.out.println("revert: revision " + session.getMostRecentRevisionNumber());
      }
    }
    try (final var database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        final var json = new StringWriter();
        JsonSerializer.newBuilder(session, json, revision).build().call();
        System.out.println("reopen: " + revision + " " + json);
      }
    }
  }

  /** The last string value in document order: the name of the second product. */
  private static String lastString(final JsonResourceSession session, final String axisClass) throws Exception {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      if (axisClass == null) {
        return lastString(new DescendantAxis(reader), reader);
      }
      final var axis = (AbstractAxis) Class.forName(axisClass).getConstructor(ResourceSession.class).newInstance(session);
      try (final var cursor = (JsonNodeReadOnlyTrx) axis.getCursor()) {
        return lastString(axis, cursor);
      }
    }
  }

  private static String lastString(final AbstractAxis axis, final JsonNodeReadOnlyTrx cursor) {
    String last = null;
    while (axis.hasNext()) {
      cursor.moveTo(axis.nextLong());
      if (cursor.isStringValue()) {
        last = cursor.getValue();
      }
    }
    return last;
  }
}
