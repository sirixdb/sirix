import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;

import static io.brackit.query.util.path.Path.parse;

/**
 * Builds the two stores the HOT leaf census reads beside SH1: a JSON order log whose timestamps are
 * times of day (half of them whole seconds, half milliseconds), and an XML catalogue. Every value
 * comes from a fixed seed, so two runs of one build write the same bytes.
 *
 * <p>
 * Usage: {@code HotLeafStores <json|xml> <new-database-directory> <records> [commits [changes]]}
 */
public final class HotLeafStores {

  private static final String RESOURCE = "r";
  private static final long EPOCH = 1_767_225_600L; // 2026-01-01T00:00:00Z
  private static final String[] STATUS = {"open", "paid", "shipped", "returned", "cancelled"};

  private HotLeafStores() {}

  public static void main(final String[] args) throws Exception {
    if (args.length < 3 || args.length > 5) {
      System.err.println("Usage: HotLeafStores <json|xml> <new-database-directory> <records> [commits [changes]]");
      System.exit(2);
      return;
    }
    final Path path = Path.of(args[1]).toAbsolutePath();
    if (Files.exists(path)) {
      throw new IllegalArgumentException("refusing to overwrite " + path);
    }
    Files.createDirectories(path.getParent());
    final int records = Integer.parseInt(args[2]);
    final int commits = args.length >= 4 ? Integer.parseInt(args[3]) : 10;
    final int changes = args.length == 5 ? Integer.parseInt(args[4]) : Math.max(1, records / 200);
    switch (args[0]) {
      case "json" -> json(path, records, commits, changes);
      case "xml" -> xml(path, records, commits, changes);
      default -> throw new IllegalArgumentException("unknown store " + args[0]);
    }
  }

  private static String instant(final SplittableRandom random, final long second) {
    final long millis = random.nextBoolean() ? random.nextInt(1000) : 0;
    return Instant.ofEpochSecond(second, millis * 1_000_000L).toString();
  }

  private static void appendOrder(final StringBuilder out, final SplittableRandom random, final int id) {
    final long placed = EPOCH + id * 37L + random.nextInt(600);
    final long until = placed + 3_600 + random.nextInt(30 * 86_400);
    out.append("{\"id\":").append(id)
       .append(",\"customer\":").append(random.nextInt(20_000))
       .append(",\"status\":\"").append(STATUS[random.nextInt(STATUS.length)])
       .append("\",\"url\":\"https://shop.example/item/").append(random.nextInt(50_000)).append("/detail")
       .append("\",\"amount\":").append(random.nextInt(1_000_000) / 100.0)
       .append(",\"at\":\"").append(instant(random, placed))
       .append("\",\"vf\":\"").append(instant(random, placed))
       .append("\",\"vt\":\"").append(instant(random, until)).append("\"}");
  }

  private static IndexDef cas(final String path, final Type type, final int id, final IndexDef.DbType db) {
    final PathParser.Type parser = db == IndexDef.DbType.JSON ? PathParser.Type.JSON : PathParser.Type.XML;
    return IndexDefs.createCASIdxDef(false, type, Set.of(parse(path, parser)), id, db);
  }

  private static void json(final Path path, final int records, final int commits, final int changes)
      throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).validTimePaths("vf", "vt").storeDiffs(false)
                                                   .buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        final SplittableRandom random = new SplittableRandom(20261224L);
        final StringBuilder text = new StringBuilder(records * 220).append('[');
        for (int id = 1; id <= records; id++) {
          if (id > 1) {
            text.append(',');
          }
          appendOrder(text, random, id);
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.append(']').toString()), JsonNodeTrx.Commit.NO);
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, wtx, path.getFileName().toString());
        final IndexDef.DbType db = IndexDef.DbType.JSON;
        final int free = wtx.getStorageEngineWriter().getCASPage(wtx.getStorageEngineWriter().getActualRevisionRootPage())
                            .nextUnallocatedIndex();
        final Set<IndexDef> definitions = new LinkedHashSet<>(List.of(cas("/[]/id", Type.INR, free, db),
            cas("/[]/customer", Type.INR, free + 1, db), cas("/[]/status", Type.STR, free + 2, db),
            cas("/[]/url", Type.STR, free + 3, db), cas("/[]/amount", Type.DBL, free + 4, db),
            cas("/[]/at", Type.DATI, free + 5, db), IndexDefs.createPathIdxDef(Set.of(), 0, db),
            IndexDefs.createNameIdxDef(0, db)));
        definitions.add(IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/id", PathParser.Type.JSON), parse("/[]/customer", PathParser.Type.JSON),
                parse("/[]/status", PathParser.Type.JSON), parse("/[]/at", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0, db));
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(definitions, wtx);
        wtx.commit();
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        final long array = wtx.getNodeKey();
        int next = records;
        for (int commit = 0; commit < commits; commit++) {
          final StringBuilder one = new StringBuilder(256);
          for (int i = 0; i < changes; i++) {
            one.setLength(0);
            appendOrder(one, random, ++next);
            wtx.moveTo(array);
            wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(one.toString()), JsonNodeTrx.Commit.NO);
          }
          wtx.commit();
        }
      }
    }
  }

  private static void appendItem(final StringBuilder out, final SplittableRandom random, final int id) {
    out.append("<item id=\"").append(id).append("\" sku=\"SKU-").append(100_000 + random.nextInt(800_000))
       .append("\"><price>").append(random.nextInt(100_000) / 100.0).append("</price><added>")
       .append(instant(random, EPOCH + random.nextInt(86_400 * 90))).append("</added></item>");
  }

  private static void xml(final Path path, final int records, final int commits, final int changes)
      throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx wtx = session.beginNodeTrx()) {
        final SplittableRandom random = new SplittableRandom(20261224L);
        final StringBuilder text = new StringBuilder(records * 120).append("<catalog>");
        for (int id = 1; id <= records; id++) {
          appendItem(text, random, id);
        }
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text.append("</catalog>").toString()),
            XmlNodeTrx.Commit.No);
        final IndexDef.DbType db = IndexDef.DbType.XML;
        session.getWtxIndexController(wtx.getRevisionNumber())
               .createIndexes(new LinkedHashSet<>(List.of(cas("/catalog/item/@id", Type.INR, 0, db),
                   cas("/catalog/item/@sku", Type.STR, 1, db), cas("/catalog/item/price", Type.DEC, 2, db),
                   cas("/catalog/item/added", Type.DATI, 3, db), IndexDefs.createPathIdxDef(Set.of(), 0, db),
                   IndexDefs.createNameIdxDef(0, db))), wtx);
        wtx.commit();
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        final long catalog = wtx.getNodeKey();
        int next = records;
        for (int commit = 0; commit < commits; commit++) {
          for (int i = 0; i < changes; i++) {
            wtx.moveTo(catalog);
            wtx.insertElementAsFirstChild(new QNm("item"));
            wtx.insertAttribute(new QNm("id"), Integer.toString(++next));
            wtx.moveToParent();
            wtx.insertAttribute(new QNm("sku"), "SKU-" + (100_000 + random.nextInt(800_000)));
          }
          wtx.commit();
        }
      }
    }
  }
}
