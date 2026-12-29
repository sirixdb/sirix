import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import com.google.gson.stream.JsonReader;
import io.sirix.page.ForcedForms;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;

import static io.brackit.query.util.path.Path.parse;

/**
 * Builds the stores whose bytes docs/ENCODING_GAP.md counts: a load, and behind it commits that
 * update, delete and insert records. Every choice comes from a fixed seed.
 *
 * <pre>
 * GapStores json &lt;new-database-directory&gt; &lt;objects, one per line&gt; &lt;records&gt; &lt;commits&gt; &lt;changes&gt; [index ...]
 * GapStores xml  &lt;new-database-directory&gt; &lt;document&gt; &lt;commits&gt; &lt;changes&gt;
 * </pre>
 *
 * An index is {@code cas:STR:/[]/a}, or {@code column:LON:/[]/a} for a column of one projection.
 * Properties: {@code gap.versioning}, {@code gap.hash}, {@code gap.dewey}, {@code gap.rows}.
 */
public final class GapStores {

  private static final String RESOURCE = "r";
  private static final long SEED = 20261229L;
  private static final int FLUSH_NODES = 131_072;

  private GapStores() {}

  public static void main(final String[] args) throws Exception {
    final Path path = Path.of(args[1]).toAbsolutePath();
    if (Files.exists(path)) {
      throw new IllegalArgumentException("refusing to overwrite " + path);
    }
    Files.createDirectories(path.getParent());
    if (Boolean.getBoolean("gap.rows")) {
      // Each document page in the row form, also where it saves too little for the rule of FMT-265.
      ForcedForms.rows();
    }
    if (args[0].equals("json")) {
      final List<String> indexes = List.of(args).subList(6, args.length);
      json(path, Path.of(args[2]), Integer.parseInt(args[3]), Integer.parseInt(args[4]), Integer.parseInt(args[5]), indexes);
    } else if (args[0].equals("xml")) {
      xml(path, Path.of(args[2]), Integer.parseInt(args[3]), Integer.parseInt(args[4]));
    } else {
      throw new IllegalArgumentException("unknown store " + args[0]);
    }
    System.exit(0);
  }

  private static ResourceConfiguration configuration() {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .storeDiffs(false)
                                .buildPathSummary(true)
                                .useDeweyIDs(Boolean.getBoolean("gap.dewey"))
                                .hashType(HashType.fromString(System.getProperty("gap.hash", "NONE")))
                                .versioningApproach(VersioningType.fromString(System.getProperty("gap.versioning", "SLIDING_SNAPSHOT")))
                                .build();
  }

  private static BufferedReader lines(final Path file) throws IOException {
    // The public ClickBench file has bytes that are no UTF-8. They become U+FFFD, as in every reader of the kits.
    return new BufferedReader(new InputStreamReader(Files.newInputStream(file), StandardCharsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPLACE).onUnmappableCharacter(CodingErrorAction.REPLACE)), 1 << 20);
  }

  /** The first records of a file as one array. */
  private static final class ArrayOfLines extends Reader {
    private final BufferedReader source;
    private int left;
    private String now = "[";
    private int at;

    ArrayOfLines(final BufferedReader source, final int records) {
      this.source = source;
      left = records;
    }

    @Override
    public int read(final char[] target, final int offset, final int length) throws IOException {
      if (at == now.length()) {
        if (left < 0) {
          return -1;
        }
        final String line = left == 0 ? null : source.readLine();
        if (line == null) {
          now = "]";
          left = -1;
        } else {
          now = left-- == 1 ? line : line + ",";
        }
        at = 0;
      }
      final int taken = Math.min(length, now.length() - at);
      now.getChars(at, at + taken, target, offset);
      at += taken;
      return taken;
    }

    @Override
    public void close() {}
  }

  private static void json(final Path path, final Path file, final int records, final int commits, final int changes,
      final List<String> indexes) throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path); BufferedReader source = lines(file)) {
      database.createResource(configuration());
      // The transaction of an import: it flushes its pages in the middle, and the dictionaries of a projection grow in
      // steps of a limited size.
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx(FLUSH_NODES, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final JsonIndexController indexController = session.getWtxIndexController(wtx.getRevisionNumber());
        final Set<IndexDef> definitions = definitions(indexes);
        // The projection comes before the load, as in the loaders of the kits, and is filled by it.
        for (final IndexDef definition : definitions) {
          if (definition.isProjectionIndex()) {
            indexController.createProjectionIndexAtLoadStart(definition, wtx, records);
          }
        }
        definitions.removeIf(IndexDef::isProjectionIndex);
        final JsonReader all = new JsonReader(new ArrayOfLines(source, records));
        all.setLenient(true);
        wtx.insertSubtreeAsFirstChild(all, JsonNodeTrx.Commit.NO);
        if (!definitions.isEmpty()) {
          indexController.createIndexes(definitions, wtx);
        }
        wtx.commit();
        System.out.println("loaded, last node key " + wtx.getMaxNodeKey());
      }
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        final long array = wtx.getNodeKey();
        final LongArrayList objects = new LongArrayList(records);
        for (boolean more = wtx.moveToFirstChild(); more; more = wtx.moveToRightSibling()) {
          objects.add(wtx.getNodeKey());
        }
        final SplittableRandom random = new SplittableRandom(SEED);
        for (int commit = 0; commit < commits; commit++) {
          for (int change = 0; change < changes; change++) {
            final int what = random.nextInt(10);
            if (what == 0) {
              final int at = random.nextInt(objects.size());
              wtx.moveTo(objects.getLong(at));
              wtx.remove();
              objects.set(at, objects.getLong(objects.size() - 1));
              objects.size(objects.size() - 1);
            } else if (what < 4) {
              final String line = source.readLine();
              if (line == null) {
                throw new IllegalArgumentException("the file has too few records");
              }
              final JsonReader one = JsonShredder.createStringReader(line);
              one.setLenient(true);
              wtx.moveTo(array);
              wtx.insertSubtreeAsLastChild(one, JsonNodeTrx.Commit.NO);
              wtx.moveTo(array);
              wtx.moveToLastChild();
              objects.add(wtx.getNodeKey());
            } else {
              update(wtx, objects.getLong(random.nextInt(objects.size())), random);
            }
          }
          wtx.commit();
        }
        System.out.println("done, last node key " + wtx.getMaxNodeKey() + ", records " + objects.size());
      }
    }
  }

  /** Change one text or number somewhere in an object: a number by one unit, a text by the one of its next visit. */
  private static void update(final JsonNodeTrx wtx, final long object, final SplittableRandom random) {
    wtx.moveTo(object);
    final long descendants = wtx.getDescendantCount();
    for (int tries = 0; tries < 50; tries++) {
      if (!wtx.moveTo(object + 1 + (descendants > 0 ? random.nextLong(descendants) : 0))) {
        continue;
      }
      if (wtx.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
        final Number number = wtx.getNumberValue();
        if (number instanceof Integer value && value < Integer.MAX_VALUE) {
          wtx.setNumberValue(value + 1);
        } else if (number instanceof Long value && value < Long.MAX_VALUE) {
          wtx.setNumberValue(value + 1);
        } else {
          final BigDecimal decimal = new BigDecimal(number.toString());
          final BigDecimal next = decimal.add(BigDecimal.ONE.movePointLeft(decimal.scale()));
          wtx.setNumberValue(number instanceof BigDecimal ? next : (Number) next.doubleValue());
        }
        return;
      }
      if (wtx.getKind() == NodeKind.OBJECT_NAMED_STRING && !wtx.getValue().isEmpty()) {
        final StringBuilder text = new StringBuilder(wtx.getValue());
        final int at = random.nextInt(text.length());
        if (text.charAt(at) < 0x80) {
          text.setCharAt(at, (char) ('a' + random.nextInt(26)));
          wtx.setStringValue(text.toString());
          return;
        }
      }
    }
  }

  private static Set<IndexDef> definitions(final List<String> indexes) {
    final Set<IndexDef> definitions = new LinkedHashSet<>();
    final List<io.brackit.query.util.path.Path<QNm>> columns = new ArrayList<>();
    final List<Type> types = new ArrayList<>();
    int cas = 0;
    for (final String index : indexes) {
      final String[] part = index.split(":", 3);
      final Type type = switch (part[1]) {
        case "STR" -> Type.STR;
        case "INR" -> Type.INR;
        case "LON" -> Type.LON;
        case "DBL" -> Type.DBL;
        case "DATI" -> Type.DATI;
        default -> throw new IllegalArgumentException("unknown type " + part[1]);
      };
      final io.brackit.query.util.path.Path<QNm> at = parse(part[2], PathParser.Type.JSON);
      if (part[0].equals("cas")) {
        definitions.add(IndexDefs.createCASIdxDef(false, type, Set.of(at), cas++, IndexDef.DbType.JSON));
      } else {
        columns.add(at);
        types.add(type);
      }
    }
    if (!columns.isEmpty()) {
      definitions.add(IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON), columns, types, 0, IndexDef.DbType.JSON));
    }
    return definitions;
  }

  private static void xml(final Path path, final Path file, final int commits, final int changes) throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path); FileInputStream in = new FileInputStream(file.toFile())) {
      database.createResource(configuration());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(XmlShredder.createFileReader(in), XmlNodeTrx.Commit.No);
        wtx.commit();
        final long last = wtx.getMaxNodeKey();
        System.out.println("loaded, last node key " + last);
        final SplittableRandom random = new SplittableRandom(SEED);
        for (int commit = 0; commit < commits; commit++) {
          for (int change = 0; change < changes; ) {
            if (!wtx.moveTo(2 + random.nextLong(last - 2))) {
              continue;
            }
            final NodeKind kind = wtx.getKind();
            final int what = random.nextInt(10);
            if (kind == NodeKind.TEXT && what > 1) {
              final StringBuilder text = new StringBuilder(wtx.getValue());
              text.setCharAt(random.nextInt(text.length()), (char) ('a' + random.nextInt(26)));
              wtx.setValue(text.toString());
              change++;
            } else if (kind == NodeKind.ELEMENT && what > 6 && wtx.getDescendantCount() < 20) {
              if (what == 7) {
                wtx.remove();
              } else if (!copy(wtx)) {
                continue;
              }
              change++;
            }
          }
          wtx.commit();
        }
        System.out.println("done, last node key " + wtx.getMaxNodeKey());
      }
    }
  }

  /** Put a copy of the committed subtree of this element behind it. */
  private static boolean copy(final XmlNodeTrx wtx) {
    final XmlResourceSession session = wtx.getResourceSession();
    try (XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(session.getMostRecentRevisionNumber())) {
      if (!source.moveTo(wtx.getNodeKey()) || source.getDescendantCount() > 20) {
        return false;
      }
      wtx.copySubtreeAsRightSibling(source);
      return true;
    }
  }
}
