package io.sirix.query.function.projection;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Type;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathStats;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.query.json.JsonDBItem;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Projection indexes over JSON: names are object keys, and the path summary knows the types. */
public final class JsonProjectionDialect extends ProjectionDialect<JsonNodeReadOnlyTrx, JsonNodeTrx> {

  public static final JsonProjectionDialect INSTANCE = new JsonProjectionDialect();

  private JsonProjectionDialect() {}

  @Override
  String functionPrefix() {
    return "jn";
  }

  @Override
  IndexDef.DbType dbType() {
    return IndexDef.DbType.JSON;
  }

  @Override
  JsonNodeReadOnlyTrx trx(final Item document) {
    return ((JsonDBItem) document).getTrx();
  }

  @Override
  ResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> session(final Item document) {
    return trx(document).getResourceSession();
  }

  @Override
  Path<QNm> path(final StaticContext context, final String declared) {
    return Path.parse(declared, PathParser.Type.JSON);
  }

  @Override
  boolean samePath(final Path<QNm> first, final Path<QNm> second) {
    return first.toString().equals(second.toString());
  }

  @Override
  void requireFields(final List<String> declared, final List<Path<QNm>> fields) {
    final Set<String> seenNames = new HashSet<>();
    for (int field = 0; field < fields.size(); field++) {
      // A path ending in an ARRAY step declares the field's ELEMENTS — a set column. Its column
      // name is the field step before the array layer, so `/[]/genres/[]` is the column `genres`
      // and collides with a scalar `/[]/genres` exactly as it should.
      final String name = columnNameOf(fields.get(field).toString());
      if (name.isEmpty() || "[]".equals(name)) {
        throw new QueryException(
            new QNm("Projected field path '" + declared.get(field) + "' must end in an object-key step, or in an array "
                + "step naming the elements of an array-valued field (for example " + "'/[]/genres/[]')."));
      }
      if (!seenNames.add(name)) {
        throw new QueryException(new QNm("Duplicate projected field name '" + name + "' — column lookup is by trailing "
            + "field name, which must be unique."));
      }
    }
  }

  @Override
  List<Type> defaultTypes(final ResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> session, final int revision,
      final List<Path<QNm>> fields) {
    // INFER from the path summary rather than defaulting to string. Defaulting made every
    // numeric column a string column, whereupon the extractor recorded each value as
    // present-but-UNREPRESENTABLE and the sparse-clean gate — correctly, fail-closed — refused to
    // serve it. The index then built, committed, reported success, and was never used by any
    // numeric predicate, with nothing said unless the query ran with -Dsirix.projDiag=true.
    // The summary already knows what these fields hold; asking it costs one open.
    final List<Type> types = new ArrayList<>(fields.size());
    try (final PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final Path<QNm> field : fields) {
        types.add(inferFieldType(summary, field));
      }
    }
    return types;
  }

  @Override
  void requireBuildable(final ResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> session, final int revision,
      final Path<QNm> records, final List<Path<QNm>> fields, final List<Type> types) {
    try (final PathSummaryReader pathSummary = session.openPathSummary(revision)) {
      assertUnambiguousFieldNames(pathSummary, records, fields);
    }
  }

  /**
   * Rejects declarations the executor could not tell apart at lookup time.
   *
   * <p>
   * Column lookup matches a projected column by its declared path <em>relative to the record set
   * root</em> — {@code ProjectionIndexRegistry.Handle#columnOf} compares the {@code fieldChains} the
   * catalog derives from the definition, so a query dereferencing {@code $r.address.age} produces the
   * token {@code address/age} and simply finds no column when only {@code /[]/age} is projected. A
   * trailing name recurring elsewhere under the record set is therefore NOT ambiguous, and rejecting
   * it would make whole corpora unprojectable for a hazard that no longer exists: the Bluesky corpus
   * of JSONBench carries {@code did} at six paths below {@code commit.record}, none of which any
   * query reads.
   *
   * <p>
   * One case still resolves by bare trailing name: a declared path that is not relativizable against
   * the declared root. {@code ProjectionIndexMetadata#relativeFieldChain} returns {@code null} for
   * it, the chain array carries {@code null} at that slot, and {@code columnOf} degrades to the
   * historical name comparison — so exactly those declarations still have to be name-unambiguous, and
   * exactly those are checked here.
   *
   * <p>
   * Two declared fields may still not share a trailing name; that is a separate rule, enforced by the
   * caller, because the column name is part of the projection's identity rather than of its lookup.
   */
  private static void assertUnambiguousFieldNames(final PathSummaryReader pathSummary, final Path<QNm> rootPath,
      final List<Path<QNm>> fieldPaths) {
    final String declaredRoot = rootPath.toString();
    LongSet rootPcrs = null;
    for (int i = 0; i < fieldPaths.size(); i++) {
      if (ProjectionIndexMetadata.relativeFieldChain(declaredRoot, fieldPaths.get(i).toString()) != null) {
        // Path-qualified: the declared chain is what lookup compares, so it disambiguates itself.
        continue;
      }
      if (rootPcrs == null) {
        rootPcrs = pathSummary.getPCRsForPaths(Set.of(rootPath));
      }
      final String name = columnNameOf(fieldPaths.get(i).toString());
      // A set column is declared at the ARRAY LAYER (`/[]/genres/[]`) while the name resolves to
      // the FIELD node (`/[]/genres`) — different path-summary nodes for one column. Both are
      // "own", or declaring the elements of an array would always report itself as a second
      // occurrence of its own field.
      final Set<Path<QNm>> ownPaths = new HashSet<>();
      ownPaths.add(fieldPaths.get(i));
      final Path<QNm> fieldOfSet = withoutTrailingArraySteps(fieldPaths.get(i));
      if (fieldOfSet != null) {
        ownPaths.add(fieldOfSet);
      }
      final LongSet ownPcrs = pathSummary.getPCRsForPaths(ownPaths);
      final Path<QNm> anyWithName = new Path<QNm>().descendantObjectField(new QNm(name));
      final LongIterator byName = pathSummary.getPCRsForPaths(Set.of(anyWithName)).iterator();
      while (byName.hasNext()) {
        final long pcr = byName.nextLong();
        if (!ownPcrs.contains(pcr) && isUnderAny(pathSummary, pcr, rootPcrs)) {
          throw new QueryException(
              new QNm("Projected field name '" + name + "' is ambiguous: it also occurs at a different "
                  + "path under the record set. Column lookup is by trailing field name, so the "
                  + "projection cannot distinguish the two occurrences."));
        }
      }
    }
  }

  /**
   * The declared path with its trailing array step(s) removed, or {@code null} when it had none.
   *
   * <p>
   * {@code /[]/genres/[]} → {@code /[]/genres}: the field whose elements the column holds.
   */
  private static Path<QNm> withoutTrailingArraySteps(final Path<QNm> path) {
    String text = path.toString();
    boolean trimmed = false;
    while (text.endsWith("/[]")) {
      text = text.substring(0, text.length() - 3);
      trimmed = true;
    }
    return trimmed && !text.isEmpty()
        ? Path.parse(text, PathParser.Type.JSON)
        : null;
  }

  /** Whether the path-summary node {@code pcr} has an ancestor in {@code rootPcrs}. */
  private static boolean isUnderAny(final PathSummaryReader pathSummary, final long pcr, final LongSet rootPcrs) {
    final long saved = pathSummary.getNodeKey();
    try {
      if (!pathSummary.moveTo(pcr)) {
        return false;
      }
      while (pathSummary.moveToParent()) {
        if (rootPcrs.contains(pathSummary.getNodeKey())) {
          return true;
        }
      }
      return false;
    } finally {
      pathSummary.moveTo(saved);
    }
  }

  /**
   * Column name = the last OBJECT-KEY step, skipping any trailing array layers.
   *
   * <p>
   * {@code /[]/genres} and {@code /[]/genres/[]} both name the column {@code genres}: the first
   * declares the field, the second its elements. They are the same column from a query's point of
   * view, and naming them alike is what makes the duplicate check catch declaring both.
   */
  private static String columnNameOf(final String fieldPath) {
    String path = fieldPath;
    while (path.endsWith("/[]")) {
      path = path.substring(0, path.length() - 3);
    }
    return lastStep(path);
  }

  /** Column name = the final object-key step of the (canonical) field path. */
  private static String lastStep(final String fieldPath) {
    final int slash = fieldPath.lastIndexOf('/');
    return slash < 0
        ? fieldPath
        : fieldPath.substring(slash + 1);
  }

  /**
   * The type a field's OBSERVED values imply, from the path summary's statistics.
   *
   * <p>
   * Evidence, in the order it is decisive:
   * <ul>
   * <li>{@code minBytes} set — string values were recorded at this path.</li>
   * <li>{@code doubleTyped} — a floating-point value was seen, so a long column would truncate.</li>
   * <li>a numeric range was recorded ({@code min <= max}) — integral values only.</li>
   * </ul>
   *
   * <p>
   * Falls back to string when the path carries no statistics at all, which is the previous behaviour
   * and the safe direction: a string column holds anything, it just cannot be compared numerically.
   */
  private static Type inferFieldType(final PathSummaryReader summary, final Path<QNm> fieldPath) {
    try {
      final LongIterator pcrs = summary.getPCRsForPaths(Set.of(fieldPath)).iterator();
      while (pcrs.hasNext()) {
        if (!summary.moveTo(pcrs.nextLong())) {
          continue;
        }
        final PathNode node = summary.getPathNode();
        final PathStats stats = node == null
            ? null
            : node.getStats();
        if (stats == null) {
          continue;
        }
        if (stats.minBytes != null) {
          return Type.STR;
        }
        if (stats.doubleTyped) {
          return Type.DBL;
        }
        if (stats.min <= stats.max) {
          return Type.LON;
        }
      }
    } catch (final RuntimeException statsUnavailable) {
      // A resource without path statistics answers nothing here; string is the safe default.
    }
    return Type.STR;
  }
}
