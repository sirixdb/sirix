package io.sirix.query.json;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.page.NamePage;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Name indexes requested when a resource is created: the REST {@code nameIndex} creation parameter
 * (REST-221) and the {@code nameIndexes} member of the JSON store options object
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option). Each requested field gets one name
 * index restricted to that field, the definition {@code jn:create-name-index($doc, $field)} creates
 * and numbered the way that function numbers it, built in the write transaction that writes the
 * resource's content so the content's commit also stores the indexes.
 *
 * @author Johannes Lichtenberger
 */
public final class NameIndexes {

  private NameIndexes() {
    throw new AssertionError("May not be instantiated!");
  }

  /**
   * Validate the requested fields: none may be empty and none may be named twice (names compare
   * exactly). Validation is separate from creation so callers can refuse a request before anything is
   * created.
   *
   * @param fields the requested fields, in the order their indexes are created
   * @param parameterName the parameter or option the fields came from, named by every refusal
   * @return an unmodifiable copy of {@code fields}
   * @throws IllegalArgumentException naming {@code parameterName} and the value, if a field is empty
   *         or named twice
   */
  public static List<String> requireValidFields(final List<String> fields, final String parameterName) {
    requireNonNull(fields, "fields must not be null");
    requireNonNull(parameterName, "parameterName must not be null");
    final int size = fields.size();
    final Set<String> seen = HashSet.newHashSet(size);
    for (int i = 0; i < size; i++) {
      final String field = requireNonNull(fields.get(i), "field must not be null");
      if (field.isEmpty()) {
        throw new IllegalArgumentException(parameterName + ": a field name must not be empty");
      }
      if (!seen.add(field)) {
        throw new IllegalArgumentException(parameterName + ": field '" + field + "' is named more than once");
      }
    }
    return List.copyOf(fields);
  }

  /**
   * The definition of one name index per field, in field order, allocated against the transaction's
   * current name page. Collecting is separate from creating so that {@link CreationIndexes} can build
   * these together with the valid-time definitions in one traversal of the content.
   *
   * @param resourceSession the resource session the write transaction belongs to
   * @param wtx the open write transaction
   * @param fields the fields, already validated by {@link #requireValidFields(List, String)}
   * @return the definitions to create, empty when {@code fields} is empty
   */
  static Set<IndexDef> nameIndexDefs(final JsonResourceSession resourceSession, final JsonNodeTrx wtx,
      final List<String> fields) {
    requireNonNull(resourceSession, "resourceSession must not be null");
    requireNonNull(wtx, "wtx must not be null");
    requireNonNull(fields, "fields must not be null");
    final int size = fields.size();
    if (size == 0) {
      return Set.of();
    }

    final var storageEngineWriter = wtx.getStorageEngineWriter();
    final NamePage namePage = storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage());
    final Set<IndexDef> defs = new LinkedHashSet<>(size);
    // The first slot is the one jn:create-name-index would take. Slots are taken lowest-first and never
    // reused, so the slots that ever held an index form a prefix and every slot after the first free
    // one is free too (createIndexes refuses a slot that ever held an index, should that not hold).
    // The slot-to-number conversion refuses a slot past the last one, so a request for more indexes
    // than the resource has slots fails there.
    final int firstSlot = namePage.nextUnallocatedSecondaryNameIndex(DatabaseType.JSON);
    for (int i = 0; i < size; i++) {
      final int indexDefNo = IndexDefs.logicalNameIndexDefNoForPhysicalSlot(firstSlot + i, IndexDef.DbType.JSON);
      defs.add(IndexDefs.createSelectiveNameIdxDef(Set.of(new QNm(fields.get(i))), indexDefNo, IndexDef.DbType.JSON));
    }
    return defs;
  }
}
