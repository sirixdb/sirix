package io.sirix.query.json;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.JsonStore;
import io.brackit.query.jdm.json.Object;
import io.sirix.access.MutationGate;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.query.ImplicitRevisionResolver;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

/**
 * Database store.
 */
public interface JsonDBStore extends JsonStore, AutoCloseable {

  /**
   * The database directory {@code name} resolves to, or {@code null} when this store cannot name one.
   *
   * <p>
   * A guarded mutation holds {@link MutationGate} on this path across its authorization check and its
   * write, so a concurrent create, replace or remove cannot come between them. A store that answers
   * {@code null} is not participating in that ordering.
   * </p>
   */
  default Path databaseDirectory(final String name) {
    return null;
  }

  /**
   * The revision a selection reads when the query names none (QRY-801): the most recent one unless
   * this store was given another resolver.
   */
  default ImplicitRevisionResolver implicitRevisions() {
    return ImplicitRevisionResolver.MOST_RECENT;
  }

  JsonDBStore addDatabase(JsonDBCollection jsonDBCollection, Database<JsonResourceSession> database);

  JsonDBStore removeDatabase(Database<JsonResourceSession> database);

  void registerWriteSession(JsonResourceSession session);

  /**
   * Roll back and close every writer this store holds through {@link #registerWriteSession}, and
   * forget their sessions. {@link #close()} commits such a writer, because an embedded caller may own
   * it; a caller that owns the store for one request calls this method before the close when the
   * request failed (REST-227). What is committed already stays. The store remains usable.
   *
   * @param failure why the changes are given up; a failure to roll back is attached to it as
   *        suppressed and leaves the writer uncommitted
   */
  void rollbackWriters(Throwable failure);

  @Override
  JsonDBCollection lookup(String name);

  /**
   * Create an empty database.
   *
   * <p>
   * Every {@code create} of a store creates a new database. It refuses a name that is taken, before
   * it reads its input, and a creation that fails leaves the name free (JAPI-311). To replace a
   * database, {@link #drop(String)} it first; to add a resource, {@link #lookup(String)} it and add
   * to it.
   *
   * @param name the name of the new database
   * @return the created collection
   * @throws DocumentException if the name is taken, or the filesystem refuses the creation
   */
  @Override
  JsonDBCollection create(String name);

  @Override
  JsonDBCollection create(String collName, Path path);

  JsonDBCollection create(String collName, Path path, Object options);

  @Override
  JsonDBCollection createFromPaths(String collName, Stream<Path> paths);

  JsonDBCollection create(String collName, String optResName, Path path);

  JsonDBCollection create(String collName, String optResName, Path path, Object options);

  @Override
  JsonDBCollection create(String collName, String path);

  JsonDBCollection create(String collName, String path, Object options);

  JsonDBCollection create(String collName, String optResName, String json);

  JsonDBCollection create(String collName, String optResName, String json, Object options);

  JsonDBCollection create(String collName, String optResName, JsonReader json);

  JsonDBCollection create(String collName, String optResName, JsonReader json, Object options);

  JsonDBCollection create(String collName, Set<JsonReader> json);

  JsonDBCollection create(String collName, Set<JsonReader> json, Object options);

  JsonDBCollection createFromUris(String collName, List<String> uris, Object options);

  @Override
  JsonDBCollection createFromJsonStrings(String collName, Stream<Str> jsons);

  /**
   * Create a collection from a stream of JSON strings, one resource per string, applying the given
   * resource-creation options (e.g. valid-time configuration) to every created resource.
   *
   * @param collName the collection/database name
   * @param jsons the JSON fragments
   * @param options the resource-creation options
   * @return the created collection
   */
  default JsonDBCollection createFromJsonStrings(String collName, Stream<Str> jsons, Object options) {
    return createFromJsonStrings(collName, jsons);
  }

  @Override
  void drop(String name);

  /**
   * Drop a collection's bound database while retaining its logical name. Authorization decorators
   * must check {@code name} and forward both arguments; they must not derive the authorization name
   * from {@code databasePath} or resolve a new target from {@code name}.
   *
   * @param name the logical collection name used for authorization and statistics invalidation
   * @param databasePath the physical database path bound to the collection
   */
  void drop(String name, Path databasePath);

  @Override
  void makeDir(String path);

  @Override
  void close();

  JsonNodeTrx beginImportTrx(JsonResourceSession resourceSession);

  Options options();
}
