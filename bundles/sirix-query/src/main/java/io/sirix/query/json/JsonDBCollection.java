package io.sirix.query.json;

import com.google.gson.stream.JsonReader;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jdm.json.TemporalJsonCollection;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;

import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * A JSON database collection backed by a Sirix {@link Database}.
 *
 * <p>
 * This is an interface (implemented by {@link JsonDBCollectionImpl}) so that cross-cutting concerns
 * can be layered on by composition/delegation rather than by subclassing the concrete
 * implementation. In particular the REST layer wraps a collection in an authorization-checking
 * decorator that delegates every read to the real collection and re-checks the caller's role on the
 * mutating methods.
 *
 * <p>
 * The brackit {@link TemporalJsonCollection} supertype already declares the standard collection
 * operations ({@code getDocument*}, {@code getDocuments}, {@code getDocumentCount}, {@code add},
 * {@code delete}, {@code remove}, {@code getName}); this interface only adds the Sirix-specific
 * accessors, resource-named {@code add} overloads and batch append operations.
 */
public interface JsonDBCollection extends TemporalJsonCollection<JsonDBItem>, AutoCloseable {

  /**
   * Get the underlying Sirix {@link Database}.
   *
   * @return the Sirix {@link Database}
   */
  Database<JsonResourceSession> getDatabase();

  /**
   * Get the unique ID.
   *
   * @return the unique ID
   */
  int getID();

  /**
   * Get the {@link JsonDBStore} this collection belongs to.
   *
   * @return the {@link JsonDBStore}, or {@code null} if not set
   */
  JsonDBStore getJsonDBStore();

  /**
   * Set the {@link JsonDBStore} this collection belongs to.
   *
   * @param jsonDBStore the store
   * @return this collection
   */
  JsonDBCollection setJsonDBStore(JsonDBStore jsonDBStore);

  /**
   * Add a resource to the collection from a JSON reader with the given options.
   *
   * @param resourceName the resource name
   * @param reader the JSON reader
   * @param options the resource options
   * @return the stored document
   */
  JsonDBItem add(String resourceName, JsonReader reader, Object options);

  /**
   * Add a resource to the collection from a JSON reader.
   *
   * @param resourceName the resource name
   * @param reader the JSON reader
   * @return the stored document
   */
  JsonDBItem add(String resourceName, JsonReader reader);

  void importResource(String resourceName, @Nullable JsonReader reader, Object options);

  void addAll(List<JsonReader> readers, Object options);

  void addAllFromUris(List<String> uris, Object options);

  /**
   * The documents of every revision valid between {@code from} and {@code to}, in ascending revision
   * order, each owning its own reader.
   *
   * <p>
   * Both instants resolve against one committed revision ceiling, so two instants inside the same
   * commit window yield a single document. A revision that holds no JSON document — one committed
   * after its top-level object or array was removed — contributes no item, so a range of only such
   * revisions yields the empty sequence. {@code null} reports that no revision exists at {@code from}
   * because the resource was created later. No reader opened by an unsuccessful call escapes it.
   *
   * <p>
   * This is a read, so a decorator that guards mutations delegates it like every other read.
   *
   * @param resourceName the resource to read
   * @param from the inclusive start instant
   * @param to the inclusive end instant, at or after {@code from}
   * @return the documents of the range, or {@code null} if the resource did not exist at {@code from}
   * @throws IllegalArgumentException if {@code to} precedes {@code from}
   */
  @Nullable
  Sequence openRevisions(String resourceName, Instant from, Instant to);

  @Override
  void close();
}
