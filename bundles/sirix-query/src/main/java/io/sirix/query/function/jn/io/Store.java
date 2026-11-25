package io.sirix.query.function.jn.io;

import com.google.gson.stream.JsonReader;
import io.brackit.query.QueryContext;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jdm.type.AnyJsonItemType;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.module.StaticContext;
import io.brackit.query.node.stream.ArrayStream;
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.sirix.access.MutationGate;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.RetiredStoreFlag;
import io.sirix.query.function.ImportInput;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.function.FreeResourceName;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * <p>
 * Function for storing a document in a collection/database. The Supported signature is:
 * </p>
 *
 * <pre>
 * <code>jn:store($coll as xs:string, $res as xs:string?, $fragments as xs:string*) as json-item()?</code>
 * <code>jn:store($coll as xs:string, $res as xs:string?, $fragments as xs:string*, $options as object()?) as json-item()?</code>
 * </pre>
 *
 * <p>
 * The function adds a resource: a name that is already taken is refused with
 * {@code SIRIXDBF0006} and nothing is written. Replacing one is
 * {@code jn:replace-resource}; the removed {@code $create-new} argument is refused with a
 * migration message (docs/STORE_LOAD_FUNCTIONS_SPEC.md). The fourth parameter is declared
 * {@code item()?} rather than {@code object()?} for exactly that reason: the function must see a
 * boolean there to answer with that message instead of a bare type error.
 * </p>
 *
 * @author Johannes Lichtenberger
 *
 */
@FunctionAnnotation(
    description = "Store the given fragments in a collection. "
        + "A missing collection is created. In an existing collection a new resource name is added "
        + "and every other resource is kept; an existing name is refused with SIRIXDBF0006 "
        + "without writes. "
        + "Several fragments are added under new automatic names. No call drops a collection or "
        + "replaces a resource: use jn:replace-resource to replace one, jn:drop-resource to remove "
        + "one, and jn:import to write into an existing resource.",
    parameters = {"$coll", "$res", "$fragments", "$options"})
public final class Store extends AbstractFunction {

  /** Store function name. */
  public final static QNm STORE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "store");

  /** Constructor for the three-argument form. */
  public Store() {
    this(STORE);
  }

  /**
   * Constructor for the three-argument form.
   *
   * @param name the function name
   */
  public Store(final QNm name) {
    super(name, baseSignature(), true);
  }

  /** The three-argument signature: collection, resource and the fragments to add. */
  public static Signature baseSignature() {
    return new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany));
  }

  /** The four-argument signature: the fourth argument is the options object, never a flag. */
  public static Signature optionsSignature() {
    return new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany),
        // item()? rather than object()?: the removed $create-new argument sat in this position, so
        // the function must see a boolean here and answer with the migration message instead of
        // letting the signature's type conversion refuse it with a bare type error.
        new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrOne));
  }

  /**
   * Constructor.
   *
   * @param name the name of the function
   * @param signature the signature of the function
   */
  public Store(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    try {

      final String collectionName = FunUtil.getString(args, 0, "collectionName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resourceName", "resource", null, false);
      final Sequence resources = args[2];
      final Object options;
      final JsonDBStore store = (JsonDBStore) ctx.getJsonItemStore();

      if (resources == null) {
        throw new QueryException(new QNm("No sequence of nodes specified!"));
      }

      if (args.length >= 4 && args[3] != null) {
        // The fourth argument used to be $create-new: refuse the retired call rather than reading
        // a flag as the options object (docs/STORE_LOAD_FUNCTIONS_SPEC.md).
        RetiredStoreFlag.refuseBooleanOption(args[3], "jn:store");
        if (!(args[3] instanceof Object object)) {
          throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
              "The fourth argument of jn:store is the options object", args[3]);
        }
        options = object;
      } else {
        options = new ArrayObject(new QNm[0], new Sequence[0]);
      }

      // Store/load are ordinary function calls, so require CREATE before touching the store or
      // reading input; the query-level updating-expression check does not cover them.
      MutationAuthorization.requireCreate(ctx, collectionName, resourceName);
      final Sequence nodes = ImportInput.snapshotStrings(resources);

      // An existing database is never replaced (#1384). Only a missing one is created, under the
      // exclusive database hold so a caller racing to create it is seen; writing into an existing
      // database takes only the target resource's hold.
      final Path databaseDirectory = store.databaseDirectory(collectionName);
      JsonDBCollection collection = store.lookup(collectionName);
      if (collection == null) {
        try (var gate = databaseDirectory == null
            ? null
            : MutationGate.acquireDatabase(databaseDirectory)) {
          collection = store.lookup(collectionName);
          if (collection == null) {
            create(store, collectionName, resourceName, nodes, options);
            return null;
          }
        }
      }
      write(collection, collectionName, resourceName, nodes, options);

      return null;
    } catch (final Exception e) {
      if (e instanceof QueryException refusal && JNFun.ERR_RESOURCE_EXISTS.equals(refusal.getCode())) {
        throw refusal;
      }
      // (Throwable, QNm) is the cause-attaching overload. The (QNm, Object) one this used to bind
      // to renders the throwable into the message and drops it, so a failing store — an async-flush
      // SirixIOException, say — arrived with no `Caused by:` chain and was undiagnosable.
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }

  /**
   * Write into the existing database: one item goes to {@code resourceName}, which is added when the
   * name is free and refused when it is taken; several items are added under new automatic names.
   */
  static void write(final JsonDBCollection collection, final String collectionName, final String resourceName,
      final Sequence nodes, final Object options) {
    if (nodes instanceof Str) {
      final var database = collection.getDatabase();
      try (var gate = MutationGate.acquireResource(database.getDatabaseConfig().getDatabaseFile(), resourceName)) {
        FreeResourceName.require(JNFun.ERR_RESOURCE_EXISTS, collectionName, database, resourceName);
        add(collection, resourceName, nodes, options);
      }
    } else {
      add(collection, resourceName, nodes, options);
    }
  }

  private static void add(final JsonDBCollection collection, final String resourceName, final Sequence nodes,
      final Object options) {
    if (nodes instanceof Str) {
      final String input = ((Str) nodes).stringValue();
      try (final JsonReader reader = input.isEmpty()
          ? null
          : JsonShredder.createStringReader(input)) {
        collection.importResource(resourceName, reader, options);
      } catch (final Exception e) {
        throw new QueryException(e, new QNm("Failed to insert subtree: " + e.getMessage()));
      }
    } else {
      final List<JsonReader> readers = new ArrayList<>();
      try (final Closeable inputs = () -> closeReaders(readers); final Iter iter = nodes.iterate()) {
        for (Item item; (item = iter.next()) != null;) {
          readers.add(JsonShredder.createStringReader(((Str) item).stringValue()));
        }
        collection.addAll(readers, options);
      } catch (final Exception e) {
        throw new QueryException(e, new QNm("Failed to insert subtree: " + e.getMessage()));
      }
    }
  }

  private static void closeReaders(final List<JsonReader> readers) throws IOException {
    IOException failure = null;
    for (final JsonReader reader : readers) {
      try {
        reader.close();
      } catch (final IOException closeFailure) {
        if (failure == null) {
          failure = closeFailure;
        } else {
          failure.addSuppressed(closeFailure);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  private static void create(final JsonDBStore store, final String collectionName, final String resourceName,
      final Sequence nodes, Object options) {
    if (nodes instanceof Str string) {
      if (string.stringValue().isEmpty()) {
        store.create(collectionName, resourceName, (String) null, options);
      } else {
        try (final JsonReader reader = JsonShredder.createStringReader(((Str) nodes).stringValue())) {
          store.create(collectionName, resourceName, reader, options);
        } catch (final Exception e) {
          throw new QueryException(e, new QNm("Failed to insert subtree: " + e.getMessage()));
        }
      }
    } else {
      try (final Iter iter = nodes.iterate()) {
        final List<Str> list = new ArrayList<>();

        for (Item item; (item = iter.next()) != null;) {
          list.add((Str) item);
        }

        store.createFromJsonStrings(collectionName, new ArrayStream<>(list.toArray(new Str[0])), options);
      }
    }
  }
}
