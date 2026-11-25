package io.sirix.query.function.jn.io;

import com.google.gson.stream.JsonReader;
import io.brackit.query.QueryContext;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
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
import io.brackit.query.util.annotation.FunctionAnnotation;
import io.brackit.query.util.io.URIHandler;
import io.sirix.access.MutationGate;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.ContentOnlyStore;
import io.sirix.query.function.ImportInput;
import io.sirix.query.function.DateTimeToInstant;
import io.sirix.query.function.FunUtil;
import io.sirix.query.function.RetiredStoreFlag;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.function.FreeResourceName;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;

import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * <p>
 * Function for loading a document in a collection/database. The Supported signature is:
 * </p>
 *
 * <pre>
 * <code>jn:load($coll as xs:string, $res as xs:string?, $sources as xs:string*) as json-item()?</code>
 * <code>jn:load($coll as xs:string, $res as xs:string?, $sources as xs:string*, $options as object()?) as json-item()?</code>
 * </pre>
 *
 * <p>
 * The function adds a resource: a name that is already taken is refused with
 * {@code SIRIXDBF0006} and nothing is written. Replacing one is
 * {@code jn:replace-resource-from}; the removed {@code $create-new} argument is refused with a
 * migration message (docs/STORE_LOAD_FUNCTIONS_SPEC.md). The fourth parameter is declared
 * {@code item()?} rather than {@code object()?} for exactly that reason: the function must see a
 * boolean there to answer with that message instead of a bare type error.
 * </p>
 *
 * @author Johannes Lichtenberger
 *
 */
@FunctionAnnotation(
    description = "Load the given resources into a collection. "
        + "A missing collection is created. In an existing collection a new resource name is added "
        + "and every other resource is kept; an existing name is refused with SIRIXDBF0006 "
        + "without writes. "
        + "Several resources are added under new automatic names. No call drops a collection or "
        + "replaces a resource: use jn:replace-resource-from to replace one, jn:drop-resource to "
        + "remove one, and jn:import to write into an existing resource.",
    parameters = {"$coll", "$res", "$sources", "$options"})
public final class Load extends AbstractFunction {

  /** Load function name. */
  public final static QNm LOAD = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "load");

  private final DateTimeToInstant dateTimeToInstant = new DateTimeToInstant();

  /** Constructor for the three-argument form. */
  public Load() {
    this(LOAD);
  }

  /**
   * Constructor for the three-argument form.
   *
   * @param name the function name
   */
  public Load(final QNm name) {
    super(name, baseSignature(), true);
  }

  /** The three-argument signature: collection, resource and the sources to load. */
  public static Signature baseSignature() {
    return new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.OneOrMany));
  }

  /** The four-argument signature: the fourth argument is the options object, never a flag. */
  public static Signature optionsSignature() {
    return new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
        new SequenceType(AtomicType.STR, Cardinality.OneOrMany),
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
  public Load(final QNm name, final Signature signature) {
    super(name, signature, true);
  }

  @Override
  public Sequence execute(final StaticContext sctx, final QueryContext ctx, final Sequence[] args) {
    try {
      final String collectionName = FunUtil.getString(args, 0, "collectionName", "collection", null, true);
      final String resourceName = FunUtil.getString(args, 1, "resourceName", "resource", null, false);
      final Sequence resources = args[2];
      final JsonDBStore store = (JsonDBStore) ctx.getJsonItemStore();
      final Object options;

      if (resources == null) {
        throw new QueryException(new QNm("No sequence of resources specified!"));
      }

      if (args.length >= 4 && args[3] != null) {
        // The fourth argument used to be $create-new (docs/STORE_LOAD_FUNCTIONS_SPEC.md).
        RetiredStoreFlag.refuseBooleanOption(args[3], "jn:load");
        if (!(args[3] instanceof Object object)) {
          throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
              "The fourth argument of jn:load is the options object", args[3]);
        }
        options = object;
      } else {
        options = new ArrayObject(new QNm[0], new Sequence[0]);
      }

      JsonDBCollection collection;

      // Store/load are ordinary function calls, so require CREATE before touching the store or
      // reading input; the query-level updating-expression check does not cover them.
      MutationAuthorization.requireCreate(ctx, collectionName, resourceName);

      if (store instanceof ContentOnlyStore) {
        final Sequence[] contentArgs = args.clone();
        contentArgs[2] = ImportInput.strings(resources, false);
        new Store(Store.STORE).execute(sctx, ctx, contentArgs);
        return store.lookup(collectionName);
      }

      final Sequence inputs = ImportInput.snapshotStrings(resources);

      // An existing database is never replaced (#1384); see jn:store.
      final Path databaseDirectory = store.databaseDirectory(collectionName);
      collection = store.lookup(collectionName);
      if (collection == null) {
        try (var gate = databaseDirectory == null
            ? null
            : MutationGate.acquireDatabase(databaseDirectory)) {
          collection = store.lookup(collectionName);
          if (collection == null) {
            return create(store, collectionName, resourceName, inputs, options);
          }
        }
      }
      if (inputs instanceof Atomic input) {
        try (final JsonReader reader =
            new JsonReader(new InputStreamReader(URIHandler.getInputStream(input.stringValue())))) {
          final var database = collection.getDatabase();
          try (var gate = MutationGate.acquireResource(database.getDatabaseConfig().getDatabaseFile(), resourceName)) {
            FreeResourceName.require(JNFun.ERR_RESOURCE_EXISTS, collectionName, database, resourceName);
            collection.importResource(resourceName, reader, options);
          }
        }
      } else {
        add(collection, inputs, options);
      }

      return collection;
    } catch (final Exception e) {
      if (e instanceof QueryException refusal && JNFun.ERR_RESOURCE_EXISTS.equals(refusal.getCode())) {
        throw refusal;
      }
      // (Throwable, QNm) is the cause-attaching overload. The (QNm, Object) one this used to bind to
      // renders the throwable into the message and drops it, so an authorization refusal reached the
      // caller with no HttpException in its chain and the REST failure handler could not map it to a
      // status code. Store.java carries the same fix.
      throw new QueryException(e, new QNm(e.getMessage()));
    }
  }

  private static void add(final JsonDBCollection collection, final Sequence resources, final Object options) {
    final List<String> uris = new ArrayList<>();
    try (final Iter iter = resources.iterate()) {
      for (Item item; (item = iter.next()) != null;) {
        uris.add(((Str) item).stringValue());
      }
    }
    collection.addAllFromUris(uris, options);
  }

  private JsonDBCollection create(final JsonDBStore store, final String collectionName, final String resourceName,
      final Sequence resources, final Object options) {
    if (resources instanceof Atomic atomic) {
      try (final JsonReader reader =
          new JsonReader(new InputStreamReader(URIHandler.getInputStream(atomic.stringValue())))) {
        return store.create(collectionName, resourceName, reader, options);
      } catch (final Exception e) {
        throw new QueryException(e, new QNm("Failed to insert subtree: " + e.getMessage()));
      }
    } else {
      try (final Iter iter = resources.iterate()) {
        final List<String> uris = new ArrayList<>();
        for (Item item; (item = iter.next()) != null;) {
          uris.add(((Str) item).stringValue());
        }
        return store.createFromUris(collectionName, uris, options);
      }
    }

  }
}
