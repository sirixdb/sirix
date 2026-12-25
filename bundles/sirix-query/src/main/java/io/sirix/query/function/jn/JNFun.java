package io.sirix.query.function.jn;

import io.brackit.query.jdm.type.AnyJsonItemType;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.ObjectType;
import io.brackit.query.jdm.type.SequenceType;
import io.sirix.query.function.jn.diff.Diff;
import io.sirix.query.function.jn.index.create.CreateCASIndex;
import io.sirix.query.function.jn.index.create.CreateNameIndex;
import io.sirix.query.function.jn.index.create.CreatePathIndex;
import io.sirix.query.function.jn.index.create.CreateProjectionIndex;
import io.sirix.query.function.jn.index.create.CreateValidTimeIndex;
import io.sirix.query.function.jn.index.create.CreateTemporalAggregateIndex;
import io.sirix.query.function.jn.index.drop.DropProjectionIndex;
import io.sirix.query.function.jn.index.drop.DropTemporalAggregateIndex;
import io.sirix.query.function.jn.index.drop.DropValidTimeIndex;
import io.sirix.query.function.jn.index.find.FindCASIndex;
import io.sirix.query.function.jn.index.find.FindNameIndex;
import io.sirix.query.function.jn.index.find.FindPathIndex;
import io.sirix.query.function.jn.index.find.FindProjectionIndex;
import io.sirix.query.function.jn.index.scan.ScanCASIndex;
import io.sirix.query.function.jn.index.scan.ScanCASIndexRange;
import io.sirix.query.function.jn.index.scan.ScanNameIndex;
import io.sirix.query.function.jn.index.scan.ScanPathIndex;
import io.sirix.query.function.jn.index.scan.ScanValidTimeIndex;
import io.sirix.query.function.jn.io.Doc;
import io.sirix.query.function.jn.io.DocByPointInTime;
import io.sirix.query.function.jn.io.DropDatabase;
import io.sirix.query.function.jn.io.DropResource;
import io.sirix.query.function.jn.io.ExistsDatabase;
import io.sirix.query.function.jn.io.ExistsResource;
import io.sirix.query.function.jn.io.Load;
import io.sirix.query.function.jn.io.ReplaceResource;
import io.sirix.query.function.jn.io.ReplaceResourceFrom;
import io.sirix.query.function.jn.io.Import;
import io.sirix.query.function.jn.io.OpenRevisions;
import io.sirix.query.function.jn.io.Store;
import io.sirix.query.function.jn.temporal.AllTimes;
import io.sirix.query.function.jn.temporal.AwaitDerived;
import io.sirix.query.function.jn.temporal.First;
import io.sirix.query.function.jn.temporal.FirstExisting;
import io.sirix.query.function.jn.temporal.Future;
import io.sirix.query.function.jn.temporal.Last;
import io.sirix.query.function.jn.temporal.LastExisting;
import io.sirix.query.function.jn.temporal.Next;
import io.sirix.query.function.jn.temporal.OpenBitemporal;
import io.sirix.query.function.jn.temporal.Past;
import io.sirix.query.function.jn.temporal.Previous;
import io.sirix.query.function.jn.temporal.SplitValidTimePortion;
import io.sirix.query.function.jn.temporal.ValidAt;
import io.sirix.query.function.jn.trx.SelectJsonItem;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.jdm.Signature;
import io.brackit.query.module.Functions;

import static io.sirix.query.function.jn.index.create.CreateCASIndex.CREATE_CAS_INDEX;
import static io.sirix.query.function.jn.index.create.CreateNameIndex.CREATE_NAME_INDEX;
import static io.sirix.query.function.jn.index.create.CreatePathIndex.CREATE_PATH_INDEX;
import static io.sirix.query.function.jn.index.create.CreateProjectionIndex.CREATE_PROJECTION_INDEX;
import static io.sirix.query.function.jn.index.create.CreateValidTimeIndex.CREATE_VALID_TIME_INDEX;
import static io.sirix.query.function.jn.index.drop.DropProjectionIndex.DROP_PROJECTION_INDEX;
import static io.sirix.query.function.jn.index.drop.DropValidTimeIndex.DROP_VALID_TIME_INDEX;
import static io.sirix.query.function.jn.index.find.FindCASIndex.FIND_CAS_INDEX;
import static io.sirix.query.function.jn.index.find.FindNameIndex.FIND_NAME_INDEX;
import static io.sirix.query.function.jn.index.find.FindPathIndex.FIND_PATH_INDEX;
import static io.sirix.query.function.jn.index.find.FindProjectionIndex.FIND_PROJECTION_INDEX;

/**
 * Function definitions.
 *
 * @author Johannes Lichtenberger
 */
public final class JNFun {
  public static final QNm ERR_INVALID_ARGUMENT = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0001");

  public static final QNm ERR_INDEX_NOT_FOUND = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0002");

  public static final QNm ERR_FILE_NOT_FOUND = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0003");

  public static final QNm ERR_INVALID_INDEX_TYPE = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF004");

  /**
   * A temporal navigation function ({@code jn:first}, {@code jn:last}, {@code jn:previous},
   * {@code jn:next}, {@code jn:past}, {@code jn:future}, {@code jn:all-times}) was applied to a JSON
   * item that was not read from a Sirix store and therefore has no node history.
   */
  public static final QNm ERR_NOT_A_STORED_ITEM = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0005");

  /**
   * {@code jn:store} or {@code jn:load} named a resource that already exists in the target database;
   * nothing was written. Replacing a resource is the separate replace-resource operation.
   */
  public static final QNm ERR_RESOURCE_EXISTS = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0006");

  /**
   * Error code raised when a function that works on an existing resource —
   * {@code jn:replace-resource}, its {@code -from} variant or {@code jn:drop-resource} — names one
   * that does not exist. Adding a resource is {@code jn:store}/{@code jn:load}, which refuse a taken
   * name with {@link #ERR_RESOURCE_EXISTS}.
   */
  public static final QNm ERR_RESOURCE_NOT_FOUND = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "SIRIXDBF0007");

  public static void register() {
    // dummy function to cause static block
    // to be executed exactly once
  }

  static {
    Functions.predefine(
        new Utf8Length(new Signature(SequenceType.INTEGER, new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne))));
    Functions.predefine(new SirixArraySize());

    // move to
    Functions.predefine(new SelectJsonItem(SelectJsonItem.SELECT_JSON_ITEM, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.INT, Cardinality.One))));

    // temporal functions
    Functions.predefine(new AwaitDerived(new Signature(new SequenceType(AtomicType.BOOL, Cardinality.One),
        SequenceType.JSON_ITEM, SequenceType.INTEGER)));
    Functions.predefine(new AwaitDerived(new Signature(new SequenceType(AtomicType.BOOL, Cardinality.One),
        SequenceType.JSON_ITEM, SequenceType.INTEGER, SequenceType.INTEGER)));
    Functions.predefine(
        new Future(Future.FUTURE, new Signature(SequenceType.JSON_ITEM_SEQUENCE, SequenceType.JSON_ITEM)));
    Functions.predefine(new Future(Future.FUTURE, new Signature(SequenceType.JSON_ITEM_SEQUENCE, SequenceType.JSON_ITEM,
        new SequenceType(AtomicType.BOOL, Cardinality.One))));
    Functions.predefine(new Past(Past.PAST, new Signature(SequenceType.JSON_ITEM_SEQUENCE, SequenceType.JSON_ITEM)));
    Functions.predefine(new Past(Past.PAST, new Signature(SequenceType.JSON_ITEM_SEQUENCE, SequenceType.JSON_ITEM,
        new SequenceType(AtomicType.BOOL, Cardinality.One))));
    Functions.predefine(new Next(Next.NEXT,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(new Previous(Previous.PREVIOUS,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(new First(First.FIRST,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(new FirstExisting(FirstExisting.FIRST_EXISTING,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(new Last(Last.LAST,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(new LastExisting(LastExisting.LAST_EXISTING,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne), SequenceType.JSON_ITEM)));
    Functions.predefine(
        new AllTimes(AllTimes.ALL_TIMES, new Signature(SequenceType.JSON_ITEM_SEQUENCE, SequenceType.JSON_ITEM)));

    // valid-at (bitemporal)
    Functions.predefine(new ValidAt(ValidAt.VALID_AT,
        new Signature(SequenceType.JSON_ITEM_SEQUENCE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.One))));

    Functions.predefine(new SplitValidTimePortion(SplitValidTimePortion.UPDATE,
        new Signature(new SequenceType(AnyItemType.ANY, Cardinality.One),
            new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
            new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrMany))));
    Functions.predefine(new SplitValidTimePortion(SplitValidTimePortion.DELETE,
        new Signature(new SequenceType(AnyItemType.ANY, Cardinality.One),
            new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne))));

    // open-bitemporal
    Functions.predefine(new OpenBitemporal(OpenBitemporal.OPEN_BITEMPORAL,
        new Signature(SequenceType.JSON_ITEM_SEQUENCE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.One),
            new SequenceType(AtomicType.DATI, Cardinality.One))));

    // store: adds a resource; the retired $create-new argument is gone, so the fourth argument is
    // the options object (docs/STORE_LOAD_FUNCTIONS_SPEC.md).
    Functions.predefine(new Store(Store.STORE));
    Functions.predefine(new Store(Store.STORE, Store.optionsSignature()));

    // replace-resource: replaces one resource atomically, with a fresh history (TXN-405).
    Functions.predefine(new ReplaceResource(ReplaceResource.REPLACE_RESOURCE,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new ReplaceResource(ReplaceResource.REPLACE_RESOURCE,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany),
            new SequenceType(ObjectType.OBJECT, Cardinality.ZeroOrOne))));
    Functions.predefine(new ReplaceResourceFrom(ReplaceResourceFrom.REPLACE_RESOURCE_FROM,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One))));
    Functions.predefine(new ReplaceResourceFrom(ReplaceResourceFrom.REPLACE_RESOURCE_FROM,
        new Signature(new SequenceType(AnyJsonItemType.ANY_JSON_ITEM, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(ObjectType.OBJECT, Cardinality.ZeroOrOne))));

    // import: the third argument is serialized JSON content or a JSON item.
    Functions.predefine(new Import(Import.IMPORT,
        new Signature(SequenceType.JSON_ITEM, SequenceType.STRING, SequenceType.STRING, SequenceType.ITEM)));

    // load: as store, the fourth argument is the options object.
    Functions.predefine(new Load(Load.LOAD));
    Functions.predefine(new Load(Load.LOAD, Load.optionsSignature()));

    // doc
    Functions.predefine(new Doc(Doc.DOC,
        new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.INT, Cardinality.ZeroOrOne))));
    Functions.predefine(new Doc(Doc.DOC,
        new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.INT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.BOOL, Cardinality.ZeroOrOne))));
    Functions.predefine(new Doc(Doc.DOC, new Signature(SequenceType.NODE,
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One))));

    // open
    Functions.predefine(new DocByPointInTime(DocByPointInTime.OPEN,
        new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.DATI, Cardinality.ZeroOrOne))));
    Functions.predefine(new DocByPointInTime(DocByPointInTime.OPEN,
        new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.BOOL, Cardinality.ZeroOrOne))));

    // open-revisions
    Functions.predefine(new OpenRevisions(OpenRevisions.OPEN_REVISIONS,
        new Signature(SequenceType.ITEM_SEQUENCE, SequenceType.STRING, SequenceType.STRING,
            new SequenceType(AtomicType.DATI, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.One))));

    // find-name-index
    Functions.predefine(new FindNameIndex(FIND_NAME_INDEX, new Signature(SequenceType.INTEGER, SequenceType.JSON_ITEM,
        new SequenceType(AtomicType.STR, Cardinality.One))));

    // find-path-index
    Functions.predefine(new FindPathIndex(FIND_PATH_INDEX,
        new Signature(SequenceType.INTEGER, SequenceType.JSON_ITEM, SequenceType.STRING)));

    // find-cas-index
    Functions.predefine(new FindCASIndex(FIND_CAS_INDEX,
        new Signature(SequenceType.INTEGER, SequenceType.JSON_ITEM, SequenceType.STRING, SequenceType.STRING)));

    // create-name-index
    Functions.predefine(new CreateNameIndex(CREATE_NAME_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(
        new CreateNameIndex(CREATE_NAME_INDEX, new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));

    // create-path-index
    Functions.predefine(new CreatePathIndex(CREATE_PATH_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(
        new CreatePathIndex(CREATE_PATH_INDEX, new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));

    // create-projection-index
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));

    // create-cas-index
    Functions.predefine(new CreateCASIndex(CREATE_CAS_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM,
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateCASIndex(CREATE_CAS_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne))));
    Functions.predefine(
        new CreateCASIndex(CREATE_CAS_INDEX, new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));

    Functions.predefine(new CreateTemporalAggregateIndex(new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM,
        new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.OneOrMany),
        new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));

    // create-valid-time-index (bitemporal interval index; backend forced to HOT)
    Functions.predefine(new CreateValidTimeIndex(CREATE_VALID_TIME_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateValidTimeIndex(CREATE_VALID_TIME_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));

    Functions.predefine(new DropTemporalAggregateIndex(DropTemporalAggregateIndex.DROP_TEMPORAL_AGGREGATE_INDEX,
        new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));
    Functions.predefine(
        new DropTemporalAggregateIndex(DropTemporalAggregateIndex.DROP_TEMPORAL_AGGREGATE_INDEX, new Signature(
            SequenceType.JSON_ITEM, SequenceType.JSON_ITEM, new SequenceType(AtomicType.INR, Cardinality.One))));

    // drop-projection-index
    Functions.predefine(
        new DropProjectionIndex(DROP_PROJECTION_INDEX, new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));
    Functions.predefine(new DropProjectionIndex(DROP_PROJECTION_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.INR, Cardinality.One))));

    // find-projection-index
    Functions.predefine(new FindProjectionIndex(FIND_PROJECTION_INDEX,
        new Signature(new SequenceType(AtomicType.INR, Cardinality.One), SequenceType.JSON_ITEM,
            new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));

    // drop-valid-time-index
    Functions.predefine(
        new DropValidTimeIndex(DROP_VALID_TIME_INDEX, new Signature(SequenceType.JSON_ITEM, SequenceType.JSON_ITEM)));
    Functions.predefine(new DropValidTimeIndex(DROP_VALID_TIME_INDEX, new Signature(SequenceType.JSON_ITEM,
        SequenceType.JSON_ITEM, new SequenceType(AtomicType.INR, Cardinality.One))));

    // scan indexes
    Functions.predefine(new ScanPathIndex());
    Functions.predefine(new ScanCASIndex());
    Functions.predefine(new ScanCASIndexRange());
    Functions.predefine(new ScanNameIndex());
    Functions.predefine(new ScanValidTimeIndex());

    // diff
    Functions.predefine(new Diff(Diff.DIFF, new Signature(new SequenceType(ObjectType.OBJECT, Cardinality.One),
        SequenceType.STRING, SequenceType.STRING, SequenceType.INTEGER, SequenceType.INTEGER)));
    Functions.predefine(new Diff(Diff.DIFF, new Signature(new SequenceType(ObjectType.OBJECT, Cardinality.One),
        SequenceType.STRING, SequenceType.STRING, SequenceType.INTEGER, SequenceType.INTEGER, SequenceType.INTEGER)));
    Functions.predefine(new Diff(Diff.DIFF,
        new Signature(new SequenceType(ObjectType.OBJECT, Cardinality.One), SequenceType.STRING, SequenceType.STRING,
            SequenceType.INTEGER, SequenceType.INTEGER, SequenceType.INTEGER, SequenceType.INTEGER)));

    Functions.predefine(
        new DropDatabase(DropDatabase.DROP_DATABASE, new Signature(SequenceType.EMPTY_SEQUENCE, SequenceType.STRING)));
    Functions.predefine(new DropResource(DropResource.DROP_RESOURCE,
        new Signature(SequenceType.EMPTY_SEQUENCE, SequenceType.STRING, SequenceType.STRING)));
    Functions.predefine(new ExistsDatabase(ExistsDatabase.EXISTS_DATABASE,
        new Signature(new SequenceType(AtomicType.BOOL, Cardinality.One), SequenceType.STRING)));
    Functions.predefine(new ExistsResource(ExistsResource.EXISTS_RESOURCE,
        new Signature(new SequenceType(AtomicType.BOOL, Cardinality.One), SequenceType.STRING, SequenceType.STRING)));
  }
}
