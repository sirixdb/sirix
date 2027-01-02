package io.sirix.query.function.xml;

import io.sirix.query.function.sdb.trx.LevelOrder;
import io.sirix.query.function.xml.diff.Diff;
import io.sirix.query.function.xml.index.SortByDocOrder;
import io.sirix.query.function.xml.index.create.CreateCASIndex;
import io.sirix.query.function.xml.index.create.CreateNameIndex;
import io.sirix.query.function.xml.index.create.CreatePathIndex;
import io.sirix.query.function.xml.index.create.CreateProjectionIndex;
import io.sirix.query.function.xml.index.drop.DropProjectionIndex;
import io.sirix.query.function.xml.index.find.FindCASIndex;
import io.sirix.query.function.xml.index.find.FindNameIndex;
import io.sirix.query.function.xml.index.find.FindPathIndex;
import io.sirix.query.function.xml.index.find.FindProjectionIndex;
import io.sirix.query.function.xml.index.scan.ScanCASIndex;
import io.sirix.query.function.xml.index.scan.ScanCASIndexRange;
import io.sirix.query.function.xml.index.scan.ScanNameIndex;
import io.sirix.query.function.xml.index.scan.ScanPathIndex;
import io.sirix.query.function.xml.io.Doc;
import io.sirix.query.function.xml.io.DocByPointInTime;
import io.sirix.query.function.xml.io.Import;
import io.sirix.query.function.xml.io.DropResource;
import io.sirix.query.function.xml.io.Load;
import io.sirix.query.function.xml.io.ReplaceResource;
import io.sirix.query.function.xml.io.ReplaceResourceFrom;
import io.sirix.query.function.xml.io.OpenRevisions;
import io.sirix.query.function.xml.io.Store;
import io.sirix.query.function.xml.temporal.OpenBitemporal;
import io.sirix.query.function.xml.temporal.ValidAt;
import io.sirix.query.function.xml.trx.GetAttributeCount;
import io.sirix.query.function.xml.trx.GetNamespaceCount;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.AnyItemType;
import io.brackit.query.jdm.type.AnyJsonItemType;
import io.brackit.query.jdm.type.AnyNodeType;
import io.brackit.query.jdm.type.ElementType;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.module.Namespaces;

import static io.sirix.query.function.xml.index.create.CreateProjectionIndex.CREATE_PROJECTION_INDEX;
import static io.sirix.query.function.xml.index.drop.DropProjectionIndex.DROP_PROJECTION_INDEX;
import static io.sirix.query.function.xml.index.find.FindProjectionIndex.FIND_PROJECTION_INDEX;
import static io.sirix.query.function.xml.index.create.CreateCASIndex.CREATE_CAS_INDEX;
import static io.sirix.query.function.xml.index.create.CreateNameIndex.CREATE_NAME_INDEX;
import static io.sirix.query.function.xml.index.create.CreatePathIndex.CREATE_PATH_INDEX;
import static io.sirix.query.function.xml.index.find.FindCASIndex.FIND_CAS_INDEX;
import static io.sirix.query.function.xml.index.find.FindNameIndex.FIND_NAME_INDEX;
import static io.sirix.query.function.xml.index.find.FindPathIndex.FIND_PATH_INDEX;

/**
 * Function definitions.
 *
 * @author Johannes Lichtenberger
 */
public final class XMLFun {
  /**
   * Prefix for Sirix XML functions. The reserved {@code xml} prefix belongs to the W3C XML namespace.
   */
  public static final String XML_PREFIX = "xn";

  /**
   * Namespace URI for Sirix functions.
   */
  public static final String XML_NSURI = "https://sirix.io/xml";

  public static final QNm ERR_INDEX_NOT_FOUND = new QNm(XML_NSURI, XML_PREFIX, "SIRIXDBF0001");

  public static final QNm ERR_INVALID_INDEX_TYPE = new QNm(XML_NSURI, XML_PREFIX, "SIRIXDBF002");

  /**
   * {@code xn:store} or {@code xn:load} named a resource that already exists in the target database;
   * nothing was written. Replacing a resource is the separate replace-resource operation.
   */
  public static final QNm ERR_RESOURCE_EXISTS = new QNm(XML_NSURI, XML_PREFIX, "SIRIXDBF0006");

  /**
   * Error code raised when a function that works on an existing resource —
   * {@code xn:replace-resource}, its {@code -from} variant or {@code xn:drop-resource} — names one
   * that does not exist. Adding a resource is {@code xn:store}/{@code xn:load}, which refuse a taken
   * name with {@link #ERR_RESOURCE_EXISTS}.
   */
  public static final QNm ERR_RESOURCE_NOT_FOUND = new QNm(XML_NSURI, XML_PREFIX, "SIRIXDBF0007");

  public static void register() {
    // dummy function to cause static block
    // to be executed exactly once
  }

  static {
    Namespaces.predefine(XMLFun.XML_PREFIX, XMLFun.XML_NSURI);

    // sort by document order
    Functions.predefine(
        new SortByDocOrder(SortByDocOrder.SORT, new Signature(SequenceType.ITEM_SEQUENCE, SequenceType.ITEM_SEQUENCE)));

    // Store/load argument contracts: docs/STORE_LOAD_FUNCTIONS_SPEC.md.
    Functions.predefine(new Store(Store.STORE));
    Functions.predefine(new Store(Store.STORE, Store.commitMessageSignature()));
    Functions.predefine(new Store(Store.STORE, Store.commitTimestampSignature()));

    // load: as store.
    Functions.predefine(new Load(Load.LOAD));
    Functions.predefine(new Load(Load.LOAD, Load.commitMessageSignature()));
    Functions.predefine(new Load(Load.LOAD, Load.commitTimestampSignature()));

    // replace-resource: replaces one resource atomically, with a fresh history (TXN-405).
    Functions.predefine(new ReplaceResource(ReplaceResource.REPLACE_RESOURCE,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AnyNodeType.ANY_NODE, Cardinality.ZeroOrMany))));
    Functions.predefine(new ReplaceResource(ReplaceResource.REPLACE_RESOURCE,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AnyNodeType.ANY_NODE, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.One))));
    Functions.predefine(new ReplaceResource(ReplaceResource.REPLACE_RESOURCE,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AnyNodeType.ANY_NODE, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.One))));
    Functions.predefine(new ReplaceResourceFrom(ReplaceResourceFrom.REPLACE_RESOURCE_FROM,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One))));
    Functions.predefine(new ReplaceResourceFrom(ReplaceResourceFrom.REPLACE_RESOURCE_FROM,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AnyItemType.ANY, Cardinality.One))));
    Functions.predefine(new ReplaceResourceFrom(ReplaceResourceFrom.REPLACE_RESOURCE_FROM,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AnyItemType.ANY, Cardinality.One),
            new SequenceType(AtomicType.DATI, Cardinality.One))));

    // drop-resource: the XML counterpart of jn:drop-resource, named by the migration message.
    Functions.predefine(new DropResource(DropResource.DROP_RESOURCE,
        new Signature(SequenceType.EMPTY_SEQUENCE, SequenceType.STRING, SequenceType.STRING)));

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

    // valid-at (bitemporal)
    Functions.predefine(new ValidAt(ValidAt.VALID_AT,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.DATI, Cardinality.One))));

    // open-bitemporal
    Functions.predefine(new OpenBitemporal(OpenBitemporal.OPEN_BITEMPORAL,
        new Signature(new SequenceType(ElementType.ELEMENT, Cardinality.ZeroOrMany),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.DATI, Cardinality.One), new SequenceType(AtomicType.DATI, Cardinality.One))));

    // level-order
    Functions.predefine(new LevelOrder(LevelOrder.LEVEL_ORDER, new Signature(SequenceType.ITEM_SEQUENCE,
        SequenceType.NODE, new SequenceType(AtomicType.INT, Cardinality.One))));
    Functions.predefine(
        new LevelOrder(LevelOrder.LEVEL_ORDER, new Signature(SequenceType.ITEM_SEQUENCE, SequenceType.NODE)));

    // get-namespace-count
    Functions.predefine(new GetNamespaceCount(GetNamespaceCount.GET_NAMESPACE_COUNT,
        new Signature(SequenceType.INTEGER, SequenceType.NODE)));

    // get-attribute-count
    Functions.predefine(new GetAttributeCount(GetAttributeCount.GET_ATTRIBUTE_COUNT,
        new Signature(SequenceType.INTEGER, SequenceType.NODE)));

    // find-name-index
    Functions.predefine(new FindNameIndex(FIND_NAME_INDEX,
        new Signature(SequenceType.INTEGER, SequenceType.NODE, new SequenceType(AtomicType.QNM, Cardinality.One))));

    // find-path-index
    Functions.predefine(new FindPathIndex(FIND_PATH_INDEX,
        new Signature(SequenceType.INTEGER, SequenceType.NODE, SequenceType.STRING)));

    // find-cas-index
    Functions.predefine(new FindCASIndex(FIND_CAS_INDEX,
        new Signature(SequenceType.INTEGER, SequenceType.NODE, SequenceType.STRING, SequenceType.STRING)));

    // create-name-index
    Functions.predefine(new CreateNameIndex(CREATE_NAME_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, new SequenceType(AtomicType.QNM, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateNameIndex(CREATE_NAME_INDEX, new Signature(SequenceType.NODE, SequenceType.NODE)));

    // create-path-index
    Functions.predefine(new CreatePathIndex(CREATE_PATH_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreatePathIndex(CREATE_PATH_INDEX, new Signature(SequenceType.NODE, SequenceType.NODE)));

    // projection indexes
    final SequenceType string = new SequenceType(AtomicType.STR, Cardinality.One);
    final SequenceType strings = new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany);
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, string, strings, strings, strings)));
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, string, strings, strings)));
    Functions.predefine(new CreateProjectionIndex(CREATE_PROJECTION_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, string, strings)));
    Functions.predefine(new FindProjectionIndex(FIND_PROJECTION_INDEX,
        new Signature(new SequenceType(AtomicType.INR, Cardinality.One), SequenceType.NODE, string, strings)));
    Functions.predefine(
        new DropProjectionIndex(DROP_PROJECTION_INDEX, new Signature(SequenceType.NODE, SequenceType.NODE)));
    Functions.predefine(new DropProjectionIndex(DROP_PROJECTION_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, new SequenceType(AtomicType.INR, Cardinality.One))));

    // create-cas-index
    Functions.predefine(new CreateCASIndex(CREATE_CAS_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne),
            new SequenceType(AtomicType.STR, Cardinality.ZeroOrMany))));
    Functions.predefine(new CreateCASIndex(CREATE_CAS_INDEX,
        new Signature(SequenceType.NODE, SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.ZeroOrOne))));
    Functions.predefine(new CreateCASIndex(CREATE_CAS_INDEX, new Signature(SequenceType.NODE, SequenceType.NODE)));

    // scan indexes
    Functions.predefine(new ScanPathIndex());
    Functions.predefine(new ScanCASIndex());
    Functions.predefine(new ScanCASIndexRange());
    Functions.predefine(new ScanNameIndex());

    // diff
    Functions.predefine(new Diff(Diff.DIFF, new Signature(SequenceType.STRING, SequenceType.STRING, SequenceType.STRING,
        SequenceType.INTEGER, SequenceType.INTEGER)));

    // import
    Functions.predefine(
        new Import(Import.IMPORT, new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One))));
    Functions.predefine(new Import(Import.IMPORT,
        new Signature(SequenceType.NODE, new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AtomicType.STR, Cardinality.One), new SequenceType(AtomicType.STR, Cardinality.One),
            new SequenceType(AnyItemType.ANY, Cardinality.ZeroOrOne))));
  }
}
