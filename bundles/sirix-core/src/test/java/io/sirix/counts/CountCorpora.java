/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

/**
 * Generated import corpora of the TXN-903 to TXN-907 tests. Sizes are chosen against the small
 * storage-epoch bound of {@code StorageEpochTestSupport.IMPORT_BOUND}, so the imports write many
 * times that bound and spill.
 */
public final class CountCorpora {

  private CountCorpora() {
    throw new AssertionError("no instances");
  }

  /**
   * A top-level array (JSON) or element (XML) of {@code items} small objects: a shallow, wide import.
   */
  public static String arrayOfObjects(final CountModel model, final int items) {
    final StringBuilder document = new StringBuilder(items * 28);
    if (model == CountModel.JSON) {
      document.append('[');
      for (int i = 0; i < items; i++) {
        document.append(i == 0
            ? ""
            : ",").append("{\"i\":").append(i).append(",\"a\":[").append(i).append("]}");
      }
      return document.append(']').toString();
    }
    document.append("<big>");
    for (int i = 0; i < items; i++) {
      document.append("<o i=\"").append(i).append("\"><a>").append(i).append("</a></o>");
    }
    return document.append("</big>").toString();
  }

  /**
   * Nested containers of {@code depth}, each holding {@code leaves} leaves before the next opening
   * and one more leaf after the nested close, so parent and child containers sit on distinct record
   * pages and a sibling follows every nested close.
   */
  public static String chain(final CountModel model, final int depth, final int leaves) {
    final StringBuilder document = new StringBuilder(depth * (leaves * 4 + 16));
    for (int level = 0; level < depth; level++) {
      if (model == CountModel.JSON) {
        document.append('[');
        for (int i = 0; i < leaves; i++) {
          document.append(i).append(',');
        }
      } else {
        document.append("<n l=\"").append(level).append("\">");
        for (int i = 0; i < leaves; i++) {
          document.append("<l/>");
        }
      }
    }
    document.append(model == CountModel.JSON
        ? "[]"
        : "<e/>");
    for (int level = 0; level < depth; level++) {
      document.append(model == CountModel.JSON
          ? ",0]"
          : "<t/></n>");
    }
    return document.toString();
  }

  /** JSON nested arrays of exactly {@code depth} levels. */
  public static String jsonDepth(final int depth) {
    return "[".repeat(depth) + "]".repeat(depth);
  }

  /** XML nested elements of exactly {@code depth} levels. */
  public static String xmlDepth(final int depth) {
    return "<d>".repeat(depth) + "</d>".repeat(depth);
  }

  /**
   * A shallow array whose objects each span several record pages ({@code fields} fused members each),
   * TXN-904's bookkeeping fixture: the number of completed containers grows, the depth does not.
   */
  public static String shallowWideObjects(final int objects, final int fields) {
    final StringBuilder document = new StringBuilder(objects * fields * 10).append('[');
    for (int o = 0; o < objects; o++) {
      document.append(o == 0
          ? "{"
          : ",{");
      for (int f = 0; f < fields; f++) {
        document.append(f == 0
            ? ""
            : ",").append("\"f").append(f).append("\":").append(f);
      }
      document.append('}');
    }
    return document.append(']').toString();
  }
}
