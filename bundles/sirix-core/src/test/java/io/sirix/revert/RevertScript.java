package io.sirix.revert;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One fixed history of fifteen revisions with eight reverts, written once for JSON and once for
 * XML. The tables below state, revision by revision, what a walk over all revisions sees; the
 * conformance tests of VER-207, VER-208 and TXN-406 compare the readers with them.
 *
 * <pre>
 *  1  create a, c, z            6  revert to 5                 11  remove z
 *  2  write a, c; remove z      7  revert to 3                 12  revert to 2
 *  3  revert to 1               8  revert to 2                 13  write a twice, c once
 *  4  create n; write a, c      9  revert to 5                 14  revert to 1
 *  5  revert to 2; write a, c;  10 revert to 1                 15  remove z
 *     create m
 * </pre>
 */
final class RevertScript {

  static final String RESOURCE = "resource";

  static final int HEAD = 15;

  /** The JSON object that holds every member; it never changes itself. */
  static final long JSON_OBJECT = 1;

  /** The string member written in revisions 2, 4, 5 and 13. */
  static final long JSON_A = 2;

  /** The integer member written beside {@link #JSON_A}. */
  static final long JSON_C = 3;

  /** The member that is removed and brought back. */
  static final long JSON_Z = 4;

  /** The member created in revision 4 and taken away for good by the revert in revision 5. */
  static final long JSON_N = 5;

  /** The member created by the commit that published the revert of revision 5. */
  static final long JSON_M = 6;

  static final long XML_ROOT = 1;

  static final long XML_Z = 2;

  static final long XML_N = 3;

  static final long XML_M = 4;

  /** The revisions in which the written members changed; the same for a and c. */
  static final int[] WRITTEN_HISTORY = {1, 2, 3, 4, 5, 7, 8, 9, 10, 12, 13, 14};

  static final int[] Z_HISTORY = {1, 2, 3, 5, 7, 8, 10, 11, 14, 15};

  static final int[] N_HISTORY = {4, 5};

  static final int[] M_HISTORY = {5, 7, 9, 10};

  static final int[] UNCHANGED_HISTORY = {1};

  static final int[] Z_REVISIONS = {1, 3, 4, 7, 10, 14};

  static final int[] N_REVISIONS = {4};

  static final int[] M_REVISIONS = {5, 6, 9};

  /** The value of c in revisions 1 to 15; index 0 is unused. */
  static final long[] C_VALUES = {0, 10, 20, 10, 40, 50, 50, 10, 20, 50, 10, 10, 20, 130, 10, 10};

  /** The last-revert revision of revisions 0 to 15. */
  static final int[] LAST_REVERT = {0, 0, 0, 3, 3, 5, 6, 7, 8, 9, 10, 10, 12, 12, 14, 14};

  private RevertScript() {}

  static Database<JsonResourceSession> createJson(final Path path, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                            .versioningApproach(versioning)
                                                            .storeNodeHistory(true)
                                                            .buildPathSummary(true)
                                                            .build()));
    return database;
  }

  static Database<XmlResourceSession> createXml(final Path path, final VersioningType versioning) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                            .versioningApproach(versioning)
                                                            .storeNodeHistory(true)
                                                            .buildPathSummary(true)
                                                            .build()));
    return database;
  }

  /** Write the fifteen revisions into a fresh JSON resource. */
  static void writeJson(final JsonNodeTrx writer) {
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\",\"c\":10,\"z\":\"zed\"}"),
        JsonNodeTrx.Commit.NO);
    writer.commit(); // 1
    writeJsonMembers(writer, "two", 20);
    removeJson(writer, JSON_Z);
    writer.commit(); // 2
    writer.revertTo(1);
    writer.commit(); // 3
    assertTrue(writer.moveTo(JSON_OBJECT));
    writer.insertObjectRecordAsFirstChild("n", new StringValue("new"));
    assertEquals(JSON_N, writer.getNodeKey());
    writeJsonMembers(writer, "four", 40);
    writer.commit(); // 4
    writer.revertTo(2);
    writeJsonMembers(writer, "five", 50);
    assertTrue(writer.moveTo(JSON_OBJECT));
    writer.insertObjectRecordAsFirstChild("m", new StringValue("made by a revert commit"));
    assertEquals(JSON_M, writer.getNodeKey());
    writer.commit(); // 5
    for (final int target : new int[] {5, 3, 2, 5, 1}) {
      writer.revertTo(target);
      writer.commit(); // 6 to 10
    }
    removeJson(writer, JSON_Z);
    writer.commit(); // 11
    writer.revertTo(2);
    writer.commit(); // 12
    assertTrue(writer.moveTo(JSON_A));
    writer.setStringValue("overwritten in the same commit");
    writeJsonMembers(writer, "thirteen", 130);
    writer.commit(); // 13
    writer.revertTo(1);
    writer.commit(); // 14
    removeJson(writer, JSON_Z);
    writer.commit(); // 15
    assertEquals(HEAD, writer.getResourceSession().getMostRecentRevisionNumber());
  }

  private static void writeJsonMembers(final JsonNodeTrx writer, final String a, final long c) {
    assertTrue(writer.moveTo(JSON_A));
    writer.setStringValue(a);
    assertTrue(writer.moveTo(JSON_C));
    writer.setNumberValue(c);
  }

  private static void removeJson(final JsonNodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    writer.remove();
  }

  /** Write fifteen revisions of the same shape into a fresh XML resource: z, n and m are elements. */
  static void writeXml(final XmlNodeTrx writer) {
    writer.insertElementAsFirstChild(new QNm("root"));
    assertEquals(XML_ROOT, writer.getNodeKey());
    insertXml(writer, "z", XML_Z);
    writer.commit(); // 1
    removeXml(writer, XML_Z);
    writer.commit(); // 2
    writer.revertTo(1);
    writer.commit(); // 3
    insertXml(writer, "n", XML_N);
    writer.commit(); // 4
    writer.revertTo(2);
    insertXml(writer, "m", XML_M);
    writer.commit(); // 5
    for (final int target : new int[] {5, 3, 2, 5, 1}) {
      writer.revertTo(target);
      writer.commit(); // 6 to 10
    }
    removeXml(writer, XML_Z);
    writer.commit(); // 11
    writer.revertTo(2);
    writer.commit(); // 12
    insertXml(writer, "q", XML_M + 1);
    writer.commit(); // 13
    writer.revertTo(1);
    writer.commit(); // 14
    removeXml(writer, XML_Z);
    writer.commit(); // 15
    assertEquals(HEAD, writer.getResourceSession().getMostRecentRevisionNumber());
  }

  private static void insertXml(final XmlNodeTrx writer, final String name, final long expectedKey) {
    assertTrue(writer.moveTo(XML_ROOT));
    writer.insertElementAsFirstChild(new QNm(name));
    assertEquals(expectedKey, writer.getNodeKey());
  }

  private static void removeXml(final XmlNodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    writer.remove();
  }

  /** The entries of {@code history} that are at most {@code revision}; {@code null} when none is. */
  static int @Nullable [] upTo(final int[] history, final int revision) {
    int length = 0;
    while (length < history.length && history[length] <= revision) {
      length++;
    }
    if (length == 0) {
      return null;
    }
    final int[] prefix = new int[length];
    System.arraycopy(history, 0, prefix, 0, length);
    return prefix;
  }

  static boolean contains(final int[] revisions, final int revision) {
    for (final int candidate : revisions) {
      if (candidate == revision) {
        return true;
      }
    }
    return false;
  }
}
