package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.api.json.JsonResourceSession
import io.sirix.axis.DescendantAxis
import io.sirix.index.IndexType
import io.sirix.index.path.summary.PathNode
import io.sirix.node.NodeKind
import io.sirix.spec.Verifies
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.random.Random

@Verifies("REST-502")
internal class RestPathSummaryEntriesConformance : RestPathSummaryFixture() {
    @Test
    fun jsonNamesAndArrayStepsKeepTheirIdentityAfterColdReopen() {
        val controls = (0..31).map { "control" + it.toChar() }
        val names = listOf("", "0", "01", " left ", "__array__", "quote\"and\\slash", "é", "e\u0301", "𐐷",
            "a:b", "{urn:u}n", "@id", "*", "..", "%2F", "</script>", "\u007f", "\u2028", "\ufeff") + controls
        val document = JsonObject().put("a/b", 1).put("a", JsonObject().put("b", 2))
        for (name in names) document.put(name, true)
        json("names", document.encode())
        json("arrays", """[{"[]":true},[],[0,1],[[],[]]]""")
        json("emptyArray", "[]")
        json("arrayMember", """[{"values":[0,1]},{"values":[]}]""")

        Databases.clearGlobalCaches()
        http {
            val storedNames = summary("json", "names", 1)
            assertClasses(
                storedNames,
                (names.map { listOf(key(it)) } + listOf(listOf(key("a/b")), listOf(key("a")), listOf(key("a"), key("b"))))
                    .associateWith { 1 }
            )
            val oneKey = storedNames.single { it.segments == listOf(key("a/b")) }
            val twoKeys = storedNames.single { it.segments == listOf(key("a"), key("b")) }
            assertNotEquals(oneKey.nodeKey, twoKeys.nodeKey)
            assertEquals(1, oneKey.level)
            assertEquals(2, twoKeys.level)

            val arrays = summary("json", "arrays", 1)
            assertClasses(arrays, mapOf(
                listOf(array()) to 1,
                listOf(array(), key("[]")) to 1,
                listOf(array(), array()) to 3,
                listOf(array(), array(), array()) to 2
            ))
            val literal = arrays.single { it.segments == listOf(array(), key("[]")) }
            val traversal = arrays.single { it.segments == listOf(array(), array()) }
            assertEquals(literal.path, traversal.path)
            assertEquals(literal.level, traversal.level)

            assertClasses(summary("json", "emptyArray", 1), mapOf(listOf(array()) to 1))
            assertClasses(summary("json", "arrayMember", 1), mapOf(
                listOf(array()) to 1,
                listOf(array(), key("values")) to 2,
                listOf(array(), key("values"), array()) to 2
            ))
            assertEquals(jsonReaderRows("names", 1), storedNames, "stored keys, counts, order and decoded labels")
        }
    }

    /** A path can stand for more values than 32 bits count (FMT-502). */
    @Test
    fun aCountAbove32BitsIsServedExactly() {
        json("manyValues", """{"member":42}""")
        val many = 1L + Int.MAX_VALUE
        withResource("json", "manyValues") { session ->
            (session as JsonResourceSession).beginNodeTrx().use { document ->
                check(document.moveToFirstChild() && document.moveToFirstChild())
                val stored: PathNode = document.storageEngineWriter
                    .prepareRecordForModification(document.pathNodeKey, IndexType.PATH_SUMMARY, 0)
                stored.setReferenceCount(many)
                document.commit()
            }
        }
        Databases.clearGlobalCaches()
        http {
            assertEquals(listOf(1L), summary("json", "manyValues", 1, "?revision=1").map { it.references })
            assertEquals(listOf(many), summary("json", "manyValues", 2).map { it.references })
        }
    }

    @Test
    fun fusedMemberStoresItsExactKeyStep() {
        json("layout", """{"member":42}""")
        Databases.clearGlobalCaches()
        withResource("json", "layout") { session ->
            session.beginNodeReadOnlyTrx(1).use { document ->
                check(document.moveToFirstChild())
                check(document.moveToFirstChild())
                assertEquals(NodeKind.OBJECT_NAMED_NUMBER, document.kind)
            }
        }
        http {
            val rows = summary("json", "layout", 1)
            assertClasses(rows, mapOf(listOf(key("member")) to 1))
            assertEquals(jsonReaderRows("layout", 1), rows)
        }
    }

    @Test
    fun xmlClassesUseExpandedNamesBindingsAndPiTargets() {
        xml("names", """
            <root xmlns="urn:default" xmlns:p="urn:p" xmlns:q="urn:p" xmlns:r="urn:r" p:item="a" plain="b">
              text<!-- comment --><p:item p:code="1"/><q:item q:code="2"/><r:item/>
            </root>
        """.trimIndent()) {
            moveToDocumentRoot()
            check(moveToFirstChild())
            insertPIAsFirstChild("first", "one")
            insertPIAsRightSibling("second", "two")
            insertPIAsRightSibling("first", "three")
            commit()
        }

        Databases.clearGlobalCaches()
        http {
            val rows = summary("xml", "names", 2)
            val root = xmlStep("element", "root", "urn:default")
            val item = xmlStep("element", "item", "urn:p")
            val first = JsonObject().put("kind", "processingInstruction").put("name", "first")
            val second = JsonObject().put("kind", "processingInstruction").put("name", "second")
            assertClasses(rows, mapOf(
                listOf(root) to 1,
                listOf(root, xmlStep("namespace", "", "urn:default")) to 1,
                listOf(root, xmlStep("namespace", "p", "urn:p")) to 1,
                listOf(root, xmlStep("namespace", "q", "urn:p")) to 1,
                listOf(root, xmlStep("namespace", "r", "urn:r")) to 1,
                listOf(root, xmlStep("attribute", "item", "urn:p")) to 1,
                listOf(root, xmlStep("attribute", "plain", "")) to 1,
                listOf(root, item) to 2,
                listOf(root, item, xmlStep("attribute", "code", "urn:p")) to 2,
                listOf(root, xmlStep("element", "item", "urn:r")) to 1,
                listOf(root, first) to 2,
                listOf(root, second) to 1
            ))
            val stored = withSummary("xml", "names", 2) { reader ->
                val axis = DescendantAxis(reader)
                buildList {
                    while (axis.hasNext()) {
                        axis.nextLong()
                        add(listOf(reader.nodeKey, reader.path.toString(), reader.references, reader.level))
                    }
                }
            }
            assertEquals(stored, rows.map { listOf(it.nodeKey, it.path, it.references, it.level) })
        }
    }

    /** Names and namespace URIs that need escaping in JSON, and the classes each earlier revision had. */
    @Test
    fun xmlRevisionsKeepTheirOwnClassesAndDecodedNames() {
        xml("history", """<r xmlns:é="urn:&quot;q&quot;&amp;&#x2028;"><é:x a.b="1"/></r>""") {
            moveToDocumentRoot()
            check(moveToFirstChild())
            check(moveToFirstChild())
            remove()
            commit()
        }
        Databases.clearGlobalCaches()
        http {
            val uri = "urn:\"q\"&\u2028"
            val root = xmlStep("element", "r", "")
            val declaration = listOf(root, xmlStep("namespace", "é", uri))
            val item = listOf(root, xmlStep("element", "x", uri))
            assertClasses(summary("xml", "history", 2), mapOf(listOf(root) to 1, declaration to 1))
            assertClasses(summary("xml", "history", 1, "?revision=1"), mapOf(
                listOf(root) to 1, declaration to 1, item to 1, item.plusElement(xmlStep("attribute", "a.b", "")) to 1
            ))
        }
    }

    @Test
    fun seededJsonDocumentsMatchThePersistedReader() {
        val seeds = listOf(23, 1009, 8243, 104729, 185161, 297121, 378661, 433494)
        for (seed in seeds) json("seed$seed", generatedDocument(seed))
        Databases.clearGlobalCaches()
        http {
            for (seed in seeds) {
                val resource = "seed$seed"
                val actual = summary("json", resource, 1, "?revision=1")
                assertTrue(actual.isNotEmpty(), "seed=$seed")
                assertEquals(jsonReaderRows(resource, 1), actual, "seed=$seed")
                assertOrderedPrefixes(actual)
            }
        }
    }

    /** The reader defines the stored row order, metadata and ancestry. It supplies no wire JSON. */
    private fun jsonReaderRows(resource: String, revision: Int): List<Row> = withSummary("json", resource, revision) { reader ->
        val axis = DescendantAxis(reader)
        val paths = mutableMapOf(0L to emptyList<JsonObject>())
        buildList {
            while (axis.hasNext()) {
                axis.nextLong()
                val step: JsonObject = when (reader.pathKind) {
                    NodeKind.ARRAY -> array()
                    NodeKind.OBJECT_NAMED_OBJECT -> key(reader.name.localName)
                    else -> throw AssertionError("Unexpected index kind ${reader.pathKind}")
                }
                val segments = paths.getValue(reader.parentKey) + listOf(step)
                paths[reader.nodeKey] = segments
                add(Row(reader.nodeKey, reader.path.toString(), reader.references, reader.level, segments))
            }
        }
    }

    private fun generatedDocument(seed: Int): String {
        val random = Random(seed)
        val names = listOf("a", "b", "a/b", "[]", "__array__", "", "0", "é", "e\u0301", "line\nbreak")
        fun value(depth: Int): Any = when (if (depth == 0) 0 else random.nextInt(4)) {
            0 -> random.nextInt()
            1 -> JsonArray(List(random.nextInt(4)) { value(depth - 1) })
            else -> JsonObject().apply {
                for (name in names.shuffled(random).take(random.nextInt(4))) put(name, value(depth - 1))
            }
        }
        return JsonArray(List(8) { JsonObject().put("root", value(4)) }).encode()
    }
}
