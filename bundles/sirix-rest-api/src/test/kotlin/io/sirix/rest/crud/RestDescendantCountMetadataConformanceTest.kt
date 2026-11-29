package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.counts.CountModel
import io.sirix.counts.CountReference
import io.sirix.counts.CountOracle
import io.sirix.counts.CountPlanned
import io.sirix.counts.CountSeam
import io.sirix.counts.CountSteps
import io.sirix.node.NodeKind
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.Json
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayOutputStream
import java.io.StringWriter
import java.nio.file.Path

/**
 * REST-215: descendant counts in serialized metadata.
 *
 * JSON serialization with full metadata (`withMetaData=true`, or any value other than `nodeKey` and
 * `nodeKeyAndChildCount`) must emit `descendantCount` on every container node exactly when the
 * resource has counts (CONF-110), whatever its hash kind and the node's hash value; it holds the
 * stored count, 0 for an empty container, and is never emitted on a leaf. On a resource without
 * counts it is omitted on every node, not replaced by 0 or a traversal. The `nodeKey` and
 * `nodeKeyAndChildCount` modes are unchanged. This holds for plain, limited and record-paginated
 * serialization, revision envelopes and query results; the OpenAPI descriptions must say the field
 * depends on descendant counts, not on hashes.
 *
 * Three JSON resources hold the same two revisions: counts on with `hashType` NONE, counts on with
 * ROLLING, and counts off. Every metadata node of every response is checked against the TXN-901
 * oracle (`io.sirix.counts.CountOracle`, which counts by walking child links), computed through the
 * Java API before the server starts.
 *
 * The REST output for the web GUI's diff and sunburst views (#1521 to #1523) does not exist yet;
 * its last sentence ("take subtree sizes from the stored counts") is left to the tests of those
 * items.
 *
 * Written from the specification before the implementation exists (CONV-103). The tests are
 * planned at descendant-count step 2 ([CountSteps.COUNTS]) and run now with
 * `-Dsirix.counts.planned=run`; no assertion may be weakened when the step lands.
 */
@Tag("offline")
@Timeout(300)
class RestDescendantCountMetadataConformanceTest {
    @TempDir
    lateinit var directory: Path

    private enum class Resource(val counts: Boolean, val hash: HashType) {
        ON_NONE(true, HashType.NONE),
        ON_ROLLING(true, HashType.ROLLING),
        OFF(false, HashType.NONE)
    }

    /** Per resource, per revision: node key to the expected `descendantCount`, or null for a leaf. */
    private val oracle = HashMap<Resource, Map<Int, Map<Long, Long?>>>()

    /** Node keys of the top-level object, its member `c`, its member `a`, and the empty containers. */
    private var objectKey = 0L
    private var cKey = 0L
    private var aKey = 0L
    private var bKey = 0L
    private val topLevelKeys = HashSet<Long>()
    private val cSubtrees = HashMap<Resource, Map<Int, Set<Long>>>()
    private val emptyContainerKeys = HashSet<Long>()

    private companion object {
        const val DB = "meta"

        /** Empty object and array, nested containers, fused named members of every primitive kind, arrays. */
        const val REVISION_1 =
            """{"a":{},"b":[],"c":[1,{"d":"x","e":[true,null]},[]],"f":{"g":{"h":1}},"s":"v","n":2.5,"t":false,"z":null}"""

        enum class Coverage { ALL, C_SUBTREE, TOP_LEVEL, FIRST_CHILD, FIRST_TWO, AFTER_A }
        data class Branch(val query: String, val coverage: Coverage = Coverage.ALL,
                          val revisions: Set<Int> = setOf(2))

        val FULL_BRANCHES = listOf(
            Branch("withMetaData=true"),
            Branch("withMetaData=all"),
            Branch("withMetaData=true&revision=1", revisions = setOf(1)),
            Branch("withMetaData=true&prettyPrint=true"),
            Branch("withMetaData=true&start-revision=1&end-revision=2", revisions = setOf(1, 2)),
            Branch("withMetaData=true&nodeId={c}", Coverage.C_SUBTREE),
            Branch("withMetaData=true&maxLevel=2", Coverage.TOP_LEVEL),
            Branch("withMetaData=true&maxChildren=1", Coverage.FIRST_CHILD),
            Branch("withMetaData=true&numberOfNodes=6", Coverage.FIRST_TWO),
            Branch("withMetaData=true&nodeId={object}&nextTopLevelNodes=2", Coverage.FIRST_TWO),
            Branch("withMetaData=true&nodeId={object}&nextTopLevelNodes=2&startNodeKey={a}", Coverage.AFTER_A),
            Branch("withMetaData=true&nextTopLevelNodes=1&start-revision=1&end-revision=2",
                Coverage.FIRST_CHILD, setOf(1, 2)),
            Branch("withMetaData=true&query=%24%24"),
            Branch("withMetaData=true&nodeId={c}&query=%24%24&startResultSeqIndex=0&endResultSeqIndex=0", Coverage.C_SUBTREE)
        )

        val OTHER_MODES = listOf("nodeKey", "nodeKeyAndChildCount")
    }

    @BeforeEach
    fun createResources() {
        val path = DescendantCountRestSupport.database(directory, DB)
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            for (resource in Resource.entries) {
                database.createResource(
                    CountSeam.builder(resource.name, resource.counts).hashKind(resource.hash).build()
                )
                database.beginResourceSession(resource.name).use { session ->
                    session.beginNodeTrx().use { writer ->
                        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(REVISION_1), JsonNodeTrx.Commit.NO)
                        writer.commit()
                        writer.moveToDocumentRoot()
                        assertTrue(writer.moveToFirstChild())
                        objectKey = writer.nodeKey
                        assertTrue(writer.moveToFirstChild())
                        do {
                            topLevelKeys.add(writer.nodeKey)
                            when (writer.name.localName) {
                                "a" -> aKey = writer.nodeKey
                                "b" -> bKey = writer.nodeKey
                                "c" -> cKey = writer.nodeKey
                            }
                        } while (writer.moveToRightSibling())
                        // Revision 2 changes the counts of c, of the top-level object and of the root.
                        assertTrue(writer.moveTo(cKey))
                        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""{"new":[1,2]}"""),
                            JsonNodeTrx.Commit.NO)
                        writer.commit()
                    }
                    val revisions = HashMap<Int, Map<Long, Long?>>()
                    val subtrees = HashMap<Int, Set<Long>>()
                    for (revision in 1..2) {
                        session.beginNodeReadOnlyTrx(revision).use { reader ->
                            val counts = CountOracle.expectedCounts(reader)
                            val expected = HashMap<Long, Long?>()
                            for (key in counts.keys) {
                                assertTrue(reader.moveTo(key))
                                val kind = reader.kind
                                expected[key] = if (CountOracle.isContainer(kind)) counts.get(key) else null
                                if (CountOracle.isContainer(kind) && counts.get(key) == 0L && kind != NodeKind.JSON_DOCUMENT) {
                                    emptyContainerKeys.add(key)
                                }
                            }
                            revisions[revision] = expected
                            val subtree = HashSet<Long>()
                            for (key in CountReference.preorder(CountModel.JSON, reader)) {
                                assertTrue(reader.moveTo(key))
                                do {
                                    if (reader.nodeKey == cKey) {
                                        subtree.add(key)
                                        break
                                    }
                                } while (reader.moveToParent())
                            }
                            subtrees[revision] = subtree
                        }
                    }
                    oracle[resource] = revisions
                    cSubtrees[resource] = subtrees
                }
            }
        }
        // The fixture itself: same content, so the same node keys in all three resources.
        assertEquals(oracle[Resource.ON_NONE]!!.mapValues { it.value.keys }, oracle[Resource.OFF]!!.mapValues { it.value.keys })
        assertTrue(emptyContainerKeys.size >= 3, "the fixture holds the empty containers a, b and c[2]")
    }

    private fun resolve(branch: String): String =
        branch.replace("{object}", objectKey.toString()).replace("{c}", cKey.toString()).replace("{a}", aKey.toString())

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-215", "REST-203", "TXN-901"])
    @DisplayName("REST-215: every full-metadata read branch emits descendantCount on containers exactly when the resource has counts")
    fun fullMetadataEmitsCountsExactlyWithCounts() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            for (resource in Resource.entries) {
                for (branch in FULL_BRANCHES) {
                    val query = resolve(branch.query)
                    val response = client.get(port, "127.0.0.1", "/$DB/${resource.name}?$query")
                        .putHeader("accept", "application/json").send().coAwait()
                    assertEquals(200, response.statusCode(), "$resource ?$query: ${response.bodyAsString()}")
                    verifyCoverage(resource, branch, Json.decodeValue(requireNotNull(response.bodyAsString())),
                        "$resource ?$query")
                }
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-215"])
    @DisplayName("REST-215: an empty container carries descendantCount 0, a leaf carries none")
    fun emptyContainersCarryZeroAndLeavesNone() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            for (resource in listOf(Resource.ON_NONE, Resource.ON_ROLLING)) {
                val response = client.get(port, "127.0.0.1", "/$DB/${resource.name}?withMetaData=true")
                    .putHeader("accept", "application/json").send().coAwait()
                assertEquals(200, response.statusCode(), response.bodyAsString())
                val zeros = HashSet<Long>()
                var leaves = 0
                DescendantCountMetadataCoverage.walk(Json.decodeValue(requireNotNull(response.bodyAsString())), 2) { _, metadata ->
                    val key = metadata.getLong("nodeKey")
                    if (key in emptyContainerKeys) {
                        assertEquals(0L, metadata.getLong("descendantCount"), "$resource: empty container $key")
                        zeros.add(key)
                    }
                    if (oracle[resource]!![2]!![key] == null) {
                        leaves++
                        assertFalse(metadata.containsKey("descendantCount"), "$resource: leaf $key must carry no count")
                    }
                }
                assertEquals(emptyContainerKeys, zeros, "$resource: every empty container must be serialized with 0")
                assertTrue(leaves >= 8, "$resource: the fixture's leaves were serialized ($leaves)")
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-215"])
    @DisplayName("REST-215: the nodeKey and nodeKeyAndChildCount modes are unchanged and independent of counts and hashes")
    fun otherMetadataModesAreUnchanged() = runBlocking {
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            for (mode in OTHER_MODES) {
                for (branch in FULL_BRANCHES) {
                    val query = resolve(branch.query).replace("withMetaData=true", "withMetaData=$mode")
                        .replace("withMetaData=all", "withMetaData=$mode")
                    val outputs = Resource.entries.associateWith { resource ->
                        val response = client.get(port, "127.0.0.1", "/$DB/${resource.name}?$query")
                            .putHeader("accept", "application/json").send().coAwait()
                        assertEquals(200, response.statusCode(), "$resource ?$query: ${response.bodyAsString()}")
                        val body = requireNotNull(response.bodyAsString())
                        assertFalse(body.contains("\"descendantCount\""), "$resource ?$query: $mode never carries counts")
                        assertFalse(body.contains("\"hash\""), "$resource ?$query: $mode never carries hashes")
                        val value = Json.decodeValue(body)
                        verifyCoverage(resource, branch, value, "$resource ?$query", full = false)
                        value
                    }
                    assertEquals(outputs[Resource.OFF], outputs[Resource.ON_NONE], "?$query: counts must not change $mode output")
                    assertEquals(outputs[Resource.OFF], outputs[Resource.ON_ROLLING], "?$query: hashes must not change $mode output")
                }
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-215"])
    @DisplayName("REST-215: the JSON serializer with metadata follows the same rule in character and UTF-8 byte output")
    fun javaSerializerFollowsTheRule() {
        Databases.openJsonDatabase(DescendantCountRestSupport.database(directory, DB)).use { database ->
            for (resource in Resource.entries) {
                database.beginResourceSession(resource.name).use { session ->
                    val writer = StringWriter()
                    JsonSerializer.newBuilder(session, writer).withMetaData(true).build().call()
                    verifyCoverage(resource, Branch("characters"), Json.decodeValue(writer.toString()),
                        "$resource JsonSerializer (characters)")
                    val bytes = ByteArrayOutputStream()
                    JsonSerializer.newBuilder(session, bytes).withMetaData(true).build().call()
                    verifyCoverage(resource, Branch("UTF-8"), Json.decodeValue(bytes.toString(Charsets.UTF_8)),
                        "$resource JsonSerializer (UTF-8 bytes)")
                }
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["REST-215", "REST-101"])
    @DisplayName("REST-215: the OpenAPI descriptions tie descendantCount to descendant counts on containers, not to hashes")
    fun schemaDescriptionsFollowTheRule() = runBlocking {
        assertDescriptions(DescendantCountRestSupport.bundledOpenApi(), "bundled")
        DescendantCountRestSupport.withHttp(directory) { client, port ->
            val served = client.get(port, "127.0.0.1", "/openapi.yaml").send().coAwait()
            assertEquals(200, served.statusCode())
            assertDescriptions(requireNotNull(served.bodyAsString()), "served")
        }
    }

    private fun assertDescriptions(document: String, which: String) {
        val withMetaData = DescendantCountRestSupport.componentParameter(document, "withMetaData")["description"] as String
        assertTrue(withMetaData.contains("descendantCount"), "$which: withMetaData describes descendantCount")
        assertTrue(withMetaData.contains("descendant counts") || withMetaData.contains("descendantCounts"),
            "$which: withMetaData must say descendantCount depends on resources created with descendant counts:\n$withMetaData")
        assertTrue(withMetaData.contains("container"), "$which: withMetaData must say the field is on container nodes")
        assertFalse(withMetaData.contains("`hash`/`descendantCount` only when the resource stores hashes"),
            "$which: descendantCount must no longer depend on hashes")
        val descendantCount = DescendantCountRestSupport.objectAt(DescendantCountRestSupport.openApi(document),
            "components", "schemas", "NodeMetadata", "properties", "descendantCount")
        val description = descendantCount["description"] as String
        assertFalse(description.contains("hash"), "$which: NodeMetadata.descendantCount must not depend on hashes:\n$description")
        assertTrue(description.contains("container"), "$which: NodeMetadata.descendantCount is on container nodes:\n$description")
    }

    /** The REST-215 rule for one serialized metadata object of [resource] in [revision]. */
    private fun check(resource: Resource, revision: Int, metadata: JsonObject, context: String) {
        val key = metadata.getLong("nodeKey")
        val revisions = oracle[resource]!!
        assertTrue(revisions[revision]!!.containsKey(key), "$context: node $key is not a node of revision $revision")
        val expected = revisions[revision]!![key]
        if (!resource.counts) {
            assertFalse(metadata.containsKey("descendantCount"),
                "$context: a resource without counts must omit descendantCount on every node (node $key)")
        } else if (expected == null) {
            assertFalse(metadata.containsKey("descendantCount"), "$context: leaf $key must carry no descendantCount")
        } else {
            assertTrue(metadata.containsKey("descendantCount"), "$context: container $key must carry descendantCount")
            assertEquals(expected, metadata.getLong("descendantCount"),
                "$context: container $key must carry its TXN-901 count in revision $revision")
        }
    }

    private fun verifyCoverage(resource: Resource, branch: Branch, value: Any?, context: String, full: Boolean = true) {
        val expected = branch.revisions.associateWith { revision ->
            when (branch.coverage) {
                Coverage.ALL -> oracle.getValue(resource).getValue(revision).keys - 0L
                Coverage.C_SUBTREE -> cSubtrees.getValue(resource).getValue(revision)
                Coverage.TOP_LEVEL -> topLevelKeys + objectKey
                Coverage.FIRST_CHILD -> setOf(objectKey, aKey)
                Coverage.FIRST_TWO -> setOf(objectKey, aKey, bKey)
                Coverage.AFTER_A -> cSubtrees.getValue(resource).getValue(revision) + setOf(objectKey, bKey)
            }
        }
        DescendantCountMetadataCoverage.verify(value, branch.revisions.max(), expected, context) { revision, metadata ->
            if (full) check(resource, revision, metadata, context)
            else {
                assertFalse(metadata.containsKey("descendantCount"), context)
                assertFalse(metadata.containsKey("hash"), context)
            }
        }
    }
}
