package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.json.JsonNodeTrx
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files

/** REST-312: `GET /{database}/{resource}/diff?format=tree` over the public route. */
internal class DiffTreeFormatTest : DiffReadFixture() {
    private val pair = "/db/res/diff?first-revision=1&second-revision=2"

    /** One update, one insert, one delete and one replacement beside an unchanged subtree. */
    private fun mixed(hash: HashType = HashType.ROLLING) =
        history("[0,[1,2],[3],4,5]", hash, withCounts = true) {
            at(0); setNumberValue(9)
            at(3); remove()
            at(2); insertSubtreeAsRightSibling(JsonShredder.createStringReader("[6,7]"), JsonNodeTrx.Commit.NO)
            at(4); insertNumberValueAsRightSibling(8)
            commit()
        }

    @Test
    fun answersWithTheEnvelopeOfTheRequirementInItsOrder() {
        for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
            Files.createDirectories(directory)
            history("[0,[1,2]]", hash, resource = hash.name, withCounts = true) {
                at(0); setNumberValue(9); commit()
            }
        }
        http {
            for (hash in listOf(HashType.ROLLING, HashType.NONE)) {
                val response = get("/db/${hash.name}/diff?first-revision=1&second-revision=2&format=tree")
                assertEquals(200, response.statusCode(), response.bodyAsString())
                assertEquals("application/json", response.getHeader("Content-Type"))
                assertEquals("recorded", response.getHeader("Sirix-Diff-Source"))
                assertNull(response.getHeader("ETag"))
                val body = response.bodyAsJsonObject()!!
                assertEquals(listOf("format", "version", "database", "resource", "old-revision", "new-revision",
                    "root", "totalChanges", "totalChangeCounts", "grouped"), body.fieldNames().toList())
                body.assertFields("format" to "sirix-diff-tree", "version" to 1, "database" to "db",
                    "resource" to hash.name, "old-revision" to 1, "new-revision" to 2, "totalChanges" to 1,
                    "totalChangeCounts" to counts(u = 1), "grouped" to false)
                assertFalse(body.getJsonObject("root").containsKey("diff"))
            }
        }
    }

    /**
     * SRV-1 and SRV-3: every child of a changed node is a record, an unchanged subtree one collapsed
     * record with its size and no changes, a deleted child sits at its old position with its old
     * size, a replacement is an old record directly followed by the new one.
     */
    @Test
    fun containsEveryChildOfAChangedNodeWithItsSizesAndCounts() {
        mixed()
        http {
            val body = get("$pair&format=tree").bodyAsJsonObject()!!
            body.assertFields("totalChanges" to 3, "totalChangeCounts" to counts(i = 1, u = 1, r = 1))
            val root = body.getJsonObject("root")
            val children = root.children
            assertEquals(listOf("updated", "unchanged", "unchanged", "replaced-old", "replaced-new", "unchanged", "inserted"),
                children.map { it.meta.getString("change") })
            children[0].meta.assertFields("oldValue" to 0, "size" to 1, "oldSize" to 1)
            children[1].assertFields("value" to JsonArray())
            children[1].meta.assertFields("collapsed" to true, "changes" to 0, "size" to 3, "oldSize" to 3)
            children[3].meta.assertFields("oldSize" to 1, "oldValue" to 4, "replacedBy" to children[4].key)
            children[4].meta.assertFields("size" to 3, "oldType" to "NUMBER_VALUE", "replaces" to children[3].key)
            // 1 updated, the replaced number, the three records of its successor and the inserted number.
            root.meta.assertFields("changes" to 3, "changeCounts" to counts(i = 1, u = 1, r = 1),
                "size" to 12, "oldSize" to 9, "mods" to 6, "descs" to 12)
        }
    }

    /** REST-312, Equality: one computation, two envelopes, for each source and a non-consecutive pair. */
    @Test
    fun rootAndTotalsEqualTheDiffAnnotatedReadByteForByte() {
        history("[0,{\"a\":1,\"b\":[true,null]},\"x\"]", withCounts = true) {
            at(0); setNumberValue(1); commit()
            at(1, 1); remove(); commit()
            at(2); setStringValue("é\"\n"); commit()
        }
        http(JsonObject().put("diffAccumulationMaxOperations", 100)) {
            val pairs = listOf(Triple(1, 2, "recorded"), Triple(3, 4, "recorded"), Triple(1, 4, "accumulated"))
            for (computed in listOf(false, true)) {
                if (computed) Files.list(steps).use { files -> files.forEach(Files::delete) }
                for ((old, new, source) in pairs) {
                    val tree = get("/db/res/diff?first-revision=$old&second-revision=$new&format=tree")
                    val read = get("/db/res?withMetaData=all&diffAgainst=$old&revision=$new")
                    assertEquals(200, tree.statusCode(), tree.bodyAsString())
                    val expected = if (computed) "computed" else source
                    assertEquals(expected, tree.getHeader("Sirix-Diff-Source"))
                    assertEquals(expected, read.getHeader("Sirix-Diff-Source"))
                    val annotated = requireNotNull(read.bodyAsString())
                    val root = annotated.substring(0, annotated.lastIndexOf(",\"diff\":")) + "}"
                    assertTrue(requireNotNull(tree.bodyAsString()).contains(",\"root\":$root,\"totalChanges\":"), "$old..$new")
                    val envelope = tree.bodyAsJsonObject()!!
                    val diff = read.bodyAsJsonObject()!!.diff
                    for (member in envelope.fieldNames() - setOf("format", "root"))
                        assertEquals(diff.getValue(member), envelope.getValue(member), member)
                }
            }
        }
    }

    @Test
    fun refusesEveryQuestionItWouldNotAnswer() {
        mixed()
        http {
            val cases = buildList {
                for (value in listOf("", "TREE", "flat", "json")) add("$pair&format=$value" to "format")
                for ((name, value) in mapOf("maxDepth" to "2", "include-data" to "true", "startNodeKey" to "1",
                    "startSide" to "old", "firstChildKey" to "2", "firstChildSide" to "new", "lastChildKey" to "2",
                    "lastChildSide" to "new", "changeBudget" to "10", "runMin" to "0", "diffAgainst" to "1",
                    "withMetaData" to "all", "revision" to "2", "revision-timestamp" to "2020-01-01", "nodeId" to "1",
                    "rootSide" to "old", "startNodeSide" to "new", "maxLevel" to "1"))
                    add("$pair&format=tree&$name=$value" to name)
                for ((query, name) in mapOf("first-revision=1" to "second-revision", "second-revision=2" to "first-revision",
                    "first-revision=x&second-revision=2" to "first-revision", "first-revision=1&second-revision=" to "second-revision",
                    "first-revision=0&second-revision=2" to "first-revision", "first-revision=2&second-revision=2" to "first-revision",
                    "first-revision=2&second-revision=1" to "first-revision", "first-revision=1&second-revision=3" to "revision"))
                    add("/db/res/diff?format=tree&$query" to name)
            }
            for ((path, name) in cases) {
                val response = get(path)
                assertEquals(400, response.statusCode(), path)
                val message = requireNotNull(response.bodyAsString())
                assertTrue(message.contains(name), "$path: $message")
                assertFalse(message.contains("\"root\"") || message.contains("\"diffs\""), path)
                assertNull(response.getHeader("Sirix-Diff-Source"), path)
            }
            assertEquals(404, get("/db/none/diff?first-revision=1&second-revision=2&format=tree").statusCode())
            assertEquals(404, get("/none/res/diff?first-revision=1&second-revision=2&format=tree").statusCode())
        }
    }

    @Test
    fun refusesAnXmlResource() {
        val path = DescendantCountRestSupport.database(directory, "xml")
        Databases.createXmlDatabase(DatabaseConfiguration(path))
        Databases.openXmlDatabase(path).use { db ->
            db.createResource(ResourceConfiguration.newBuilder("res").build())
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertElementAsFirstChild(QNm("root")); writer.commit()
                    writer.insertElementAsFirstChild(QNm("child")); writer.commit()
                }
            }
        }
        http {
            val response = get("/xml/res/diff?first-revision=1&second-revision=2&format=tree")
            assertEquals(400, response.statusCode())
            assertTrue(requireNotNull(response.bodyAsString()).contains("JSON"))
        }
    }

    /** REST-208: without `format` the route answers as before, with neither the header nor the tree. */
    @Test
    fun theFlatDiffStaysWithoutFormat() {
        history("[0]", HashType.NONE) { at(0); setNumberValue(1); commit() }
        http {
            val flat = get(pair)
            assertEquals(200, flat.statusCode())
            assertNull(flat.getHeader("Sirix-Diff-Source"))
            assertEquals("""{"database":"db","resource":"res","old-revision":1,"new-revision":2,"diffs":""" +
                """[{"update":{"nodeKey":2,"path":"/[0]","type":"number","value":1}}]}""", flat.bodyAsString())
        }
    }
}
