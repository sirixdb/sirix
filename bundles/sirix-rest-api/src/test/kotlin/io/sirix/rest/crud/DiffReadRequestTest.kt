package io.sirix.rest.crud

import io.sirix.access.DatabaseConfiguration
import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** REST-301 and REST-308. Exercise the public route including its failure responses. */
internal class DiffReadRequestTest : DiffReadFixture() {
    private fun pair(hash: HashType = HashType.NONE, resource: String = "res") =
        history("[0]", hash, resource = resource) {
            at(0)
            setNumberValue(1)
            commit()
        }

    @Test
    fun plainReadPreservesBytesAndFlatDiffPreservesItsEnvelope() {
        pair()
        http {
            val plain = get("/db/res?revision=2")
            assertEquals(200, plain.statusCode())
            assertEquals("[1]", plain.bodyAsString())
            assertNull(plain.getHeader("Sirix-Diff-Source"))
            // REST-222: the array is untouched by the second commit, the number carries it.
            val metadata = """{"metadata":{"nodeKey":1,"type":"ARRAY","lastModifiedRevision":1,""" +
                """"previousRevision":-1,"childCount":1},"value":[{"metadata":{"nodeKey":2,""" +
                """"hash":"06fc1fe137c830ce","type":"NUMBER_VALUE","lastModifiedRevision":2,""" +
                """"previousRevision":1},"value":1}]}"""
            assertArrayEquals(metadata.toByteArray(), requireNotNull(get("/db/res?revision=2&withMetaData=all").body()).bytes)
            val flat = get("/db/res/diff?first-revision=1&second-revision=2")
            assertEquals(200, flat.statusCode(), flat.bodyAsString())
            assertNull(flat.getHeader("Sirix-Diff-Source"))
            val json = flat.bodyAsJsonObject()
            assertEquals(1, json!!.getJsonArray("diffs").size())
            assertTrue(json.getJsonArray("diffs").getJsonObject(0).containsKey("update"))
            // The tree left the resource read: its parameters shape nothing there any more.
            assertArrayEquals(requireNotNull(plain.body()).bytes,
                requireNotNull(get("/db/res?revision=2&changeBudget=1&rootSide=x").body()).bytes)
        }
    }

    /** REST-208: a pair may be given by numbers, by points in time or by one of each, for both forms. */
    @Test
    fun aRevisionPairIsSelectedByNumberOrByPointInTime() {
        history("[0]") {
            for (value in 1..2) {
                at(0); setNumberValue(value); commit()
            }
        }
        val stamps = Databases.openJsonDatabase(databasePath).use { db ->
            db.beginResourceSession("res").use { session ->
                (1..3).map { revision -> session.beginNodeReadOnlyTrx(revision).use { it.revisionTimestamp.toString() } }
            }
        }
        http {
            for (format in listOf("", "&format=tree")) {
                val expected = requireNotNull(get("/db/res/diff?first-revision=1&second-revision=3$format").bodyAsString())
                assertTrue(expected.contains("\"new-revision\":3"), expected)
                for (first in listOf("first-revision=1", "first-revision-timestamp=${stamps[0]}"))
                    for (second in listOf("second-revision=3", "second-revision-timestamp=${stamps[2]}")) {
                        val answer = get("/db/res/diff?$first&$second$format")
                        assertEquals(200, answer.statusCode(), answer.bodyAsString())
                        assertEquals(expected, answer.bodyAsString(), "$first $second")
                    }
                for (pair in listOf("first-revision-timestamp=${stamps[1]}&second-revision=2",
                    "first-revision=3&second-revision-timestamp=${stamps[1]}",
                    "first-revision-timestamp=${stamps[2]}&second-revision-timestamp=${stamps[2]}",
                    "first-revision=1&first-revision-timestamp=${stamps[0]}&second-revision=2",
                    "first-revision=1&second-revision=2&second-revision-timestamp=${stamps[1]}",
                    "first-revision-timestamp=yesterday&second-revision=2",
                    "first-revision=1&second-revision-timestamp=", "first-revision=1", "second-revision=2",
                    "first-revision-timestamp=${stamps[0]}", "")) {
                    val answer = get("/db/res/diff?$pair$format")
                    assertEquals(400, answer.statusCode(), "$pair: ${answer.bodyAsString()}")
                }
            }
        }
    }

    /** REST-301: `tree` is the one format to ask for; the flat list refuses what only the tree has. */
    @Test
    fun anUnknownFormatAndATreeParameterOnTheFlatListAreRefused() {
        pair()
        http {
            val flat = "/db/res/diff?first-revision=1&second-revision=2"
            for (format in listOf("", "flat", "TREE", "json")) {
                val answer = get("$flat&format=$format")
                assertEquals(400, answer.statusCode(), format)
                assertTrue(requireNotNull(answer.bodyAsString()).contains("format"), format)
            }
            for (parameter in listOf("nodeId=1", "rootSide=new", "firstChildKey=2", "firstChildSide=new", "lastChildKey=2",
                "lastChildSide=new", "maxLevel=1", "changeBudget=4", "runMin=8")) {
                val answer = get("$flat&$parameter")
                assertEquals(400, answer.statusCode(), parameter)
                val message = requireNotNull(answer.bodyAsString())
                assertTrue(message.contains(parameter.substringBefore('=')) && message.contains("format=tree"), message)
            }
            assertEquals(200, get("$flat&startNodeKey=1&maxDepth=3&include-data=true").statusCode())
        }
    }

    /** REST-208: the flat diff refuses every pair outside `1 <= first-revision < second-revision`. */
    @Test
    fun flatDiffRefusesRevisionPairsOutOfOrder() {
        pair()
        http {
            for (pair in listOf("first-revision=2&second-revision=2", "first-revision=2&second-revision=1",
                "first-revision=0&second-revision=2", "first-revision=1&second-revision=0", "first-revision=1&second-revision=3",
                "first-revision=x&second-revision=2", "first-revision=1&second-revision=")) {
                val response = get("/db/res/diff?$pair")
                assertEquals(400, response.statusCode(), pair)
                assertFalse(requireNotNull(response.bodyAsString()).contains("\"diffs\""), pair)
            }
        }
    }

    @PlannedDiffRead
    @Test
    fun selectsOneRevisionAndReportsItsEnvelope() {
        for (hash in listOf(HashType.NONE, HashType.ROLLING)) pair(hash, hash.name)
        http {
            for (hash in listOf(HashType.NONE, HashType.ROLLING)) {
                val path = tree(hash.name, 1, 2)
                val answer = get(path)
                assertFalse(requireNotNull(answer.bodyAsString()).contains('\n'), "a tree is compact by default")
                assertEquals(listOf("format", "version", "database", "resource", "old-revision", "new-revision", "root",
                    "totalChanges", "totalChangeCounts", "grouped", "hashed"), answer.bodyAsJsonObject()!!.fieldNames().toList())
                val root = read(resource = hash.name)
                assertEquals(setOf("metadata", "value", "diff"), root.fieldNames())
                assertEquals(JsonObject().put("format", "sirix-diff-tree").put("version", 1)
                    .put("database", "db").put("resource", hash.name)
                    .put("old-revision", 1).put("new-revision", 2).put("hashed", hash != HashType.NONE)
                    .put("grouped", false).put("totalChanges", 1).put("totalChangeCounts", counts(u = 1)), root.diff)
                val pretty = get("$path&prettyPrint=true")
                assertTrue(requireNotNull(pretty.bodyAsString()).contains('\n'))
                assertEquals(answer.bodyAsJsonObject(), pretty.bodyAsJsonObject())
                assertEquals(setOf("metadata", "value"), root.children.single().fieldNames())
            }
        }
    }

    @PlannedDiffRead
    @Test
    fun invalidParametersRefuseBeforeSerializingARecord() {
        pair()
        http {
            val base = "/db/res/diff?format=tree&"
            val valid = "first-revision=1&second-revision=2"
            val cases = buildList {
                for (value in listOf("", "x", "1.5", "-1", "0", "2", "3"))
                    add("first-revision=$value&second-revision=2" to "first-revision")
                for (value in listOf("", "x", "1.5", "-1", "0", "1", "3"))
                    add("first-revision=1&second-revision=$value" to "second-revision")
                // Parameters of the flat list and of the resource read.
                for ((name, value) in mapOf("startNodeKey" to "1", "maxDepth" to "2", "include-data" to "true",
                    "withMetaData" to "all", "startNodeSide" to "new", "query" to "1",
                    "maxChildren" to "2", "numberOfNodes" to "2", "nextTopLevelNodes" to "2", "revision" to "2",
                    "revision-timestamp" to "2020-01-01T00:00:00Z", "start-revision" to "1", "end-revision" to "2",
                    "start-revision-timestamp" to "2020-01-01", "end-revision-timestamp" to "2020-01-02"))
                    add("$valid&$name=$value" to name)
                for ((name, value) in mapOf("rootSide" to "both", "firstChildKey" to "1", "lastChildKey" to "1", "nodeId" to "x"))
                    add("$valid&$name=$value" to name)
                for ((name, below) in mapOf("maxLevel" to "0", "changeBudget" to "3", "runMin" to "-1"))
                    for (value in listOf(below, "", "0.5", "x")) add("$valid&$name=$value" to name)
                add("$valid&firstChildKey=x&firstChildSide=new&lastChildKey=2&lastChildSide=new" to "firstChildKey")
                add("$valid&firstChildKey=2&firstChildSide=new&lastChildKey=x&lastChildSide=new" to "lastChildKey")
                // REST-307: a child range needs all four parameters, each side naming old or new.
                add("$valid&firstChildSide=new&lastChildKey=2&lastChildSide=new" to "range")
                add("$valid&firstChildKey=2&lastChildKey=2&lastChildSide=new" to "range")
                add("$valid&firstChildKey=2&firstChildSide=new&lastChildSide=new" to "range")
                add("$valid&firstChildKey=2&firstChildSide=new&lastChildKey=2" to "range")
                add("$valid&firstChildKey=2&lastChildKey=2" to "range")
                // The document node is never a child, and node 1 is not a child of itself.
                add("$valid&firstChildKey=0&firstChildSide=new&lastChildKey=2&lastChildSide=new" to "range")
                add("$valid&firstChildKey=2&firstChildSide=new&lastChildKey=1&lastChildSide=new" to "range")
                for (value in listOf("", "both", "OLD", "1", "x"))
                    for (name in listOf("firstChildSide", "lastChildSide")) {
                        val sides = if (name == "firstChildSide") "firstChildSide=$value&lastChildSide=new"
                            else "firstChildSide=new&lastChildSide=$value"
                        add("$valid&firstChildKey=2&lastChildKey=2&$sides" to name)
                    }
            }
            for ((query, name) in cases) {
                val response = get(base + query)
                assertEquals(400, response.statusCode(), query)
                val message = requireNotNull(response.bodyAsString())
                val keys = when (name) {
                    // An incomplete range may name any of its four parameters.
                    "range" -> listOf("firstChildKey", "firstChildSide", "lastChildKey", "lastChildSide")
                    // A missing partner may be named for either one-sided range.
                    "firstChildKey", "lastChildKey" -> listOf("firstChildKey", "lastChildKey")
                    else -> listOf(name)
                }
                assertTrue(keys.any(message::contains), "$query: $message")
                assertFalse(message.contains("\"metadata\""), query)
                assertNull(response.getHeader("Sirix-Diff-Source"), query)
            }
        }
    }

    /** REST-307 and REST-309: a scope root that its side does not have costs the one read that looks for it. */
    @Test
    fun anAbsentScopeRootCostsOneRecordRead() {
        pair()
        http {
            for ((side, revision) in listOf("old" to 1, "new" to 2)) {
                DefaultDiffReadObservation().observe(side).use { monitor ->
                    val response = client.get(port, "127.0.0.1",
                        tree("res", 1, 2) + "&nodeId=999&rootSide=$side")
                        .putHeader("X-Test-Observation", side).send().coAwait()
                    assertEquals(404, response.statusCode())
                    monitor.awaitFinished()
                    val counters = monitor.snapshot()
                    assertEquals(mapOf(999L to 1L), counters.positions, side)
                    assertEquals(setOf(revision), counters.positionsByRevisionAndPurpose.keys, side)
                }
            }
        }
    }

    @PlannedDiffRead
    @Test
    fun anXmlOrAbsentResourceIsRefusedAndTheSchemaDeclaresTheParameters() {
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
            val response = get("/xml/res/diff?format=tree&first-revision=1&second-revision=2")
            assertEquals(400, response.statusCode())
            assertTrue(requireNotNull(response.bodyAsString()).contains("JSON"))
            for (absent in listOf("/db/res", "/xml/none"))
                assertEquals(404, get("$absent/diff?format=tree&first-revision=1&second-revision=2").statusCode(), absent)
            val doc = DescendantCountRestSupport.openApi(requireNotNull(get("/openapi.yaml").bodyAsString()))
            val route = DescendantCountRestSupport.objectAt(doc, "paths", "/{database}/{resource}/diff", "get")
            fun resolve(ref: String): Map<*, *> = DescendantCountRestSupport.objectAt(
                doc, *ref.removePrefix("#/").split('/').toTypedArray())
            fun parameters(operation: Map<*, *>): Set<Pair<String, String>> =
                (operation["parameters"] as List<*>).map {
                    val entry = it as Map<*, *>
                    val param = if (entry.containsKey("\$ref")) resolve(entry["\$ref"] as String) else entry
                    (param["in"] as String) to (param["name"] as String)
                }.toSet()
            val params = parameters(route)
            assertEquals(setOf("format", "first-revision", "first-revision-timestamp", "second-revision",
                "second-revision-timestamp", "startNodeKey", "maxDepth", "include-data", "nodeId", "rootSide", "firstChildKey",
                "firstChildSide", "lastChildKey", "lastChildSide", "maxLevel", "changeBudget", "runMin", "prettyPrint")
                .map { "query" to it }.toSet(), params)
            val read = parameters(DescendantCountRestSupport.objectAt(doc, "paths", "/{database}/{resource}", "get"))
            for (name in listOf("diffAgainst", "rootSide", "startNodeSide", "changeBudget", "runMin"))
                assertFalse(("query" to name) in read, "the resource read still declares $name")
            val properties = mutableSetOf<String>()
            val visited = mutableSetOf<String>()
            fun inspect(schema: Any?) {
                when (schema) {
                    is List<*> -> schema.forEach(::inspect)
                    is Map<*, *> -> {
                        val ref = schema["\$ref"] as? String
                        if (ref != null && visited.add(ref)) inspect(resolve(ref))
                        val fields = schema["properties"] as? Map<*, *>
                        if (fields != null) {
                            properties.addAll(fields.keys.map { it as String })
                            fields.values.forEach(::inspect)
                        }
                        for (key in listOf("allOf", "oneOf", "anyOf", "items")) inspect(schema[key])
                    }
                }
            }
            inspect(DescendantCountRestSupport.objectAt(route, "responses", "200", "content", "application/json", "schema"))
            for (field in listOf("diffs", "root", "format", "metadata", "kind", "change", "changes", "changeCounts", "oldSize",
                "oldType", "groupedChanges", "groupFirstSide", "groupLastSide", "runLength", "runFirstSide",
                "runLastSide", "childRange", "totalChangeCounts"))
                assertTrue(field in properties, "GET response schema is missing $field")
        }
    }
}
