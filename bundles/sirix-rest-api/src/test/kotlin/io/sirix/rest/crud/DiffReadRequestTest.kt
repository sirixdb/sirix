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

/** REST-301 and REST-308. Exercise the public GET and HEAD routes including their failure responses. */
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
        }
    }

    /** REST-208: the flat diff refuses every pair outside `1 <= first-revision < second-revision`. */
    @Test
    fun flatDiffRefusesRevisionPairsOutOfOrder() {
        pair()
        http {
            for (pair in listOf("first-revision=2&second-revision=2", "first-revision=2&second-revision=1",
                "first-revision=0&second-revision=2", "first-revision=1&second-revision=0")) {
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
                val path = "/db/${hash.name}?diffAgainst=1&withMetaData=all"
                val latest = get(path)
                assertFalse(requireNotNull(latest.bodyAsString()).contains('\n'), "default diff reads are compact")
                val root = read(resource = hash.name)
                assertEquals(setOf("metadata", "value", "diff"), root.fieldNames())
                assertEquals(root, latest.bodyAsJsonObject())
                assertArrayEquals(latest.body()!!.bytes, get("$path&revision=2").body()!!.bytes)
                assertEquals(JsonObject().put("version", 1).put("database", "db").put("resource", hash.name)
                    .put("old-revision", 1).put("new-revision", 2).put("hashed", hash != HashType.NONE)
                    .put("grouped", false).put("totalChanges", 1).put("totalChangeCounts", counts(u = 1)), root.diff)
                val stamp = Databases.openJsonDatabase(databasePath).use { db ->
                    db.beginResourceSession(hash.name).use { session ->
                        session.beginNodeReadOnlyTrx(2).use { it.revisionTimestamp.toString() }
                    }
                }
                assertEquals(root, get("$path&revision-timestamp=$stamp").bodyAsJsonObject())
                val pretty = get("$path&prettyPrint=true")
                assertTrue(requireNotNull(pretty.bodyAsString()).contains('\n'))
                assertEquals(root, pretty.bodyAsJsonObject())
                assertFalse(root.children.single().containsKey("diff"))
            }
        }
    }

    @PlannedDiffRead
    @Test
    fun invalidParametersRefuseBeforeSerializingARecord() {
        pair()
        http {
            val base = "/db/res?"
            val valid = "withMetaData=all&diffAgainst=1"
            val cases = buildList {
                for (value in listOf("", "x", "1.5", "-1", "0", "2", "3")) {
                    add("withMetaData=all&diffAgainst=$value" to "diffAgainst")
                }
                add("diffAgainst=1" to "withMetaData")
                for (value in listOf("nodeKey", "nodeKeyAndChildCount"))
                    add("diffAgainst=1&withMetaData=$value" to "withMetaData")
                for ((name, value) in mapOf("query" to "1", "maxChildren" to "2", "numberOfNodes" to "2",
                    "nextTopLevelNodes" to "2", "start-revision" to "1", "end-revision" to "2",
                    "start-revision-timestamp" to "2020-01-01", "end-revision-timestamp" to "2020-01-02",
                    "rootSide" to "both", "startNodeKey" to "1", "lastChildKey" to "1", "nodeId" to "x"))
                    add("$valid&$name=$value" to name)
                for ((name, below) in mapOf("maxLevel" to "0", "changeBudget" to "3", "runMin" to "-1"))
                    for (value in listOf(below, "", "0.5", "x")) add("$valid&$name=$value" to name)
                for ((name, value) in mapOf("rootSide" to "old", "lastChildKey" to "2", "lastChildSide" to "new",
                    "changeBudget" to "4", "runMin" to "8"))
                    add("withMetaData=all&$name=$value" to "diffAgainst")
                add("$valid&startNodeKey=x&startNodeSide=new&lastChildKey=2&lastChildSide=new" to "startNodeKey")
                add("$valid&startNodeKey=2&startNodeSide=new&lastChildKey=x&lastChildSide=new" to "lastChildKey")
                // REST-307: a diff child range needs all four parameters, each naming old or new.
                add("$valid&startNodeSide=new&lastChildKey=2&lastChildSide=new" to "range")
                add("$valid&startNodeKey=2&lastChildKey=2&lastChildSide=new" to "range")
                add("$valid&startNodeKey=2&startNodeSide=new&lastChildSide=new" to "range")
                add("$valid&startNodeKey=2&startNodeSide=new&lastChildKey=2" to "range")
                add("$valid&startNodeKey=2&lastChildKey=2" to "range")
                for (value in listOf("", "both", "OLD", "1", "x"))
                    for (name in listOf("startNodeSide", "lastChildSide")) {
                        val sides = if (name == "startNodeSide") "startNodeSide=$value&lastChildSide=new"
                            else "startNodeSide=new&lastChildSide=$value"
                        add("$valid&startNodeKey=2&lastChildKey=2&$sides" to name)
                    }
            }
            for ((query, name) in cases) {
                val response = get(base + query)
                assertEquals(400, response.statusCode(), query)
                val message = requireNotNull(response.bodyAsString())
                val keys = when (name) {
                    // An incomplete range may name any of its four parameters.
                    "range" -> listOf("startNodeKey", "startNodeSide", "lastChildKey", "lastChildSide")
                    // A missing partner may be named for either one-sided range.
                    "startNodeKey", "lastChildKey" -> listOf("startNodeKey", "lastChildKey")
                    else -> listOf(name)
                }
                assertTrue(keys.any(message::contains), "$query: $message")
                assertFalse(message.contains("\"metadata\""), query)
                assertNull(response.getHeader("Sirix-Diff-Source"), query)
            }
            val head = client.head(port, "127.0.0.1", base + valid).send().coAwait()
            assertEquals(400, head.statusCode())
            assertNull(head.getHeader("Sirix-Diff-Source"))
            assertTrue(get(base + valid + "&revision=999").statusCode() in 400..599)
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
                        "/db/res?withMetaData=all&diffAgainst=1&revision=2&nodeId=999&rootSide=$side")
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

    /**
     * REST-301 on HEAD (pending decision): without `diffAgainst`, a diff-only parameter, `startNodeSide`
     * `old` or `startNodeSide` without `startNodeKey` is refused. A HEAD response has no body, so only
     * the status is observable; the plain HEAD and the explicit default side are the controls.
     */
    @PlannedDiffRead
    @Test
    fun headRefusesDiffOnlyParametersWithoutDiffAgainst() {
        pair()
        http {
            suspend fun head(query: String) = client.head(port, "127.0.0.1", "/db/res?withMetaData=all$query")
                .putHeader("Accept", "application/json").send().coAwait()
            for (query in listOf("", "&startNodeSide=new&startNodeKey=2")) {
                assertEquals(200, head(query).statusCode(), query)
            }
            for (query in listOf("&rootSide=old", "&lastChildKey=2", "&lastChildSide=new", "&changeBudget=4",
                "&runMin=8", "&startNodeSide=old&startNodeKey=2", "&startNodeSide=new")) {
                assertEquals(400, head(query).statusCode(), query)
            }
        }
    }

    /** REST-301: without `diffAgainst` the ordinary paging cursor has the implicit side `new`. */
    @PlannedDiffRead
    @Test
    fun plainReadPagingAcceptsOnlyTheNewSideAndDefaultsToIt() {
        var second = -1L
        history("[0,1,2]") {
            second = at(1)
            at(0); setNumberValue(9); commit()
        }
        http {
            val paged = "/db/res?withMetaData=all&revision=2&nextTopLevelNodes=2&startNodeKey=$second"
            val plain = get(paged)
            val sided = get("$paged&startNodeSide=new")
            assertEquals(plain.statusCode(), sided.statusCode())
            assertArrayEquals(requireNotNull(plain.body()).bytes, requireNotNull(sided.body()).bytes)
            assertEquals(200, plain.statusCode(), plain.bodyAsString())
            val single = "/db/res?withMetaData=all&revision=2"
            for ((query, named) in listOf("$paged&startNodeSide=old" to "startNodeSide",
                "$paged&startNodeSide=both" to "startNodeSide",
                "$single&startNodeSide=new" to "startNodeSide",
                "$single&lastChildSide=new" to "diffAgainst")) {
                val response = get(query)
                assertEquals(400, response.statusCode(), query)
                assertTrue(requireNotNull(response.bodyAsString()).contains(named), query)
            }
        }
    }

    @PlannedDiffRead
    @Test
    fun xmlDiffReadRefusedAndSchemaDeclaresDiffParameters() {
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
            val response = get("/xml/res?withMetaData=all&diffAgainst=1&revision=2")
            assertEquals(400, response.statusCode())
            assertTrue(requireNotNull(response.bodyAsString()).contains("JSON", ignoreCase = true))
            val doc = DescendantCountRestSupport.openApi(requireNotNull(get("/openapi.yaml").bodyAsString()))
            val route = DescendantCountRestSupport.objectAt(doc, "paths", "/{database}/{resource}", "get")
            fun resolve(ref: String): Map<*, *> = DescendantCountRestSupport.objectAt(
                doc, *ref.removePrefix("#/").split('/').toTypedArray())
            val params = (route["parameters"] as List<*>).map {
                val param = it as Map<*, *>
                param["name"] ?: resolve(param["\$ref"] as String)["name"]
            }
            for (name in listOf("diffAgainst", "rootSide", "startNodeSide", "lastChildKey", "lastChildSide",
                "changeBudget", "runMin"))
                assertTrue(params.contains(name), "GET resource missing $name")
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
            for (field in listOf("diff", "metadata", "kind", "change", "changes", "changeCounts", "oldSize",
                "oldType", "groupedChanges", "groupFirstSide", "groupLastSide", "runLength", "runFirstSide",
                "runLastSide", "childRange", "totalChangeCounts"))
                assertTrue(field in properties, "GET response schema is missing $field")
        }
    }
}
