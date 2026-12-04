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
            // Captured at the pre-feature revision for this counts-off snapshot.
            val metadata = """{"metadata":{"nodeKey":1,"type":"ARRAY","childCount":1},"value":[""" +
                """{"metadata":{"nodeKey":2,"hash":"ca29510b303b53f6","type":"NUMBER_VALUE"},"value":1}]}"""
            assertArrayEquals(metadata.toByteArray(), requireNotNull(get("/db/res?revision=2&withMetaData=all").body()).bytes)
            val flat = get("/db/res/diff?first-revision=1&second-revision=2")
            assertEquals(200, flat.statusCode(), flat.bodyAsString())
            assertNull(flat.getHeader("Sirix-Diff-Source"))
            val json = flat.bodyAsJsonObject()
            assertEquals(1, json.getJsonArray("diffs").size())
            assertTrue(json.getJsonArray("diffs").getJsonObject(0).containsKey("update"))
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
                val root = read(resource = hash.name)
                assertEquals(setOf("metadata", "value", "diff"), root.fieldNames())
                assertEquals(root, latest.bodyAsJsonObject())
                assertArrayEquals(latest.body().bytes, get("$path&revision=2").body().bytes)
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
                for ((name, value) in mapOf("rootSide" to "old", "lastChildKey" to "2", "changeBudget" to "4", "runMin" to "8"))
                    add("withMetaData=all&$name=$value" to "diffAgainst")
                add("$valid&startNodeKey=x&lastChildKey=2" to "startNodeKey")
                add("$valid&startNodeKey=2&lastChildKey=x" to "lastChildKey")
            }
            for ((query, name) in cases) {
                val response = get(base + query)
                assertEquals(400, response.statusCode(), query)
                // A missing partner may be named for either one-sided range.
                val message = requireNotNull(response.bodyAsString())
                val keys = if (name in setOf("startNodeKey", "lastChildKey"))
                    listOf("startNodeKey", "lastChildKey") else listOf(name)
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
            for (name in listOf("diffAgainst", "rootSide", "lastChildKey", "changeBudget", "runMin"))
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
                "oldType", "groupedChanges", "runLength", "childRange", "totalChangeCounts"))
                assertTrue(field in properties, "GET response schema is missing $field")
        }
    }
}
