package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.spec.Verifies
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.yaml.snakeyaml.LoaderOptions
import org.yaml.snakeyaml.Yaml
import org.yaml.snakeyaml.constructor.SafeConstructor
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** REST-501 and the path-summary operation in REST-101. */
@Verifies("REST-501")
internal class RestPathSummaryRequestConformance : RestPathSummaryFixture() {
    @Test
    fun bundledAndServedOpenApiDescribeOneTypedOperation() = http {
        val bundled = requireNotNull(javaClass.getResourceAsStream("/openapi.yaml")).use { it.readBytes() }
        val served = get("/openapi.yaml")
        assertEquals(200, served.statusCode())
        assertTrue(bundled.contentEquals(requireNotNull(served.body()).bytes), "served OpenAPI differs from the bundle")
        val api = Yaml(SafeConstructor(LoaderOptions())).load<Map<*, *>>(bundled.decodeToString())
        val route = api.objectAt("paths").objectAt("/{database}/{resource}/pathSummary")
        assertEquals(setOf("database", "resource"), route.entriesAt("parameters").map {
            val ref = it["\$ref"] as String
            val parameter = api.objectAt("components").objectAt("parameters").objectAt(ref.substringAfterLast('/'))
            assertEquals("path", parameter["in"])
            assertEquals(true, parameter["required"])
            parameter["name"]
        }.toSet())
        val get = route.objectAt("get")
        assertEquals("getPathSummary", get["operationId"])
        assertEquals(listOf(mapOf("bearerAuth" to emptyList<String>())), get["security"])
        val revision = get.entriesAt("parameters").single()
        assertEquals("revision", revision["name"])
        assertEquals("query", revision["in"])
        assertTrue(revision["required"] != true)
        val revisionSchema = revision.objectAt("schema")
        assertEquals("integer", revisionSchema["type"])
        assertEquals(0, revisionSchema["minimum"])
        assertEquals(Int.MAX_VALUE, revisionSchema["maximum"])

        val responses = get.objectAt("responses")
        assertEquals(setOf("200", "400", "401", "403", "404", "410", "500"), responses.keys)
        val components = api.objectAt("components")
        val schemas = components.objectAt("schemas")
        val success = responses.objectAt("200").jsonSchemaReference()
        val envelope = schemas.objectAt(success)
        assertEquals(setOf("revision", "pathSummary"), envelope.required())
        val properties = envelope.objectAt("properties")
        assertEquals(revisionSchema.filterKeys { it != "description" }, properties.objectAt("revision").filterKeys {
            it != "description"
        })
        val entries = properties.objectAt("pathSummary")
        assertEquals("array", entries["type"])
        val row = entries.objectAt("items")
        assertEquals(setOf("nodeKey", "level", "path", "references", "segments"), row.required())
        val references = row.objectAt("properties").objectAt("references")
        assertEquals("int64", references["format"], "a stored count has 64 bits (FMT-502)")
        assertEquals(Long.MAX_VALUE, (references["maximum"] as Number).toLong())
        val segments = row.objectAt("properties").objectAt("segments")
        assertEquals("array", segments["type"])
        assertEquals(1, segments["minItems"])
        val segment = schemas.objectAt((segments.objectAt("items")["\$ref"] as String).substringAfterLast('/'))
        assertEquals(setOf("kind"), segment.required())
        assertEquals(setOf("index"), segment.objectAt("not").required())
        val namesByKind = buildMap {
            for (variant in segment.entriesAt("oneOf")) {
                val kind = variant.objectAt("properties").objectAt("kind")
                val kinds = (kind["enum"] as? List<*>) ?: listOf(kind["const"])
                for (value in kinds) put(value, variant.required())
            }
        }
        assertEquals(mapOf(
            "key" to setOf("name"), "array" to emptySet<String>(),
            "element" to setOf("name", "namespaceUri"), "attribute" to setOf("name", "namespaceUri"),
            "namespace" to setOf("name", "namespaceUri"), "processingInstruction" to setOf("name")
        ), namesByKind)
        for (status in responses.keys - "200") {
            val entry = responses.objectAt(status)
            val ref = entry["\$ref"] as? String
            val definition = if (ref == null) entry else components.objectAt("responses").objectAt(ref.substringAfterLast('/'))
            assertEquals("Error", definition.jsonSchemaReference())
        }
    }

    @Test
    fun headAndHistoricalSelectionsAreReadOnlyInBothFormats() {
        json("history", """{"old":1}""") {
            moveToDocumentRoot()
            check(moveToFirstChild())
            check(moveToFirstChild())
            setObjectKeyName("new")
            commit()
        }
        xml("history", "<old/>") {
            moveToDocumentRoot()
            check(moveToFirstChild())
            setName(QNm("new"))
            commit()
        }

        http {
            for (db in listOf("json", "xml")) {
                val step: (String) -> List<Any> = { name ->
                    listOf(if (db == "xml") xmlStep("element", name, "") else key(name))
                }
                assertEquals(step("old"), summary(db, "history", 1, "?revision=01").single().segments)
                val head = summary(db, "history", 2)
                assertEquals(step("new"), head.single().segments)
                assertEquals(head, summary(db, "history", 2, "?revision=2"))
                assertTrue(summary(db, "history", 0, "?revision=0").isEmpty())
            }
        }
        for (db in listOf("json", "xml")) {
            assertEquals(2, withResource(db, "history") { it.mostRecentRevisionNumber })
        }
    }

    @Test
    fun everyAcceptIsAnsweredWithTheOneJsonForm() {
        json("format", """{"a":1}""")
        xml("format", "<a/>")
        http {
            for (db in listOf("json", "xml")) {
                val expected = summary(db, "format", 1)
                assertEquals(1, expected.size)
                for (accept in listOf(null, "*/*", "application/xml", "text/html,application/xml;q=0.9", "text/plain")) {
                    assertEquals(expected, read(get("/$db/format/pathSummary", accept), 1), "$db, Accept: $accept")
                }
                assertError(get("/$db/absent/pathSummary", "application/xml"), 404)
            }
        }
    }

    @Test
    fun aCommitAfterSelectionLeavesRowsAndEnvelopeAtTheSelectedHead() {
        json("pinned", """{"before":1,"retained":{"child":true}}""")
        val selected = CompletableDeferred<Int>()
        val proceed = CountDownLatch(1)
        Databases.clearGlobalCaches()
        PathSummaryStorageProbe({ _, _, _ -> }, { revision, _ ->
            if (selected.complete(revision)) {
                check(proceed.await(10, TimeUnit.SECONDS)) { "commit did not release the pinned read" }
            }
        }).use {
            http {
                coroutineScope {
                    val response = async { get("/json/pinned/pathSummary") }
                    try {
                        assertEquals(1, withTimeout(10_000) { selected.await() })
                        withContext(Dispatchers.IO) {
                            Databases.openJsonDatabase(database("json")).use { db ->
                                db.beginResourceSession("pinned").use { session ->
                                    session.beginNodeTrx().use { writer ->
                                        writer.moveToDocumentRoot()
                                        check(writer.moveToFirstChild())
                                        check(writer.moveToFirstChild())
                                        writer.setObjectKeyName("after")
                                        writer.commit()
                                    }
                                }
                            }
                        }
                    } finally {
                        proceed.countDown()
                    }
                    val oldRows = read(response.await(), 1)
                    assertEquals(setOf(key("before"), key("retained")),
                        oldRows.filter { row -> row.level == 1 }.map { row -> row.segments.single() }.toSet())
                    assertEquals(setOf(key("after"), key("retained")),
                        summary("json", "pinned", 2).filter { row -> row.level == 1 }.map { row -> row.segments.single() }.toSet())
                }
            }
        }
    }

    private fun Map<*, *>.objectAt(name: Any?): Map<*, *> = get(name) as Map<*, *>
    private fun Map<*, *>.entriesAt(name: String): List<Map<*, *>> = (get(name) as List<*>).map { it as Map<*, *> }
    private fun Map<*, *>.required(): Set<*> = (get("required") as? List<*>)?.toSet().orEmpty()
    private fun Map<*, *>.jsonSchemaReference(): String =
        (objectAt("content").objectAt("application/json").objectAt("schema")["\$ref"] as String).substringAfterLast('/')
}
