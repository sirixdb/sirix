package io.sirix.rest.crud

import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.JsonToken
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.DatabasesInternals
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.ResourceSession
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.index.path.summary.PathSummaryReader
import io.sirix.io.StorageType
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.shredder.XmlShredder
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.nio.file.Files
import java.nio.file.Path

@Tag("offline")
@Isolated("Cold reopen and engine diagnostics use shared process state")
internal abstract class RestPathSummaryFixture {
    @TempDir
    lateinit var directory: Path

    fun database(name: String): Path = DescendantCountRestSupport.database(directory, name)

    fun json(
        resource: String,
        document: String? = null,
        indexed: Boolean = true,
        edits: JsonNodeTrx.() -> Unit = {}
    ) {
        val path = database("json")
        if (!Files.exists(path)) check(Databases.createJsonDatabase(DatabaseConfiguration(path)))
        Databases.openJsonDatabase(path).use { db ->
            check(db.createResource(configuration(resource, indexed)))
            if (document != null) {
                db.beginResourceSession(resource).use { session ->
                    session.beginNodeTrx().use { writer ->
                        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO)
                        writer.commit()
                        writer.edits()
                    }
                }
            }
        }
    }

    fun xml(
        resource: String,
        document: String? = null,
        indexed: Boolean = true,
        edits: XmlNodeTrx.() -> Unit = {}
    ) {
        val path = database("xml")
        if (!Files.exists(path)) check(Databases.createXmlDatabase(DatabaseConfiguration(path)))
        Databases.openXmlDatabase(path).use { db ->
            check(db.createResource(configuration(resource, indexed)))
            if (document != null) db.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    val input = XmlShredder.createStringReader(document)
                    try {
                        writer.insertSubtreeAsFirstChild(input, XmlNodeTrx.Commit.No)
                    } finally {
                        input.close()
                    }
                    writer.commit()
                    writer.edits()
                }
            }
        }
    }

    private fun configuration(resource: String, indexed: Boolean): ResourceConfiguration =
        ResourceConfiguration.newBuilder(resource).storageType(StorageType.FILE_CHANNEL)
            .hashType(HashType.NONE).buildPathSummary(indexed).storeDiffs(false).build()

    fun <T> withResource(db: String, resource: String, block: (ResourceSession<*, *>) -> T): T {
        val opened = if (db == "xml") Databases.openXmlDatabase(database(db)) else Databases.openJsonDatabase(database(db))
        return opened.use { it.beginResourceSession(resource).use(block) }
    }

    fun <T> withSummary(db: String, resource: String, revision: Int, block: (PathSummaryReader) -> T): T =
        withResource(db, resource) { it.openPathSummary(revision).use(block) }

    fun http(block: suspend Requests.() -> Unit) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            Requests(client, port).block()
            // Before the server stops, which would close what a request left behind (REST-503).
            val root = directory.toRealPath()
            assertEquals(emptyList<Path>(), DatabasesInternals.getOpenDatabases().keys.filter { it.startsWith(root) },
                "databases left open by the requests")
        }
    }

    class Requests(val client: WebClient, val port: Int) {
        suspend fun get(path: String, accept: String? = null): HttpResponse<Buffer> {
            val request = client.get(port, "127.0.0.1", path)
            if (accept != null) request.putHeader("Accept", accept)
            return request.send().coAwait()
        }

        suspend fun summary(db: String, resource: String, expectedRevision: Int, query: String = ""): List<Row> =
            read(get("/$db/$resource/pathSummary$query", "application/json"), expectedRevision)
    }

    data class Row(val nodeKey: Long, val path: String, val references: Long, val level: Int, val segments: List<JsonObject>)

    companion object {
        private val json = JsonFactory()

        fun read(response: HttpResponse<Buffer>, expectedRevision: Int): List<Row> {
            val body = jsonBody(response, 200)
            assertEquals(expectedRevision.toLong(), integer(body, "revision"))
            val rows = body.getJsonArray("pathSummary")
            return (0 until rows.size()).map { index ->
                val row = rows.getJsonObject(index)
                val nodeKey = integer(row, "nodeKey")
                val references = integer(row, "references")
                val level = integer(row, "level")
                assertTrue(nodeKey > 0, "synthetic root or invalid index key: $row")
                assertTrue(references in 1..Long.MAX_VALUE && level in 1..Int.MAX_VALUE, row.encode())
                assertTrue(row.getValue("path") is String, row.encode())
                val segments = row.getJsonArray("segments")
                assertEquals(level, segments.size().toLong(), row.encode())
                Row(nodeKey, row.getString("path"), references, level.toInt(), segments.objects().map(::segment))
            }
        }

        private fun integer(objectValue: JsonObject, field: String): Long {
            val value = objectValue.getValue(field)
            assertTrue(value is Int || value is Long, "$field must be an integer: $objectValue")
            return (value as Number).toLong()
        }

        private fun JsonArray.objects(): List<JsonObject> = (0 until size()).map(::getJsonObject)

        fun jsonBody(response: HttpResponse<Buffer>, status: Int): JsonObject {
            assertEquals(status, response.statusCode(), response.bodyAsString())
            assertEquals("application/json", response.getHeader("Content-Type")?.substringBefore(';'))
            json.createParser(requireNotNull(response.body()).bytes).use { parser ->
                assertEquals(JsonToken.START_OBJECT, parser.nextToken())
                parser.skipChildren()
                assertNull(parser.nextToken(), "response must contain exactly one JSON object")
            }
            return requireNotNull(response.bodyAsJsonObject())
        }

        fun assertError(response: HttpResponse<Buffer>, status: Int, mentioned: String? = null): String {
            val body = jsonBody(response, status)
            assertEquals(status.toLong(), integer(body, "statusCode"))
            assertTrue(body.getValue("message") is String, body.encode())
            val message = body.getString("message")
            assertFalse(message.isBlank(), body.encode())
            assertFalse(body.containsKey("pathSummary"), body.encode())
            if (mentioned != null) assertTrue(message.contains(mentioned), body.encode())
            return message
        }

        private fun segment(value: JsonObject): JsonObject {
            val kind = value.getString("kind")
            assertFalse(value.containsKey("index"), value.encode())
            if (kind == "array") {
                assertFalse(value.containsKey("name"), value.encode())
                assertFalse(value.containsKey("position"), value.encode())
                return array()
            }

            val name = value.getString("name")
            return when (kind) {
                "key" -> key(name)
                "element", "attribute", "namespace" -> xmlStep(kind, name, value.getString("namespaceUri"))
                "processingInstruction" -> JsonObject().put("kind", kind).put("name", name)
                else -> throw AssertionError("Unexpected path-summary segment: $value")
            }
        }

        fun assertClasses(rows: List<Row>, expected: Map<List<JsonObject>, Int>) {
            assertOrderedPrefixes(rows)
            assertEquals(expected.mapValues { it.value.toLong() }, rows.associate { it.segments to it.references })
        }

        /** Preorder, prefix closure and unique classes and keys (REST-502). */
        fun assertOrderedPrefixes(rows: List<Row>) {
            val visited = mutableSetOf<List<JsonObject>>()
            val keys = mutableSetOf<Long>()
            for (row in rows) {
                for (length in 1 until row.level) {
                    assertTrue(row.segments.take(length) in visited, "missing earlier prefix for $row")
                }
                assertTrue(visited.add(row.segments), "duplicate path class $row")
                assertTrue(keys.add(row.nodeKey), "duplicate path-node key $row")
            }
        }

        fun key(name: String): JsonObject = JsonObject().put("kind", "key").put("name", name)
        fun array(): JsonObject = JsonObject().put("kind", "array")
        fun xmlStep(kind: String, name: String, uri: String): JsonObject =
            JsonObject().put("kind", kind).put("name", name).put("namespaceUri", uri)
    }
}
