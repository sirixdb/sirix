package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-208 (spec/REST-api.md#rest-208--json-only-diff): a diff of an XML resource is a 400 with the
 * error object, and the published schema says so.
 */
@Tag("offline")
@Timeout(120)
class XmlDiffRefusalTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun xmlDiffIsBadRequestWhateverTheSelectors() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "application/xml")
                .sendBuffer(Buffer.buffer("<root><child/></root>")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val updated = client.post(port, "127.0.0.1", "/db/res?nodeId=1&insert=asFirstChild")
                .putHeader("Content-Type", "application/xml").sendBuffer(Buffer.buffer("<added/>")).coAwait()
            assertEquals(200, updated.statusCode(), updated.bodyAsString())

            val revisions = "first-revision=1&second-revision=2"
            for (query in listOf(revisions, "$revisions&include-data=true", "$revisions&startNodeKey=1&maxDepth=1", "")) {
                val response = client.get(port, "127.0.0.1", "/db/res/diff?$query").send().coAwait()
                assertEquals(400, response.statusCode(), "$query: ${response.bodyAsString()}")
                assertEquals("application/json", response.getHeader("Content-Type"), query)
                val body = response.bodyAsJsonObject()!!
                assertEquals(400, body.getInteger("statusCode"), query)
                assertTrue(body.getString("message").contains("only supported for JSON"), "$query: $body")
            }
        }
    }

    @Test
    fun schemaDocumentsTheRefusal() {
        val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
        val responses = DescendantCountRestSupport.objectAt(
            document, "paths", "/{database}/{resource}/diff", "get", "responses"
        )
        val refusal = resolve(document, requireNotNull(responses["400"]) { "the diff GET declares no 400" })
        val body = DescendantCountRestSupport.objectAt(refusal, "content", "application/json")
        assertEquals(
            DescendantCountRestSupport.objectAt(document, "components", "schemas", "Error"),
            resolve(document, requireNotNull(body["schema"]) { "the 400 declares no JSON schema" })
        )
    }

    private fun resolve(document: Map<*, *>, node: Any): Map<*, *> {
        val reference = (node as Map<*, *>)["\$ref"] as? String ?: return node
        return DescendantCountRestSupport.objectAt(document, *reference.removePrefix("#/").split('/').toTypedArray())
    }
}
