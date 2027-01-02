package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

/** QRY-811 through both query routes: the document node answers what the value of the document answers. */
@Tag("offline")
@Timeout(60)
@Verifies("QRY-811")
class JsonDocumentNodeQueryTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @ValueSource(strings = ["%s", "(1, %s)", "{\"k\": %s}", "[%s, {\"l\": [%s]}]", "{\"s\": (%s, %s)}"])
    fun aDocumentNodeIsAnsweredAsItsValue(query: String): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "application/json")
                .sendBuffer(Buffer.buffer("{\"a\":[1,\"x\"]}")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())

            suspend fun answer(path: String, text: String, accept: String): String {
                val response = client.get(port, "127.0.0.1", path).putHeader("Accept", accept)
                    .addQueryParam("query", text).send().coAwait()
                assertEquals(200, response.statusCode(), response.bodyAsString())
                return response.bodyAsString() ?: ""
            }

            val document = "jn:doc('db','res')"
            for ((path, value) in listOf("/" to document, "/db/res" to "$$")) {
                val expected = answer(path, query.replace("%s", value), "application/json")
                val node = query.replace("%s", "sdb:select-item($value, 0)")
                assertEquals(expected, answer(path, node, "application/json"))
                assertEquals(true, expected.contains("{\"a\":[1,\"x\"]}"), expected)
            }
            // The server route answers JSON values to a client that asks for XML as well.
            assertEquals(
                answer("/", query.replace("%s", document), "application/xml"),
                answer("/", query.replace("%s", "sdb:select-item($document, 0)"), "application/xml")
            )
        }
    }
}
