package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.nio.file.Path

/**
 * REST-209 and JAPI-304: a request that would give an XML document a second root element is a fault of
 * the request. It is answered with 400 and the reason, commits nothing and leaves the resource
 * writable.
 */
@Tag("offline")
@Timeout(120)
@Verifies("REST-209")
@Verifies("JAPI-304")
class SecondRootElementRefusalTest {
    @TempDir
    lateinit var directory: Path

    /** Node 1 is the comment, node 2 the root element. */
    @ParameterizedTest
    @CsvSource("1,asLeftSibling", "1,asRightSibling", "1,replace", "2,asLeftSibling", "2,asRightSibling")
    fun updateIsBadRequestAndCommitsNothing(nodeId: Int, insert: String) = refused { client, port ->
        client.post(port, "127.0.0.1", "/db/res?nodeId=$nodeId&insert=$insert")
            .putHeader("Content-Type", "application/xml").sendBuffer(Buffer.buffer("<second/>")).coAwait()
    }

    @ParameterizedTest
    @CsvSource("insert node <second/> after /root", "insert node <second/> before /root")
    fun updatingQueryIsBadRequestAndCommitsNothing(query: String) = refused { client, port ->
        client.post(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "text/plain")
            .sendBuffer(JsonObject().put("query", query).toBuffer()).coAwait()
    }

    private fun refused(request: suspend (WebClient, Int) -> HttpResponse<Buffer>) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, "127.0.0.1", "/db/res").putHeader("Content-Type", "application/xml")
                .sendBuffer(Buffer.buffer("<!--c--><root/>")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())

            val response = request(client, port)
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val body = response.bodyAsJsonObject()!!
            assertEquals(400, body.getInteger("statusCode"))
            assertTrue(body.getString("message").contains("already has a root element"), body.encode())
            assertEquals(1, revisions(client, port), "the refused request published a revision")

            val next = client.post(port, "127.0.0.1", "/db/res?nodeId=2&insert=asFirstChild")
                .putHeader("Content-Type", "application/xml").sendBuffer(Buffer.buffer("<child/>")).coAwait()
            assertEquals(200, next.statusCode(), next.bodyAsString())
            assertEquals(2, revisions(client, port))
        }
    }

    private suspend fun revisions(client: WebClient, port: Int): Int {
        val history = client.get(port, "127.0.0.1", "/db/res/history").send().coAwait()
        assertEquals(200, history.statusCode(), history.bodyAsString())
        return history.bodyAsJsonObject()!!.getJsonArray("history").size()
    }
}
