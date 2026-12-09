package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.api.json.JsonResourceSession
import io.sirix.service.json.serialize.JsonSerializer
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.ByteArrayOutputStream
import java.net.URLEncoder
import java.nio.file.Path

/**
 * REST-219 over the HTTP routes (spec/REST-api.md#rest-219--no-result-window-on-an-updating-query):
 * a result window re-evaluates its query for every page, so an updating query asked for a window
 * would apply and commit its updates once per page. Such a request is refused with 400 before the
 * query is evaluated, on every query route and output format, and the resource keeps its revisions
 * and content. The controls show that the same updating query still commits exactly once without a
 * window, and that a read query still pages, so a refusal cannot be mistaken for a broken query.
 */
@Tag("offline")
@Timeout(120)
class UpdatingQueryResultWindowTest {
    @TempDir
    lateinit var directory: Path

    private val initial = "{\"items\":[1,2,3]}"

    private val update = "append json 4 into jn:doc('$DB','$RESOURCE').items"

    /**
     * Each request asks for a window on an updating query: through the global and the
     * resource-scoped routes, the JSON and XML output, the query string and the JSON body, and with
     * either window parameter alone. Two pages are requested, as a client paging the result would.
     * The resource-scoped route serves a JSON resource only as JSON, so its XML arm is the global one.
     */
    @ParameterizedTest(name = "{0} {1} {2} {3}")
    @CsvSource(
        "global,json,body,start",
        "global,json,body,end",
        "global,json,query,start",
        "global,json,query,end",
        "global,xml,body,start",
        "global,xml,body,end",
        "global,xml,query,start",
        "resource,json,query,start",
        "resource,json,query,end"
    )
    fun aResultWindowOnAnUpdatingQueryIsRefusedWithoutAnyEffect(
        route: String, output: String, carrier: String, window: String
    ) = runBlocking {
        withResource { client, port ->
            for (page in 0..1) {
                val response = query(client, port, route, output, carrier, update, windowOf(window, page))
                // The state first: a page that applied the update shows up as one more revision.
                assertPersisted(initial, revisions = 1)
                assertEquals(400, response.statusCode(), response.bodyAsString())
                val message = response.bodyAsJsonObject().getString("message")
                assertEquals(PermissionCheckingQuery.UPDATING_RESULT_WINDOW_MESSAGE, message)
            }
        }
    }

    /** Control: without a window the same updating query commits once, on both routes. */
    @ParameterizedTest
    @CsvSource("global", "resource")
    fun withoutAWindowTheUpdatingQueryCommitsOnce(route: String) = runBlocking {
        withResource { client, port ->
            val response = query(client, port, route, "json", "query", update, emptyMap())
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertPersisted("{\"items\":[1,2,3,4]}", revisions = 2)
        }
    }

    /** Control: a read query still pages, and paging it leaves the resource as it was. */
    @Test
    fun aReadQueryStillPages() = runBlocking {
        withResource { client, port ->
            val read = "jn:doc('$DB','$RESOURCE').items[]"
            val window = mapOf("startResultSeqIndex" to 1L, "endResultSeqIndex" to 2L)
            val response = query(client, port, "global", "json", "body", read, window)
            assertEquals(200, response.statusCode(), response.bodyAsString())
            val items = response.bodyAsJsonObject().getJsonArray("rest")
            // A stored item is wrapped with the revision it was read at.
            assertEquals(listOf(2, 3), (0 until items.size()).map { items.getJsonObject(it).getInteger("revision") })
            assertPersisted(initial, revisions = 1)
        }
    }

    private fun windowOf(window: String, page: Int): Map<String, Long> = when (window) {
        "start" -> mapOf("startResultSeqIndex" to page.toLong(), "endResultSeqIndex" to page.toLong())
        "end" -> mapOf("endResultSeqIndex" to page.toLong())
        else -> error(window)
    }

    private suspend fun query(
        client: WebClient,
        port: Int,
        route: String,
        output: String,
        carrier: String,
        query: String,
        window: Map<String, Long>
    ): HttpResponse<Buffer> {
        val accept = if (output == "xml") "application/xml" else "application/json"
        val body = JsonObject().put("query", query)
        val parameters = StringBuilder()
        window.forEach { (name, value) ->
            if (carrier == "body") {
                body.put(name, value)
            } else {
                parameters.append(if (parameters.isEmpty()) '?' else '&').append(name).append('=').append(value)
            }
        }
        return when (route) {
            "global" -> client.post(port, HOST, "/$parameters")
                .putHeader("accept", accept)
                .putHeader("content-type", "application/json")
                .sendBuffer(Buffer.buffer(body.encode())).coAwait()
            // The resource-scoped query route reads the window from the query string only, and
            // takes the query as a non-JSON body: application/json would select the update route.
            "resource" -> {
                check(carrier == "query") { "the resource-scoped route reads no window from its body" }
                val separator = if (parameters.isEmpty()) '?' else '&'
                val encoded = URLEncoder.encode(query, Charsets.UTF_8)
                client.get(port, HOST, "/$DB/$RESOURCE$parameters${separator}query=$encoded")
                    .putHeader("accept", accept).send().coAwait()
            }
            else -> error(route)
        }
    }

    private suspend fun withResource(block: suspend (WebClient, Int) -> Unit) =
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, HOST, "/$DB/$RESOURCE")
                .putHeader("content-type", "application/json")
                .sendBuffer(Buffer.buffer(initial)).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            assertPersisted(initial, revisions = 1)
            block(client, port)
        }

    /** Read the resource back from disk: a refused request is checked against what was stored. */
    private fun assertPersisted(content: String, revisions: Int) {
        Databases.openJsonDatabase(directory.resolve("sirix-data/$DB")).use { database ->
            database.beginResourceSession(RESOURCE).use { session ->
                assertEquals(revisions, session.mostRecentRevisionNumber, "revisions of $DB/$RESOURCE")
                val output = ByteArrayOutputStream()
                JsonSerializer.newBuilder(session as JsonResourceSession, output).build().call()
                assertEquals(content, output.toString(Charsets.UTF_8))
            }
        }
    }

    private companion object {
        const val HOST = "127.0.0.1"
        const val DB = "paging"
        const val RESOURCE = "doc"
    }
}
