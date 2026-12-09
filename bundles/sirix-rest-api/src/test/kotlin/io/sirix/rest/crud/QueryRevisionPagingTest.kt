package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

/**
 * REST-401 to REST-404 (spec/REST-api.md): revision-pinned paging of query results over the real
 * HTTP routes. A window reports whether the result continues (`Sirix-Result-More`), every paged or
 * snapshot request answers a `Sirix-Snapshot` token, and a later window requested with that token
 * reads the revisions the first one read, whatever was committed in between. Updating queries are
 * refused on paged and snapshot requests and commit nothing.
 */
@Tag("offline")
@Timeout(120)
class QueryRevisionPagingTest {
    @TempDir
    lateinit var directory: Path

    private val items = "jn:doc('db','res').items[]"

    // REST-401 ----------------------------------------------------------------------------------

    @ParameterizedTest
    @CsvSource(
        "0, 3, '0,1,2,3', true",
        "0, 8, '0,1,2,3,4,5,6,7,8', true",
        "0, 9, '0,1,2,3,4,5,6,7,8,9', false",
        "6, 9, '6,7,8,9', false",
        "8, 20, '8,9', false",
        "12, 15, '', false",
        "4, , '4,5,6,7,8,9', false"
    )
    fun moreTellsWhetherAnItemFollowsTheWindow(start: Long, end: Long?, expected: String, more: Boolean) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val response = query(client, port, page(items, start, end))
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(expected, itemsOf(response).joinToString(","))
            assertEquals(more.toString(), response.getHeader(QuerySnapshot.MORE_HEADER))
            assertNotNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    /** A single item is one result: only index 0 includes it and nothing follows it. */
    @Test
    fun aSingleItemResultNeverContinues() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val first = query(client, port, page("jn:doc('db','res').items", 0, 0))
            val rest = first.bodyAsJsonObject().getJsonArray("rest")
            assertEquals(1, rest.size())
            assertTrue(rest.encode().contains("[0,1,2,3,4,5,6,7,8,9]"), rest.encode())
            assertEquals("false", first.getHeader(QuerySnapshot.MORE_HEADER))
            val second = query(client, port, page("jn:doc('db','res').items", 1, 1))
            assertEquals(0, second.bodyAsJsonObject().getJsonArray("rest").size())
            assertEquals("false", second.getHeader(QuerySnapshot.MORE_HEADER))
        }
    }

    /** A request that is neither paged nor carries a snapshot gets neither header. */
    @Test
    fun anUnpagedQueryCarriesNoPagingHeaders() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val response = query(client, port, JsonObject().put("query", items))
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(10, itemsOf(response).size)
            assertNull(response.getHeader(QuerySnapshot.MORE_HEADER))
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    // REST-402 / REST-403 -----------------------------------------------------------------------

    /** The second window reads the revision of the first although the head moved in between. */
    @Test
    fun theNextWindowReadsTheRevisionOfTheFirst() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val first = query(client, port, page(items, 0, 3))
            assertEquals(listOf(0, 1, 2, 3), itemsOf(first))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            update(client, port, "delete json jn:doc('db','res').items[0]")

            val pinned = query(client, port, page(items, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(4, 5, 6, 7), itemsOf(pinned))
            assertEquals("true", pinned.getHeader(QuerySnapshot.MORE_HEADER))
            assertEquals(token, pinned.getHeader(QuerySnapshot.SNAPSHOT_HEADER), "no new resource, same token")

            val fresh = query(client, port, page(items, 4, 7))
            assertEquals(listOf(5, 6, 7, 8), itemsOf(fresh), "without a token the window reads the new head")

            // The token keeps working whatever is committed later; the query string form is accepted too.
            update(client, port, "delete json jn:doc('db','res').items[0]")
            val last = client.post(port, "localhost", "/")
                .addQueryParam(QuerySnapshot.PARAMETER, token)
                .sendJsonObject(page(items, 8, 11)).coAwait()
            assertEquals(listOf(8, 9), itemsOf(last))
            assertEquals("false", last.getHeader(QuerySnapshot.MORE_HEADER))
        }
    }

    /** The query-string token wins over the body's. */
    @Test
    fun theQueryStringTokenWinsOverTheBodyToken() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "delete json jn:doc('db','res').items[0]")
            val response = client.post(port, "localhost", "/")
                .addQueryParam(QuerySnapshot.PARAMETER, token)
                .sendJsonObject(page(items, 0, 0).put(QuerySnapshot.PARAMETER, "not a token")).coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(listOf(0), itemsOf(response))
        }
    }

    /** A resource first read on a later page reads the revision valid when the snapshot began. */
    @Test
    fun aResourceFirstReadOnALaterPageReadsTheRevisionOfTheSnapshotInstant() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            createResource(client, port, "/db/other", """{"v":1}""")
            val lateRead = "for \$i in 0 to 9 return if (\$i lt 5) then \$i else jn:doc('db','other').v + 0"
            val first = query(client, port, page(lateRead, 0, 3))
            assertEquals(listOf(0, 1, 2, 3), itemsOf(first))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            update(client, port, "replace json value of jn:doc('db','other').v with 2")

            val second = query(client, port, page(lateRead, 5, 6).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(1, 1), itemsOf(second))
            val secondToken = second.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotEquals(token, secondToken, "the token now records the resource first read on this page")

            update(client, port, "replace json value of jn:doc('db','other').v with 3")

            val third = query(client, port, page(lateRead, 7, 9).put(QuerySnapshot.PARAMETER, secondToken))
            assertEquals(listOf(1, 1, 1), itemsOf(third))
            assertEquals(secondToken, third.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertEquals(listOf(3, 3), itemsOf(query(client, port, page(lateRead, 5, 6))))
        }
    }

    /** A token without a window evaluates the whole query over the pinned revisions. */
    @Test
    fun aTokenWithoutAWindowPinsTheWholeResult() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "delete json jn:doc('db','res').items[0]")
            val whole = query(client, port, JsonObject().put("query", items).put(QuerySnapshot.PARAMETER, token))
            assertEquals((0..9).toList(), itemsOf(whole))
            assertNull(whole.getHeader(QuerySnapshot.MORE_HEADER))
            assertEquals(token, whole.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    /** A resource-scoped query pins its context item; an explicit revision is served as asked. */
    @Test
    fun aResourceScopedQueryPinsItsContextItem() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val first = resourceQuery(client, port, "\$\$.items[]", 0, 3, null)
            assertEquals(listOf(0, 1, 2, 3), itemsOf(first))
            assertEquals("true", first.getHeader(QuerySnapshot.MORE_HEADER))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            update(client, port, "delete json jn:doc('db','res').items[0]")

            val pinned = resourceQuery(client, port, "\$\$.items[]", 4, 7, token)
            assertEquals(listOf(4, 5, 6, 7), itemsOf(pinned))
            assertEquals(token, pinned.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertEquals(listOf(5, 6, 7, 8), itemsOf(resourceQuery(client, port, "\$\$.items[]", 4, 7, null)))

            val explicit = client.get(port, "localhost", "/db/res")
                .addQueryParam("query", "\$\$.items[]").addQueryParam("revision", "2")
                .addQueryParam("startResultSeqIndex", "0").addQueryParam("endResultSeqIndex", "0")
                .addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
            assertEquals(listOf(1), itemsOf(explicit), "an explicit revision is not pinned")
        }
    }

    @Test
    fun xmlWindowsArePinnedAndReportTheirContinuation() = runBlocking {
        serve { client, port ->
            val created = client.put(port, "localhost", "/xdb/xres").putHeader("content-type", "application/xml")
                .sendBuffer(Buffer.buffer("<items>" + (0..9).joinToString("") { "<i>$it</i>" } + "</items>")).coAwait()
            assertTrue(created.statusCode() in 200..201, created.bodyAsString())
            val query = "xn:doc('xdb','xres')//i"
            val first = xmlQuery(client, port, page(query, 0, 3))
            assertEquals(listOf(0, 1, 2, 3), xmlItemsOf(first))
            assertEquals("true", first.getHeader(QuerySnapshot.MORE_HEADER))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            val deleted = xmlQuery(client, port, JsonObject().put("query", "let \$doc := xn:doc('xdb','xres', 1) return delete node sdb:select-item(\$doc, 2)"))
            assertEquals(200, deleted.statusCode(), deleted.bodyAsString())

            val pinned = xmlQuery(client, port, page(query, 6, 9).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(6, 7, 8, 9), xmlItemsOf(pinned))
            assertEquals("false", pinned.getHeader(QuerySnapshot.MORE_HEADER))
            assertEquals(listOf(7, 8, 9), xmlItemsOf(xmlQuery(client, port, page(query, 6, 9))))
        }
    }

    // REST-403 errors ---------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = ["not a token", "e30", "eyJ2IjoyfQ"])
    fun aTokenThisServerDidNotIssueIsRefused(token: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val response = query(client, port, page(items, 0, 3).put(QuerySnapshot.PARAMETER, token))
            assertEquals(400, response.statusCode(), response.bodyAsString())
            assertTrue(response.bodyAsJsonObject().getString("message").contains("snapshot"), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["replaced", "deletedResource", "deletedDatabase"])
    fun aSnapshotOfAResourceThatIsGoneAnswers410(change: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            createResource(client, port, "/db/keep", """{"k":1}""")
            val token = query(client, port, page(items, 0, 3)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            val changed = when (change) {
                "replaced" -> client.put(port, "localhost", "/db/res").putHeader("content-type", "application/json")
                    .sendBuffer(Buffer.buffer("""{"items":[0,1,2,3,4,5,6,7,8,9]}""")).coAwait()
                "deletedResource" -> client.delete(port, "localhost", "/db/res").send().coAwait()
                else -> client.delete(port, "localhost", "/db").send().coAwait()
            }
            assertTrue(changed.statusCode() in 200..204, changed.bodyAsString())
            val response = query(client, port, page(items, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(410, response.statusCode(), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    // REST-404 ----------------------------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = ["paged", "snapshot", "pagedResourceScoped"])
    fun anUpdatingQueryIsNeitherPagedNorPinnedAndCommitsNothing(shape: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            val headBefore = headRevision(client, port)
            val updating = "append json 10 into jn:doc('db','res').items"
            val response = when (shape) {
                "paged" -> query(client, port, page(updating, 0, 3))
                "snapshot" -> query(client, port, JsonObject().put("query", updating).put(QuerySnapshot.PARAMETER, token))
                else -> resourceQuery(client, port, updating, 0, 3, null)
            }
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val message = response.bodyAsJsonObject().getString("message")
            assertTrue(message.contains("startResultSeqIndex") && message.contains(QuerySnapshot.PARAMETER), message)
            assertEquals(headBefore, headRevision(client, port), "a refused updating query commits nothing")
            assertEquals((0..9).toList(), itemsOf(query(client, port, JsonObject().put("query", items))))
        }
    }

    // Helpers -----------------------------------------------------------------------------------

    private suspend fun serve(block: suspend (WebClient, Int) -> Unit) = OfflineRestServer.withHttp(directory, block)

    private fun page(query: String, start: Long, end: Long?): JsonObject {
        val body = JsonObject().put("query", query).put("startResultSeqIndex", start)
        if (end != null) body.put("endResultSeqIndex", end)
        return body
    }

    private suspend fun createItems(client: WebClient, port: Int) =
        createResource(client, port, "/db/res", """{"items":[0,1,2,3,4,5,6,7,8,9]}""")

    private suspend fun createResource(client: WebClient, port: Int, path: String, json: String) {
        val response = client.put(port, "localhost", path).putHeader("content-type", "application/json")
            .sendBuffer(Buffer.buffer(json)).coAwait()
        assertTrue(response.statusCode() in 200..201, response.bodyAsString())
    }

    private suspend fun query(client: WebClient, port: Int, body: JsonObject): HttpResponse<Buffer> =
        client.post(port, "localhost", "/").sendJsonObject(body).coAwait()

    private suspend fun xmlQuery(client: WebClient, port: Int, body: JsonObject): HttpResponse<Buffer> =
        client.post(port, "localhost", "/").putHeader("accept", "application/xml").sendJsonObject(body).coAwait()

    private suspend fun resourceQuery(
        client: WebClient, port: Int, query: String, start: Long, end: Long, token: String?
    ): HttpResponse<Buffer> {
        val request = client.get(port, "localhost", "/db/res").addQueryParam("query", query)
            .addQueryParam("startResultSeqIndex", start.toString()).addQueryParam("endResultSeqIndex", end.toString())
        if (token != null) request.addQueryParam(QuerySnapshot.PARAMETER, token)
        return request.send().coAwait()
    }

    private suspend fun update(client: WebClient, port: Int, query: String) {
        val response = query(client, port, JsonObject().put("query", query))
        assertEquals(200, response.statusCode(), response.bodyAsString())
    }

    private suspend fun headRevision(client: WebClient, port: Int): Int {
        val response = query(client, port, JsonObject().put("query", "sdb:revision(jn:doc('db','res'))"))
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject().getJsonArray("rest").getValue(0).let { (it as Number).toInt() }
    }

    private fun itemsOf(response: HttpResponse<Buffer>): List<Int> {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        val rest: JsonArray = response.bodyAsJsonObject().getJsonArray("rest")
        // A stored node item is wrapped with its revision; an atomic item is the value itself.
        return (0 until rest.size()).map { index ->
            when (val item = rest.getValue(index)) {
                is JsonObject -> item.getInteger("revision")
                else -> (item as Number).toInt()
            }
        }
    }

    private fun xmlItemsOf(response: HttpResponse<Buffer>): List<Int> {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return Regex("<i[^>]*>(\\d+)</i>").findAll(response.bodyAsString()).map { it.groupValues[1].toInt() }.toList()
    }
}
