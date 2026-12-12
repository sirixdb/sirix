package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.io.IOStorage
import io.sirix.query.json.BasicJsonDBStore
import io.sirix.query.scan.SirixVectorizedExecutor
import io.sirix.utils.CommitTimestamps
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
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
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.time.Instant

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
            val rest = first.bodyAsJsonObject()!!.getJsonArray("rest")
            assertEquals(1, rest.size())
            assertTrue(rest.encode().contains("[0,1,2,3,4,5,6,7,8,9]"), rest.encode())
            assertEquals("false", first.getHeader(QuerySnapshot.MORE_HEADER))
            val second = query(client, port, page("jn:doc('db','res').items", 1, 1))
            assertEquals(0, second.bodyAsJsonObject()!!.getJsonArray("rest").size())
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

    /**
     * REST-402: a window of a non-canonically spelled source - a query literal is no path
     * parameter, so `./res` and `./db` reach the engine as written - answers a token this server
     * decodes again, and every spelling of that source reads the one pin it recorded.
     */
    @Test
    fun aWindowOfAnAliasedSourceContinuesItsSnapshot() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val aliased = "jn:doc('./db','./res').items[]"
            val first = query(client, port, page(aliased, 0, 3))
            assertEquals(200, first.statusCode(), first.bodyAsString())
            assertEquals(listOf(0, 1, 2, 3), itemsOf(first))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)

            update(client, port, "delete json jn:doc('db','res').items[0]")

            val pinned = query(client, port, page(aliased, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(200, pinned.statusCode(), pinned.bodyAsString())
            assertEquals(listOf(4, 5, 6, 7), itemsOf(pinned))
            assertEquals(token, pinned.getHeader(QuerySnapshot.SNAPSHOT_HEADER), "one pin, whatever the spelling")

            val canonical = query(client, port, page(items, 8, 11).put(QuerySnapshot.PARAMETER, token))
            assertEquals(200, canonical.statusCode(), canonical.bodyAsString())
            assertEquals(listOf(8, 9), itemsOf(canonical))
            assertEquals(token, canonical.getHeader(QuerySnapshot.SNAPSHOT_HEADER), "and the canonical spelling too")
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

    /**
     * A token pins the revisions of the window it continues and pins nothing on its own, so a
     * `snapshot` without `startResultSeqIndex` is refused with 400 naming both parameters, on either
     * carrier and either query route. The `brokenQuery` shape shows the refusal precedes evaluation:
     * a query that cannot even be parsed is never reached.
     */
    @ParameterizedTest
    @ValueSource(strings = ["globalBody", "globalQueryString", "resourceQueryString", "brokenQuery"])
    fun aTokenWithoutAResultWindowIsRefused(shape: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            val headBefore = headRevision(client, port)
            val response = when (shape) {
                "globalBody" -> query(client, port, JsonObject().put("query", items).put(QuerySnapshot.PARAMETER, token))
                "globalQueryString" -> client.post(port, "localhost", "/")
                    .addQueryParam(QuerySnapshot.PARAMETER, token)
                    .sendJsonObject(JsonObject().put("query", items)).coAwait()
                "brokenQuery" -> query(client, port, JsonObject().put("query", "1 +").put(QuerySnapshot.PARAMETER, token))
                else -> client.get(port, "localhost", "/db/res").addQueryParam("query", "\$\$.items[]")
                    .addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
            }
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val message = response.bodyAsJsonObject()!!.getString("message")
            assertTrue(message.contains(QuerySnapshot.PARAMETER) && message.contains("startResultSeqIndex"), message)
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertNull(response.getHeader(QuerySnapshot.MORE_HEADER))
            assertEquals(headBefore, headRevision(client, port))
            // The same token with the window it continues still reads the pinned revisions.
            assertEquals((0..9).toList(), itemsOf(query(client, port, page(items, 0, 9).put(QuerySnapshot.PARAMETER, token))))
        }
    }

    /**
     * REST-402: `snapshot` is a parameter of a query request. A read without `query` - the plain
     * resource read and the two listings - ignores it, is served at the revision it selects
     * normally and answers no token, as the served OpenAPI's `snapshot` parameter describes.
     */
    @Test
    fun aReadWithoutAQueryIgnoresTheToken() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "delete json jn:doc('db','res').items[0]")

            val head = client.get(port, "localhost", "/db/res")
                .addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
            assertEquals(200, head.statusCode(), head.bodyAsString())
            assertEquals((1..9).toList(), documentItemsOf(head), "the read is served at the most recent revision")
            assertNull(head.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertNull(head.getHeader(QuerySnapshot.MORE_HEADER))

            val byRevision = client.get(port, "localhost", "/db/res").addQueryParam("revision", "1")
                .addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
            assertEquals(200, byRevision.statusCode(), byRevision.bodyAsString())
            assertEquals((0..9).toList(), documentItemsOf(byRevision), "`revision` pins a read without a query")

            for (path in listOf("/", "/db")) {
                val listing = client.get(port, "localhost", path)
                    .addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
                assertEquals(200, listing.statusCode(), listing.bodyAsString())
                assertNull(listing.getHeader(QuerySnapshot.SNAPSHOT_HEADER), path)
            }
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

    /**
     * REST-402 / REST-403: a resource query naming `revision` or `revision-timestamp` selects its
     * context explicitly, so the response token records nothing for the addressed resource - not
     * for the context and not for deciding whether an executor may serve the request. Replacing
     * the resource between windows therefore leaves the continuation the explicit read it is,
     * where a recorded pin would answer 410 for its new incarnation id.
     */
    @ParameterizedTest
    @CsvSource("json, revision", "json, timestamp", "xml, revision", "xml, timestamp")
    fun anExplicitResourceContextRecordsNoPin(format: String, selection: String) = runBlocking {
        serve { client, port ->
            val xml = format == "xml"
            val path = if (xml) "/xdb/xres" else "/db/res"
            val expression = if (xml) "\$\$//i" else "\$\$.items[]"
            if (xml) createXmlItems(client, port) else createItems(client, port)
            val afterFirstCommit = Instant.now()
            suspend fun window(token: String?): HttpResponse<Buffer> {
                val request = client.get(port, "localhost", path).addQueryParam("query", expression)
                    .addQueryParam("startResultSeqIndex", "0").addQueryParam("endResultSeqIndex", "3")
                if (xml) request.putHeader("accept", "application/xml")
                when (selection) {
                    "revision" -> request.addQueryParam("revision", "1")
                    else -> request.addQueryParam("revision-timestamp", afterFirstCommit.toString())
                }
                if (token != null) request.addQueryParam(QuerySnapshot.PARAMETER, token)
                return request.send().coAwait()
            }

            val first = window(null)
            assertEquals(listOf(0, 1, 2, 3), if (xml) xmlItemsOf(first) else itemsOf(first))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)
            // The owned v1 token payload (REST-402): an explicit selection adds no resource to it.
            val recorded = JsonObject(String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8))
                .getJsonObject("r")
            assertEquals(emptySet<String>(), recorded.fieldNames(), "$format/$selection")

            // A replaced resource has another incarnation id, which a pin would refuse with 410.
            val replaced = if (xml) {
                client.put(port, "localhost", path).putHeader("content-type", "application/xml")
                    .sendBuffer(Buffer.buffer("<items>" + (100..109).joinToString("") { "<i>$it</i>" } + "</items>"))
                    .coAwait()
            } else {
                client.put(port, "localhost", path).putHeader("content-type", "application/json")
                    .sendBuffer(Buffer.buffer("""{"items":[100,101,102,103,104,105,106,107,108,109]}""")).coAwait()
            }
            assertTrue(replaced.statusCode() in 200..201, replaced.bodyAsString())

            val continued = window(token)
            assertEquals(200, continued.statusCode(), continued.bodyAsString())
            assertEquals(listOf(100, 101, 102, 103), if (xml) xmlItemsOf(continued) else itemsOf(continued))
            assertEquals(window(null).bodyAsString(), continued.bodyAsString(), "served as without a token")
        }
    }

    @Test
    fun xmlWindowsArePinnedAndReportTheirContinuation() = runBlocking {
        serve { client, port ->
            createXmlItems(client, port)
            val query = "xn:doc('xdb','xres')//i"
            val first = xmlQuery(client, port, page(query, 0, 3))
            assertEquals(listOf(0, 1, 2, 3), xmlItemsOf(first))
            assertEquals("true", first.getHeader(QuerySnapshot.MORE_HEADER))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            deleteFirstXmlItem(client, port)

            val pinned = xmlQuery(client, port, page(query, 6, 9).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(6, 7, 8, 9), xmlItemsOf(pinned))
            assertEquals("false", pinned.getHeader(QuerySnapshot.MORE_HEADER))
            assertEquals(listOf(7, 8, 9), xmlItemsOf(xmlQuery(client, port, page(query, 6, 9))))
        }
    }

    /**
     * Every implicit selection is pinned, not only `jn:doc` / `xn:doc` with a resource name: the
     * collection a query iterates and the document of a single-resource XML database (`doc`).
     */
    @ParameterizedTest
    @ValueSource(strings = ["collection", "xmlCollection", "xmlSingleResourceDocument"])
    fun everyImplicitSelectionReadsThePinnedRevision(shape: String) = runBlocking {
        serve { client, port ->
            val xml = shape.startsWith("xml")
            val query = when (shape) {
                "collection" -> "for \$d in jn:collection('db') return \$d.items[]"
                "xmlCollection" -> "collection('xdb')//i"
                else -> "doc('xdb')//i"
            }
            val itemsIn: (HttpResponse<Buffer>) -> List<Int> = if (xml) ::xmlItemsOf else ::itemsOf
            val send: suspend (JsonObject) -> HttpResponse<Buffer> =
                if (xml) { body -> xmlQuery(client, port, body) } else { body -> query(client, port, body) }
            if (xml) createXmlItems(client, port) else createItems(client, port)
            val first = send(page(query, 0, 3))
            assertEquals(listOf(0, 1, 2, 3), itemsIn(first))
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            if (xml) deleteFirstXmlItem(client, port) else update(client, port, "delete json jn:doc('db','res').items[0]")

            assertEquals(listOf(4, 5, 6, 7), itemsIn(send(page(query, 4, 7).put(QuerySnapshot.PARAMETER, token))))
            assertEquals(listOf(5, 6, 7, 8), itemsIn(send(page(query, 4, 7))))
        }
    }

    /**
     * QRY-801: the optimizer's routes (FLWOR aggregates, filters, the vectorized executor), the
     * functions that start from the most recent revision and the temporal functions that navigate
     * forward in time read the pinned revision too. Before the engine resolver, the FLWOR `sum`,
     * `max` and `count` answered the most recent revision, and `jn:all-times`, `jn:last`, `jn:next`
     * and `jn:future` walked past the pin to the real head.
     */
    @ParameterizedTest
    @CsvSource(
        quoteCharacter = '"',
        delimiter = '|',
        value = [
            "sum(for \$r in jn:doc('db','ages')[] return \$r.age) | 3 | 7",
            "max(for \$r in jn:doc('db','ages')[] return \$r.age) | 2 | 4",
            "count(for \$r in jn:doc('db','ages')[] where \$r.age gt 1 return \$r) | 1 | 2",
            "sum(jn:doc('db','ages')[].age) | 3 | 7",
            "count(jn:doc('db','ages')[]) | 2 | 3",
            "sdb:revision(jn:doc('db','ages')) | 1 | 2",
            "sdb:most-recent-revision(jn:doc('db','ages')) | 1 | 2",
            "count(jn:all-times(jn:doc('db','ages'))) | 1 | 2",
            "sdb:revision(jn:last(jn:doc('db','ages'))) | 1 | 2",
            "count(jn:next(jn:doc('db','ages', 1))) | 0 | 1",
            "count(jn:future(jn:doc('db','ages', 1))) | 0 | 1",
            "count(jn:previous(jn:doc('db','ages', 2))) | 1 | 1"
        ]
    )
    fun everyQueryShapeReadsThePinnedRevision(query: String, pinned: Int, head: Int) = runBlocking {
        serve { client, port ->
            createResource(client, port, "/db/ages", """[{"age":1},{"age":2}]""")
            val token = query(client, port, page("jn:doc('db','ages')[]", 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "append json {\"age\":4} into jn:doc('db','ages')")

            val snapshot = query(client, port, page(query, 0, 9).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(pinned), itemsOf(snapshot), "under the snapshot")
            assertEquals(listOf(head), itemsOf(query(client, port, JsonObject().put("query", query))), "without one")
        }
    }

    /**
     * `jn:valid-at` reads "the document" without a revision: under a token the valid-time state of the
     * pinned revision, on the function and on the FLWOR the optimizer rewrites to the valid-time index.
     */
    @ParameterizedTest
    @CsvSource(
        quoteCharacter = '"',
        delimiter = '|',
        value = [
            "count(jn:valid-at('db','vt', xs:dateTime('2025-01-01T00:00:00Z'))) | 1 | 2",
            "count(for \$x in jn:doc('db','vt')[] where xs:dateTime(\$x._validFrom) <= xs:dateTime('2025-01-01T00:00:00Z') and xs:dateTime('2025-01-01T00:00:00Z') <= xs:dateTime(\$x._validTo) return \$x) | 1 | 2"
        ]
    )
    fun aValidTimeReadUnderASnapshotReadsThePinnedRevision(query: String, pinned: Int, head: Int) = runBlocking {
        serve { client, port ->
            val created = client.put(port, "localhost", "/db/vt").addQueryParam("useConventionalValidTime", "true")
                .putHeader("content-type", "application/json")
                .sendBuffer(Buffer.buffer("""[{"id":1,"_validFrom":"2020-01-01T00:00:00Z","_validTo":"2030-01-01T00:00:00Z"}]"""))
                .coAwait()
            assertTrue(created.statusCode() in 200..201, created.bodyAsString())
            val token = query(client, port, page("jn:doc('db','vt')[]", 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "append json {\"id\":2,\"_validFrom\":\"2021-01-01T00:00:00Z\",\"_validTo\":\"2029-01-01T00:00:00Z\"} into jn:doc('db','vt')")

            val snapshot = query(client, port, page(query, 0, 9).put(QuerySnapshot.PARAMETER, token))
            assertEquals(listOf(pinned), itemsOf(snapshot), "under the snapshot")
            assertEquals(listOf(head), itemsOf(query(client, port, JsonObject().put("query", query))), "without one")
        }
    }

    /**
     * A resource query whose context revision is not the pinned one compiles without the context's
     * executor, so the store's executor at the pinned revision serves `jn:doc` from the projection
     * index instead of the generic pipeline.
     */
    @Test
    fun aContextAtAnotherRevisionLeavesJnDocToTheProjectionAtThePin() = runBlocking {
        serve { client, port ->
            createResource(client, port, "/db/ages", """[{"age":1},{"age":2}]""")
            update(client, port, "let \$doc := jn:doc('db','ages') let \$i := jn:create-projection-index(\$doc, '/[]', " +
                "('/[]/age'), ('long')) return sdb:commit(\$doc)")
            val token = query(client, port, page("jn:doc('db','ages')[]", 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "append json {\"age\":4} into jn:doc('db','ages')")

            SirixVectorizedExecutor.resetProjectionAggregateCounters()
            val sum = "sum(for \$r in jn:doc('db','ages')[] return \$r.age)"
            val pinned = client.get(port, "localhost", "/db/ages").addQueryParam("query", sum)
                .addQueryParam("revision", "3").addQueryParam(QuerySnapshot.PARAMETER, token)
                .addQueryParam("startResultSeqIndex", "0").addQueryParam("endResultSeqIndex", "9").send().coAwait()
            assertEquals(listOf(3), itemsOf(pinned))
            assertTrue(SirixVectorizedExecutor.projectionAggregatesServed() > 0, "the projection at the pin did not serve")
        }
    }

    /** QRY-801 on the XML store: under a token, the most recent revision of an XML node is the pinned one. */
    @Test
    fun anXmlNodeUnderASnapshotAnswersThePinnedRevisionAsMostRecent() = runBlocking {
        serve { client, port ->
            createXmlItems(client, port)
            val token = xmlQuery(client, port, page("xn:doc('xdb','xres')//i", 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            deleteFirstXmlItem(client, port)

            val query = "<i>{sdb:most-recent-revision(xn:doc('xdb','xres'))}</i>"
            assertEquals(listOf(1), xmlItemsOf(xmlQuery(client, port, page(query, 0, 9).put(QuerySnapshot.PARAMETER, token))))
            assertEquals(listOf(2), xmlItemsOf(xmlQuery(client, port, JsonObject().put("query", query))))
        }
    }

    /**
     * The fast executor serves a resource-scoped query only when `jn:doc` would read the context
     * revision; under a snapshot `jn:doc` reads the pinned revision, so a context at another revision
     * must not hand the query to it.
     */
    @Test
    fun aContextAtAnotherRevisionThanThePinKeepsJnDocPinned() = runBlocking {
        serve { client, port ->
            createResource(client, port, "/db/ages", """[{"age":1},{"age":2}]""")
            val token = query(client, port, page("jn:doc('db','ages')[]", 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "append json {\"age\":4} into jn:doc('db','ages')")

            val sum = "sum(for \$r in jn:doc('db','ages')[] return \$r.age)"
            val pinned = client.get(port, "localhost", "/db/ages").addQueryParam("query", sum)
                .addQueryParam("revision", "2").addQueryParam(QuerySnapshot.PARAMETER, token)
                .addQueryParam("startResultSeqIndex", "0").addQueryParam("endResultSeqIndex", "9").send().coAwait()
            assertEquals(listOf(3), itemsOf(pinned))
            val head = client.get(port, "localhost", "/db/ages").addQueryParam("query", sum)
                .addQueryParam("revision", "1").send().coAwait()
            assertEquals(listOf(7), itemsOf(head))
        }
    }

    /**
     * A resource created after the snapshot instant had no content then, so the pinned collection
     * does not contain it: its size and its documents are those of the snapshot.
     */
    @ParameterizedTest
    @CsvSource(
        quoteCharacter = '"',
        value = [
            "count(jn:collection('db')), 1, 2",
            "count(jn:collection('late')), 0, 1",
            "for \$d in jn:collection('db') return count(\$d.items[]), 10, 10 1"
        ]
    )
    fun aResourceCreatedAfterTheSnapshotIsNotInItsCollection(query: String, pinned: String, head: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            createResource(client, port, "/db/later", """{"items":[100]}""")
            createResource(client, port, "/late/res", """{"items":[100]}""")

            val snapshot = query(client, port, page(query, 0, 9).put(QuerySnapshot.PARAMETER, token))
            assertEquals(numbers(pinned), itemsOf(snapshot).sorted())
            assertEquals(numbers(head), itemsOf(query(client, port, JsonObject().put("query", query))).sorted())
        }
    }

    /**
     * The token carries no server state, so another server run continues it; once retention pruned
     * the revision it pins, the context item or document it names is gone.
     */
    @ParameterizedTest
    @ValueSource(strings = ["contextItem", "document"])
    fun aPinnedRevisionThatRetentionPrunedAnswers410(shape: String) = runBlocking {
        var token: String? = null
        serve { client, port ->
            createItems(client, port)
            token = (if (shape == "contextItem") resourceQuery(client, port, "\$\$.items[]", 0, 3, null)
            else query(client, port, page(items, 0, 3))).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            update(client, port, "delete json jn:doc('db','res').items[0]")
        }
        pruneRevision(directory.resolve("sirix-data/db/resources/res"), 1)
        serve { client, port ->
            val response = if (shape == "contextItem") resourceQuery(client, port, "\$\$.items[]", 4, 7, token)
            else query(client, port, page(items, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(410, response.statusCode(), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    // REST-403 errors ---------------------------------------------------------------------------

    /**
     * REST-403: a pruned revision answers 410 whichever side named it, but a revision the request
     * named explicitly is not the snapshot's doing - telling such a client to start a new snapshot
     * would send it round a loop it cannot leave, because the explicit revision stays pruned.
     */
    @ParameterizedTest
    @ValueSource(strings = ["context", "queryInternal"])
    fun aPrunedRevisionIsNotAttributedToTheSnapshot(shape: String) = runBlocking {
        var token: String? = null
        serve { client, port ->
            createItems(client, port)
            update(client, port, "delete json jn:doc('db','res').items[0]")
            // The first window selects revision 2 explicitly, so the token records no pin at all
            // and only the continuation's own explicit revision 1 can be the pruned one.
            val first = if (shape == "context") {
                client.get(port, "localhost", "/db/res").addQueryParam("query", "\$\$.items[]")
                    .addQueryParam("revision", "2").addQueryParam("startResultSeqIndex", "0")
                    .addQueryParam("endResultSeqIndex", "3").send().coAwait()
            } else {
                query(client, port, page("jn:doc('db','res',2).items[]", 0, 3))
            }
            assertEquals(200, first.statusCode(), first.bodyAsString())
            token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)
        }
        pruneRevision(directory.resolve("sirix-data/db/resources/res"), 1)
        serve { client, port ->
            val response = if (shape == "context") {
                client.get(port, "localhost", "/db/res").addQueryParam("query", "\$\$.items[]")
                    .addQueryParam("revision", "1").addQueryParam("startResultSeqIndex", "0")
                    .addQueryParam("endResultSeqIndex", "3").addQueryParam(QuerySnapshot.PARAMETER, token)
                    .send().coAwait()
            } else {
                query(client, port, page("jn:doc('db','res',1).items[]", 0, 3).put(QuerySnapshot.PARAMETER, token))
            }
            assertEquals(410, response.statusCode(), response.bodyAsString())
            val message = response.bodyAsJsonObject()!!.getString("message")
            assertTrue(message.contains("pruned"), message)
            assertFalse(message.contains("Snapshot is gone"), "an explicit revision is not a gone snapshot: $message")
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["not a token", "e30", "eyJ2IjoyfQ"])
    fun aTokenThisServerDidNotIssueIsRefused(token: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val response = query(client, port, page(items, 0, 3).put(QuerySnapshot.PARAMETER, token))
            assertEquals(400, response.statusCode(), response.bodyAsString())
            assertTrue(response.bodyAsJsonObject()!!.getString("message").contains("snapshot"), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    /**
     * A token naming a database or resource no request can address (CONF-105) is not one this
     * server issued: it is refused as malformed, before anything resolves the name.
     */
    @ParameterizedTest
    @ValueSource(strings = ["db:../res", "db/sub:res", "db:sub/res", "db:"])
    fun aTokenNamingAnUnaddressableTargetIsRefused(pin: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val database = pin.substringBefore(':')
            val resource = pin.substringAfter(':')
            val content = """{"v":1,"t":"2026-12-09T16:30:45.123456Z","r":{"$database":""" +
                """{"$resource":{"n":1,"i":"000000000000002a"}}}}"""
            val token = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(content.toByteArray(StandardCharsets.UTF_8))
            val response = query(client, port, page(items, 0, 3).put(QuerySnapshot.PARAMETER, token))
            assertEquals(400, response.statusCode(), response.bodyAsString())
            assertTrue(response.bodyAsJsonObject()!!.getString("message").contains("snapshot"), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["xmlDeletedResource", "xmlDeletedDatabase"])
    fun aSnapshotOfAnXmlResourceThatIsGoneAnswers410(change: String) = runBlocking {
        serve { client, port ->
            createXmlItems(client, port)
            val created = client.put(port, "localhost", "/xdb/keep").putHeader("content-type", "application/xml")
                .sendBuffer(Buffer.buffer("<keep/>")).coAwait()
            assertTrue(created.statusCode() in 200..201, created.bodyAsString())
            val query = "xn:doc('xdb','xres')//i"
            val token = xmlQuery(client, port, page(query, 0, 3)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            val deleted = client.delete(port, "localhost", if (change == "xmlDeletedResource") "/xdb/xres" else "/xdb")
                .send().coAwait()
            assertTrue(deleted.statusCode() in 200..204, deleted.bodyAsString())
            val response = xmlQuery(client, port, page(query, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(410, response.statusCode(), response.bodyAsString())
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

    /**
     * A collection's document sequence is derived from the resources the database holds now, so a
     * resource the token records but that was deleted must answer 410 (REST-403) instead of silently
     * dropping out of the sequence. Without the token the same windows read what is there.
     */
    @ParameterizedTest
    @ValueSource(strings = ["json", "xml"])
    fun aCollectionWhoseRecordedResourceWasDeletedAnswers410(format: String) = runBlocking {
        serve { client, port ->
            val xml = format == "xml"
            val collection = if (xml) "collection('xdb')//i" else "for \$d in jn:collection('db') return \$d.items[]"
            val send: suspend (JsonObject) -> HttpResponse<Buffer> =
                if (xml) { body -> xmlQuery(client, port, body) } else { body -> query(client, port, body) }
            val itemsIn: (HttpResponse<Buffer>) -> List<Int> = if (xml) ::xmlItemsOf else ::itemsOf
            if (xml) {
                createXmlItems(client, port)
                val kept = client.put(port, "localhost", "/xdb/keep").putHeader("content-type", "application/xml")
                    .sendBuffer(Buffer.buffer("<items><i>100</i></items>")).coAwait()
                assertTrue(kept.statusCode() in 200..201, kept.bodyAsString())
            } else {
                createItems(client, port)
                createResource(client, port, "/db/keep", """{"items":[100]}""")
            }
            // The first window records both resources, whichever order the collection iterates them.
            val first = send(page(collection, 0, 3))
            assertEquals(4, itemsIn(first).size)
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)

            val deleted = client.delete(port, "localhost", if (xml) "/xdb/xres" else "/db/res").send().coAwait()
            assertTrue(deleted.statusCode() in 200..204, deleted.bodyAsString())

            val response = send(page(collection, 4, 7).put(QuerySnapshot.PARAMETER, token))
            assertEquals(410, response.statusCode(), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertEquals(listOf(100), itemsIn(send(page(collection, 0, 7))), "without the token")
        }
    }

    @ParameterizedTest
    @CsvSource(
        "jsonResource, false", "jsonResource, true", "jsonDatabase, false", "jsonDatabase, true",
        "xmlResource, false", "xmlResource, true", "xmlDatabase, false", "xmlDatabase, true"
    )
    fun aResourceScopedSnapshotOfATargetThatIsGoneAnswers410(shape: String, bodyWindow: Boolean) = runBlocking {
        serve { client, port ->
            val xml = shape.startsWith("xml")
            val path = if (xml) "/xdb/xres" else "/db/res"
            val query = if (xml) "\$\$//i" else "\$\$.items[]"
            val accept = if (xml) "application/xml" else null
            if (xml) createXmlItems(client, port) else createItems(client, port)

            val first = resourceQuery(client, port, query, 0, 3, null, path, accept)
            assertEquals(200, first.statusCode(), first.bodyAsString())
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)

            val gone = if (shape.endsWith("Database")) path.substringBeforeLast('/') else path
            val deleted = client.delete(port, "localhost", gone).send().coAwait()
            assertTrue(deleted.statusCode() in 200..204, deleted.bodyAsString())

            val response = if (bodyWindow) {
                val request = client.post(port, "localhost", path).putHeader("content-type", "text/plain")
                if (accept != null) request.putHeader("accept", accept)
                val body = JsonObject().put("query", query).put("startResultSeqIndex", 4)
                    .put("endResultSeqIndex", 7).put(QuerySnapshot.PARAMETER, token)
                request.sendBuffer(Buffer.buffer(body.encode())).coAwait()
            } else {
                resourceQuery(client, port, query, 4, 7, token, path, accept)
            }
            assertEquals(410, response.statusCode(), response.bodyAsString())
            assertNull(response.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
        }
    }

    @ParameterizedTest
    @CsvSource(
        "json, false, false", "json, true, false", "xml, false, false", "xml, true, false",
        "json, false, true", "json, true, true", "xml, false, true", "xml, true, true"
    )
    fun anImplicitEmptyRevisionDoesNotBindAContextDocument(format: String, root: Boolean, bodyWindow: Boolean) = runBlocking {
        serve { client, port ->
            val xml = format == "xml"
            if (xml) createXmlItems(client, port) else createItems(client, port)
            val first = if (xml) xmlQuery(client, port, page("xn:doc('xdb','xres')//i", 0, 0))
                else query(client, port, page(items, 0, 0))
            assertEquals(200, first.statusCode(), first.bodyAsString())
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)
            val path = if (xml) "/xdb/later" else "/db/later"
            if (xml) {
                val created = client.put(port, "localhost", path).putHeader("content-type", "application/xml")
                    .sendBuffer(Buffer.buffer("<late>100</late>")).coAwait()
                assertTrue(created.statusCode() in 200..201, created.bodyAsString())
            } else {
                createResource(client, port, path, """{"value":100}""")
            }
            suspend fun request(expression: String, selection: String? = null, node: String? = if (root) "0" else null): HttpResponse<Buffer> {
                val request = if (bodyWindow) client.post(port, "localhost", path).putHeader("content-type", "text/plain")
                    else client.get(port, "localhost", path)
                if (xml) request.putHeader("accept", "application/xml")
                if (node != null) request.addQueryParam("nodeId", node)
                when (selection) {
                    "revision" -> request.addQueryParam("revision", "1")
                    "timestamp" -> request.addQueryParam("revision-timestamp", Instant.now().toString())
                    "zero" -> request.addQueryParam("revision", "0")
                }
                return if (bodyWindow) {
                    request.sendBuffer(Buffer.buffer(page(expression, 0, 9).put(QuerySnapshot.PARAMETER, token).encode())).coAwait()
                } else {
                    request.addQueryParam("query", expression).addQueryParam("startResultSeqIndex", "0")
                        .addQueryParam("endResultSeqIndex", "9").addQueryParam(QuerySnapshot.PARAMETER, token).send().coAwait()
                }
            }
            val countContext = if (xml) "<i>{count(\$\$)}</i>" else "count(\$\$)"
            val absent = request(countContext)
            assertEquals(400, absent.statusCode(), absent.bodyAsString())
            assertTrue(absent.bodyAsJsonObject()!!.getString("message").contains("XPDY0002"), absent.bodyAsString())
            assertNull(absent.getHeader(QuerySnapshot.SNAPSHOT_HEADER))

            val independent = if (xml) "<i>{count(xn:doc('xdb','later'))}</i>" else "count(jn:doc('db','later'))"
            val empty = request(independent)
            assertEquals(listOf(0), if (xml) xmlItemsOf(empty) else itemsOf(empty))
            assertNotNull(empty.getHeader(QuerySnapshot.SNAPSHOT_HEADER))
            assertNull(empty.getHeader("ETag"))
            assertEquals(404, request(independent, node = "999999").statusCode())
            for (selection in listOf("revision", "timestamp")) {
                val explicit = request(countContext, selection)
                assertEquals(listOf(1), if (xml) xmlItemsOf(explicit) else itemsOf(explicit), selection)
            }
            val zero = request(countContext, "zero")
            assertEquals(400, zero.statusCode(), zero.bodyAsString())
            assertTrue(zero.bodyAsJsonObject()!!.getString("message").contains("out of range"), zero.bodyAsString())
        }
    }

    @ParameterizedTest
    @CsvSource("cas, false", "path, false", "validTime, false", "cas, true", "path, true", "validTime, true")
    fun optimizerProbesDoNotAddExplicitSelectionsToTheToken(shape: String, indexed: Boolean) = runBlocking {
        serve { client, port ->
            val row = """{"age":1,"nested":{"score":7},"_validFrom":"2020-01-01T00:00:00Z","_validTo":"2030-01-01T00:00:00Z"}"""
            suspend fun createProbe() {
                update(client, port, "jn:store('db','probe','[$row,$row]'," +
                    "{\"useConventionalValidTime\":true,\"autoCreateValidTimeIndex\":$indexed})")
                val index = if (indexed) "let \$i := jn:create-cas-index(\$d,'xs:integer','/[]/age') " else ""
                update(client, port, "let \$d := jn:doc('db','probe') $index return sdb:commit(\$d)")
            }
            createProbe()
            for (selection in listOf("implicit", "sentinel", "empty", "revision", "timestamp", "dynamic", "dynamicTime", "dynamicHead")) {
                val timestamp = BasicJsonDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use { store ->
                    store.lookup("db").getDatabase().beginResourceSession("probe").use { session ->
                        session.beginNodeReadOnlyTrx(1).use { it.revisionTimestamp.toString() }
                    }
                }
                val source = when (selection) {
                    "implicit" -> "jn:doc('db','probe')"
                    "sentinel" -> "jn:doc('db','probe',-1)"
                    "empty" -> "jn:doc('db','probe',())"
                    "revision" -> "jn:doc('db','probe',1)"
                    "timestamp" -> "jn:open('db','probe',xs:dateTime('$timestamp'))"
                    "dynamicTime" -> "jn:open('db','probe',\$stamp)"
                    else -> "jn:doc('db','probe',\$revision)"
                }
                val expression = when (shape) {
                    "cas" -> "count(for \$r in $source[] where \$r.age eq 1 return \$r)"
                    "path" -> "count($source[].nested.score)"
                    else -> "count(for \$r in $source[] where xs:dateTime(\$r._validFrom) le " +
                        "xs:dateTime('2025-01-01T00:00:00Z') and xs:dateTime('2025-01-01T00:00:00Z') le " +
                        "xs:dateTime(\$r._validTo) return \$r)"
                }
                val program = when (selection) {
                    "dynamic" -> "for \$revision in (1,2) return $expression"
                    "dynamicHead" -> "for \$revision in (-1,-1) return $expression"
                    "dynamicTime" -> "for \$stamp in (xs:dateTime('$timestamp'),xs:dateTime('$timestamp')) return $expression"
                    else -> expression
                }
                val text = "($program,99)"
                val first = query(client, port, page(text, 0, 0))
                assertEquals(listOf(2), itemsOf(first), "$shape/$selection")
                val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
                assertNotNull(token)
                QuerySnapshot.decode(token!!)
                val payload = JsonObject(String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8))
                val pins = payload.getJsonObject("r")
                val implicit = selection in listOf("implicit", "sentinel", "empty", "dynamicHead")
                assertEquals(if (implicit) setOf("db") else emptySet<String>(), pins.fieldNames(), "$shape/$selection")
                if (implicit) assertEquals(setOf("probe"), pins.getJsonObject("db").fieldNames())
                val deleted = client.delete(port, "localhost", "/db/probe").send().coAwait()
                assertTrue(deleted.statusCode() in 200..204, deleted.bodyAsString())
                createProbe()
                val continued = query(client, port, page(text, 1, 1).put(QuerySnapshot.PARAMETER, token))
                if (implicit) {
                    assertEquals(410, continued.statusCode(), continued.bodyAsString())
                } else {
                    val unpinned = query(client, port, page(text, 1, 1))
                    assertEquals(200, continued.statusCode(), continued.bodyAsString())
                    assertEquals(unpinned.bodyAsString(), continued.bodyAsString(), "$shape/$selection")
                }
            }
        }
    }

    @Test
    fun aLateResourcesExplicitRootHasNoPinnedTemporalHead() = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val first = query(client, port, page(items, 0, 0))
            assertEquals(200, first.statusCode(), first.bodyAsString())
            val token = first.getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            assertNotNull(token)
            createResource(client, port, "/db/late", """{"value":100}""")
            val root = "sdb:select-item(jn:doc('db','late',1),0)"
            val expression = "count(jn:last($root))"
            val pinned = query(client, port, page(expression, 0, 0).put(QuerySnapshot.PARAMETER, token))
            assertEquals(200, pinned.statusCode(), pinned.bodyAsString())
            assertEquals(listOf(0), itemsOf(pinned))
            val unpinned = query(client, port, page(expression, 0, 0))
            assertEquals(200, unpinned.statusCode(), unpinned.bodyAsString())
            assertEquals(listOf(1), itemsOf(unpinned))
            val explicit = query(client, port, page("count($root)", 0, 0).put(QuerySnapshot.PARAMETER, token))
            assertEquals(200, explicit.statusCode(), explicit.bodyAsString())
            assertEquals(listOf(1), itemsOf(explicit))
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
                "snapshot" -> query(client, port, page(updating, 0, 3).put(QuerySnapshot.PARAMETER, token))
                else -> resourceQuery(client, port, updating, 0, 3, null)
            }
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val message = response.bodyAsJsonObject()!!.getString("message")
            assertTrue(message.contains("startResultSeqIndex") && message.contains(QuerySnapshot.PARAMETER), message)
            assertEquals(headBefore, headRevision(client, port), "a refused updating query commits nothing")
            assertEquals((0..9).toList(), itemsOf(query(client, port, JsonObject().put("query", items))))
        }
    }

    /**
     * REST-404 covers a query that mutates through a function call as well: the compiler does not
     * classify `jn:store` or `sdb:commit` as updating, so the request's marker at the
     * mutation-authorization boundary refuses them, on both query routes.
     */
    @ParameterizedTest
    @CsvSource(
        quoteCharacter = '"',
        delimiter = '|',
        value = [
            "global | jn:store('db','other','{\"a\":1}')",
            "global | sdb:commit(jn:doc('db','res'))",
            "resource | sdb:commit(jn:doc('db','res'))"
        ]
    )
    fun aMutatingFunctionCallUnderASnapshotChangesNothing(route: String, mutating: String) = runBlocking {
        serve { client, port ->
            createItems(client, port)
            val token = query(client, port, page(items, 0, 0)).getHeader(QuerySnapshot.SNAPSHOT_HEADER)
            val headBefore = headRevision(client, port)
            val response = if (route == "global") {
                query(client, port, page(mutating, 0, 3).put(QuerySnapshot.PARAMETER, token))
            } else {
                client.get(port, "localhost", "/db/res").addQueryParam("query", mutating)
                    .addQueryParam(QuerySnapshot.PARAMETER, token)
                    .addQueryParam("startResultSeqIndex", "0").addQueryParam("endResultSeqIndex", "3").send().coAwait()
            }
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val message = response.bodyAsJsonObject()!!.getString("message")
            assertTrue(message.contains(QuerySnapshot.PARAMETER), message)
            assertEquals(headBefore, headRevision(client, port), "a refused mutating call commits nothing")
            Databases.openJsonDatabase(directory.resolve("sirix-data/db")).use { database ->
                assertEquals(listOf("res"), database.listResources().map { it.fileName.toString() })
            }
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

    private suspend fun createXmlItems(client: WebClient, port: Int) {
        val created = client.put(port, "localhost", "/xdb/xres").putHeader("content-type", "application/xml")
            .sendBuffer(Buffer.buffer("<items>" + (0..9).joinToString("") { "<i>$it</i>" } + "</items>")).coAwait()
        assertTrue(created.statusCode() in 200..201, created.bodyAsString())
    }

    // The first <i> has node key 2. An XML update names the revision it starts from.
    private suspend fun deleteFirstXmlItem(client: WebClient, port: Int) {
        val query = "let \$doc := xn:doc('xdb','xres', 1) return delete node sdb:select-item(\$doc, 2)"
        val deleted = xmlQuery(client, port, JsonObject().put("query", query))
        assertEquals(200, deleted.statusCode(), deleted.bodyAsString())
    }

    /** Writes the retention tombstone the engine leaves for a pruned revision (as RevertHandlerTest does). */
    private fun pruneRevision(resource: Path, revision: Int) {
        val timestamp = BasicJsonDBStore.newBuilder().location(directory.resolve("sirix-data")).build().use { store ->
            store.lookup("db").getDatabase().beginResourceSession(resource.fileName.toString()).use { session ->
                session.beginNodeReadOnlyTrx(revision).use { it.revisionTimestamp }
            }
        }
        val record = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE)
        IOStorage.writePrunedRevisionRecord(record, CommitTimestamps.toEpochMicros(timestamp))
        record.flip()
        FileChannel.open(resource.resolve("data").resolve(IOStorage.REVISIONS_FILENAME), StandardOpenOption.WRITE)
            .use { channel ->
                var offset = IOStorage.revisionsFileOffset(revision)
                while (record.hasRemaining()) offset += channel.write(record, offset)
                channel.force(false)
            }
        Databases.clearGlobalCaches()
    }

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
        client: WebClient, port: Int, query: String, start: Long, end: Long, token: String?,
        path: String = "/db/res", accept: String? = null
    ): HttpResponse<Buffer> {
        val request = client.get(port, "localhost", path).addQueryParam("query", query)
            .addQueryParam("startResultSeqIndex", start.toString()).addQueryParam("endResultSeqIndex", end.toString())
        if (token != null) request.addQueryParam(QuerySnapshot.PARAMETER, token)
        if (accept != null) request.putHeader("accept", accept)
        return request.send().coAwait()
    }

    private suspend fun update(client: WebClient, port: Int, query: String) {
        val response = query(client, port, JsonObject().put("query", query))
        assertEquals(200, response.statusCode(), response.bodyAsString())
    }

    private suspend fun headRevision(client: WebClient, port: Int): Int {
        val response = query(client, port, JsonObject().put("query", "sdb:revision(jn:doc('db','res'))"))
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return response.bodyAsJsonObject()!!.getJsonArray("rest").getValue(0).let { (it as Number).toInt() }
    }

    /** The stored document's items, as a read without a query serializes them: the document itself. */
    private fun documentItemsOf(response: HttpResponse<Buffer>): List<Int> {
        val stored: JsonArray = response.bodyAsJsonObject()!!.getJsonArray("items")
        return (0 until stored.size()).map { (stored.getValue(it) as Number).toInt() }
    }

    private fun itemsOf(response: HttpResponse<Buffer>): List<Int> {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        val rest: JsonArray = response.bodyAsJsonObject()!!.getJsonArray("rest")
        // A stored node item is wrapped with its revision; an atomic item is the value itself.
        return (0 until rest.size()).map { index ->
            when (val item = rest.getValue(index)) {
                is JsonObject -> item.getInteger("revision")
                else -> (item as Number).toInt()
            }
        }
    }

    private fun numbers(spaceSeparated: String): List<Int> = spaceSeparated.split(' ').map { it.toInt() }.sorted()

    private fun xmlItemsOf(response: HttpResponse<Buffer>): List<Int> {
        assertEquals(200, response.statusCode(), response.bodyAsString())
        return Regex("<i[^>]*>(\\d+)</i>").findAll(response.bodyAsString()!!).map { it.groupValues[1].toInt() }.toList()
    }
}
