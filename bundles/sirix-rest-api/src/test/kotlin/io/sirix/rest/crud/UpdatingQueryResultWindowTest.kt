package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.api.json.JsonResourceSession
import io.sirix.index.IndexType
import io.sirix.service.json.serialize.JsonSerializer
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.ByteArrayOutputStream
import java.net.URLEncoder
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-219 over the HTTP routes (spec/REST-api.md#rest-219--no-result-window-on-a-mutating-query):
 * a result window re-evaluates its query for every page, so a request that asks for one must not
 * mutate at all. Such a request is refused with 400 before the query is evaluated, on every query
 * route and output format, both for a query the compiler classifies as updating and for a query
 * that mutates through an ordinary function call; the resource keeps its revisions, content,
 * resource list and index catalogue. The controls show that the very same calls still take effect
 * without a window, so a refusal cannot be mistaken for a broken query.
 *
 * The window parameters themselves follow REST-203: each is a decimal 64-bit integer, in the query
 * string as in the JSON body, and a value that is not one is refused with 400 naming the parameter.
 * They are also one pair — `endResultSeqIndex` without `startResultSeqIndex` describes no window,
 * so it is refused rather than served as the whole result sequence.
 */
@Tag("offline")
@Timeout(180)
class UpdatingQueryResultWindowTest {
    @TempDir
    lateinit var directory: Path

    private val initial = "{\"items\":[1,2,3]}"

    private val update = "append json 4 into jn:doc('$DB','$RESOURCE').items"

    /**
     * Each request asks for a window on an updating query: through the global and the
     * resource-scoped routes, the JSON and XML output, and the query string and the JSON body. Two
     * pages are requested, as a client paging the result would. The resource-scoped route serves a
     * JSON resource only as JSON.
     */
    @ParameterizedTest(name = "{0} {1} {2}")
    @CsvSource(
        "global,json,body",
        "global,json,query",
        "global,xml,body",
        "global,xml,query",
        "resource,json,query",
        "resource,json,body"
    )
    fun aResultWindowOnAnUpdatingQueryIsRefusedWithoutAnyEffect(route: String, output: String, carrier: String) =
        runBlocking {
            withResource { client, port ->
                for (page in 0..1) {
                    val response = query(client, port, route, output, carrier, update, windowOf(page))
                    // The state first: a page that applied the update shows up as one more revision.
                    assertNothingMutated()
                    assertWindowRefusal(response)
                }
            }
        }

    /**
     * The mutating functions the compiler does not classify as updating, so the query-level check
     * does not see them: they ask the request's mutation-authorization boundary before any effect,
     * and in a windowed request that boundary refuses them.
     */
    @ParameterizedTest
    @ValueSource(
        strings = ["store", "load", "replace-resource", "commit", "rollback",
            "create-cas-index", "create-path-index", "create-name-index",
            "update-valid-time-portion", "delete-valid-time-portion"]
    )
    fun aResultWindowOnAMutatingFunctionCallIsRefusedWithoutAnyEffect(function: String) = runBlocking {
        withResource { client, port ->
            for (page in 0..1) {
                val response =
                    query(client, port, "global", "json", "query", queryCalling(function), windowOf(page))
                assertNothingMutated()
                assertWindowRefusal(response)
            }
        }
    }

    /** The functions that split the valid time of XML records ask the same boundary. */
    @ParameterizedTest
    @ValueSource(strings = ["update", "delete"])
    fun aResultWindowOnASplitOfXmlRecordsIsRefusedWithoutAnyEffect(operation: String) = runBlocking {
        withResource { client, port ->
            val created = client.put(port, HOST, "/pages/doc").putHeader("content-type", "application/xml")
                .sendBuffer(Buffer.buffer("<r><c/></r>")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
            val call = "xn:$operation-valid-time-portion(xn:doc('pages','doc')/r/c,(),()" +
                (if (operation == "update") ",[])" else ")")
            assertWindowRefusal(query(client, port, "global", "xml", "query", call, windowOf(0)))
            // Without a window the call is reached: this resource has no valid time.
            val reached = query(client, port, "global", "xml", "query", call, emptyMap())
            assertEquals(400, reached.statusCode(), reached.bodyAsString())
            val message = reached.bodyAsJsonObject()!!.getString("message")
            assertTrue(message.contains(if (operation == "update") "VTP0006" else "VTP0005"), message)
            Databases.openXmlDatabase(directory.resolve("sirix-data/pages")).use { database ->
                database.beginResourceSession("doc").use { assertEquals(1, it.mostRecentRevisionNumber) }
            }
        }
    }

    /** Control: the resource-scoped route refuses the same call, so no route serves a window and mutates. */
    @Test
    fun theResourceScopedRouteRefusesAMutatingFunctionCallInAWindow() = runBlocking {
        withResource { client, port ->
            val response =
                query(client, port, "resource", "json", "query", queryCalling("commit"), windowOf(0))
            assertNothingMutated()
            assertWindowRefusal(response)
        }
    }

    /**
     * Control: without a window every one of those calls reaches the function and takes effect.
     * `sdb:rollback` cannot: it is reached, and refuses with its own error about the read-only
     * transaction rather than with the window refusal.
     */
    @ParameterizedTest
    @ValueSource(
        strings = ["store", "load", "replace-resource", "commit", "rollback",
            "create-cas-index", "create-path-index", "create-name-index"]
    )
    fun withoutAWindowTheSameMutatingFunctionCallTakesEffect(function: String) = runBlocking {
        withResource { client, port ->
            val response = query(client, port, "global", "json", "query", queryCalling(function), emptyMap())
            val message = response.bodyAsJsonObject()?.getString("message")
            when (function) {
                "rollback" -> {
                    assertEquals(400, response.statusCode(), response.bodyAsString())
                    assertTrue(
                        message != null && message.contains("not a write transaction"),
                        "sdb:rollback must be reached and report its own error, but was: $message"
                    )
                    assertNothingMutated()
                }
                "store" -> {
                    assertEquals(200, response.statusCode(), response.bodyAsString())
                    assertEquals(setOf(RESOURCE, "other"), resources())
                }
                "load" -> {
                    assertEquals(200, response.statusCode(), response.bodyAsString())
                    assertEquals(setOf(RESOURCE, "loaded"), resources())
                }
                "replace-resource" -> {
                    assertEquals(200, response.statusCode(), response.bodyAsString())
                    // A replacement discards the old history: the new content is revision 1 again.
                    assertPersisted("{\"replaced\":true}", revisions = 1)
                }
                "commit" -> {
                    assertEquals(200, response.statusCode(), response.bodyAsString())
                    assertPersisted(initial, revisions = 2)
                }
                else -> {
                    assertEquals(200, response.statusCode(), response.bodyAsString())
                    assertPersisted(initial, revisions = 2)
                    assertEquals(1, indexCount(indexTypeOf(function), revision = 2))
                }
            }
        }
    }

    /**
     * Control: a read query still pages — on both routes, with the window in the JSON body — and
     * paging it leaves the resource as it was. The window selects items 1 and 2 of three, so the
     * response must carry exactly the stored values 2 and 3: a route that discarded the window
     * would serialize all three.
     */
    @ParameterizedTest
    @CsvSource("global", "resource")
    fun aReadQueryStillPages(route: String) = runBlocking {
        withResource { client, port ->
            val read = "jn:doc('$DB','$RESOURCE').items[]"
            val window = mapOf("startResultSeqIndex" to 1L, "endResultSeqIndex" to 2L)
            val response = query(client, port, route, "json", "body", read, window)
            assertEquals(200, response.statusCode(), response.bodyAsString())
            val items = response.bodyAsJsonObject()!!.getJsonArray("rest")
            // A stored item is wrapped as {"revisionNumber": …, "revisionTimestamp": …,
            // "revision": <value>}, so "revision" holds the item's value, not a revision number.
            assertEquals(listOf(2, 3), (0 until items.size()).map { items.getJsonObject(it).getInteger("revision") })
            assertNothingMutated()
        }
    }

    /**
     * `endResultSeqIndex` bounds the window `startResultSeqIndex` opens, so the published schema
     * requires the two together: on its own it selects no window and the whole result sequence
     * would be serialized — the unbounded response paging exists to avoid — while an updating query
     * would be evaluated and committed once per request. Such a request is refused with 400 naming
     * both parameters, for a read query as for an updating one, on both routes and both carriers.
     */
    @ParameterizedTest(name = "{0} {1} {2}")
    @CsvSource(
        "global,query,read",
        "global,query,updating",
        "global,body,read",
        "global,body,updating",
        "resource,query,read",
        "resource,query,updating",
        "resource,body,read",
        "resource,body,updating"
    )
    fun endResultSeqIndexWithoutStartResultSeqIndexIsRefused(route: String, carrier: String, kind: String) =
        runBlocking {
            withResource { client, port ->
                val sent = if (kind == "updating") update else "jn:doc('$DB','$RESOURCE').items[]"
                val response =
                    query(client, port, route, "json", carrier, sent, mapOf("endResultSeqIndex" to 1L))
                assertWindowPairRefusal(response)
                assertNothingMutated()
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

    /**
     * A window bound is a decimal 64-bit integer (`openapi.yaml` declares both parameters
     * `type: integer, format: int64`). A value that is not one comes from the request, so REST-203
     * answers 400 with the error object naming the parameter; the plausible wrong behaviours are a
     * 500 for a value the reader cannot cast and a silently truncated window for a fraction. The
     * query is the updating one, so the on-disk witness also shows the refusal came before
     * evaluation.
     */
    @ParameterizedTest(name = "{0} ?{1}={2}")
    @CsvSource(
        "global,startResultSeqIndex,''",
        "global,startResultSeqIndex,abc",
        "global,startResultSeqIndex,1.5",
        "global,endResultSeqIndex,abc",
        "resource,startResultSeqIndex,abc",
        "resource,endResultSeqIndex,99999999999999999999"
    )
    fun aMalformedWindowValueInTheQueryStringIsRefusedNamingTheParameter(
        route: String,
        parameter: String,
        value: String
    ) = runBlocking {
        withResource { client, port ->
            val response = query(client, port, route, "json", "query", update, mapOf(parameter to value))
            assertParameterRefusal(response, parameter)
            assertNothingMutated()
        }
    }

    /**
     * The same contract for the JSON body, where the value carries a JSON type of its own. The
     * refusal must name that type: the body value may be an arbitrary JSON tree, so quoting it
     * would both mislabel the problem — `"0"` is a valid long, a string is not a JSON integer —
     * and echo the request back into the response and the log.
     */
    @ParameterizedTest(name = "{0} body {1}={2} ({3})")
    @MethodSource("malformedWindowBodyValues")
    fun aMalformedWindowValueInTheBodyIsRefusedNamingTheParameterAndItsType(
        route: String,
        parameter: String,
        value: Any,
        jsonType: String
    ) = runBlocking {
        withResource { client, port ->
            val response = query(client, port, route, "json", "body", update, mapOf(parameter to value))
            assertParameterRefusal(response, parameter, jsonType)
            assertNothingMutated()
        }
    }

    /** A body value is unbounded, so the refusal names its type and carries none of its content. */
    @Test
    fun aMalformedWindowValueIsNotEchoedIntoTheRefusal() = runBlocking {
        withResource { client, port ->
            val marker = "echo-me-".repeat(64)
            val value = JsonArray().add(marker).add(marker)
            val response =
                query(client, port, "global", "json", "body", update, mapOf("startResultSeqIndex" to value))
            assertParameterRefusal(response, "startResultSeqIndex", "array")
            val message = response.bodyAsJsonObject()!!.getString("message")
            assertFalse(
                message.contains("echo-me-"),
                "the refusal must not echo the request value, but was: $message"
            )
            assertNothingMutated()
        }
    }

    /**
     * Control: a bound outside the Int range is a valid 64-bit integer and is served. The result
     * sequence is exhausted before the window starts, which REST-203 requires to be a complete
     * empty envelope rather than an error.
     */
    @ParameterizedTest
    @CsvSource("global", "resource")
    fun aWindowBoundBeyondTheIntRangeIsServedAsAnEmptyWindow(route: String) = runBlocking {
        withResource { client, port ->
            val read = "jn:doc('$DB','$RESOURCE').items[]"
            val response =
                query(client, port, route, "json", "body", read, mapOf("startResultSeqIndex" to 3_000_000_000L))
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals(0, response.bodyAsJsonObject()!!.getJsonArray("rest").size(), response.bodyAsString())
            assertNothingMutated()
        }
    }

    /** The proven query shapes for the mutating functions REST-219 must refuse in a window. */
    private fun queryCalling(function: String): String {
        val document = "jn:doc('$DB','$RESOURCE')"
        return when (function) {
            "store" -> "jn:store('$DB','other','{\"a\":1}')"
            "load" -> "jn:load('$DB','loaded','{\"a\":1}')"
            "replace-resource" -> "jn:replace-resource('$DB','$RESOURCE','{\"replaced\":true}')"
            "commit" -> "sdb:commit($document)"
            "rollback" -> "sdb:rollback($document)"
            "update-valid-time-portion" -> "jn:$function($document.items,(),(),[])"
            "delete-valid-time-portion" -> "jn:$function($document.items,(),())"
            // The index definition itself is not JSON-serializable, and an uncommitted index leaves
            // nothing on disk to assert: publish it with sdb:commit, as the query integration tests do.
            else -> "let \$doc := $document " +
                "let \$stats := jn:$function(\$doc,${indexArguments(function)}) " +
                "return {\"revision\": sdb:commit(\$doc)}"
        }
    }

    private fun indexArguments(function: String): String = when (function) {
        "create-cas-index" -> "'xs:integer','/items/[]'"
        "create-path-index" -> "'/items/[]'"
        "create-name-index" -> "'items'"
        else -> error(function)
    }

    private fun indexTypeOf(function: String): IndexType = when (function) {
        "create-cas-index" -> IndexType.CAS
        "create-path-index" -> IndexType.PATH
        "create-name-index" -> IndexType.NAME
        else -> error(function)
    }

    /**
     * The 400 carries the REST-209 error object whose message names `startResultSeqIndex` and says
     * that the query changes data or commits, and which neither names `endResultSeqIndex` as part
     * of the refused request nor calls the query updating (spec/REST-api.md REST-219). The same
     * message is produced for an updating query and for a mutating function call, so it has to be
     * true of both: a caller sending `jn:store` must not be told its query is updating, and no
     * caller may be told `endResultSeqIndex` is the parameter at fault when the refusal is about
     * the window `startResultSeqIndex` opened — an incomplete pair has its own message.
     */
    private fun assertWindowRefusal(response: HttpResponse<Buffer>) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        val error = response.bodyAsJsonObject()
        assertEquals(400, error!!.getInteger("statusCode"), response.bodyAsString())
        val message = error.getString("message")
        for (token in listOf("startResultSeqIndex", "changes data or commits")) {
            assertTrue(
                message != null && message.contains(token),
                "the refusal must say \"$token\", but was: $message"
            )
        }
        for (token in listOf("endResultSeqIndex", "updating")) {
            assertFalse(
                message != null && message.contains(token),
                "the refusal must not say \"$token\", but was: $message"
            )
        }
    }

    /**
     * REST-203: a malformed numeric parameter is answered with 400 and the REST-209 error object,
     * whose message names the parameter so the caller learns which value to correct. It must not be
     * the REST-219 refusal either: a value that is not an integer selects no window, so the request
     * cannot be turned down as a windowed mutating one — that is what a truncated fraction would
     * produce.
     */
    private fun assertParameterRefusal(
        response: HttpResponse<Buffer>,
        parameter: String,
        jsonType: String? = null
    ) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        val error = response.bodyAsJsonObject()
        assertEquals(400, error!!.getInteger("statusCode"), response.bodyAsString())
        val message = error.getString("message")
        for (token in listOfNotNull(parameter, jsonType)) {
            assertTrue(
                message != null && message.contains(token),
                "the refusal must say \"$token\", but was: $message"
            )
        }
        assertFalse(
            message != null && message.contains("changes data or commits"),
            "a malformed value selects no window, so this must not be the window refusal: $message"
        )
    }

    /**
     * The incomplete-pair refusal is its own message: it names both parameters, because the caller
     * has to add the one it left out, and it is not the REST-219 mutation refusal, which names
     * `startResultSeqIndex` alone and is about a window that exists.
     */
    private fun assertWindowPairRefusal(response: HttpResponse<Buffer>) {
        assertEquals(400, response.statusCode(), response.bodyAsString())
        val error = response.bodyAsJsonObject()
        assertEquals(400, error!!.getInteger("statusCode"), response.bodyAsString())
        val message = error.getString("message")
        for (token in listOf("startResultSeqIndex", "endResultSeqIndex")) {
            assertTrue(
                message != null && message.contains(token),
                "the refusal must name \"$token\", but was: $message"
            )
        }
    }

    private fun windowOf(page: Int): Map<String, Long> =
        mapOf("startResultSeqIndex" to page.toLong(), "endResultSeqIndex" to page.toLong())

    private suspend fun query(
        client: WebClient,
        port: Int,
        route: String,
        output: String,
        carrier: String,
        query: String,
        window: Map<String, Any>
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
            // The resource-scoped query route is the POST that neither the JSON nor the XML update
            // route claims, so its body goes out as text/plain: application/json would select the
            // update route. A GET on the same path carries the query and the window in the URL.
            "resource" -> if (carrier == "body") {
                client.post(port, HOST, "/$DB/$RESOURCE")
                    .putHeader("accept", accept)
                    .putHeader("content-type", "text/plain")
                    .sendBuffer(Buffer.buffer(body.encode())).coAwait()
            } else {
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
            assertNothingMutated()
            block(client, port)
        }

    /** Everything a refused request could have mutated, read back from disk. */
    private fun assertNothingMutated() {
        assertEquals(setOf(RESOURCE), resources())
        assertPersisted(initial, revisions = 1)
        for (type in listOf(IndexType.CAS, IndexType.PATH, IndexType.NAME)) {
            assertEquals(0, indexCount(type, revision = 1), "index definitions of type $type")
        }
    }

    private fun resources(): Set<String> =
        Databases.openJsonDatabase(directory.resolve("sirix-data/$DB")).use { database ->
            database.listResources().map { it.fileName.toString() }.toSet()
        }

    private fun indexCount(type: IndexType, revision: Int): Int =
        Databases.openJsonDatabase(directory.resolve("sirix-data/$DB")).use { database ->
            database.beginResourceSession(RESOURCE).use { session ->
                session.getRtxIndexController<JsonIndexController>(revision).indexes.getNrOfIndexDefsWithType(type)
            }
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

    companion object {
        private const val HOST = "127.0.0.1"
        private const val DB = "paging"
        private const val RESOURCE = "doc"

        /**
         * A JSON string, a boolean and a fractional number: none of them is the declared integer.
         * The last column is the JSON type of the value sent, which the refusal must name.
         */
        @JvmStatic
        fun malformedWindowBodyValues(): Stream<Arguments> = Stream.of(
            Arguments.of("global", "startResultSeqIndex", "0", "string"),
            Arguments.of("global", "startResultSeqIndex", true, "boolean"),
            Arguments.of("global", "startResultSeqIndex", 1.5, "number"),
            Arguments.of("global", "endResultSeqIndex", "", "string"),
            Arguments.of("resource", "startResultSeqIndex", "1", "string"),
            Arguments.of("resource", "endResultSeqIndex", 2.5, "number")
        )
    }
}
