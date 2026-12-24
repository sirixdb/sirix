package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.NodeReadOnlyTrx
import io.sirix.api.NodeTrx
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-204, REST-205, REST-211 and REST-212 through the server's own routes: every insertion mode
 * of the update route, the token a create, a replacement and an update return, a token outliving
 * the resource history it was issued for, and a precondition on a query route.
 *
 * The fixture is created over HTTP. JSON: `[{"a":1},{"b":2}]`. XML: `<r><a><x/></a><b/></r>`. In
 * both, the *target* is the first child of the top-level container, *inside* is the target's first
 * child and *other* is the target's right sibling; the keys are read back from the store.
 */
@Tag("offline")
@Timeout(300)
class ConditionalWriteRouteTest {
    @TempDir
    lateinit var directory: Path

    enum class Format(val contentType: String, val document: String, val payload: String) {
        JSON("application/json", """[{"a":1},{"b":2}]""", """{"n":0}"""),
        XML("application/xml", "<r><a><x/></a><b/></r>", "<n/>")
    }

    private data class Keys(val target: Long, val inside: Long, val other: Long, val max: Long)

    companion object {
        private const val HOST = "127.0.0.1"
        private const val DB = "conditional"
        private const val RESOURCE = "doc"

        /** A second resource of [DB] whose persisted settings require a precondition (CONF-109). */
        private const val STRICT = "strict"

        /** A second database, so a server-wide delete has more than one to judge. */
        private const val OTHER_DB = "conditional-other"

        /** More nodes than an update or a create echoes back (max node key above 5000). */
        private const val LARGE = 5001

        @JvmStatic
        fun modes(): Stream<Arguments> {
            val cases = ArrayList<Arguments>()
            for (hash in listOf(HashType.NONE, HashType.ROLLING)) {
                for (mode in listOf("asFirstChild", "asLeftSibling", "asRightSibling")) {
                    cases.add(Arguments.of(Format.JSON, hash, mode))
                    cases.add(Arguments.of(Format.XML, hash, mode))
                }
                // XML alone replaces: named, and by leaving the mode out.
                cases.add(Arguments.of(Format.XML, hash, "replace"))
                cases.add(Arguments.of(Format.XML, hash, ""))
            }
            return cases.stream()
        }

        /**
         * Documents whose max node key is exactly 5000, the last one echoed, or 5001 once the update
         * inserted its payload: the container, its elements, then the payload's one or two nodes.
         */
        @JvmStatic
        fun echoBoundary(): Stream<Arguments> = Stream.of(
            Arguments.of(Format.JSON, 4997, 5000L, true),
            Arguments.of(Format.JSON, 4998, 5001L, false),
            Arguments.of(Format.XML, 4998, 5000L, true),
            Arguments.of(Format.XML, 4999, 5001L, false)
        )

        @JvmStatic
        fun queryRoutes(): Stream<Arguments> = Stream.of("global-get", "global-post")
            .flatMap { route -> Stream.of(Arguments.of(route, "If-Match"), Arguments.of(route, "ETag")) }

        @JvmStatic
        fun formatsAndHashes(): Stream<Arguments> = Stream.of(HashType.NONE, HashType.ROLLING)
            .flatMap { hash -> Stream.of(Arguments.of(Format.JSON, hash), Arguments.of(Format.XML, hash)) }
    }

    @ParameterizedTest(name = "{0}, hashes {1}, insert={2}")
    @MethodSource("modes")
    fun anInsertionModeIsAcceptedAfterAChangeElsewhereAndRefusedAfterAWriteAtItsPoint(
        format: Format, hash: HashType, mode: String
    ) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val read = create(client, port, format, "?hashType=$hash").getHeader("ETag")
            assertEquals(tokenOf(1), read, "REST-205: a create returns the head it published")
            val keys = keys(format)

            // Another writer changes a record that is not part of this mode's insertion context:
            // inside the anchor for a right-sibling insert, in the other subtree for the rest.
            foreign(format) { trx ->
                val cursor = trx as NodeCursor
                if (mode == "asRightSibling") {
                    cursor.moveTo(keys.inside)
                    if (trx is XmlNodeTrx) trx.setName(QNm("y")) else (trx as JsonNodeTrx).setNumberValue(9)
                } else if (trx is XmlNodeTrx) {
                    cursor.moveTo(keys.other)
                    trx.insertAttribute(QNm("k"), "v")
                } else {
                    cursor.moveTo(keys.other)
                    cursor.moveToFirstChild()
                    (trx as JsonNodeTrx).setNumberValue(7)
                }
            }
            assertEquals(2, headRevision(format))

            val accepted = update(client, port, format, keys.target, mode, read)
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(tokenOf(3), accepted.getHeader("ETag"), "REST-205: the update returns the head it published")
            assertInsertedAt(format, mode, keys)

            // The same request again, still with the first token: the accepted write is now a change
            // at exactly this insertion point, or removed the replaced node.
            val refused = update(client, port, format, keys.target, mode, read)
            assertRefused(refused, 412)
            assertEquals(tokenOf(3), refused.getHeader("ETag"), "REST-211: the current token")
            assertEquals(3, headRevision(format), "the refused update committed nothing")
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun starIsSatisfiedExactlyWhenTheInsertionPointExists(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "")
            val keys = keys(format)

            for (mode in listOf("asFirstChild", "asRightSibling")) {
                val absent = update(client, port, format, 4711L, mode, "*")
                assertRefused(absent, 412)
                assertEquals(tokenOf(1), absent.getHeader("ETag"))
                // REST-204: without a precondition the absent node keeps its 404.
                assertEquals(404, update(client, port, format, 4711L, mode, null).statusCode())
            }
            assertEquals(1, headRevision(format))

            val first = update(client, port, format, keys.target, "asFirstChild", "*")
            assertEquals(200, first.statusCode(), first.bodyAsString())
            val beside = update(client, port, format, keys.target, "asRightSibling", "*")
            assertEquals(200, beside.statusCode(), beside.bodyAsString())
            assertEquals(3, headRevision(format))
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun anUpdateEchoesASmallResourceAndReturnsOnlyTheTokenOfALargeOne(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = create(client, port, format, "")
            assertTrue(created.bodyAsString().orEmpty().isNotEmpty(), "a small resource is echoed back")
            val small = update(client, port, format, keys(format).target, "asFirstChild", null)
            assertEquals(200, small.statusCode(), small.bodyAsString())
            assertTrue(small.bodyAsString().orEmpty().contains("n"), "a small resource is echoed back: ${small.bodyAsString()}")
            assertEquals(tokenOf(2), small.getHeader("ETag"))

            val document = documentOf(format, LARGE)
            val large = client.put(port, HOST, "/$DB/large").putHeader("content-type", format.contentType)
                .sendBuffer(Buffer.buffer(document)).coAwait()
            assertEquals(201, large.statusCode(), large.bodyAsString())
            assertTrue(large.bodyAsString().orEmpty().isEmpty(), "a large resource is not echoed back")
            assertEquals(tokenOf(1, "large"), large.getHeader("ETag"), "REST-205: the token does not depend on the echo")

            val updated = client.post(port, HOST, "/$DB/large?nodeId=1&insert=asFirstChild")
                .putHeader("content-type", format.contentType).putHeader("If-Match", tokenOf(1, "large"))
                .sendBuffer(Buffer.buffer(format.payload)).coAwait()
            assertEquals(200, updated.statusCode(), updated.bodyAsString())
            assertTrue(updated.bodyAsString().orEmpty().isEmpty(), "a large resource is not echoed back")
            assertEquals(tokenOf(2, "large"), updated.getHeader("ETag"), "REST-205: the token does not depend on the echo")
        }
    }

    @ParameterizedTest(name = "{0}, max node key {2}")
    @MethodSource("echoBoundary")
    fun anUpdateIsEchoedUpToAMaxNodeKeyOf5000(format: Format, elements: Int, maxNodeKey: Long, echoed: Boolean) =
        runBlocking {
            OfflineRestServer.withHttp(directory) { client, port ->
                val created = client.put(port, HOST, "/$DB/edge").putHeader("content-type", format.contentType)
                    .sendBuffer(Buffer.buffer(documentOf(format, elements))).coAwait()
                assertEquals(201, created.statusCode(), created.bodyAsString())

                val updated = client.post(port, HOST, "/$DB/edge?nodeId=1&insert=asFirstChild")
                    .putHeader("content-type", format.contentType).sendBuffer(Buffer.buffer(format.payload)).coAwait()
                assertEquals(200, updated.statusCode(), updated.bodyAsString())
                val stored = open(format).use { db ->
                    db.beginResourceSession("edge").use { session ->
                        session.beginNodeReadOnlyTrx().use { rtx -> (rtx as NodeReadOnlyTrx).maxNodeKey }
                    }
                }
                assertEquals(maxNodeKey, stored, "the fixture's premise")
                assertEquals(echoed, updated.bodyAsString().orEmpty().isNotEmpty())
                assertEquals(tokenOf(2, "edge"), updated.getHeader("ETag"), "REST-205: the token does not depend on the echo")
            }
        }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun aTokenOfAReplacedResourceIsRefusedAsAnotherIncarnation(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val first = create(client, port, format, "").getHeader("ETag")
            val replacement = client.put(port, HOST, "/$DB/$RESOURCE").putHeader("content-type", format.contentType)
                .sendBuffer(Buffer.buffer(format.document)).coAwait()
            assertEquals(200, replacement.statusCode(), replacement.bodyAsString())
            val second = replacement.getHeader("ETag")
            assertEquals(tokenOf(1), second, "REST-205: a replacement returns the head it published")
            // The replacement restarts the revision numbers: only the incarnation id tells the tokens apart.
            assertNotEquals(first, second)
            assertEquals(first!!.substringAfter('.'), second!!.substringAfter('.'))

            val target = keys(format).target
            val stale = update(client, port, format, target, "asFirstChild", first)
            assertRefused(stale, 412)
            assertTrue(
                stale.bodyAsJsonObject()!!.getString("message").contains("incarnation"),
                "REST-211: a mismatched incarnation id is named: ${stale.bodyAsString()}"
            )
            assertEquals(second, stale.getHeader("ETag"))
            assertEquals(1, headRevision(format))

            val retry = update(client, port, format, target, "asFirstChild", second)
            assertEquals(200, retry.statusCode(), retry.bodyAsString())
            assertEquals(tokenOf(2), retry.getHeader("ETag"))
        }
    }

    @ParameterizedTest(name = "{0} with {1}")
    @MethodSource("queryRoutes")
    fun aPreconditionOnTheDatabaseWideQueryRouteIsRefusedWith400BeforeAnyEffect(route: String, header: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, Format.JSON, "")
            val append = "append json 4 into jn:doc('$DB','$RESOURCE')"

            val refused = query(client, port, route, append, header, tokenOf(1))
            assertEquals(400, refused.statusCode(), refused.bodyAsString())
            val error = refused.bodyAsJsonObject()!!
            assertEquals(400, error.getInteger("statusCode"))
            assertTrue(error.getString("message").contains("If-Match"), refused.bodyAsString())
            assertNull(refused.getHeader("ETag"))
            assertEquals(1, headRevision(Format.JSON), "the refused query committed nothing")

            // Control: the same query without a precondition runs, and its response carries no ETag.
            val accepted = query(client, port, route, append, null, null)
            assertEquals(200, accepted.statusCode(), accepted.bodyAsString())
            assertNull(accepted.getHeader("ETag"), "REST-205: a query result carries no ETag")
            assertEquals(2, headRevision(Format.JSON))
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun deletingAResourceOrADatabaseReturnsNoETag(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "")
            val resource = client.delete(port, HOST, "/$DB/$RESOURCE").putHeader("accept", format.contentType).send().coAwait()
            assertEquals(204, resource.statusCode(), resource.bodyAsString())
            assertNull(resource.getHeader("ETag"), "REST-205: no surviving head to name")

            create(client, port, format, "")
            val database = client.delete(port, HOST, "/$DB").putHeader("accept", format.contentType).send().coAwait()
            assertEquals(204, database.statusCode(), database.bodyAsString())
            assertNull(database.getHeader("ETag"), "REST-205: no surviving head to name")
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    fun aWholeResourceDeleteEvaluatesTheTokenAgainstTheWholeResource(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val read = create(client, port, format, "?hashType=$hash").getHeader("ETag")
            assertEquals(tokenOf(1), read, "REST-205: a create returns the head it published")
            val keys = keys(format)

            // REST-212: a delete with no nodeId addresses no single node, so any revision committed
            // after the token's refuses it, wherever in the resource it landed.
            foreign(format) { trx ->
                val cursor = trx as NodeCursor
                cursor.moveTo(keys.inside)
                if (trx is XmlNodeTrx) trx.setName(QNm("y")) else (trx as JsonNodeTrx).setNumberValue(9)
            }
            assertEquals(2, headRevision(format))

            val stale = client.delete(port, HOST, "/$DB/$RESOURCE").putHeader("If-Match", read).send().coAwait()
            assertRefused(stale, 412)
            assertEquals(tokenOf(2), stale.getHeader("ETag"), "REST-211: the current token")
            assertTrue(exists(format, RESOURCE), "the refused delete removed nothing")
            assertEquals(2, headRevision(format), "the refused delete committed nothing")

            val accepted =
                client.delete(port, HOST, "/$DB/$RESOURCE").putHeader("If-Match", tokenOf(2)).send().coAwait()
            assertEquals(204, accepted.statusCode(), accepted.bodyAsString())
            assertNull(accepted.getHeader("ETag"), "REST-205: a resource delete publishes no surviving head")
            assertFalse(exists(format, RESOURCE))
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    fun aRefusedWholeResourceDeleteDoesNotBreakTheNextOne(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "?hashType=$hash")
            // An open handle keeps the engine's state of the refused request alive across requests,
            // as a second concurrent request would.
            open(format).use {
                val stale =
                    client.delete(port, HOST, "/$DB/$RESOURCE").putHeader("If-Match", tokenOf(2)).send().coAwait()
                assertRefused(stale, 412)
                assertTrue(exists(format, RESOURCE), "the refused delete removed nothing")

                val accepted =
                    client.delete(port, HOST, "/$DB/$RESOURCE").putHeader("If-Match", tokenOf(1)).send().coAwait()
                assertEquals(204, accepted.statusCode(), accepted.bodyAsString())
            }
            assertFalse(exists(format, RESOURCE))
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    fun aDeleteThatRemovesAStrictResourceWithoutAPreconditionIs428(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "?hashType=$hash")
            createStrictResource(format, hash)

            val resource = client.delete(port, HOST, "/$DB/$STRICT").send().coAwait()
            assertRefused(resource, 428)
            assertEquals(tokenOf(1, STRICT), resource.getHeader("ETag"), "REST-211: the token to send")
            assertTrue(exists(format, STRICT), "the refused delete removed nothing")

            // Neither a database delete nor the server-wide delete names a resource a token could be
            // about, so both are refused before anything is removed.
            for (path in listOf("/$DB", "/")) {
                val database = client.delete(port, HOST, path).send().coAwait()
                assertRefused(database, 428)
                assertNull(database.getHeader("ETag"), "REST-211: no single surviving head to name")
                assertTrue(exists(format, STRICT), "DELETE $path removed nothing")
                assertTrue(exists(format, RESOURCE), "DELETE $path removed nothing")
            }

            val conditional =
                client.delete(port, HOST, "/$DB/$STRICT").putHeader("If-Match", tokenOf(1, STRICT)).send().coAwait()
            assertEquals(204, conditional.statusCode(), conditional.bodyAsString())
            assertFalse(exists(format, STRICT))
            // With the strict resource gone the database delete carries nothing it has to state.
            val database = client.delete(port, HOST, "/$DB").send().coAwait()
            assertEquals(204, database.statusCode(), database.bodyAsString())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["If-Match", "ETag"])
    fun aPreconditionOnADatabaseDeleteIsRefusedWith400BeforeAnyEffect(header: String) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, Format.JSON, "")
            val token = tokenOf(1)

            for (path in listOf("/$DB", "/")) {
                val refused = client.delete(port, HOST, path).putHeader(header, token).send().coAwait()
                assertEquals(400, refused.statusCode(), "DELETE $path: ${refused.bodyAsString()}")
                assertTrue(
                    refused.bodyAsJsonObject()!!.getString("message").contains("If-Match"), refused.bodyAsString()
                )
                assertNull(refused.getHeader("ETag"))
                assertTrue(exists(Format.JSON, RESOURCE), "DELETE $path removed nothing")
            }

            // Control: without the header the same request is the ordinary database delete.
            val accepted = client.delete(port, HOST, "/$DB").send().coAwait()
            assertEquals(204, accepted.statusCode(), accepted.bodyAsString())
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun aServerWideDeleteJudgesEveryDatabaseBeforeItRemovesTheFirst(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "")
            createIn(client, port, format, OTHER_DB)
            // The route judges and removes the databases in the order the storage root lists them,
            // so the strict resource goes into the one that order reaches last: a request judging
            // each database as it removes it would already have removed the one before it.
            val data = directory.resolve("sirix-data")
            val last = Files.list(data).use { entries -> entries.toList() }.last().fileName.toString()
            createStrictResource(format, hash = HashType.NONE, db = last)

            val refused = client.delete(port, HOST, "/").send().coAwait()
            assertRefused(refused, 428)
            assertTrue(Files.exists(data.resolve(DB)), "DELETE / removed $DB")
            assertTrue(Files.exists(data.resolve(OTHER_DB)), "DELETE / removed $OTHER_DB")
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    fun headRefusesARevisionOutsideTheHistoryAsGetDoes(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "?hashType=$hash")
            assertEquals(1, headRevision(format), "the fixture's premise")

            val served = head(client, port, format, "?revision=1")
            assertEquals(200, served.statusCode())
            assertEquals(tokenOf(1), served.getHeader("ETag"), "REST-205: the token of the revision served")

            for (revision in listOf("2", "0", "-1")) {
                val refused = head(client, port, format, "?revision=$revision")
                assertEquals(400, refused.statusCode(), "HEAD ?revision=$revision")
                assertNull(refused.getHeader("ETag"), "no token for a revision that was never served: $revision")
                // The oracle: GET validates the same parameter, and HEAD must agree with it.
                val get = client.get(port, HOST, "/$DB/$RESOURCE?revision=$revision")
                    .putHeader("accept", format.contentType).send().coAwait()
                assertEquals(400, get.statusCode(), "GET ?revision=$revision: ${get.bodyAsString()}")
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Format::class)
    fun aRevertEvaluatesTheTokenAndReturnsTheHeadItPublished(format: Format) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "")
            val updated = update(client, port, format, keys(format).target, "asFirstChild", null)
            assertEquals(200, updated.statusCode(), updated.bodyAsString())
            assertEquals(2, headRevision(format))

            val stale = revert(client, port, 1, tokenOf(1))
            assertRefused(stale, 412)
            assertEquals(tokenOf(2), stale.getHeader("ETag"), "REST-211: the current token")
            assertEquals(2, headRevision(format), "the refused revert committed nothing")

            val accepted = revert(client, port, 1, tokenOf(2))
            assertEquals(201, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(tokenOf(3), accepted.getHeader("ETag"), "REST-205: the head the revert published")
            assertEquals(3, headRevision(format))
        }
    }

    @ParameterizedTest(name = "{0}, hashes {1}")
    @MethodSource("formatsAndHashes")
    fun aRevertOfAStrictResourceNeedsATokenAndNotOnlyAnExpectedHead(format: Format, hash: HashType) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            create(client, port, format, "?hashType=$hash")
            createStrictResource(format, hash)

            // CONF-109: expectedHead states an expectation about the head, not the token the
            // resource requires, so it is no precondition and the revert is refused before it runs.
            val bare = revert(client, port, 1, null, STRICT, expectedHead = 1)
            assertRefused(bare, 428)
            assertEquals(tokenOf(1, STRICT), bare.getHeader("ETag"), "REST-211: the token to send")
            assertEquals(1, headRevision(format, STRICT), "the refused revert committed nothing")

            // A stale token is still a precondition, and still refused; expectedHead keeps its 409.
            assertRefused(revert(client, port, 1, tokenOf(1, STRICT), STRICT, expectedHead = 2), 409)
            assertEquals(1, headRevision(format, STRICT))

            val accepted = revert(client, port, 1, tokenOf(1, STRICT), STRICT, expectedHead = 1)
            assertEquals(201, accepted.statusCode(), accepted.bodyAsString())
            assertEquals(tokenOf(2, STRICT), accepted.getHeader("ETag"), "REST-205: the head the revert published")
            assertEquals(2, headRevision(format, STRICT))
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fixture and helpers.
    // ------------------------------------------------------------------------------------------

    private fun assertRefused(response: HttpResponse<Buffer>, status: Int) {
        assertEquals(status, response.statusCode(), response.bodyAsString())
        val body = response.bodyAsJsonObject()!!
        assertEquals(status, body.getInteger("statusCode"), "REST-209 error object")
        assertTrue(body.getString("message").isNotBlank())
    }

    /** The node the accepted request inserted is new and sits where the mode says, relative to the target. */
    private fun assertInsertedAt(format: Format, mode: String, keys: Keys) = open(format).use { db ->
        db.beginResourceSession(RESOURCE).use { session ->
            session.beginNodeReadOnlyTrx().use { rtx ->
                val cursor = rtx as NodeCursor
                when (mode) {
                    "asFirstChild" -> {
                        assertTrue(cursor.moveTo(keys.target))
                        assertTrue(cursor.moveToFirstChild())
                    }

                    "asLeftSibling" -> {
                        assertTrue(cursor.moveTo(keys.target))
                        assertTrue(cursor.moveToLeftSibling(), "the target has a new left sibling")
                    }

                    "asRightSibling" -> {
                        assertTrue(cursor.moveTo(keys.target))
                        assertTrue(cursor.moveToRightSibling())
                    }

                    else -> {
                        assertFalse(cursor.moveTo(keys.target), "the replaced node is gone")
                        assertTrue(cursor.moveTo(keys.other))
                        assertTrue(cursor.moveToLeftSibling(), "the replacement stands where the target stood")
                    }
                }
                assertTrue(cursor.nodeKey > keys.max, "node ${cursor.nodeKey} is new (the store ended at ${keys.max})")
            }
        }
    }

    /** A container with [elements] leaf children: an array of zeros, or `<r>` holding empty elements. */
    private fun documentOf(format: Format, elements: Int): String = if (format == Format.XML) {
        "<r>" + "<e/>".repeat(elements) + "</r>"
    } else {
        (1..elements).joinToString(",", "[", "]") { "0" }
    }

    private suspend fun create(client: WebClient, port: Int, format: Format, parameters: String): HttpResponse<Buffer> {
        val created = client.put(port, HOST, "/$DB/$RESOURCE$parameters").putHeader("content-type", format.contentType)
            .sendBuffer(Buffer.buffer(format.document)).coAwait()
        assertEquals(201, created.statusCode(), created.bodyAsString())
        return created
    }

    /** Creates [RESOURCE] of [db], so the storage root holds more than one database. */
    private suspend fun createIn(client: WebClient, port: Int, format: Format, db: String): HttpResponse<Buffer> {
        val created = client.put(port, HOST, "/$db/$RESOURCE").putHeader("content-type", format.contentType)
            .sendBuffer(Buffer.buffer(format.document)).coAwait()
        assertEquals(201, created.statusCode(), created.bodyAsString())
        return created
    }

    /** An update of [nodeId]; an empty [mode] leaves `insert` out, a `null` [precondition] sends none. */
    private suspend fun update(
        client: WebClient, port: Int, format: Format, nodeId: Long, mode: String, precondition: String?
    ): HttpResponse<Buffer> {
        val insert = if (mode.isEmpty()) "" else "&insert=$mode"
        val request = client.post(port, HOST, "/$DB/$RESOURCE?nodeId=$nodeId$insert")
            .putHeader("content-type", format.contentType)
        precondition?.let { request.putHeader("If-Match", it) }
        return request.sendBuffer(Buffer.buffer(format.payload)).coAwait()
    }

    private suspend fun query(
        client: WebClient, port: Int, route: String, query: String, header: String?, value: String?
    ): HttpResponse<Buffer> {
        val encoded = URLEncoder.encode(query, Charsets.UTF_8)
        val body = Buffer.buffer(JsonObject().put("query", query).encode())
        val request = when (route) {
            "resource-get" -> client.get(port, HOST, "/$DB/$RESOURCE?query=$encoded")
            "resource-post" -> client.post(port, HOST, "/$DB/$RESOURCE").putHeader("content-type", "text/plain")
            "global-get" -> client.get(port, HOST, "/?query=$encoded")
            "global-post" -> client.post(port, HOST, "/").putHeader("content-type", "application/json")
            else -> error(route)
        }
        request.putHeader("accept", "application/json")
        if (header != null) {
            request.putHeader(header, value)
        }
        return if (route.endsWith("post")) request.sendBuffer(body).coAwait() else request.send().coAwait()
    }

    private fun keys(format: Format): Keys = open(format).use { db ->
        db.beginResourceSession(RESOURCE).use { session ->
            session.beginNodeReadOnlyTrx().use { rtx ->
                val cursor = rtx as NodeCursor
                cursor.moveToDocumentRoot()
                assertTrue(cursor.moveToFirstChild())
                assertTrue(cursor.moveToFirstChild())
                val target = cursor.nodeKey
                assertTrue(cursor.moveToFirstChild())
                val inside = cursor.nodeKey
                assertTrue(cursor.moveTo(target))
                assertTrue(cursor.moveToRightSibling())
                Keys(target, inside, cursor.nodeKey, (rtx as NodeReadOnlyTrx).maxNodeKey)
            }
        }
    }

    private fun foreign(format: Format, mutation: (NodeTrx) -> Unit) {
        open(format).use { db ->
            db.beginResourceSession(RESOURCE).use { session ->
                session.beginNodeTrx().use { trx ->
                    mutation(trx)
                    trx.commit()
                }
            }
        }
    }

    private fun headRevision(format: Format, resource: String = RESOURCE): Int =
        open(format).use { db -> db.beginResourceSession(resource).use { it.mostRecentRevisionNumber } }

    /** The token of [revision] of [resource], built from the stored incarnation id. */
    private fun tokenOf(revision: Int, resource: String = RESOURCE): String {
        val incarnationId = ResourceConfiguration
            .deserialize(directory.resolve("sirix-data").resolve(DB).resolve("resources").resolve(resource)).incarnationId
        return "\"${ResourceConfiguration.formatIncarnationId(incarnationId)}.$revision\""
    }

    private suspend fun head(client: WebClient, port: Int, format: Format, parameters: String): HttpResponse<Buffer> =
        client.head(port, HOST, "/$DB/$RESOURCE$parameters").putHeader("accept", format.contentType).send().coAwait()

    /** A revert of the whole resource to [targetRevision]; a `null` [precondition] sends none. */
    private suspend fun revert(
        client: WebClient, port: Int, targetRevision: Int, precondition: String?,
        resource: String = RESOURCE, expectedHead: Int? = null
    ): HttpResponse<Buffer> {
        val request = client.post(port, HOST, "/$DB/$resource/revert").putHeader("content-type", "application/json")
        precondition?.let { request.putHeader("If-Match", it) }
        val body = JsonObject().put("targetRevision", targetRevision)
        expectedHead?.let { body.put("expectedHead", it) }
        return request.sendBuffer(Buffer.buffer(body.encode())).coAwait()
    }

    private fun exists(format: Format, resource: String): Boolean = open(format).use { it.existsResource(resource) }

    /** Commits one revision of [STRICT] in [db], whose settings require a precondition on every mutation. */
    private fun createStrictResource(format: Format, hash: HashType, db: String = DB) = open(format, db).use { db ->
        db.createResource(
            ResourceConfiguration.newBuilder(STRICT).hashType(hash).requirePreconditions(true).build()
        )
        db.beginResourceSession(STRICT).use { session ->
            session.beginNodeTrx().use { trx ->
                if (trx is XmlNodeTrx) {
                    trx.insertElementAsFirstChild(QNm("r"))
                } else {
                    (trx as JsonNodeTrx).insertSubtreeAsFirstChild(
                        JsonShredder.createStringReader("""[{"a":1}]"""),
                        JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.NO
                    )
                }
                trx.commit()
            }
        }
    }

    private fun open(format: Format, db: String = DB): Database<*> {
        val path = directory.resolve("sirix-data").resolve(db)
        return if (format == Format.XML) Databases.openXmlDatabase(path) else Databases.openJsonDatabase(path)
    }
}
