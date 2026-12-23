package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.NodeCursor
import io.sirix.api.NodeTrx
import io.sirix.api.json.JsonNodeTrx
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.rest.NoneAuth
import io.sirix.rest.coroutineHandler
import io.sirix.rest.crud.json.JsonHead
import io.sirix.rest.crud.json.JsonUpdate
import io.sirix.rest.crud.xml.XmlHead
import io.sirix.rest.crud.xml.XmlUpdate
import io.sirix.rest.routerFailureHandler
import io.sirix.service.json.shredder.JsonShredder
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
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
import org.junit.jupiter.params.provider.MethodSource
import java.nio.file.Path
import java.util.stream.Stream

/**
 * REST-204, REST-205, REST-211 and the document-root clause of REST-212: update and delete evaluate
 * `If-Match` as the conditional-write token `<incarnation-hex>.<revision>`, on JSON and XML, on a
 * resource with and without node hashes, with the same verdict. A stale token is refused with 412
 * and the current token, a malformed one with 400, and a missing one is accepted on a resource that
 * does not require preconditions (RequiredPreconditionHttpTest covers one that does); nothing is
 * committed by a refused request.
 *
 * The fixture is one revision. JSON: `[{"a":1},{"b":2}]` with the array at node 1, the first object
 * at 2, its member at 3, the second object at 4 and its member at 5. XML: `<r><a><x/></a><b/></r>`
 * with `r` at 1, `a` at 2, `x` at 3 and `b` at 4. Node 2 is the target, node 3 lies inside it and
 * node 4 outside.
 *
 * The handlers run behind the production [coroutineHandler] and [routerFailureHandler], so status,
 * headers and body are the ones a client sees. Only HTTP and the embedded Java API are used, so the
 * same file states the contract against a build that predates the token.
 */
@Tag("offline")
@Timeout(180)
class ConditionalWriteTokenTest {
    @TempDir
    lateinit var location: Path

    enum class Format { JSON, XML }

    companion object {
        private val TOKEN = Regex("^\"[0-9a-f]{16}\\.(0|[1-9][0-9]*)\"$")
        private const val TARGET = 2L

        /** A node key no node can carry: node keys start at the document root's 0. */
        private const val NO_NODE = -1L
        private const val INSIDE = 3L
        private const val OUTSIDE = 4L

        @JvmStatic
        fun resources(): Stream<Arguments> = Stream.of(
            Arguments.of(Format.JSON, HashType.NONE),
            Arguments.of(Format.JSON, HashType.ROLLING),
            Arguments.of(Format.XML, HashType.NONE),
            Arguments.of(Format.XML, HashType.ROLLING)
        )
    }

    // ------------------------------------------------------------------------------------------
    // The regression: a stale token on a resource without hashes used to be ignored.
    // ------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("resources")
    fun staleTokenOnUpdateIsRefusedWith412AndTheCurrentToken(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            // Built from the stored incarnation id, not read over HTTP: the refusal is asserted
            // whether or not the server issues the token.
            val read = tokenOf(1)
            changeInsideTheTarget(format)

            val stale = update(client, port, format, TARGET, "asFirstChild").putHeader("If-Match", read)
                .sendBuffer(payload(format)).coAwait()
            assertRefused(stale, 412)
            val current = stale.getHeader("ETag")
            assertEquals(tokenOf(2), current, "REST-211: the refusal carries the current token")
            assertNotEquals(read, current)
            assertEquals(2, headRevision(format), "the refused update committed nothing")

            val retry = update(client, port, format, TARGET, "asFirstChild").putHeader("If-Match", current)
                .sendBuffer(payload(format)).coAwait()
            assertEquals(200, retry.statusCode(), retry.bodyAsString())
            assertEquals(tokenOf(3), retry.getHeader("ETag"), "REST-205: the update returns the head it published")
            assertEquals(3, headRevision(format))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun staleTokenOnDeleteIsRefusedWith412AndTheCurrentToken(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            // Built from the stored incarnation id, not read over HTTP: the refusal is asserted
            // whether or not the server issues the token.
            val read = tokenOf(1)
            changeInsideTheTarget(format)

            val stale = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", read)
                .send().coAwait()
            assertRefused(stale, 412)
            assertEquals(tokenOf(2), stale.getHeader("ETag"))
            assertEquals(2, headRevision(format), "the refused delete committed nothing")
            assertTrue(exists(format, TARGET))

            val retry = client.delete(port, "localhost", "/db/res?nodeId=$TARGET")
                .putHeader("If-Match", stale.getHeader("ETag")).send().coAwait()
            assertEquals(204, retry.statusCode(), retry.bodyAsString())
            assertEquals(tokenOf(3), retry.getHeader("ETag"), "REST-205: the delete returns the head it published")
            assertFalse(exists(format, TARGET))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun aChangeOutsideTheTargetDoesNotInvalidateTheToken(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val read = token(client, port)
            changeOutsideTheTarget(format)
            assertEquals(2, headRevision(format))

            // Not database-wide compare-and-swap: the token is checked for the addressed target.
            val update = update(client, port, format, TARGET, "asFirstChild").putHeader("If-Match", read)
                .sendBuffer(payload(format)).coAwait()
            assertEquals(200, update.statusCode(), update.bodyAsString())
            assertEquals(tokenOf(3), update.getHeader("ETag"))

            // The update changed the target, so the delete with the first token is refused.
            val delete = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", read)
                .send().coAwait()
            assertRefused(delete, 412)
        }
    }

    // ------------------------------------------------------------------------------------------
    // Missing, malformed and foreign tokens.
    // ------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("resources")
    fun aMissingPreconditionIsAcceptedOnAResourceThatDoesNotRequireOne(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val update = update(client, port, format, TARGET, "asFirstChild").sendBuffer(payload(format)).coAwait()
            assertEquals(200, update.statusCode(), update.bodyAsString())
            val delete = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").send().coAwait()
            assertEquals(204, delete.statusCode(), delete.bodyAsString())
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun aMalformedTokenIs400AndNotAStaleOne(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val id = incarnationHex()
            val malformed = listOf(
                "-8243578621958", // the retired node-hash form: no separator
                "\"1234567890\"",
                "$id", // no separator, no revision
                "$id.", // no revision
                "${id.substring(1)}.1", // 15 digits
                "0$id.1", // 17 digits
                "${id.uppercase().replace(Regex("[0-9]"), "A")}.1", // not lowercase hexadecimal
                "$id.-1",
                "$id.1x",
                "$id.1.2",
                "$id.1 trailing",
                "\"$id.1",
                "",
                ","
            )
            for (value in malformed) {
                val update = update(client, port, format, TARGET, "asFirstChild").putHeader("If-Match", value)
                    .sendBuffer(payload(format)).coAwait()
                assertEquals(400, update.statusCode(), "update with If-Match '$value': ${update.bodyAsString()}")
                assertEquals(400, update.bodyAsJsonObject()!!.getInteger("statusCode"))
                assertTrue(update.bodyAsJsonObject()!!.getString("message").contains("If-Match"), value)
                assertNull(update.getHeader("ETag"), "a malformed request is not answered with a token: '$value'")
                val delete = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", value)
                    .send().coAwait()
                assertEquals(400, delete.statusCode(), "delete with If-Match '$value': ${delete.bodyAsString()}")
            }
            // A malformed member spoils a list even when another member is current.
            val list = client.delete(port, "localhost", "/db/res?nodeId=$TARGET")
                .putHeader("If-Match", "${tokenOf(1)}, 12345").send().coAwait()
            assertEquals(400, list.statusCode(), list.bodyAsString())
            assertEquals(1, headRevision(format), "nothing was committed")
            assertTrue(exists(format, TARGET))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun aTokenOfAnotherResourceOrRevisionIs412(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        createResource(format, hashType, name = "other", createDatabase = false)
        serve(format) { client, port ->
            // The other resource is at the same revision number; only its incarnation id differs.
            val foreign = client.head(port, "localhost", "/db/other").send().coAwait().getHeader("ETag")!!
            assertTrue(TOKEN.matches(foreign), foreign)
            assertNotEquals(tokenOf(1), foreign)
            val another = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", foreign)
                .send().coAwait()
            assertRefused(another, 412)
            assertTrue(
                another.bodyAsJsonObject()!!.getString("message").contains("incarnation"),
                "REST-211: a mismatched incarnation id is named: ${another.bodyAsString()}"
            )
            assertEquals(tokenOf(1), another.getHeader("ETag"))

            // A revision the resource has not reached is refused, not treated as current.
            val future = update(client, port, format, TARGET, "asFirstChild")
                .putHeader("If-Match", "\"${incarnationHex()}.2\"").sendBuffer(payload(format)).coAwait()
            assertRefused(future, 412)
            val huge = client.delete(port, "localhost", "/db/res?nodeId=$TARGET")
                .putHeader("If-Match", "\"${incarnationHex()}.99999999999999999999\"").send().coAwait()
            assertRefused(huge, 412)
            assertEquals(1, headRevision(format))
        }
    }

    // ------------------------------------------------------------------------------------------
    // Header forms.
    // ------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("resources")
    fun quotedBareListedAndLegacyFormsAreAccepted(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val quoted = tokenOf(1)
            val bare = quoted.removeSurrounding("\"")
            val bareUpdate = update(client, port, format, TARGET, "asFirstChild").putHeader("If-Match", bare)
                .sendBuffer(payload(format)).coAwait()
            assertEquals(200, bareUpdate.statusCode(), bareUpdate.bodyAsString())

            // A list succeeds when any member does: the stale first token, then the current one.
            val listed = update(client, port, format, TARGET, "asFirstChild")
                .putHeader("If-Match", "$quoted , ${tokenOf(2)}").sendBuffer(payload(format)).coAwait()
            assertEquals(200, listed.statusCode(), listed.bodyAsString())

            // The legacy request ETag header has the meaning of If-Match.
            val staleLegacy = update(client, port, format, TARGET, "asFirstChild").putHeader("ETag", quoted)
                .sendBuffer(payload(format)).coAwait()
            assertRefused(staleLegacy, 412)
            val legacy = update(client, port, format, TARGET, "asFirstChild").putHeader("ETag", tokenOf(3))
                .sendBuffer(payload(format)).coAwait()
            assertEquals(200, legacy.statusCode(), legacy.bodyAsString())
            assertEquals(4, headRevision(format))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun aWeakTagNeverMatchesAndAStarMatchesAnExistingTarget(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val weak = client.delete(port, "localhost", "/db/res?nodeId=$TARGET")
                .putHeader("If-Match", "W/${tokenOf(1)}").send().coAwait()
            assertRefused(weak, 412)
            assertTrue(exists(format, TARGET))

            val absent = client.delete(port, "localhost", "/db/res?nodeId=4711").putHeader("If-Match", "*")
                .send().coAwait()
            assertRefused(absent, 412)

            val star = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", "*")
                .send().coAwait()
            assertEquals(204, star.statusCode(), star.bodyAsString())
            assertFalse(exists(format, TARGET))
        }
    }

    @ParameterizedTest
    @MethodSource("resources")
    fun anAbsentNodeIs412WithATokenAnd404Without(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val read = token(client, port)
            foreign(format) { trx ->
                (trx as NodeCursor).moveTo(TARGET)
                remove(trx)
            }
            val conditional = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").putHeader("If-Match", read)
                .send().coAwait()
            assertRefused(conditional, 412)
            val conditionalUpdate = update(client, port, format, TARGET, "asRightSibling").putHeader("If-Match", read)
                .sendBuffer(payload(format)).coAwait()
            assertRefused(conditionalUpdate, 412)

            val unconditional = client.delete(port, "localhost", "/db/res?nodeId=$TARGET").send().coAwait()
            assertEquals(404, unconditional.statusCode(), unconditional.bodyAsString())
            val unconditionalUpdate = update(client, port, format, TARGET, "asRightSibling")
                .sendBuffer(payload(format)).coAwait()
            assertEquals(404, unconditionalUpdate.statusCode(), unconditionalUpdate.bodyAsString())
            assertEquals(2, headRevision(format))
        }
    }

    /**
     * REST-204 and REST-211: a `nodeId` that names no node addresses a target no revision holds, so
     * a request carrying a token is refused with 412 and the resource's current token, on delete
     * and on every insertion mode of the route, while an unconditional one keeps its 404. 400 is
     * reserved for a token outside the grammar, and the token here is well formed.
     */
    @ParameterizedTest
    @MethodSource("resources")
    fun aNodeIdThatNamesNoNodeIs412WithATokenAnd404Without(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val read = token(client, port)
            val conditionalDelete = client.delete(port, "localhost", "/db/res?nodeId=$NO_NODE")
                .putHeader("If-Match", read).send().coAwait()
            assertRefused(conditionalDelete, 412)
            // XML replaces the addressed node when no mode is given; JSON has no replace mode.
            val modes = listOf("asFirstChild", "asLeftSibling", "asRightSibling") +
                if (format == Format.XML) listOf("replace") else emptyList()
            for (mode in modes) {
                val conditionalUpdate = update(client, port, format, NO_NODE, mode)
                    .putHeader("If-Match", read).sendBuffer(payload(format)).coAwait()
                assertRefused(conditionalUpdate, 412)
            }

            val unconditionalDelete = client.delete(port, "localhost", "/db/res?nodeId=$NO_NODE").send().coAwait()
            assertEquals(404, unconditionalDelete.statusCode(), unconditionalDelete.bodyAsString())
            val unconditionalUpdate = update(client, port, format, NO_NODE, "asRightSibling")
                .sendBuffer(payload(format)).coAwait()
            assertEquals(404, unconditionalUpdate.statusCode(), unconditionalUpdate.bodyAsString())
            assertEquals(1, headRevision(format))
        }
    }

    // ------------------------------------------------------------------------------------------
    // REST-212: the document root and a request without a node are the whole resource.
    // ------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("resources")
    fun aRequestWithoutANodeTargetIsRefusedAfterAnyCommit(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        serve(format) { client, port ->
            val read = token(client, port)
            changeOutsideTheTarget(format)

            val stale = client.post(port, "localhost", "/db/res?insert=asFirstChild").putHeader("If-Match", read)
                .sendBuffer(payload(format)).coAwait()
            assertRefused(stale, 412)
            val staleRoot = update(client, port, format, 0, "asFirstChild").putHeader("If-Match", read)
                .sendBuffer(payload(format)).coAwait()
            assertRefused(staleRoot, 412)
            assertEquals(2, headRevision(format))

            val current = client.post(port, "localhost", "/db/res?insert=asFirstChild")
                .putHeader("If-Match", stale.getHeader("ETag")).sendBuffer(payload(format)).coAwait()
            assertEquals(200, current.statusCode(), current.bodyAsString())
        }
    }

    // ------------------------------------------------------------------------------------------
    // REST-205: the token HEAD returns.
    // ------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("resources")
    fun headReturnsTheTokenOfTheRevisionServed(format: Format, hashType: HashType) = runBlocking {
        createResource(format, hashType)
        changeOutsideTheTarget(format)
        serve(format) { client, port ->
            val head = client.head(port, "localhost", "/db/res").send().coAwait()
            assertEquals(200, head.statusCode())
            assertNull(head.body(), "HEAD returns no serialized body")
            assertEquals(tokenOf(2), head.getHeader("ETag"), "the default selection is the head")
            assertTrue(TOKEN.matches(head.getHeader("ETag")!!), head.getHeader("ETag"))

            val first = client.head(port, "localhost", "/db/res?revision=1").send().coAwait()
            assertEquals(tokenOf(1), first.getHeader("ETag"), "a selected revision is the one named in the token")
            val node = client.head(port, "localhost", "/db/res?nodeId=$TARGET").send().coAwait()
            assertEquals(tokenOf(2), node.getHeader("ETag"), "a node selects no other token")
            val missing = client.head(port, "localhost", "/db/res?nodeId=4711").send().coAwait()
            assertEquals(404, missing.statusCode())
        }
    }

    // ------------------------------------------------------------------------------------------
    // Fixture and helpers.
    // ------------------------------------------------------------------------------------------

    private fun assertRefused(response: HttpResponse<Buffer>, status: Int) {
        assertEquals(status, response.statusCode(), response.bodyAsString())
        assertEquals("application/json", response.getHeader("Content-Type"))
        val body = response.bodyAsJsonObject()!!
        assertEquals(status, body.getInteger("statusCode"), "REST-209 error object")
        assertTrue(body.getString("message").isNotBlank())
        val entityTag = response.getHeader("ETag")
        assertTrue(entityTag != null && TOKEN.matches(entityTag), "REST-211: the current token, was $entityTag")
    }

    private suspend fun token(client: WebClient, port: Int): String {
        val entityTag = client.head(port, "localhost", "/db/res").send().coAwait().getHeader("ETag")
        assertTrue(entityTag != null && TOKEN.matches(entityTag), "HEAD returns the token, was $entityTag")
        return entityTag!!
    }

    private fun update(client: WebClient, port: Int, format: Format, nodeId: Long, mode: String) =
        client.post(port, "localhost", "/db/res?nodeId=$nodeId&insert=$mode")
            .putHeader("Content-Type", if (format == Format.XML) "application/xml" else "application/json")

    private fun payload(format: Format): Buffer = Buffer.buffer(if (format == Format.XML) "<n/>" else "{\"n\":0}")

    /** The token the resource `res` has at [revision], built from the embedded API. */
    private fun tokenOf(revision: Int): String = "\"${incarnationHex()}.$revision\""

    private fun incarnationHex(): String = ResourceConfiguration.formatIncarnationId(
        ResourceConfiguration.deserialize(location.resolve("db").resolve("resources").resolve("res")).incarnationId
    )

    private fun headRevision(format: Format): Int =
        openDatabase(format).use { db -> db.beginResourceSession("res").use { it.mostRecentRevisionNumber } }

    private fun exists(format: Format, nodeKey: Long): Boolean = openDatabase(format).use { db ->
        db.beginResourceSession("res").use { session ->
            session.beginNodeReadOnlyTrx().use { rtx -> (rtx as NodeCursor).moveTo(nodeKey) }
        }
    }

    /** A commit by another writer that changes a record inside the target's subtree. */
    private fun changeInsideTheTarget(format: Format) = foreign(format) { trx ->
        (trx as NodeCursor).moveTo(INSIDE)
        if (format == Format.XML) (trx as XmlNodeTrx).setName(QNm("y")) else (trx as JsonNodeTrx).setNumberValue(9)
    }

    /** A commit by another writer that changes only a record outside the target's subtree. */
    private fun changeOutsideTheTarget(format: Format) = foreign(format) { trx ->
        if (format == Format.XML) {
            (trx as NodeCursor).moveTo(OUTSIDE)
            (trx as XmlNodeTrx).insertAttribute(QNm("k"), "v")
        } else {
            (trx as NodeCursor).moveTo(OUTSIDE + 1)
            (trx as JsonNodeTrx).setNumberValue(7)
        }
    }

    private fun remove(trx: NodeTrx) {
        if (trx is XmlNodeTrx) trx.remove() else (trx as JsonNodeTrx).remove()
    }

    private fun foreign(format: Format, mutation: (NodeTrx) -> Unit) {
        openDatabase(format).use { db ->
            db.beginResourceSession("res").use { session ->
                session.beginNodeTrx().use { trx ->
                    mutation(trx)
                    trx.commit()
                }
            }
        }
    }

    private fun createResource(
        format: Format,
        hashType: HashType,
        name: String = "res",
        createDatabase: Boolean = true
    ) {
        if (createDatabase) {
            val config = DatabaseConfiguration(location.resolve("db"))
            if (format == Format.XML) Databases.createXmlDatabase(config) else Databases.createJsonDatabase(config)
        }
        openDatabase(format).use { db ->
            db.createResource(ResourceConfiguration.newBuilder(name).hashType(hashType).build())
            db.beginResourceSession(name).use { session ->
                session.beginNodeTrx().use { trx ->
                    val cursor = trx as NodeCursor
                    if (format == Format.XML) {
                        val xtx = trx as XmlNodeTrx
                        xtx.insertElementAsFirstChild(QNm("r"))
                        assertEquals(1L, cursor.nodeKey)
                        xtx.insertElementAsFirstChild(QNm("a"))
                        assertEquals(TARGET, cursor.nodeKey)
                        xtx.insertElementAsFirstChild(QNm("x"))
                        assertEquals(INSIDE, cursor.nodeKey)
                        cursor.moveTo(TARGET)
                        xtx.insertElementAsRightSibling(QNm("b"))
                        assertEquals(OUTSIDE, cursor.nodeKey)
                    } else {
                        (trx as JsonNodeTrx).insertSubtreeAsFirstChild(
                            JsonShredder.createStringReader("""[{"a":1},{"b":2}]"""),
                            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.NO
                        )
                        cursor.moveToDocumentRoot()
                        cursor.moveToFirstChild()
                        assertEquals(1L, cursor.nodeKey)
                        cursor.moveToFirstChild()
                        assertEquals(TARGET, cursor.nodeKey)
                        cursor.moveToFirstChild()
                        assertEquals(INSIDE, cursor.nodeKey)
                        cursor.moveTo(TARGET)
                        cursor.moveToRightSibling()
                        assertEquals(OUTSIDE, cursor.nodeKey)
                    }
                    trx.commit()
                }
            }
        }
    }

    private fun openDatabase(format: Format): Database<*> =
        if (format == Format.XML) Databases.openXmlDatabase(location.resolve("db"))
        else Databases.openJsonDatabase(location.resolve("db"))

    private suspend fun serve(format: Format, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        val client = WebClient.create(vertx)
        try {
            val user = NoneAuth.createUser()
            val scope = CoroutineScope(vertx.dispatcher())
            val router = Router.router(vertx)
            router.head("/:database/:resource")
                .coroutineHandler(scope) {
                    if (format == Format.JSON) JsonHead(location).handle(it) else XmlHead(location).handle(it)
                }
            router.delete("/:database/:resource")
                .handler { ctx -> ctx.put("user", user); ctx.next() }
                .coroutineHandler(scope) { DeleteHandler(location, NoneAuth).handle(it) }
            router.post("/:database/:resource")
                .handler(BodyHandler.create())
                .handler { ctx -> ctx.put("user", user); ctx.next() }
                .coroutineHandler(scope) {
                    if (format == Format.JSON) JsonUpdate(location).handle(it) else XmlUpdate(location).handle(it)
                }
            router.route().failureHandler(routerFailureHandler())
            val server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            try {
                block(client, server.actualPort())
            } finally {
                server.close().coAwait()
            }
        } finally {
            client.close()
            vertx.close().coAwait()
        }
    }
}
