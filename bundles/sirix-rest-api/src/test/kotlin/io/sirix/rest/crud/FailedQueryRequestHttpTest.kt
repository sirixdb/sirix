package io.sirix.rest.crud

import io.brackit.query.QueryContext
import io.brackit.query.atomic.Int32
import io.brackit.query.atomic.QNm
import io.brackit.query.function.AbstractFunction
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.Namespaces
import io.brackit.query.module.StaticContext
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.access.trx.node.xml.XmlIndexController
import io.sirix.index.IndexType
import io.sirix.io.fault.ForceFaults
import io.sirix.rest.OfflineIdentityProvider
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.net.InetAddress
import java.net.Socket
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

/**
 * REST-230 over live requests: a query request that ends with an error saves nothing it has not
 * committed itself, whoever opened the writer and wherever the request fails.
 *
 * The oracle is what a later reader of the files sees of every resource: its revisions, its content and
 * its index definitions.
 */
@Tag("offline")
@Isolated
@Verifies("REST-230")
class FailedQueryRequestHttpTest {

    @TempDir
    lateinit var directory: Path

    private val storage: Path get() = directory.resolve("sirix-data")

    /** What a resource holds: the number of its revisions, its content, the definitions of its indexes. */
    private data class Saved(val revisions: Int, val content: String, val indexes: List<String>)

    private inner class Server(val client: WebClient, val port: Int, val identity: OfflineIdentityProvider) {
        val administrator = identity.accessToken(OfflineIdentityProvider.ALL_ROLES)

        suspend fun send(method: HttpMethod, uri: String, body: String = "", type: String? = null, accept: String? = null,
                         token: String = administrator, match: String? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer $token")
            if (type != null) request.putHeader("Content-Type", type)
            if (accept != null) request.putHeader("Accept", accept)
            if (match != null) request.putHeader("If-Match", match)
            return if (body.isEmpty()) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun query(query: String, route: Route = Route.POST_ALL, roles: String? = null, match: String? = null): HttpResponse<Buffer> {
            val token = if (roles == null) administrator else identity.accessToken(roles)
            return if (route.method == HttpMethod.GET) {
                send(route.method, "${route.uri}?query=${URLEncoder.encode(query, Charsets.UTF_8)}", accept = route.accept, token = token, match = match)
            } else {
                send(route.method, route.uri, JsonObject().put("query", query).encode(), accept = route.accept, token = token, match = match)
            }
        }

        /** The resources every case starts from, each with one revision. */
        suspend fun restore() {
            Files.createDirectories(storage)
            for (database in listOf("j", "k", "x", "y")) assertTrue(send(HttpMethod.DELETE, "/$database").statusCode() in listOf(204, 404))
            for (database in listOf("j", "k")) put("/$database/r", "application/json", """[{"a":1,"g":"x"},{"a":2,"g":"y"}]""")
            for (database in listOf("x", "y")) put("/$database/r", "application/xml", "<a><b>1</b><c>2</c></a>")
        }

        suspend fun put(uri: String, type: String, document: String) {
            val answer = send(HttpMethod.PUT, uri, document, type)
            assertTrue(answer.statusCode() in 200..201, "$uri: ${answer.bodyAsString()}")
        }

        suspend fun saved(): Map<String, Saved> = (JSON + XML).filter { Files.exists(storage.resolve(it)) }.associateWith { database ->
            val xml = database in XML
            val history = send(HttpMethod.GET, "/$database/r/history").bodyAsJsonObject()!!.getJsonArray("history")
            val type = if (xml) "application/xml" else "application/json"
            val content = send(HttpMethod.GET, "/$database/r", accept = type).bodyAsString()!!
            Saved(history.size(), content, indexes(database, xml))
        }

        /** Refused or failed as [status], with nothing saved and every resource free for the next writer. */
        suspend fun savesNothing(status: Int, query: String, route: Route = Route.POST_ALL, roles: String? = null, match: String? = null): Executable {
            val before = saved()
            val answer = query(query, route, roles, match)
            val after = saved()
            val followUp = query("insert json 7 into jn:doc('j','r')").statusCode()
            restore()
            val case = "$route ${roles ?: ""} $query: ${answer.bodyAsString()}"
            return Executable { assertEquals(Triple(status, before, 200), Triple(answer.statusCode(), after, followUp), case) }
        }
    }

    private enum class Route(val method: HttpMethod, val uri: String, val accept: String?) {
        POST_ALL(HttpMethod.POST, "/", null),
        POST_ALL_XML(HttpMethod.POST, "/", "application/xml"),
        POST_JSON_RESOURCE(HttpMethod.POST, "/j/r", null),
        POST_XML_RESOURCE(HttpMethod.POST, "/x/r", "application/xml"),
        GET_ALL(HttpMethod.GET, "/", null),
        GET_ALL_XML(HttpMethod.GET, "/", "application/xml"),
        GET_JSON_RESOURCE(HttpMethod.GET, "/j/r", null),
        GET_XML_RESOURCE(HttpMethod.GET, "/x/r", "application/xml")
    }

    /** A resource that refuses a change without a precondition; no route of the server creates one. */
    private fun createStrict() {
        val path = storage.resolve("strict")
        Databases.createJsonDatabase(DatabaseConfiguration(path))
        Databases.openJsonDatabase(path).use { database ->
            database.createResource(ResourceConfiguration.newBuilder("r").requirePreconditions(true).build())
            database.beginResourceSession("r").use { session ->
                session.beginNodeTrx().use { it.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]")) }
            }
        }
    }

    private fun indexes(database: String, xml: Boolean): List<String> = storage.resolve(database).let { path ->
        if (xml) {
            Databases.openXmlDatabase(path).use { opened ->
                opened.beginResourceSession("r").use { session ->
                    session.getRtxIndexController<XmlIndexController>(session.mostRecentRevisionNumber).indexes.indexDefs.map { it.toString() }.sorted()
                }
            }
        } else {
            Databases.openJsonDatabase(path).use { opened ->
                opened.beginResourceSession("r").use { session ->
                    session.getRtxIndexController<JsonIndexController>(session.mostRecentRevisionNumber).indexes.indexDefs.map { it.toString() }.sorted()
                }
            }
        }
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        Functions.predefine(Pause)
        OfflineIdentityProvider.running { identity ->
            OfflineRestServer.withHttp(directory, identity.configuration()) { client, port ->
                Server(client, port, identity).apply { restore() }.block()
            }
        }
    }

    @Test
    fun aWriterThatAFunctionLeftOpenSavesNothingOnAnyRoute() = live {
        assertAll(Route.entries.map { route -> savesNothing(400, opened(NAME_INDEX, CHANGE_J, OUT_OF_RANGE_K), route) })
    }

    @Test
    fun whicheverFunctionLeftTheWriterOpen() = live {
        assertAll(OPENERS.map { opener -> savesNothing(400, opened(opener, CHANGE_J, OUT_OF_RANGE_K)) })
    }

    /** Every way the later step can fail or be refused; the same request without it is saved. */
    @Test
    fun howeverTheRequestFails() = live {
        val failures = listOf(
            savesNothing(400, opened(NAME_INDEX, CHANGE_J, "insert json 9 into jn:doc('j','r') at position 99")),
            savesNothing(400, opened(NAME_INDEX, CHANGE_J, OUT_OF_RANGE_K)),
            savesNothing(400, opened(NAME_INDEX, CHANGE_J, *CONFLICT_Y)),
            savesNothing(400, opened(NAME_INDEX, CHANGE_J, CHANGE_K, *CONFLICT_Y)),
            savesNothing(403, opened(NAME_INDEX, CHANGE_J, CHANGE_K), roles = "view,j-modify")
        )
        val token = send(HttpMethod.GET, "/j/r").getHeader("ETag")
        assertAll(failures + savesNothing(409, opened(NAME_INDEX, CHANGE_J, CHANGE_K), Route.POST_JSON_RESOURCE, match = token))
    }

    @Test
    fun aRefusalForAMissingPrecondition() = live {
        createStrict()
        savesNothing(428, opened(NAME_INDEX, CHANGE_J, "delete json jn:doc('strict','r')[0]")).execute()
    }

    /** The evaluated change is pending until the whole request succeeds, and applied like any other. */
    @Test
    fun aChangeOfAnEvaluatedQuery() = live {
        fun evaluated(text: String) = "bit:eval(\"${text.replace("\"", "\"\"")}\")"
        assertAll(
            savesNothing(400, "let \$i := $NAME_INDEX let \$e := ${evaluated("($CHANGE_J, $OUT_OF_RANGE_K)")} return 1"),
            savesNothing(400, "let \$i := ${evaluated(NAME_INDEX)} return ($CHANGE_J, $OUT_OF_RANGE_K)"),
            savesNothing(400, "let \$i := $NAME_INDEX let \$e := ${evaluated(CHANGE_J)} return 1 idiv 0")
        )
    }

    /** XML writers were discarded before REST-230 too: this is the same rule, not a second repair. */
    @Test
    fun aWriterOfAnXmlResource() = live {
        val conflict = CONFLICT_Y.joinToString()
        assertAll(
            listOf(Route.POST_ALL, Route.POST_ALL_XML, Route.POST_XML_RESOURCE, Route.GET_XML_RESOURCE).map { route ->
                savesNothing(400, "let \$i := $XML_NAME_INDEX return ($CHANGE_X, $conflict)", route)
            } + savesNothing(400, "let \$i := $XML_NAME_INDEX return ($CHANGE_X, $CHANGE_J, $OUT_OF_RANGE_K)")
                + savesNothing(400, "let \$i := $XML_NAME_INDEX let \$j := $NAME_INDEX return ($CHANGE_X, $CHANGE_J, $OUT_OF_RANGE_K)")
        )
    }

    @Test
    fun anExpiredWaitForAnotherWriter() = live {
        val before = saved()
        val answer = Databases.openJsonDatabase(storage.resolve("k")).use { database ->
            database.beginResourceSession("r").use { session ->
                session.beginNodeTrx().use { query(opened(NAME_INDEX, CHANGE_J, CHANGE_K)) }
            }
        }
        assertEquals(500, answer.statusCode(), answer.bodyAsString())
        assertEquals(before, saved())
    }

    /**
     * The first resource's commit fails at a durability barrier. The request is over then: the changes of
     * the second resource are not committed when the stores close.
     */
    @Test
    fun aFailedCommitDoesNotCommitTheOtherResources() {
        ForceFaults.install(directory.toRealPath()).use { faults ->
            live {
                faults.arm(1, ForceFaults.Loss.LOST)
                val before = saved().getValue("k")
                val answer = query("($CHANGE_J, $CHANGE_K)")
                assertTrue(faults.fired())
                faults.arm(0, ForceFaults.Loss.KEPT)
                assertEquals(500, answer.statusCode(), answer.bodyAsString())
                val failure = answer.bodyAsJsonObject()!!
                assertEquals("unknown", failure.getString("commitOutcome"), failure.encode())
                assertEquals("j", failure.getString("database"))
                assertEquals(before, saved().getValue("k"))
                assertEquals(200, query(CHANGE_K).statusCode())
            }
        }
    }

    /** The evaluation goes on without its client and decides alone: a failure saves nothing. */
    @Test
    fun aFailureAfterTheClientWentAway() = live {
        val before = saved().getValue("j")
        abandoned("let \$i := $NAME_INDEX let \$t := fqr:pause() return ($CHANGE_J, $OUT_OF_RANGE_K)")
        // Admitted only once the abandoned request has given up its writer on the resource.
        assertEquals(200, query("insert json 7 into jn:doc('j','r')").statusCode())
        assertEquals(before.copy(revisions = 2, content = before.content.removeSuffix("]") + ",7]"), saved().getValue("j"))
    }

    @Test
    fun aSuccessAfterTheClientWentAway() = live {
        val before = saved().getValue("j")
        abandoned("let \$t := fqr:pause() return ($CHANGE_J)")
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
        while (saved().getValue("j").revisions == 1 && System.nanoTime() < deadline) Thread.sleep(20)
        assertEquals(before.copy(revisions = 2, content = before.content.replaceFirst("\"a\":1", "\"a\":9")), saved().getValue("j"))
    }

    /** Sends a query that calls `fqr:pause()` and closes the connection while it is evaluated. */
    private fun Server.abandoned(query: String) {
        Pause.reached.drainPermits()
        Pause.proceed.drainPermits()
        val body = JsonObject().put("query", query).encode()
        Socket(InetAddress.getLoopbackAddress(), port).use { socket ->
            socket.getOutputStream().write(
                ("POST / HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer $administrator\r\n" +
                    "Content-Length: ${body.length}\r\n\r\n$body").toByteArray()
            )
            assertTrue(Pause.reached.tryAcquire(20, TimeUnit.SECONDS), "the query never reached its pause")
        }
        Pause.proceed.release()
    }

    /**
     * TXN-406: a store into a database that exists leaves nothing when its content is malformed, for a
     * caller too who may create and not delete. The same call with correct content works afterwards.
     */
    @Test
    fun aFailedStoreLeavesNothing() = live {
        fun listed() = (JSON + XML).filter { Files.exists(storage.resolve(it)) }.associateWith { database ->
            Files.list(storage.resolve(database).resolve("resources")).use { entries -> entries.map { it.fileName.toString() }.sorted().toList() }
        }
        val calls = listOf(
            Triple("jn:store('j','new',CONTENT)", "'[1'", "'[1]'"),
            Triple("jn:store('j',(),('[1]',CONTENT))", "'[1'", "'[1]'"),
            Triple("jn:load('j','new',CONTENT)", "'[1'", "'[1]'"),
            Triple("xn:store('x','new',CONTENT)", "document{<a/>,<b/>}", "<a/>"),
            Triple("xn:load('x','new',CONTENT)", "'<a>'", "'<a/>'"),
            Triple("xn:load('x',(),('<a/>',CONTENT))", "'<a>'", "'<a/>'")
        )
        for ((call, malformed, correct) in calls) for (roles in listOf(null, "view,create")) {
            val before = listed() to saved()
            val failed = query("let \$s := ${call.replace("CONTENT", malformed)} return 1", roles = roles)
            assertEquals(400, failed.statusCode(), "$call: ${failed.bodyAsString()}")
            assertFalse(failed.bodyAsJsonObject()!!.containsKey("commitOutcome"), failed.bodyAsString())
            assertFalse("\$create-" in failed.bodyAsString()!!, failed.bodyAsString())
            assertEquals(before, listed() to saved(), call)
            val stored = query("let \$s := ${call.replace("CONTENT", correct)} return 1", roles = roles)
            assertEquals(200, stored.statusCode(), "$call: ${stored.bodyAsString()}")
            assertTrue(listed().values.sumOf { it.size } > before.first.values.sumOf { it.size }, call)
            restore()
        }
    }

    /** The disk fails while the content is committed: that is not an unknown outcome, because it is removed. */
    @Test
    fun aStoreThatCannotBeMadeDurableLeavesNothing() {
        ForceFaults.install(directory.toRealPath()).use { faults ->
            live {
                var barrier = 0
                var refused = 0
                var last: Boolean
                do {
                    val before = saved()
                    faults.arm(++barrier, ForceFaults.Loss.LOST)
                    val answer = query("let \$s := jn:store('j','new','[1]') return 1")
                    val reached = faults.fired()
                    val failed = answer.statusCode() >= 400
                    // The close of a writer forces once more what its commit has made durable already.
                    assertTrue(failed || !reached || barrier in faults.closeBarriers(), "barrier $barrier of ${faults.trace()}")
                    faults.arm(0, ForceFaults.Loss.KEPT)
                    assertEquals(before, saved())
                    last = !reached
                    val there = query("jn:doc('j','new')").bodyAsString()!!
                    if (failed) {
                        refused++
                        assertTrue(reached, answer.bodyAsString())
                        assertFalse(answer.bodyAsJsonObject()!!.containsKey("commitOutcome"), "barrier $barrier: ${answer.bodyAsString()}")
                        assertFalse("[1]" in there, "barrier $barrier: $there")
                    } else {
                        assertEquals(200, answer.statusCode(), answer.bodyAsString())
                        assertTrue("[1]" in there, there)
                        restore()
                    }
                } while (!last)
                assertTrue(refused > 1)
            }
        }
    }

    /** What a function committed by itself stays; what the request has not committed does not. */
    @Test
    fun whatAFunctionCommittedStays() = live {
        val before = saved()
        val query = "let \$i := $NAME_INDEX let \$c := sdb:commit(jn:doc('j','r')) let \$k := ${NAME_INDEX.replace("'j'", "'k'")} " +
            "return ($CHANGE_J, $CHANGE_K, $OUT_OF_RANGE_K)"
        assertEquals(400, query(query).statusCode())
        val after = saved()
        assertEquals(before - "j", after - "j")
        val committed = after.getValue("j")
        assertEquals(2 to before.getValue("j").content, committed.revisions to committed.content)
        assertEquals(1, committed.indexes.count { IndexType.NAME.name in it }, committed.indexes.toString())
    }

    /** The control: without the failing step, what the same requests change is saved. */
    @Test
    fun aRequestThatSucceedsIsSaved() = live {
        for (route in Route.entries) for (opener in OPENERS) {
            val before = saved()
            val answer = query(opened(opener, CHANGE_J, CHANGE_K, CHANGE_X), route)
            assertEquals(200, answer.statusCode(), "$route $opener: ${answer.bodyAsString()}")
            val after = saved()
            for (database in listOf("j", "k")) {
                assertEquals(before.getValue(database).content.replaceFirst("\"a\":1", "\"a\":9"), after.getValue(database).content, "$route $opener")
            }
            assertTrue("<n" in after.getValue("x").content, after.getValue("x").content)
            assertEquals(2, after.getValue("k").revisions)
            assertEquals(2, after.getValue("x").revisions)
            assertTrue(after.getValue("j").indexes.size > before.getValue("j").indexes.size, "$route $opener")
            restore()
        }
    }

    /** Lets the test act while a request is being evaluated. */
    private object Pause : AbstractFunction(QNm(NAMESPACE, "fqr", "pause"), Signature(SequenceType.ITEM_SEQUENCE), true) {
        val reached = Semaphore(0)
        val proceed = Semaphore(0)

        private fun readResolve(): Any = Pause

        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence {
            reached.release()
            check(proceed.tryAcquire(20, TimeUnit.SECONDS)) { "the test never released the query" }
            return Int32(1)
        }
    }

    private companion object {
        const val NAMESPACE = "https://sirix.io/test/failed-query-request"
        val JSON = listOf("j", "k", "strict")
        val XML = listOf("x", "y")

        const val NAME_INDEX = "jn:create-name-index(jn:doc('j','r'), 'a')"
        const val XML_NAME_INDEX = "xn:create-name-index(xn:doc('x','r'), xs:QName('b'))"
        val OPENERS = listOf(
            NAME_INDEX,
            "jn:create-cas-index(jn:doc('j','r'), 'xs:integer', '/[]/a')",
            "jn:create-path-index(jn:doc('j','r'), '/[]/a')",
            "jn:create-projection-index(jn:doc('j','r'), '/[]', '/[]/a')"
        )
        const val CHANGE_J = "replace json value of jn:doc('j','r')[0].a with 9"
        const val CHANGE_K = "replace json value of jn:doc('k','r')[0].a with 9"
        const val CHANGE_X = "insert node <n/> into xn:doc('x','r')/a"

        /** Updates are applied by kind, deletions after the changes: this one fails once the others are made. */
        const val OUT_OF_RANGE_K = "delete json jn:doc('k','r')[99]"

        /** Applied after the JSON changes of the same query, where the second name is refused. */
        val CONFLICT_Y = arrayOf("rename node xn:doc('y','r')/a as 'b'", "rename node xn:doc('y','r')/a as 'd'")

        fun opened(opener: String, vararg steps: String) = "let \$i := $opener return (${steps.joinToString()})"

        init {
            Namespaces.predefine("fqr", NAMESPACE)
        }
    }
}
