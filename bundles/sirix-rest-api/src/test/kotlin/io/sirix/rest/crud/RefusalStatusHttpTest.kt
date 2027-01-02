package io.sirix.rest.crud

import io.sirix.access.openDatabasesBelow
import io.sirix.exception.SirixIOException
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.ext.web.RequestBody
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.api.io.TempDir
import org.mockito.Mockito
import java.io.EOFException
import java.io.IOException
import java.net.Socket
import java.nio.file.Path

/**
 * One live request per refusal: a request the client got wrong is answered with the status that says
 * what was wrong and with the error object of REST-209, and it leaves every history as it was.
 */
@Tag("offline")
internal class RefusalStatusHttpTest {
    @TempDir
    lateinit var directory: Path

    private class Case(
        val method: HttpMethod, val uri: String, val body: String? = null, val type: String? = null,
        val accept: String? = null
    ) {
        override fun toString() = "$method $uri type=$type accept=$accept body=${body?.take(20)}"
    }

    private class Server(val client: WebClient, val port: Int) {
        suspend fun send(case: Case): HttpResponse<Buffer> {
            val request = client.request(case.method, port, "127.0.0.1", case.uri)
            case.type?.let { request.putHeader("Content-Type", it) }
            case.accept?.let { request.putHeader("Accept", it) }
            return if (case.body == null) request.send().coAwait() else request.sendBuffer(Buffer.buffer(case.body)).coAwait()
        }

        suspend fun revisions(resource: String): Int =
            send(Case(HttpMethod.GET, "/$resource/history")).bodyAsJsonObject()!!.getJsonArray("history").size()

        suspend fun listing(): String = send(Case(HttpMethod.GET, "/?withResources=true")).bodyAsString()!!
    }

    /** `j/r` and `x/r` with three revisions each. */
    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val server = Server(client, port)
            server.apply {
                assertEquals(201, send(Case(HttpMethod.PUT, "/j/r", """[1,{"a":2}]""", JSON)).statusCode())
                assertEquals(201, send(Case(HttpMethod.PUT, "/x/r", "<a><b/><c/></a>", XML)).statusCode())
                repeat(2) {
                    assertEquals(200, send(Case(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", "7", JSON)).statusCode())
                    assertEquals(200, send(Case(HttpMethod.POST, "/x/r?nodeId=1&insert=asFirstChild", "<n/>", XML)).statusCode())
                }
            }
            server.block()
        }
    }

    private fun refused(status: Int, cases: List<Case>) = live {
        val before = listOf(revisions("j/r"), revisions("x/r"), listing())
        val checks = ArrayList<Executable>(cases.size)
        for (case in cases) {
            val answer = send(case)
            val after = listOf(revisions("j/r"), revisions("x/r"), listing())
            checks += Executable {
                assertEquals(status, answer.statusCode(), "$case: ${answer.bodyAsString()}")
                if (case.method != HttpMethod.HEAD) {
                    val error = answer.bodyAsJsonObject()!!
                    assertEquals(status, error.getInteger("statusCode"), "$case")
                    assertTrue(error.getString("message").length > 10, "$case: ${answer.bodyAsString()}")
                }
                assertNull(answer.getHeader("ETag"), "$case")
                assertEquals(before, after, "$case")
            }
        }
        assertAll(checks)
    }

    @Test
    @Verifies("REST-203")
    fun aRequestThatSelectsItsRevisionsTwiceOrByHalfAPairIsRefused() {
        val t = "2026-01-01T00:00:00Z"
        val selectors = listOf(
            "revision=1&revision-timestamp=$t", "revision=1&start-revision=1&end-revision=2",
            "revision=1&start-revision-timestamp=$t&end-revision-timestamp=$t",
            "revision-timestamp=$t&start-revision=1&end-revision=2",
            "revision-timestamp=$t&start-revision-timestamp=$t&end-revision-timestamp=$t",
            "start-revision=1&end-revision=2&start-revision-timestamp=$t&end-revision-timestamp=$t",
            "start-revision=1", "end-revision=1", "start-revision-timestamp=$t", "end-revision-timestamp=$t",
            "start-revision=1&end-revision-timestamp=$t", "start-revision-timestamp=$t&end-revision=1",
            "revision=1&start-revision=1", "revision=1&end-revision-timestamp=$t",
            "start-revision=1&end-revision=2&end-revision-timestamp=$t"
        )
        refused(400, selectors.flatMap { selector ->
            listOf("j/r", "x/r").flatMap { resource ->
                listOf(HttpMethod.GET, HttpMethod.HEAD).map { Case(it, "/$resource?$selector") }
            } + Case(HttpMethod.GET, "/j/r?query=1&$selector")
        })
    }

    @Test
    @Verifies("REST-203")
    fun aQueryRefusesEveryRangeSelectorOnGetAndHead() {
        val t = "2026-01-01T00:00:00Z"
        val ranges = listOf(
            "start-revision=1", "end-revision=2", "start-revision-timestamp=$t", "end-revision-timestamp=$t",
            "start-revision=1&end-revision=2", "start-revision=1&end-revision=1",
            "start-revision-timestamp=$t&end-revision-timestamp=$t"
        )
        refused(400, ranges.flatMap { range ->
            listOf("j/r", "x/r").flatMap { resource ->
                listOf(HttpMethod.GET, HttpMethod.HEAD).map { Case(it, "/$resource?query=1&$range") }
            }
        })
    }

    @Test
    @Verifies("REST-207")
    fun aHistoryRequestThatSelectsTwiceOrByHalfAPairIsRefused() = refused(400, listOf(
        "revisions=1&startRevision=1&endRevision=2", "revisions=1&startRevision=1", "revisions=1&endRevision=1",
        "startRevision=1", "endRevision=1"
    ).map { Case(HttpMethod.GET, "/j/r/history?$it") })

    @Test
    @Verifies("REST-231")
    fun aBodyThatCannotBeParsedIsRefused() = refused(400, listOf("{", "[1,", "nope", "{\"a\" 1}", "[1]]", "[1] [2]", "1 2", "null 1", "1 {\"a\":1}", "{} {}", "'a'").flatMap { body ->
        listOf(
            Case(HttpMethod.PUT, "/j/new", body, JSON),
            Case(HttpMethod.PUT, "/j/r", body, JSON),
            Case(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", body, JSON),
            Case(HttpMethod.POST, "/j/r?nodeId=2&insert=asRightSibling", body, JSON),
            Case(HttpMethod.POST, "/j/r?nodeId=2&insert=asLeftSibling", body, JSON),
            Case(HttpMethod.POST, "/j/r/revert", body, JSON),
            Case(HttpMethod.POST, "/", body, JSON),
            Case(HttpMethod.POST, "/", body),
            Case(HttpMethod.POST, "/j/r", body),
            Case(HttpMethod.POST, "/j/r", body, "text/plain"),
            Case(HttpMethod.POST, "/token", body, JSON),
            Case(HttpMethod.POST, "/logout", body, JSON)
        )
    } + listOf("<a>", "<a></b>", "nope", "<a/><b/>", "<a/>x", "").flatMap { body ->
        listOf(
            Case(HttpMethod.PUT, "/x/new", body, XML),
            Case(HttpMethod.POST, "/x/r?nodeId=2", body, XML),
            Case(HttpMethod.PUT, "/x/r", body, XML),
            Case(HttpMethod.POST, "/x/r?nodeId=1&insert=asFirstChild", body, XML)
        )
    } + Case(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", "", JSON))

    @Test
    @Verifies("REST-231")
    fun anUpdateWithoutADocumentIsRefused() = refused(400, listOf(null, "").flatMap { body ->
        listOf(
            Case(HttpMethod.POST, "/x/r?nodeId=2", body, XML),
            Case(HttpMethod.POST, "/x/r?nodeId=1&insert=asFirstChild", body, XML),
            Case(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", body, JSON)
        )
    })

    /** A transport that supplies an empty buffer still has no document to pass to the writer. */
    @Test
    @Verifies("REST-231")
    fun anEmptyDocumentBufferIsRefusedBeforeTheUpdate() {
        val ctx = Mockito.mock(RoutingContext::class.java)
        val body = Mockito.mock(RequestBody::class.java)
        Mockito.`when`(ctx.pathParam("database")).thenReturn("db")
        Mockito.`when`(ctx.pathParam("resource")).thenReturn("resource")
        Mockito.`when`(ctx.queryParam(Mockito.anyString())).thenReturn(emptyList())
        Mockito.`when`(ctx.body()).thenReturn(body)
        Mockito.`when`(body.buffer()).thenReturn(Buffer.buffer())

        val handler = object : AbstractUpdateHandler(directory) {
            override suspend fun update(
                databaseName: String, resPathName: String, nodeId: Long?, insertionMode: String?,
                document: Buffer, ctx: RoutingContext
            ) {
                throw AssertionError("An absent document reached the write path")
            }
        }
        val failure = assertThrows(IllegalArgumentException::class.java) {
            runBlocking { handler.handle(ctx) }
        }
        assertTrue(failure.message.orEmpty().contains("document"))
    }

    /** The rest of a refused body is far more than the import buffers; the client sends all of it before it reads. */
    @Test
    @Verifies("REST-231")
    fun aLongBodyIsRefusedAtItsFirstFault() {
        val rest = "1,".repeat(1_500_000)
        refused(400, listOf("[1] [${rest}1]", "1 $rest", "[1,,$rest").map { Case(HttpMethod.PUT, "/j/new", it, JSON) })
    }

    @Test
    @Verifies("REST-231")
    fun aCommentInAnOtherwiseValidJsonObjectBodyIsRefused() = refused(400, listOf(
        Case(HttpMethod.POST, "/", """{/* comment */"query":"1"}""", JSON),
        Case(HttpMethod.POST, "/j/r", """{"query":"1"} /* comment */"""),
        Case(HttpMethod.POST, "/j/r/revert", """{/* comment */"targetRevision":1}""", JSON),
        Case(HttpMethod.POST, "/token", """{"username":"a",/* comment */"password":"b"}""", JSON),
        Case(HttpMethod.POST, "/logout", """{"access_token":"a"} /* comment */""", JSON)
    ))

    /** A refused import holds neither the resource nor the database: both can be written and removed at once. */
    @Test
    @Verifies("REST-231")
    fun aRefusedBodyHoldsNothingOpen() = live {
        for ((database, type, valid) in listOf(Triple("j", JSON, "[1]"), Triple("x", XML, "<a/>"))) {
            for (resource in listOf("r", "new")) {
                assertEquals(400, send(Case(HttpMethod.PUT, "/$database/$resource", "<a>[", type)).statusCode(), database)
                assertEquals(400, send(Case(HttpMethod.POST, "/$database/r?nodeId=1&insert=asFirstChild", "<a>[", type)).statusCode(), database)
            }
            if (database == "j") {
                for (query in listOf("", "&format=tree", "&second-revision=9")) {
                    send(Case(HttpMethod.GET, "/j/r/diff?first-revision=1&second-revision=2$query"))
                }
            }
            assertEquals(emptySet<Path>(), openDatabasesBelow(directory), database)
            assertTrue(send(Case(HttpMethod.PUT, "/$database/new", valid, type)).statusCode() in 200..201, database)
            assertEquals(204, send(Case(HttpMethod.DELETE, "/$database")).statusCode(), database)
        }
        assertEquals("""{"databases":[]}""", listing())
    }

    /**
     * This client writes its whole request before it reads a byte, as a script that uploads a file may. The
     * fault is at the start, and behind more values than the import buffers.
     */
    @Test
    @Verifies("REST-231")
    fun aClientThatWritesTheWholeBodyFirstSeesTheRefusal() = runBlocking {
        OfflineRestServer.withHttp(directory) { _, port -> withContext(Dispatchers.IO) {
            for (first in listOf("[1]", "[" + "1,".repeat(400_000) + "1]")) Socket(CommitMetadataSupport.HOST, port).use { socket ->
                val body = ("$first [" + "1,".repeat(8_000_000) + "1]").toByteArray()
                socket.soTimeout = 60_000
                val head = "PUT /j/new HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: ${body.size}\r\n\r\n"
                val written = async { runCatching { socket.getOutputStream().run { write(head.toByteArray()); write(body); flush() } } }
                assertTrue(withTimeoutOrNull(60_000) { written.await() } != null, "the server takes the rest of the body")
                assertEquals("HTTP/1.1 400 Bad Request", socket.getInputStream().bufferedReader().readLine())
            }
        } }
    }

    /** Only the parser's own failure is the client's: a damaged file or a full disk is not a bad request. */
    @Test
    @Verifies("REST-231")
    fun anotherFailureWhileABodyIsReadIsNotTheClients() {
        for (failure in listOf(IOException("disk full"), SirixIOException(EOFException("damaged page")), IllegalStateException())) {
            assertSame(failure, assertThrows(Exception::class.java) { readingBody { throw failure } })
        }
    }

    @Test
    @Verifies("REST-209")
    fun anAbsentDatabaseOrResourceIsNotFound() = refused(404, listOf("none/r", "j/none", "x/none").flatMap { name ->
        listOf(
            "/$name/history", "/$name/history?revisions=1", "/$name/diff?first-revision=1&second-revision=2",
            "/$name/diff?format=tree&first-revision=1&second-revision=2", "/$name", "/$name?query=1",
            "/$name/pathSummary"
        ).map { Case(HttpMethod.GET, it) } + Case(HttpMethod.HEAD, "/$name")
    } + Case(HttpMethod.GET, "/none"))

    @Test
    @Verifies("REST-203")
    @Verifies("REST-231")
    fun aFormatTheResourceDoesNotStoreIsNotAcceptable() = refused(406, listOf("j/r" to XML, "x/r" to JSON).flatMap { (name, other) ->
        listOf(
            Case(HttpMethod.GET, "/$name", accept = other),
            Case(HttpMethod.GET, "/$name?query=1", accept = other),
            Case(HttpMethod.GET, "/$name?revision=1", accept = "$other;q=0.9"),
            Case(HttpMethod.HEAD, "/$name", accept = other)
        )
    } + listOf("history", "diff?first-revision=1&second-revision=2", "pathSummary").map { Case(HttpMethod.GET, "/j/r/$it", accept = XML) } +
        Case(HttpMethod.POST, "/j/r", """{"query":"1"}""", accept = XML))

    @Test
    @Verifies("REST-231")
    fun aBodyInAnotherFormatIsUnsupported() = refused(415, listOf("text/csv", "application/yaml", ";;").flatMap { type ->
        listOf(
            Case(HttpMethod.PUT, "/new", "[]", type), Case(HttpMethod.PUT, "/j/new", "[]", type),
            Case(HttpMethod.PUT, "/x/new", "<a/>", type), Case(HttpMethod.POST, "/j", "[]", type),
            Case(HttpMethod.POST, "/j/r/revert", """{"targetRevision":1}""", type)
        )
    } + listOf(
        Case(HttpMethod.POST, "/j", "[]", JSON), Case(HttpMethod.PUT, "/new", "x", "text/plain"),
        Case(HttpMethod.POST, "/j/r/revert", """{"targetRevision":1}"""), Case(HttpMethod.PUT, "/j/new", "[]"),
        Case(HttpMethod.POST, "/j/r/revert", "<a/>", XML),
        Case(HttpMethod.PUT, "/j/new", "<a/>", XML), Case(HttpMethod.PUT, "/x/new", "[]", JSON),
        Case(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", "<a/>", XML),
        Case(HttpMethod.POST, "/x/r?nodeId=1&insert=asFirstChild", "[]", JSON)
    ))

    private companion object {
        const val JSON = "application/json"
        const val XML = "application/xml"
    }
}
