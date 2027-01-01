package io.sirix.rest.crud

import io.brackit.query.ErrorCode
import io.brackit.query.QueryContext
import io.brackit.query.QueryException
import io.brackit.query.jsonitem.array.DArray
import io.brackit.query.atomic.Int32
import io.brackit.query.atomic.QNm
import io.brackit.query.function.AbstractFunction
import io.brackit.query.jdm.Item
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.json.Array as JsonItems
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.StaticContext
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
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
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.Isolated
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Path

/**
 * Two rules meet in one request: a load that fails makes its writer rollback-only (TXN-315), and a change
 * is applied only to the newest revision (QRY-814, REST-231). Whatever comes first, nothing of the failed
 * request is saved, the change of the other writer stays, and the next request is let in.
 */
@Tag("offline")
@Isolated
@Verifies("REST-231")
class FailedLoadDuringOverlapTest {

    @TempDir
    lateinit var directory: Path

    /** `ov:broken()` answers an array whose second element cannot be read: a load of it fails half-way. */
    private object Broken : AbstractFunction(QNm("urn:overlap", "ov", "broken"), Signature(SequenceType.ITEM), true) {
        private fun readResolve(): Any = Broken

        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Item {
            val items = DArray(listOf<Sequence>(Int32(8), Int32(9)))
            return Proxy.newProxyInstance(javaClass.classLoader, arrayOf(JsonItems::class.java)) { _, method, given ->
                if (method.name == "at" && given[0] == 1) throw QueryException(ErrorCode.BIT_DYN_INT_ERROR, "This element cannot be read.")
                try {
                    method.invoke(items, *(given ?: emptyArray()))
                } catch (failure: InvocationTargetException) {
                    throw failure.targetException
                }
            } as JsonItems
        }
    }

    private class Server(val client: WebClient, val port: Int) {
        suspend fun send(method: HttpMethod, uri: String, body: String = "", type: String? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer x")
            if (type != null) request.putHeader("Content-Type", type)
            return if (body.isEmpty()) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun query(query: String) = send(HttpMethod.POST, "/", JsonObject().put("query", query).encode())

        suspend fun content(database: String): String = send(HttpMethod.GET, "/$database/r").bodyAsString()!!

        suspend fun revisions(database: String): Int =
            send(HttpMethod.GET, "/$database/r/history").bodyAsJsonObject()!!.getJsonArray("history").size()

        suspend fun create(database: String, type: String, document: String) =
            assertEquals(201, send(HttpMethod.PUT, "/$database/r", document, type).statusCode())
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        Overlap.register()
        Functions.predefine(Broken)
        OfflineRestServer.withHttp(directory) { client, port ->
            Server(client, port).apply {
                create("j", "application/json", """[{"a":1},2]""")
                create("k", "application/json", """[{"a":1},2]""")
                create("x", "application/xml", "<a><b>1</b><c/></a>")
                block()
            }
        }
    }

    /** The update routes wait for the other writer, load on top of its change and fail. */
    @Test
    fun aFailedLoadOfAnUpdateRouteKeepsTheOtherChange() = live {
        for ((database, type, body) in listOf(
            Triple("j", "application/json", """[7,8,{"b":[1,2"""), Triple("x", "application/xml", "<n><m>7</m><o></n>")
        )) {
            val answer = Overlap.whileAWriterIsAtWork(directory.resolve("sirix-data").resolve(database)) {
                send(HttpMethod.POST, "/$database/r?nodeId=1&insert=asFirstChild", body, type)
            }
            assertEquals(400, answer.statusCode(), answer.bodyAsString())
            assertEquals(2, revisions(database), database)
            val content = content(database)
            assertTrue("1001" in content, content)
            assertFalse("7" in content, content)
            val next = if (database == "j") "9" else "<p/>"
            assertEquals(200, send(HttpMethod.POST, "/$database/r?nodeId=1&insert=asFirstChild", next, type).statusCode())
            assertEquals(3, revisions(database), database)
        }
    }

    /**
     * The first attempt is overtaken; the second one applies its first update, and the load of the second
     * update fails half-way. That is an answer and no reason for a further attempt.
     */
    @Test
    fun aLoadThatFailsInTheRepeatedAttemptSavesNothing() = live {
        Overlap.restart(1)
        val answer = query(
            "let \$d := ov:after(jn:doc('j','r')) return (insert json 6 into jn:doc('k','r'), insert json 5 into \$d, insert json ov:broken() into \$d)"
        )
        Overlap.settle()
        assertEquals(400, answer.statusCode(), answer.bodyAsString())
        assertTrue("This element cannot be read." in answer.bodyAsString()!!, answer.bodyAsString())
        assertEquals(2, Overlap.calls.get())
        assertEquals("""[{"a":1},2,1001]""" to 2, content("j") to revisions("j"))
        assertEquals("""[{"a":1},2]""" to 1, content("k") to revisions("k"))
        for (database in listOf("j", "k")) assertEquals(200, query("insert json 9 into jn:doc('$database','r')").statusCode())
        assertEquals("""[{"a":1},2,1001,9]""", content("j"))
        assertEquals("""[{"a":1},2,9]""", content("k"))
    }

    /** The last attempt holds its writers from the start: the failed load must give them back unsaved. */
    @Test
    fun aLoadThatFailsInTheLastAttemptGivesTheWritersBack() = live {
        Overlap.restart(2)
        val answer = query("let \$d := ov:after(jn:doc('j','r')) return (insert json 5 into \$d, insert json ov:broken() into \$d)")
        Overlap.settle()
        assertEquals(400, answer.statusCode(), answer.bodyAsString())
        assertEquals(3, Overlap.calls.get())
        assertEquals("""[{"a":1},2,1001,1002]""" to 3, content("j") to revisions("j"))
        assertEquals(200, query("insert json 9 into jn:doc('j','r')").statusCode())
        assertEquals("""[{"a":1},2,1001,1002,9]""", content("j"))
    }
}
