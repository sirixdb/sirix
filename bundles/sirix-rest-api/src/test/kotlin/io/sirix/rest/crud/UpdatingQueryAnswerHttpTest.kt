package io.sirix.rest.crud

import io.brackit.query.QueryContext
import io.brackit.query.atomic.Int32
import io.brackit.query.atomic.QNm
import io.brackit.query.function.AbstractFunction
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.type.AtomicType
import io.brackit.query.jdm.type.Cardinality
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.Namespaces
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
import java.net.URLEncoder
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/**
 * REST-232 and QRY-813 over live requests: a query is evaluated once for its answer, and a request
 * that fails after it has saved something says so.
 * `uq:tick()` counts its calls.
 */
@Tag("offline")
@Isolated
@Verifies("REST-232")
@Verifies("QRY-813")
class UpdatingQueryAnswerHttpTest {

    @TempDir
    lateinit var directory: Path

    private object Tick : AbstractFunction(QNm("urn:uq", "uq", "tick"), Signature(SequenceType(AtomicType.INT, Cardinality.One)), true) {
        val calls = AtomicInteger()
        private fun readResolve(): Any = Tick
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence = Int32(calls.incrementAndGet())
    }

    private class Server(val client: WebClient, val port: Int) {
        suspend fun send(method: HttpMethod, uri: String, body: String = "", type: String? = null, accept: String? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer x")
            if (type != null) request.putHeader("Content-Type", type)
            if (accept != null) request.putHeader("Accept", accept)
            return if (body.isEmpty()) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun query(query: String, post: Boolean, accept: String): HttpResponse<Buffer> =
            if (post) send(HttpMethod.POST, "/", JsonObject().put("query", query).encode(), accept = accept)
            else send(HttpMethod.GET, "/?query=${URLEncoder.encode(query, Charsets.UTF_8)}", accept = accept)

        suspend fun restore() {
            Tick.calls.set(0)
            for (database in listOf("j", "k", "x", "n")) send(HttpMethod.DELETE, "/$database")
            for (database in listOf("j", "k")) send(HttpMethod.PUT, "/$database/r", """[{"a":1},2]""", "application/json")
            send(HttpMethod.PUT, "/x/r", "<a><b k='v'/></a>", "application/xml")
        }

        suspend fun content(database: String): String = send(HttpMethod.GET, "/$database/r").bodyAsString()!!

        /** The databases and their resources. */
        suspend fun databases(): String = send(HttpMethod.GET, "/?withResources=true").bodyAsJsonObject()!!.getJsonArray("databases").map { it.toString() }.sorted().toString()

        suspend fun revisions(database: String): Int =
            send(HttpMethod.GET, "/$database/r/history").bodyAsJsonObject()!!.getJsonArray("history").size()
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        Namespaces.predefine("uq", "urn:uq")
        Functions.predefine(Tick)
        OfflineRestServer.withHttp(directory) { client, port -> Server(client, port).block() }
    }

    private suspend fun Server.everyRoute(block: suspend (post: Boolean, accept: String) -> Unit) {
        for (accept in listOf("application/json", "application/xml")) for (post in listOf(true, false)) {
            restore()
            block(post, accept)
        }
    }

    private fun empty(accept: String) = if (accept == "application/json") {
        """{"rest":[]}"""
    } else {
        "<rest:sequence xmlns:rest=\"https://sirix.io/rest\"></rest:sequence>"
    }

    /** An updating expression answers nothing. Its evaluation must not be repeated for that answer. */
    @Test
    fun anUpdatingQueryIsEvaluatedOnce() = live {
        for ((query, saved) in listOf(
            "let \$t := uq:tick() return insert json \$t into jn:doc('j','r')" to """[{"a":1},2,1]""",
            "if (uq:tick() eq 1) then delete json jn:doc('j','r')[1] else insert json 1 idiv 0 into jn:doc('j','r')" to """[{"a":1}]""",
            "declare variable \$t := uq:tick(); insert json \$t + \$t into jn:doc('j','r')" to """[{"a":1},2,2]""",
            "let \$i := jn:create-name-index(jn:doc('j','r'),'a') return insert json uq:tick() into jn:doc('j','r')" to """[{"a":1},2,1]""",
            "bit:eval(\"let \$t := uq:tick() return insert json \$t into jn:doc('j','r')\")" to """[{"a":1},2,1]"""
        )) everyRoute { post, accept ->
            val answer = query(query, post, accept)
            assertEquals(200, answer.statusCode(), "$query: ${answer.bodyAsString()}")
            assertEquals(empty(accept), answer.bodyAsString() ?: "", query)
            assertEquals(1, Tick.calls.get(), query)
            assertEquals(saved to 2, content("j") to revisions("j"), query)
        }
    }

    /** A declared variable is a part of the evaluation like any other: it has one value. */
    @Test
    fun aDeclaredVariableIsEvaluatedOnce() = live {
        everyRoute { post, accept ->
            val answer = query("declare variable \$t := uq:tick(); (\$t, \$t)", post, accept)
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            assertFalse("2" in answer.bodyAsString()!!, answer.bodyAsString())
            assertEquals(1, Tick.calls.get())
        }
    }

    /** What fails while the answer is written: an error of a later item, and an XML node, which has no form in JSON. */
    private fun failing(accept: String) =
        if (accept == "application/json") listOf("1 idiv 0", "xn:doc('x','r')") else listOf("1 idiv 0")

    /** What a query can have saved before its answer fails: a commit, a new, a replaced and a removed resource. */
    @Test
    fun aSavedChangeWhoseAnswerFailsSaysSo() = live {
        for (saving in listOf("sdb:commit(jn:doc('j','r'))", "jn:store('n','new','[1]')", "jn:replace-resource('j','r','[3]')")) {
            everyRoute { post, accept ->
                for (failing in failing(accept)) {
                    restore()
                    assertSavedWithoutAnswer(query("let \$c := $saving return ('first', $failing)", post, accept), 400)
                }
            }
        }
        // A removal is an updating expression: another one fails after it.
        everyRoute { post, accept ->
            restore()
            val answer = query("(jn:drop-resource('k','r'), insert json 1 idiv 0 into jn:doc('j','r'))", post, accept)
            assertSavedWithoutAnswer(answer, 400)
            assertEquals(404, client.get(port, "127.0.0.1", "/k/r").putHeader("Authorization", "Bearer x").send().coAwait().statusCode())
        }
        assertEquals(200, query("insert json 7 into jn:doc('j','r')", true, "application/json").statusCode())
    }

    /** Another writer overtakes the rest of the request (REST-231): the answer tells both. */
    @Test
    fun aConflictAfterACommitSaysSo() = live {
        Overlap.register()
        restore()
        Overlap.restart(1)
        val answer = query("let \$c := sdb:commit(jn:doc('k','r')) return insert json 5 into ov:after(jn:doc('j','r'))", true, "application/json")
        Overlap.settle()
        assertSavedWithoutAnswer(answer, 409)
        assertEquals("sdb:SIRIXDBF0008", answer.bodyAsJsonObject()!!.getString("code"))
    }

    private fun assertSavedWithoutAnswer(answer: HttpResponse<Buffer>, status: Int) {
        assertEquals(status, answer.statusCode(), answer.bodyAsString())
        assertEquals("application/json", answer.getHeader("Content-Type"))
        val body = answer.bodyAsJsonObject()!!
        assertEquals("committed", body.getString("commitOutcome"), body.encode())
        assertEquals(status, body.getInteger("statusCode"))
        assertTrue("saved" in body.getString("message"), body.encode())
        assertFalse("first" in body.encode(), body.encode())
    }

    /** A failed creation of a database removes the database again: the answer claims what is left, and only that. */
    @Test
    fun aFailedCreationClaimsWhatIsLeftOfIt() = live {
        everyRoute { post, accept ->
            for ((query, undone) in listOf(
                "jn:store('n','new','[1')" to true, "jn:store('n',('one','two'),('[1]','[2'))" to true,
                "xn:store('n','new','<a>')" to true, "xn:store('x','new','<a>')" to true,
                "jn:store('j','new','[1')" to true, "jn:store('j',(),('[1]','[2'))" to true,
                "(jn:store('j','new','[1]'),jn:store('j','newer','[1'))" to false, "jn:drop-resource('k','absent')" to true
            )) {
                restore()
                val before = databases()
                val answer = query(query, post, accept)
                assertEquals(400, answer.statusCode(), "$query: ${answer.bodyAsString()}")
                assertEquals(undone, before == databases(), "$query: ${databases()}")
                assertEquals(undone, !answer.bodyAsJsonObject()!!.containsKey("commitOutcome"), "$query: ${answer.bodyAsString()}")
            }
        }
    }

    /** Nothing is saved, so nothing of that kind is claimed. */
    @Test
    fun aFailureWithoutASavedChangeClaimsNone() = live {
        everyRoute { post, accept ->
            for (query in listOf(
                "('first', ${failing(accept).last()})",
                "let \$e := bit:eval(\"insert json 5 into jn:doc('j','r')\") return ${failing(accept).last()}",
                "insert json 1 idiv 0 into jn:doc('j','r')",
                "(insert json 5 into jn:doc('j','r'), delete json jn:doc('j','r')[99])",
                "jn:replace-resource('j','r','[3')"
            )) {
                val answer = query(query, post, accept)
                assertEquals(400, answer.statusCode(), "$query: ${answer.bodyAsString()}")
                assertFalse(answer.bodyAsJsonObject()!!.containsKey("commitOutcome"), "$query: ${answer.bodyAsString()}")
                assertEquals("""[{"a":1},2]""" to 1, content("j") to revisions("j"), query)
            }
        }
    }
}
