package io.sirix.rest.crud

import io.sirix.io.fault.ForceFaults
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
import java.net.URLEncoder
import java.nio.file.Path

/**
 * REST-228 over live requests: another writer commits while a request is evaluated. A request that is
 * answered as saved is in the newest revision together with the other change; one that is refused has
 * saved nothing.
 */
@Tag("offline")
@Isolated
@Verifies("REST-228")
class OverlappingUpdateHttpTest {

    @TempDir
    lateinit var directory: Path

    private class Server(val client: WebClient, val port: Int) {
        suspend fun send(method: HttpMethod, uri: String, body: String = "", type: String? = null, accept: String? = null,
                         match: String? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer x")
            if (type != null) request.putHeader("Content-Type", type)
            if (accept != null) request.putHeader("Accept", accept)
            if (match != null) request.putHeader("If-Match", match)
            return if (body.isEmpty()) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun query(query: String, route: Route = Route.POST_ALL, match: String? = null): HttpResponse<Buffer> =
            if (route.method == HttpMethod.GET) {
                send(route.method, "${route.uri}?query=${URLEncoder.encode(query, Charsets.UTF_8)}", accept = route.accept, match = match)
            } else {
                send(route.method, route.uri, JsonObject().put("query", query).encode(), accept = route.accept, match = match)
            }

        suspend fun content(database: String): String =
            send(HttpMethod.GET, "/$database/r", accept = if (database == "x") "application/xml" else "application/json").bodyAsString()!!

        suspend fun revisions(database: String): Int =
            send(HttpMethod.GET, "/$database/r/history").bodyAsJsonObject()!!.getJsonArray("history").size()

        suspend fun restore(overlaps: Int) {
            Overlap.restart(overlaps)
            for (database in listOf("j", "k", "l", "n")) send(HttpMethod.DELETE, "/$database")
            send(HttpMethod.DELETE, "/x")
            for (database in listOf("j", "k", "l")) put("/$database/r", "application/json", """[{"a":1},2]""")
            put("/x/r", "application/xml", "<a><b>1</b><c/></a>")
        }

        private suspend fun put(uri: String, type: String, document: String) {
            val answer = send(HttpMethod.PUT, uri, document, type)
            assertTrue(answer.statusCode() in 200..201, "$uri: ${answer.bodyAsString()}")
        }
    }

    private enum class Route(val method: HttpMethod, val uri: String, val accept: String?) {
        POST_ALL(HttpMethod.POST, "/", null),
        POST_ALL_XML(HttpMethod.POST, "/", "application/xml"),
        POST_JSON_RESOURCE(HttpMethod.POST, "/j/r", null),
        POST_XML_RESOURCE(HttpMethod.POST, "/x/r", "application/xml"),
        GET_ALL(HttpMethod.GET, "/", null),
        GET_JSON_RESOURCE(HttpMethod.GET, "/j/r", null),
        GET_XML_RESOURCE(HttpMethod.GET, "/x/r", "application/xml")
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        Overlap.register()
        OfflineRestServer.withHttp(directory) { client, port -> Server(client, port).block() }
    }

    /** The request is answered as saved, and [expected] with the other writer's change is the newest revision. */
    private suspend fun Server.bothAreSaved(query: String, database: String, expected: String, route: Route = Route.POST_ALL): Executable {
        restore(1)
        val answer = query(query, route)
        Overlap.settle()
        val saved = content(database) to revisions(database)
        return Executable {
            assertEquals(200, answer.statusCode(), "$route $query: ${answer.bodyAsString()}")
            assertEquals(1, Overlap.saved.size)
            assertEquals(expected to 3, saved, "$route $query")
        }.also { it.execute() }
    }

    @Test
    fun everyJsonChangeIsAddedToTheOtherOne() = live {
        val d = "ov:after(jn:doc('j','r'))"
        assertAll(listOf(
            bothAreSaved("insert json 5 into $d", "j", """[{"a":1},2,1001,5]"""),
            bothAreSaved("append json 5 into $d", "j", """[{"a":1},2,1001,5]"""),
            bothAreSaved("insert json {'b':3} into $d[0]", "j", """[{"a":1,"b":3},2,1001]"""),
            bothAreSaved("replace json value of $d[1] with 5", "j", """[{"a":1},5,1001]"""),
            bothAreSaved("replace json value of $d[0].a with 5", "j", """[{"a":5},2,1001]"""),
            bothAreSaved("rename json $d[0].a as 'z'", "j", """[{"z":1},2,1001]"""),
            bothAreSaved("delete json $d[1]", "j", """[{"a":1},1001]"""),
            bothAreSaved("delete json $d[0].a", "j", """[{},2,1001]"""),
            bothAreSaved("sdb:commit($d)", "j", """[{"a":1},2,1001]"""),
            bothAreSaved("let \$e := bit:eval(\"insert json 5 into $d\") return 1", "j", """[{"a":1},2,1001,5]"""),
            bothAreSaved("let \$d := $d let \$i := jn:create-name-index(\$d,'a') return sdb:commit(\$d)", "j", """[{"a":1},2,1001]"""),
            bothAreSaved("let \$d := $d let \$i := jn:create-name-index(\$d,'a') return insert json 5 into \$d", "j", """[{"a":1},2,1001,5]""")
        ))
    }

    @Test
    fun everyXmlChangeIsAddedToTheOtherOne() = live {
        val d = "ov:after(xn:doc('x','r'))"
        for (query in listOf(
            "insert node <n/> into $d/a", "insert nodes <n/> after $d/a/b", "replace node $d/a/b with <n/>",
            "replace value of node $d/a/b with 'n'", "rename node $d/a/b as 'n'", "delete node $d/a/c"
        )) {
            restore(0)
            assertEquals(200, query(query).statusCode())
            val alone = content("x")
            restore(1)
            val answer = query(query)
            Overlap.settle()
            assertEquals(200, answer.statusCode(), "$query: ${answer.bodyAsString()}")
            val saved = content("x")
            assertTrue("<f1001" in saved, "$query: $saved")
            assertEquals(shape(alone), shape(saved), query)
            assertEquals(3, revisions("x"), query)
        }
    }

    /** The document without the other writer's element, the node identities and the layout. */
    private fun shape(document: String) =
        document.replace(Regex("<f1001[^>]*/>"), "").replace(Regex(" rest:id=\"\\d+\""), "").replace(Regex("\\s+"), "")

    @Test
    fun onEveryRoute() = live {
        assertAll(Route.entries.filter { it.uri != "/x/r" }.map { route ->
            bothAreSaved("insert json 5 into ov:after(jn:doc('j','r'))", "j", """[{"a":1},2,1001,5]""", route)
        })
        assertAll(listOf(Route.POST_JSON_RESOURCE, Route.GET_JSON_RESOURCE).map { route ->
            bothAreSaved("insert json 5 into ov:after($$)", "j", """[{"a":1},2,1001,5]""", route)
        })
        for (route in listOf(Route.POST_XML_RESOURCE, Route.GET_XML_RESOURCE)) {
            restore(1)
            val answer = query("insert node <n/> into ov:after($$)", route)
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            assertTrue("<f1001" in content("x") && "<n" in content("x"), "$route ${content("x")}")
        }
    }

    /** What the answer shows is computed on the revision the change was applied to. */
    @Test
    fun theAnswerBelongsToTheRevisionThatWasChanged() = live {
        restore(1)
        val answer = query("let \$d := ov:after(jn:doc('j','r')) let \$i := jn:create-name-index(\$d,'a') return sdb:commit(\$d)")
        assertEquals(200, answer.statusCode(), answer.bodyAsString())
        assertEquals("""{"rest":[3]}""", answer.bodyAsString())
    }

    /** What a change is computed from counts as much as what it is applied to. */
    @Test
    fun aValueReadFromAnOlderRevisionIsNotWrittenIntoANewerOne() = live {
        val sum = "count(\$d[])"
        assertAll(listOf(
            bothAreSaved("let \$d := ov:after(jn:doc('j','r')) return insert json $sum into jn:doc('j','r')", "j", """[{"a":1},2,1001,3]"""),
            bothAreSaved(
                "let \$d := ov:after($$) return insert json $sum into jn:doc('j','r')", "j", """[{"a":1},2,1001,3]""",
                Route.POST_JSON_RESOURCE
            )
        ))
    }

    /** However often the others commit, the last attempt cannot be overtaken. */
    @Test
    fun aRequestDoesNotStarve() = live {
        for ((route, document) in listOf(Route.POST_ALL to "jn:doc('j','r')", Route.POST_JSON_RESOURCE to "$$")) {
            restore(100)
            val answer = query("insert json 5 into ov:after($document)", route)
            Overlap.settle()
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            assertEquals(3, Overlap.calls.get())
            val content = content("j")
            for (value in Overlap.saved + 5) assertTrue(Regex("\\b$value\\b") in content, "$value in $content")
            assertEquals(2 + Overlap.saved.size, revisions("j"))
        }
        restore(100)
        val answer = query("insert node <n/> into ov:after(xn:doc('x','r'))/a")
        Overlap.settle()
        assertEquals(200, answer.statusCode(), answer.bodyAsString())
        assertEquals(2 + Overlap.saved.size, revisions("x"))
        assertTrue(Overlap.saved.all { "<f$it" in content("x") } && "<n" in content("x"), content("x"))
    }

    /** A writer taken for the last attempt and not used saves nothing and is given back. */
    @Test
    fun aLastAttemptThatChangesNothingSavesNothing() = live {
        for ((route, document) in listOf(Route.POST_ALL to "jn:doc('j','r')", Route.POST_JSON_RESOURCE to "$$")) {
            restore(100)
            val answer = query(
                "let \$d := ov:after($document) return if (sdb:revision(\$d) lt 3) then insert json 5 into \$d else ()", route
            )
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            Overlap.settle()
            assertFalse(Regex("\\b5\\b") in content("j"), content("j"))
            assertEquals(1 + Overlap.saved.size, revisions("j"))
            assertEquals(200, query("insert json 6 into jn:doc('j','r')").statusCode())
        }
    }

    /** A request that changes two resources is refused at the first one and has to hold both in the end. */
    @Test
    fun theLastAttemptHoldsEveryResourceARefusedOneWouldHaveChanged() = live {
        for (second in listOf("insert json 6 into ov:after(jn:doc('k','r'))", "insert node <n/> into ov:after(xn:doc('x','r'))/a")) {
            restore(100)
            val answer = query("(insert json 5 into ov:after(jn:doc('j','r')), $second)")
            Overlap.settle()
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            assertEquals(6, Overlap.calls.get())
            assertTrue(Regex("\\b5\\b") in content("j"), content("j"))
            assertTrue(if ("xn:doc" in second) "<n" in content("x") else Regex("\\b6\\b") in content("k"), second)
            assertEquals(5 + Overlap.saved.size, revisions("j") + revisions("k") + revisions("x"))
        }
    }

    /** The last attempt holds the writers of every resource an earlier one was refused at, not only the first. */
    @Test
    fun theLastAttemptHoldsWhatAnyEarlierOneNamed() = live {
        restore(100)
        val answer = query(
            "let \$n := ov:next() return if (\$n eq 'l') " +
                "then (insert json 5 into jn:doc('j','r'), insert json 6 into ov:after(jn:doc('k','r'))) " +
                "else insert json 4 into ov:after(jn:doc(\$n,'r'))"
        )
        Overlap.settle()
        assertEquals(200, answer.statusCode(), answer.bodyAsString())
        assertEquals(3, Overlap.calls.get())
        assertTrue(Regex("\\b5\\b") in content("j"), content("j"))
        assertTrue(Regex("\\b6\\b") in content("k"), content("k"))
        assertEquals(4 + Overlap.saved.size, revisions("j") + revisions("k"))
    }

    /** The node the request starts from is gone before the last attempt evaluates: its writers are given back. */
    @Test
    fun aLastAttemptThatCannotBeginGivesItsWritersBack() = live {
        restore(100)
        val node = query("sdb:nodekey(jn:doc('j','r')[1])").bodyAsJsonObject()!!.getJsonArray("rest").getValue(0)
        Overlap.onSaved = {
            if (Overlap.saved.size == 2) runBlocking { assertEquals(204, send(HttpMethod.DELETE, "/j/r?nodeId=$node").statusCode()) }
        }
        val update = "(insert node <n/> into xn:doc('x','r')/a, insert json 6 into jn:doc('k','r'), " +
            "insert json 5 into ov:after(jn:doc('j','r')))"
        val answer = try {
            send(HttpMethod.GET, "/j/r?nodeId=$node&query=${URLEncoder.encode(update, Charsets.UTF_8)}")
        } finally {
            Overlap.onSaved = {}
        }
        Overlap.settle()
        assertEquals(404, answer.statusCode(), answer.bodyAsString())
        assertEquals(2, Overlap.calls.get())
        assertEquals(1 to 1, revisions("k") to revisions("x"))
        for (change in listOf("insert json 7 into jn:doc('k','r')", "insert node <o/> into xn:doc('x','r')/a")) {
            val next = query(change)
            assertEquals(200, next.statusCode(), next.bodyAsString())
        }
        for (database in listOf("k", "x")) assertEquals(204, send(HttpMethod.DELETE, "/$database").statusCode())
    }

    @Test
    fun aRequestWhoseLastAttemptConflictsIsRefused() = live {
        restore(100)
        val answer = query("let \$n := ov:next() let \$d := ov:after(jn:doc(\$n,'r')) return insert json 5 into \$d")
        Overlap.settle()
        assertConflict(answer, 1, 2)
        for (database in listOf("j", "k", "l")) {
            assertEquals("""[{"a":1},2,""", content(database).substringBeforeLast(",") + ",")
            assertFalse(content(database).contains(",5"))
        }
        assertEquals(3, Overlap.calls.get())
    }

    /** A request that has committed, created or removed something is not evaluated twice. */
    @Test
    fun aRequestThatHasCommittedIsRefused() = live {
        for (first in listOf(
            "let \$c := sdb:commit(jn:doc('k','r')) return ", "let \$c := jn:store('n','new','[1]') return ",
            "jn:drop-resource('k','r'), ", "let \$c := jn:replace-resource('k','r','[3]') return "
        )) {
            restore(1)
            val answer = query("($first insert json 5 into ov:after(jn:doc('j','r')))")
            assertEquals(1, Overlap.calls.get(), "$first: ${answer.bodyAsString()}")
            assertConflict(answer, 1, 2)
            assertEquals("j", answer.bodyAsJsonObject()!!.getString("database"))
            assertEquals("""[{"a":1},2,1001]""", content("j"), first)
        }
        assertEquals("""[3]""", content("k"))
    }

    private fun assertConflict(answer: HttpResponse<Buffer>, evaluated: Int, newest: Int) {
        assertEquals(409, answer.statusCode(), answer.bodyAsString())
        val body = answer.bodyAsJsonObject()!!
        assertEquals(409, body.getInteger("statusCode"))
        assertEquals("sdb:SIRIXDBF0008", body.getString("code"))
        assertEquals("r", body.getString("resource"))
        assertEquals(evaluated to newest, body.getInteger("revision") to body.getInteger("newestRevision"))
        assertTrue(body.getString("message").isNotBlank())
    }

    /** REST-211 and REST-212 stay: the client asked for this head and no other. */
    @Test
    fun aConditionalRequestIsAnsweredWithTheNewToken() = live {
        restore(1)
        val token = send(HttpMethod.GET, "/j/r").getHeader("ETag")
        val refused = query("insert json 5 into ov:after($$)", Route.POST_JSON_RESOURCE, token)
        assertEquals(412, refused.statusCode(), refused.bodyAsString())
        assertEquals(1, Overlap.calls.get())
        val current = send(HttpMethod.GET, "/j/r").getHeader("ETag")
        assertEquals(current, refused.getHeader("ETag"))
        assertEquals("""[{"a":1},2,1001]""", content("j"))
        assertEquals(200, query("insert json 5 into $$", Route.POST_JSON_RESOURCE, current).statusCode())
    }

    /** What the request names is what it starts from, whoever commits meanwhile. */
    @Test
    fun aNamedRevisionStaysTheStart() = live {
        restore(1)
        assertEquals(200, query("insert json 5 into ov:after(jn:doc('j','r',1))").statusCode())
        assertEquals("""[{"a":1},2,5]""" to 3, content("j") to revisions("j"))
        restore(1)
        val body = JsonObject().put("query", "insert json 5 into ov:after($$)").encode()
        assertEquals(200, send(HttpMethod.POST, "/j/r?revision=1", body).statusCode())
        assertEquals("""[{"a":1},2,5]""" to 3, content("j") to revisions("j"))
        restore(1)
        assertEquals(200, send(HttpMethod.POST, "/j/r", body).statusCode())
        assertEquals("""[{"a":1},2,1001,5]""" to 3, content("j") to revisions("j"))
    }

    /**
     * The power fails between the commit of the other writer and the end of this request's commit, at
     * every durability barrier in turn: what was answered as saved is there afterwards.
     */
    @Test
    fun aPowerLossBetweenTheTwoCommitsLosesNothingThatWasAnswered() {
        ForceFaults.install(directory.toRealPath()).use { faults ->
            live {
                var barrier = 0
                do {
                    barrier++
                    faults.arm(0, ForceFaults.Loss.KEPT)
                    restore(1)
                    Overlap.onSaved = { faults.arm(barrier, ForceFaults.Loss.LOST) }
                    val answer = query("insert json 5 into ov:after(jn:doc('j','r'))")
                    Overlap.onSaved = {}
                    val lost = faults.fired()
                    faults.powerLoss()
                    faults.arm(0, ForceFaults.Loss.KEPT)
                    val content = content("j")
                    assertTrue("1001" in content, "barrier $barrier: $content")
                    if (answer.statusCode() == 200) {
                        assertEquals("""[{"a":1},2,1001,5]""", content, "barrier $barrier")
                    } else {
                        assertTrue(lost, answer.bodyAsString())
                        assertTrue(content in listOf("""[{"a":1},2,1001]""", """[{"a":1},2,1001,5]"""), "barrier $barrier: $content")
                    }
                } while (lost)
                assertTrue(barrier > 1, "no barrier of the second commit was reached")
            }
        }
    }

    /**
     * The routes that evaluate no query take the writer first. Another writer is at work when the
     * request arrives and commits while it waits: the change is made on top of the other one.
     */
    @Test
    fun theOtherRoutesAddToTheOtherChange() = live {
        // What the server writes around an XML document.
        val envelope = Regex("""</?rest:[^>]*>|<\?xml[^>]*>| rest:\w+="[^"]*"|\s+""")
        suspend fun overlapped(database: String, method: HttpMethod, suffix: String, body: String, status: Int, expected: String,
                               match: String? = null) {
            val type = if (body.startsWith("<")) "application/xml" else "application/json"
            val answer = Overlap.whileAWriterIsAtWork(directory.resolve("sirix-data").resolve(database)) {
                send(method, "/$database/r$suffix", body, type, match = match)
            }
            assertEquals(status, answer.statusCode(), "$method $suffix: ${answer.bodyAsString()}")
            assertEquals(expected, content(database).replace(envelope, ""), "$method $suffix")
        }
        val json = listOf(
            "nodeId=1&insert=asFirstChild" to """[5,{"a":1},2,1001]""",
            "nodeId=2&insert=asRightSibling" to """[{"a":1},5,2,1001]""",
            "nodeId=2&insert=asLeftSibling" to """[5,{"a":1},2,1001]"""
        )
        for ((mode, expected) in json) {
            restore(0)
            overlapped("j", HttpMethod.POST, "?$mode", "5", 200, expected)
            assertEquals(3, revisions("j"), mode)
        }
        restore(0)
        overlapped("j", HttpMethod.DELETE, "?nodeId=2", "", 204, """[2,1001]""")
        restore(0)
        val stale = send(HttpMethod.GET, "/j/r").getHeader("ETag")
        overlapped("j", HttpMethod.DELETE, "?nodeId=1", "", 412, """[{"a":1},2,1001]""", stale)
        // These two name the content they want: the other change stays in the history.
        restore(0)
        overlapped("j", HttpMethod.POST, "/revert", """{"targetRevision":1}""", 201, """[{"a":1},2]""")
        assertEquals(3, revisions("j"))
        restore(0)
        overlapped("j", HttpMethod.POST, "/revert", """{"targetRevision":1,"expectedHead":1}""", 409, """[{"a":1},2,1001]""")
        restore(0)
        overlapped("j", HttpMethod.PUT, "", "[7]", 412, """[{"a":1},2,1001]""", send(HttpMethod.GET, "/j/r").getHeader("ETag"))

        val xml = listOf(
            "nodeId=2&insert=asFirstChild" to "<b><n/>1</b><c/>", "nodeId=2&insert=asRightSibling" to "<b>1</b><n/><c/>",
            "nodeId=2&insert=asLeftSibling" to "<n/><b>1</b><c/>", "nodeId=2&insert=replace" to "<n/><c/>"
        )
        for ((mode, expected) in xml) {
            restore(0)
            overlapped("x", HttpMethod.POST, "?$mode", "<n/>", 200, "<a><f1001/>$expected</a>")
        }
        restore(0)
        overlapped("x", HttpMethod.DELETE, "?nodeId=2", "", 204, "<a><f1001/><c/></a>")
    }
}
