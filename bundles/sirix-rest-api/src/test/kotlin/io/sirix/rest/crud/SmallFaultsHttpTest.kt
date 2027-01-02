package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.Json
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.Path

/** Live requests whose answer dropped, or spelled wrongly, something the client asked for. */
@Tag("offline")
internal class SmallFaultsHttpTest {
    @TempDir
    lateinit var directory: Path

    private class Server(val client: WebClient, val port: Int) {
        suspend fun send(
            method: HttpMethod, uri: String, body: String? = null, vararg headers: Pair<String, String>
        ): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri)
            headers.forEach { (name, value) -> request.putHeader(name, value) }
            return if (body == null) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun put(uri: String, body: String) {
            val type = if (body.startsWith("<")) "application/xml" else "application/json"
            assertEquals(201, send(HttpMethod.PUT, uri, body, "Content-Type" to type).statusCode())
        }

        suspend fun head(resource: String): JsonObject =
            send(HttpMethod.GET, "/$resource/history").bodyAsJsonObject()!!.getJsonArray("history").getJsonObject(0)
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port -> Server(client, port).block() }
    }

    /** The model of a commit is what the request says about it, in both formats. */
    @Test
    @Verifies("REST-223")
    fun theRemovalOfANodeRecordsItsCommitMetadata() = live {
        val instant = "2026-01-02T03:04:05.000006Z"
        for ((resource, body) in listOf("j/r" to "[1,2,3]", "x/r" to "<a><b/><c/></a>")) {
            put("/$resource?commitTimestamp=2025-01-01T00:00:00Z", body)
            val deleted = send(HttpMethod.DELETE, "/$resource?nodeId=2&commitMessage=gone%20%22now%22&commitTimestamp=$instant")
            assertEquals(204, deleted.statusCode(), deleted.bodyAsString())
            assertEquals(2, head(resource).getInteger("revision"))
            assertEquals("gone \"now\"", head(resource).getString("commitMessage"))
            assertEquals(instant, head(resource).getString("revisionTimestamp"))

            for (refused in listOf("nonsense", "2999-01-01T00:00:00Z")) {
                val answer = send(HttpMethod.DELETE, "/$resource?nodeId=3&commitTimestamp=$refused")
                assertEquals(400, answer.statusCode(), answer.bodyAsString())
                assertTrue(answer.bodyAsString()!!.contains("commitTimestamp"), answer.bodyAsString())
            }
            assertEquals(2, head(resource).getInteger("revision"))
        }
        put("/j/plain", "[1,2]")
        val answer = send(HttpMethod.DELETE, "/j/plain?nodeId=2&commitTimestamp=$instant")
        assertEquals(400, answer.statusCode(), answer.bodyAsString())
        assertEquals(1, head("j/plain").getInteger("revision"))
    }

    /** With a plan the answer is the one without it, beside the plan, whatever window is asked for. */
    @Test
    @Verifies("REST-228")
    fun aPlanAccompaniesTheResultWithAndWithoutAWindow() = live {
        put("/j/r", """[{"a":1},{"a":2},{"a":3}]""")
        val queries = listOf(
            "/" to "jn:doc('j','r')", "/" to "for \$i in jn:doc('j','r')[] where \$i.a gt 1 return \$i.a", "/" to "1+1", "/" to "()",
            "/j/r" to "$$", "/j/r" to "for \$i in $$[] where \$i.a gt 1 return {\"v\": \$i.a}", "/j/r" to "sum($$[].a)"
        )
        for ((route, query) in queries) {
            for (window in listOf("", "&startResultSeqIndex=0", "&startResultSeqIndex=1&endResultSeqIndex=1")) {
                val uri = "$route?query=${URLEncoder.encode(query, StandardCharsets.UTF_8)}$window"
                val plain = send(HttpMethod.GET, uri)
                assertEquals(200, plain.statusCode(), "$uri: ${plain.bodyAsString()}")
                assertEquals(plain.bodyAsString(), send(HttpMethod.GET, "$uri&plan=false").bodyAsString(), uri)
                for (stage in listOf("", "&planStage=parsed", "&planStage=optimized", "&planStage=both", "&planStage=candidates")) {
                    val planned = send(HttpMethod.GET, "$uri&plan=true$stage")
                    assertEquals(200, planned.statusCode(), "$uri$stage: ${planned.bodyAsString()}")
                    val answer = planned.bodyAsJsonObject()!!
                    assertEquals(setOf("results", "plan"), answer.fieldNames(), uri)
                    assertEquals(plain.bodyAsJsonObject(), answer.getJsonObject("results"), uri)
                    assertTrue(answer.getJsonObject("plan").size() > 0, "$uri$stage: ${planned.bodyAsString()}")
                    assertEquals(plain.getHeader("Sirix-Result-More"), planned.getHeader("Sirix-Result-More"), uri)
                }
            }
            val body = JsonObject().put("query", query).put("plan", true).put("startResultSeqIndex", 0)
            val posted = send(HttpMethod.POST, route, body.encode())
            assertEquals(setOf("results", "plan"), posted.bodyAsJsonObject()!!.fieldNames(), "$body: ${posted.bodyAsString()}")
        }
    }

    /** Each stage a request names is the plan it promises, in any letter case; without one it is the optimized plan. */
    @Test
    @Verifies("REST-228")
    fun thePlanIsTheOneOfTheRequestedStage() = live {
        put("/j/r", """[{"a":1,"b":1},{"a":2,"b":2}]""")
        val join = "for \$i in jn:doc('j','r')[], \$k in jn:doc('j','r')[] where \$i.a eq \$k.b and \$i.a gt 1 return \$k.a"
        suspend fun plan(query: String, stage: String) = send(
            HttpMethod.GET, "/?query=${URLEncoder.encode(query, StandardCharsets.UTF_8)}&plan=true$stage"
        ).bodyAsJsonObject()!!.getJsonObject("plan")

        val both = plan(join, "&planStage=both")
        assertNotEquals(both.getJsonObject("parsed"), both.getJsonObject("optimized"))
        assertEquals(both.getJsonObject("parsed"), plan(join, "&planStage=parsed"))
        assertEquals(both.getJsonObject("parsed"), plan(join, "&planStage=PARSED"))
        for (stage in listOf("", "&planStage=optimized", "&planStage=unknown")) {
            assertEquals(both.getJsonObject("optimized"), plan(join, stage), stage)
        }
        // The optimizer decided about the join, and has nothing to decide about a sum.
        val decided = plan(join, "&planStage=candidates")
        assertEquals(setOf("parsed", "optimized", "candidates"), decided.fieldNames())
        assertTrue("Join" in decided.getValue("optimized").toString() && "Join" !in decided.getValue("parsed").toString())
        assertEquals(decided.getValue("optimized"), decided.getJsonObject("candidates").getValue("chosenPlan"))
        assertEquals(
            JsonObject().putNull("chosenPlan").put("candidates", JsonArray()),
            plan("1+1", "&planStage=candidates").getJsonObject("candidates")
        )
    }

    /** The limit of REST-224 with every form of metadata: one JSON value, and never more of them than plain. */
    @Test
    @Verifies("REST-224")
    fun aNodeLimitWithMetadataAnswersValidJson() = live {
        val documents = listOf(
            """[1,[2,{"a":[3,4],"b":{}}],{"c":null},"x"]""", """{"a":1,"b":[1,2,{"c":3}],"d":{"e":{"f":[]}},"g":"y"}""", "[[],{},[[1]]]"
        )
        documents.forEachIndexed { index, document ->
            put("/j/d$index", document)
            for (metadata in listOf("true", "nodeKey", "nodeKeyAndChildCount", "all")) {
                for (limit in 1..16) for (extra in listOf("", "&maxLevel=2", "&maxChildren=1", "&prettyPrint=true", "&nextTopLevelNodes=2")) {
                    val uri = "/j/d$index?withMetaData=$metadata&numberOfNodes=$limit$extra"
                    val answer = send(HttpMethod.GET, uri)
                    assertEquals(200, answer.statusCode(), uri)
                    val value = runCatching { Json.decodeValue(answer.bodyAsString()) }
                        .getOrElse { throw AssertionError("$uri: ${answer.bodyAsString()}", it) }
                    if (extra != "&nextTopLevelNodes=2") assertTrue(records(value) <= limit, "$uri: ${answer.bodyAsString()}")
                }
            }
        }
    }

    private fun records(value: Any?): Int = when (value) {
        is JsonObject -> (if (value.containsKey("metadata")) 1 else 0) + value.map { records(it.value) }.sum()
        is JsonArray -> value.sumOf(::records)
        else -> 0
    }

    @Test
    @Verifies("REST-229")
    fun theIssuedPrincipalLogsOutWithoutAuthentication() = live {
        val issued = send(HttpMethod.POST, "/token", """{"username":"a","password":"b"}""").bodyAsJsonObject()!!
        val answer = send(HttpMethod.POST, "/logout", issued.encode(), "Content-Type" to "application/json")
        assertEquals(200, answer.statusCode(), answer.bodyAsString())
        for (body in listOf(
            JsonObject().put("principal", issued),
            JsonObject().put("access-token", "a").put("refresh-token", "b"),
            JsonObject().put("principal", JsonObject().put("access-token", "a").put("refresh-token", "b"))
        )) {
            val refused = send(HttpMethod.POST, "/logout", body.encode(), "Content-Type" to "application/json")
            assertEquals(400, refused.statusCode(), "$body: ${refused.bodyAsString()}")
        }
        for (body in listOf("", "{}", "[]", "{", """{"access_token":1}""", """{"principal":"x"}""", """{"principal":{}}""", """{"access_token":"a","refresh_token":1}""", """{"access_token":"a","refresh_token":null}""")) {
            val answer = send(HttpMethod.POST, "/logout", body, "Content-Type" to "application/json")
            assertEquals(400, answer.statusCode(), "$body: ${answer.bodyAsString()}")
        }
    }

    @Test
    @Verifies("REST-220")
    fun aBrowserMaySendPreconditionsAndReadTheToken() = live {
        put("/j/r", "[1]")
        val origin = "Origin" to "https://gui.example"
        val preflight = send(
            HttpMethod.OPTIONS, "/j/r", null, origin, "Access-Control-Request-Method" to "POST",
            "Access-Control-Request-Headers" to "if-match,if-none-match"
        )
        assertEquals(204, preflight.statusCode())
        val allowed = preflight.getHeader("Access-Control-Allow-Headers")!!.lowercase().split(',').map { it.trim() }
        assertTrue(allowed.containsAll(listOf("if-match", "if-none-match")), "$allowed")
        val read = send(HttpMethod.GET, "/j/r", null, origin)
        val exposed = read.getHeader("Access-Control-Expose-Headers")!!.lowercase().split(',').map { it.trim() }
        assertTrue("etag" in exposed && read.getHeader("ETag") != null, "$exposed")
    }

    /** REST-212 names every route that belongs to no single resource; each refuses each precondition header. */
    @Test
    @Verifies("REST-212")
    fun aRouteWithoutOneResourceRefusesEveryPrecondition() = live {
        put("/j/r", "[1]")
        for (header in listOf("If-Match", "If-None-Match", "ETag")) {
            val requests = listOf(
                Triple(HttpMethod.GET, "/?query=1", null), Triple(HttpMethod.POST, "/", """{"query":"1"}"""),
                Triple(HttpMethod.DELETE, "/", null), Triple(HttpMethod.DELETE, "/j", null), Triple(HttpMethod.PUT, "/new", "")
            )
            for ((method, uri, body) in requests) {
                val answer = send(method, uri, body, header to "*", "Content-Type" to "application/json")
                assertEquals(400, answer.statusCode(), "$method $uri $header: ${answer.bodyAsString()}")
                assertTrue(answer.bodyAsString()!!.contains(header), "$method $uri $header: ${answer.bodyAsString()}")
            }
        }
        assertEquals(1, head("j/r").getInteger("revision"))
        assertNull(send(HttpMethod.GET, "/new").getHeader("ETag"))
        assertEquals(404, send(HttpMethod.GET, "/new").statusCode())
    }
}
