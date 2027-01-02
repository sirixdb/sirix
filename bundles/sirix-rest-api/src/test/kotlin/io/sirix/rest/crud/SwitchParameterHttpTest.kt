package io.sirix.rest.crud

import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.api.json.JsonResourceSession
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
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.api.io.TempDir
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.Path

/**
 * REST-230: every switch under this requirement is read by one rule, with one live request per case.
 * Which switches a route has is taken from the schema. REST-227's exact XML storage option is tested
 * by XmlContentRestTest.
 */
@Tag("offline")
internal class SwitchParameterHttpTest {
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

        suspend fun text(uri: String, accept: String = JSON): String {
            val answer = send(HttpMethod.GET, uri, null, "Accept" to accept)
            assertEquals(200, answer.statusCode(), "$uri: ${answer.bodyAsString()}")
            return answer.bodyAsString()!!
        }

        suspend fun state(): List<String> = listOf(text("/?withResources=true"), text("/j/r/history"), text("/x/r/history"))
    }

    /** `j/r` and `x/r` with two revisions each. */
    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            Server(client, port).apply {
                assertEquals(201, send(HttpMethod.PUT, "/j/r", """[{"a":[1]}]""", "Content-Type" to JSON).statusCode())
                assertEquals(201, send(HttpMethod.PUT, "/x/r", DOCUMENT, "Content-Type" to XML).statusCode())
                assertEquals(200, send(HttpMethod.POST, "/j/r?nodeId=1&insert=asFirstChild", """{"b":2}""",
                    "Content-Type" to JSON).statusCode())
                assertEquals(200, send(HttpMethod.POST, "/x/r?nodeId=1&insert=asFirstChild", "<n/>",
                    "Content-Type" to XML).statusCode())
                block()
            }
        }
    }

    private class Read(val uri: String, val switch: String, val accept: String = JSON, val isOn: (String) -> Boolean) {
        override fun toString() = "$uri $switch $accept"
    }

    private fun encoded(text: String) = URLEncoder.encode(text, StandardCharsets.UTF_8)

    private fun indented(text: String) = text.contains(Regex("\n +\\S"))

    @Test
    @Verifies("REST-230")
    @Verifies("REST-228")
    fun aSwitchOfAReadIsOnForTrueAndForAnEmptyValueAndOffForFalse() = live {
        val xmlQuery = encoded("xn:doc('x','r')")
        val jsonQuery = encoded("jn:doc('j','r')[0]")
        val diff = "/j/r/diff?first-revision=1&second-revision=2"
        val planned = { text: String -> JsonObject(text).containsKey("plan") }
        val identified = { text: String -> text.contains("\"nodeKey\"") }
        val reads = listOf(
            Read("/j/r?revision=2", "prettyPrint", isOn = ::indented),
            Read("/j/r?start-revision=1&end-revision=2&maxLevel=9", "prettyPrint", isOn = ::indented),
            Read("/x/r?revision=2", "prettyPrint", XML, ::indented),
            Read("/?query=$xmlQuery", "prettyPrint", XML, ::indented),
            Read("/?startResultSeqIndex=0&query=$xmlQuery", "prettyPrint", XML, ::indented),
            Read("/x/r?query=\$\$", "prettyPrint", XML, ::indented),
            Read("$diff&format=tree", "prettyPrint", isOn = ::indented),
            Read("/?query=$jsonQuery", "nodeIdentity", isOn = identified),
            Read("/?startResultSeqIndex=0&query=$jsonQuery", "nodeIdentity", isOn = identified),
            Read("/j/r?query=$jsonQuery", "nodeIdentity", isOn = identified),
            Read("/?query=$jsonQuery", "plan", isOn = planned),
            Read("/j/r?query=$jsonQuery", "plan", isOn = planned),
            Read("/?a=b", "withResources") { it.contains("\"resources\"") },
            Read(diff, "include-data") { it.contains("\"data\"") }
        )
        val checks = ArrayList<Executable>()
        for (read in reads) {
            val absent = text(read.uri, read.accept)
            val on = text("${read.uri}&${read.switch}=true", read.accept)
            checks += Executable {
                assertTrue(!read.isOn(absent), "$read absent: $absent")
                assertTrue(read.isOn(on), "$read true: $on")
            }
            for ((parameter, expected) in listOf("${read.switch}=false" to absent, "${read.switch}=" to on, read.switch to on,
                "${read.switch}=false&${read.switch}=true" to absent, "${read.switch}&${read.switch}=false" to on)) {
                val answer = text("${read.uri}&$parameter", read.accept)
                checks += Executable { assertEquals(expected, answer, "$read $parameter") }
            }
        }
        assertAll(checks)
    }

    /** What the creation switches decide is read back from the stored resource. */
    @Test
    @Verifies("REST-230")
    @Verifies("REST-214")
    fun aSwitchOfACreationIsOnForTrueAndForAnEmptyValueAndOffForFalse() {
        val body = """[{"validFrom":"2024-01-01T00:00:00Z","validTo":"2025-01-01T00:00:00Z"}]"""
        class Creation(val switch: String, val others: String, val default: Boolean, val stored: (String) -> Boolean)
        val creations = listOf(
            Creation("useDeweyIDs", "a=b", false) { configuration(it).areDeweyIDsStored },
            Creation("descendantCounts", "a=b", true) { configuration(it).hasDescendantCounts() },
            Creation("useConventionalValidTime", "a=b", false) { configuration(it).validTimeConfig != null },
            Creation("autoCreateValidTimeIndex", "useConventionalValidTime", true) { name ->
                json(name) { !it.getRtxIndexController<JsonIndexController>(1).indexes.isEmpty() }
            }
        )
        val expectations = ArrayList<Triple<String, Boolean, () -> Boolean>>()
        live {
            for (creation in creations) {
                for ((index, case) in listOf("" to creation.default, creation.switch to true, "${creation.switch}=" to true,
                    "${creation.switch}=true" to true, "${creation.switch}=false" to false).withIndex()) {
                    val name = "${creation.switch}$index"
                    val created = send(HttpMethod.PUT, "/j/$name?${creation.others}&${case.first}", body, "Content-Type" to JSON)
                    assertEquals(201, created.statusCode(), "$name: ${created.bodyAsString()}")
                    expectations += Triple("${creation.switch}: '${case.first}'", case.second) { creation.stored(name) }
                }
            }
        }
        assertAll(expectations.map { (case, expected, stored) -> Executable { assertEquals(expected, stored(), case) } })
    }

    private fun configuration(resource: String): ResourceConfiguration = json(resource) { it.resourceConfig }

    private fun <R> json(resource: String, read: (JsonResourceSession) -> R): R =
        Databases.openJsonDatabase(DescendantCountRestSupport.database(directory, "j")).use { database ->
            database.beginResourceSession(resource).use(read)
        }

    /** The requests of each route the schema gives a switch; every one of them is served without the switch. */
    private val requests: Map<String, List<Request>> = mapOf(
        "get /" to listOf(Request("/?a=b"), Request("/?query=1")),
        "post /" to listOf(Request("/?a=b", """{"query":"1"}""", JSON), Request("/?a=b", "{}", JSON)),
        "post /{database}" to listOf(Request("/new?a=b", MULTIPART_BODY, "multipart/form-data; boundary=cut")),
        "head /{database}/{resource}" to listOf(Request("/j/r?a=b"), Request("/x/r?a=b", accept = XML), Request("/j/r?query=1")),
        "get /{database}/{resource}" to listOf(
            Request("/j/r?a=b"), Request("/j/r?nextTopLevelNodes=1"), Request("/j/r?query=1"),
            Request("/x/r?a=b", accept = XML), Request("/x/r?query=1", accept = XML)
        ),
        "put /{database}/{resource}" to listOf(
            Request("/j/new?a=b", "[1]", JSON), Request("/x/new?a=b", "<a/>", XML, XML), Request("/new/new?a=b", "[1]", JSON),
            Request("/j/r?a=b", "[1]", JSON), Request("/x/r?a=b", "<a/>", XML, XML)
        ),
        "post /{database}/{resource}" to listOf(
            Request("/j/r?nodeId=1&insert=asFirstChild", "7", JSON), Request("/x/r?nodeId=1&insert=asFirstChild", "<n/>", XML, XML),
            Request("/j/r?a=b", """{"query":"1"}""", "text/plain")
        ),
        "get /{database}/{resource}/diff" to listOf(
            Request("/j/r/diff?first-revision=1&second-revision=2"),
            Request("/j/r/diff?first-revision=1&second-revision=2&format=tree")
        )
    )

    private class Request(val uri: String, val body: String? = null, val type: String? = null, val accept: String = JSON)

    private fun declaredSwitches(): Map<String, List<String>> {
        val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
        val switches = LinkedHashMap<String, List<String>>()
        for ((path, item) in DescendantCountRestSupport.objectAt(document, "paths")) {
            for ((method, operation) in item as Map<*, *>) {
                val parameters = (operation as? Map<*, *>)?.get("parameters") as? List<*> ?: continue
                val names = parameters.map { DescendantCountRestSupport.resolve(document, it!!) }
                    .filter { (it["schema"] as Map<*, *>)["type"] == "boolean" }
                    .onEach {
                        if (it["name"] == "dropWhitespaceOnlyText") {
                            assertTrue(it["allowEmptyValue"] != true, "$method $path ${it["name"]}")
                        } else {
                            assertEquals(true, it["allowEmptyValue"], "$method $path ${it["name"]}")
                        }
                    }
                    .map { it["name"] as String }
                    .filterNot { it == "dropWhitespaceOnlyText" }
                if (names.isNotEmpty()) switches["$method $path"] = names
            }
        }
        return switches
    }

    @Test
    @Verifies("REST-230")
    @Verifies("REST-101")
    fun everyOtherValueIsRefusedWhereverTheSwitchIsDeclared() = live {
        val declared = declaredSwitches()
        assertEquals(requests.keys, declared.keys)
        assertEquals(
            setOf("prettyPrint", "nodeIdentity", "plan", "withResources", "include-data", "descendantCounts", "useDeweyIDs",
                "useConventionalValidTime", "autoCreateValidTimeIndex"),
            declared.values.flatten().toSet()
        )
        val before = state()
        val checks = ArrayList<Executable>()
        for ((route, switches) in declared) {
            val method = HttpMethod.valueOf(route.substringBefore(' ').uppercase())
            for (switch in switches) {
                for (request in requests.getValue(route)) {
                    for (value in listOf("TRUE", "False", "1", "0", "yes", "null", "%20", "true%20", "false,true")) {
                        val case = "$method ${request.uri}&$switch=$value"
                        val headers = arrayListOf("Accept" to request.accept)
                        request.type?.let { headers += "Content-Type" to it }
                        val answer = send(method, "${request.uri}&$switch=$value", request.body, *headers.toTypedArray())
                        checks += Executable {
                            assertEquals(400, answer.statusCode(), "$case: ${answer.bodyAsString()}")
                            assertNull(answer.getHeader("ETag"), case)
                            if (method != HttpMethod.HEAD) {
                                val message = answer.bodyAsJsonObject()!!.getString("message")
                                assertTrue(message.contains(switch), "$case: $message")
                            }
                        }
                    }
                }
            }
        }
        assertEquals(before, state())
        assertAll(checks)
    }

    /** The control of the refusals above: the same requests are served when the switch has one of its values. */
    @Test
    @Verifies("REST-230")
    fun theSameRequestsAreServedWithAValueOfTheSwitch() = live {
        val checks = ArrayList<Executable>()
        for ((route, switches) in declaredSwitches()) {
            val method = HttpMethod.valueOf(route.substringBefore(' ').uppercase())
            for (request in requests.getValue(route)) {
                for (value in listOf("=true", "=false", "=", "")) {
                    val parameters = switches.filterNot { it == "include-data" && "format=tree" in request.uri }
                        .joinToString("") { "&$it$value" }
                    val headers = arrayListOf("Accept" to request.accept)
                    request.type?.let { headers += "Content-Type" to it }
                    val answer = send(method, request.uri + parameters, request.body, *headers.toTypedArray())
                    checks += Executable {
                        assertTrue(answer.statusCode() in 200..201, "$method ${request.uri}$parameters: ${answer.bodyAsString()}")
                    }
                }
            }
        }
        assertAll(checks)
    }

    @Test
    @Verifies("REST-230")
    fun theMembersOfAQueryBodyAreJsonBooleans() = live {
        val query = "jn:doc('j','r')[0]"
        suspend fun ask(route: String, member: String, value: Any?, parameter: String = "") = send(
            HttpMethod.POST, "$route?a=b$parameter", JsonObject().put("query", query).put(member, value).encode(), "Accept" to "*/*"
        )
        for (route in listOf("/", "/j/r")) {
            for ((member, mark) in listOf("plan" to "\"plan\"", "nodeIdentity" to "\"nodeKey\"")) {
                for ((value, on) in listOf(true to true, false to false, null to false)) {
                    val answer = ask(route, member, value)
                    assertEquals(200, answer.statusCode(), answer.bodyAsString())
                    assertEquals(on, answer.bodyAsString()!!.contains(mark), "$route $member $value: ${answer.bodyAsString()}")
                }
                for (value in listOf("true", "", 1, JsonObject())) {
                    val answer = ask(route, member, value)
                    assertEquals(400, answer.statusCode(), "$route $member $value: ${answer.bodyAsString()}")
                    assertTrue(answer.bodyAsJsonObject()!!.getString("message").contains(member), answer.bodyAsString())
                }
                // The parameter wins over the member.
                assertTrue(!ask(route, member, true, "&$member=false").bodyAsString()!!.contains(mark), "$route $member")
                assertTrue(ask(route, member, false, "&$member").bodyAsString()!!.contains(mark), "$route $member")
            }
        }
    }

    /** The content between the tags of an XML answer is the stored one, however it was asked for. */
    @Test
    @Verifies("REST-230")
    fun anXmlAnswerIsIndentedOnRequestOnly() = live {
        val start = "<rest:sequence xmlns:rest=\"https://sirix.io/rest\"><rest:item>"
        val end = "</rest:item></rest:sequence>"
        fun content(body: String): String {
            val plain = body.replace(Regex("<rest:item [^>]+>"), "<rest:item>")
            assertTrue(plain.startsWith(start) && plain.endsWith(end), body)
            return plain.substring(start.length, plain.length - end.length).replace(Regex(" rest:id=\"[0-9]+\""), "")
        }
        val query = encoded("xn:doc('x','r',1)")
        for (uri in listOf("/x/r?revision=1", "/?query=$query", "/?startResultSeqIndex=0&query=$query")) {
            for (parameter in listOf("", "&prettyPrint=false")) {
                assertEquals(DOCUMENT, content(text(uri + parameter, XML)), uri + parameter)
            }
        }
        for ((method, uri) in listOf(HttpMethod.PUT to "/x/echo?a=b", HttpMethod.POST to "/x/echo?insert=replace")) {
            for (parameter in listOf("", "&prettyPrint=false", "&prettyPrint", "&prettyPrint=true")) {
                val answer = send(method, uri + parameter, DOCUMENT, "Content-Type" to XML)
                assertTrue(answer.statusCode() in 200..201, answer.bodyAsString())
                val body = answer.bodyAsString()!!
                if (parameter == "" || parameter.endsWith("false")) {
                    assertEquals(DOCUMENT, content(body), "$method $uri$parameter")
                } else {
                    assertTrue(indented(body), "$method $uri$parameter: $body")
                    assertNotEquals(DOCUMENT, body)
                }
            }
        }
    }

    private companion object {
        const val JSON = "application/json"
        const val XML = "application/xml"
        const val DOCUMENT = "<r><p>see<b>x</b>of</p><!--c--><q k=\"v\"><c/>d</q></r>"
        const val MULTIPART_BODY = "--cut\r\nContent-Disposition: form-data; name=\"f\"; filename=\"up\"\r\n" +
            "Content-Type: application/json\r\n\r\n[1]\r\n--cut--\r\n"
    }
}
