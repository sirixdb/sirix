package io.sirix.rest.crud

import com.sun.net.httpserver.HttpServer
import io.brackit.query.QueryContext
import io.brackit.query.atomic.QNm
import io.brackit.query.atomic.Str
import io.brackit.query.compiler.Bits
import io.brackit.query.function.AbstractFunction
import io.brackit.query.function.io.IOFun
import io.brackit.query.function.json.Load
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.type.AtomicType
import io.brackit.query.jdm.type.Cardinality
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.Namespaces
import io.brackit.query.module.StaticContext
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.access.trx.node.xml.XmlIndexController
import io.sirix.api.Database
import io.sirix.api.json.JsonResourceSession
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
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicInteger

/**
 * REST-226 over live requests: a query's rights are decided where the engine takes the change.
 *
 * The changes of [CHANGES] are made by a function this test registers. No part of the server knows its
 * name, so what refuses it is the engine's boundary and not a list of functions.
 */
@Tag("offline")
@Verifies("REST-226")
class QueryRightsHttpTest {

    @TempDir
    lateinit var directory: Path

    private val storage: Path get() = directory.resolve("sirix-data")

    private inner class Server(val client: WebClient, val port: Int, val identity: OfflineIdentityProvider) {
        val administrator = identity.accessToken(OfflineIdentityProvider.ALL_ROLES)

        suspend fun send(method: HttpMethod, uri: String, token: String, type: String?, body: String,
                         format: String? = null, match: String? = null): HttpResponse<Buffer> {
            val request = client.request(method, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer $token")
            if (match != null) request.putHeader("If-Match", match)
            if (type != null) request.putHeader("Content-Type", type)
            if (format != null) request.putHeader("Accept", format)
            return if (body.isEmpty()) request.send().coAwait() else request.sendBuffer(Buffer.buffer(body)).coAwait()
        }

        suspend fun query(roles: String, query: String, uri: String = "/", window: Boolean = false, match: String? = null): HttpResponse<Buffer> {
            val body = JsonObject().put("query", query)
            if (window) body.put("startResultSeqIndex", 0).put("endResultSeqIndex", 0)
            return send(HttpMethod.POST, uri, identity.accessToken(roles), null, body.encode(), match = match)
        }

        suspend fun put(uri: String, type: String, document: String) {
            val answer = send(HttpMethod.PUT, uri, administrator, type, document)
            assertTrue(answer.statusCode() in 200..201, "$uri: ${answer.bodyAsString()}")
        }

        /** The databases every case starts from. */
        suspend fun restore() {
            Files.createDirectories(storage)
            assertEquals(204, send(HttpMethod.DELETE, "/", administrator, null, "").statusCode())
            put("/$JSON/r", "application/json", """[{"a":1,"g":"x"},{"a":2,"g":"y"}]""")
            put("/$XML/r", "application/xml", "<a><b>1</b><c>2</c></a>")
        }
    }

    private fun live(block: suspend Server.() -> Unit): Unit = runBlocking {
        register()
        OfflineIdentityProvider.running { identity ->
            OfflineRestServer.withHttp(directory, identity.configuration()) { client, port ->
                Server(client, port, identity).apply { restore() }.block()
            }
        }
    }

    /**
     * Every file and directory below the storage root with its content. The lock file is left out: its
     * content names the process that last opened the database, for reading too.
     */
    private fun stored(): Map<String, String> = Files.walk(storage).use { entries ->
        entries.toList().filter { it.fileName.toString() != ".lock" }.associate { entry ->
            storage.relativize(entry).toString() to if (Files.isDirectory(entry)) "directory" else {
                MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(entry)).joinToString("") { "%02x".format(it) }
            }
        }
    }

    @Test
    fun aCallerWhoMayOnlyViewChangesNothing() = live {
        val before = stored()
        val failures = VIEWER_QUERIES.map { query ->
            val answer = query("view", query)
            val after = stored()
            Executable { assertEquals(403 to before, answer.statusCode() to after, "$query: ${answer.bodyAsString()}") }
        }
        assertAll(failures)
    }

    @Test
    fun aCallerWhoMayOnlyViewChangesNothingThroughAnyRoute() = live {
        val before = stored()
        for (route in WRITING_ROUTES) {
            val answer = send(route.method, route.uri, identity.accessToken("view"), route.type, route.body)
            assertEquals(403, answer.statusCode(), "$route: ${answer.bodyAsString()}")
            assertEquals(before, stored(), "$route")
        }
    }

    /**
     * The model is the table of REST-226: a change is made exactly when the caller holds every right
     * it needs, server-wide or for the database it touches. All eight sets of rights are tried with all
     * three places a right can be granted for.
     */
    @Test
    fun aChangeByAnUnknownFunctionNeedsExactlyItsRights() = live {
        for ((name, change) in CHANGES) {
            for (held in subsetsOf(RIGHTS)) for (scope in listOf("", "${change.database}-", "another-")) {
                val roles = (listOf("view") + held.map { "$scope$it" }).joinToString(",")
                val permitted = held.containsAll(change.needs) && scope != "another-"
                val before = stored()
                val answer = query(roles, "qrt:change('$name','$storage')")
                val case = "$name by $roles: ${answer.bodyAsString()}"
                assertEquals(if (permitted) 200 else 403, answer.statusCode(), case)
                if (permitted) restore() else assertEquals(before, stored(), case)
            }
        }
    }

    @Test
    fun anUpdatingQueryNeedsTheRightOnTheDatabaseItWrites() = live {
        for (update in listOf("delete json jn:doc('$JSON','r')[0]", "insert node <n/> into xn:doc('$XML','r')/a")) {
            val database = if ("xn:" in update) XML else JSON
            val before = stored()
            for (roles in listOf("view,another-modify", "view,$database-create", "view,$database-delete", "view,create,delete")) {
                val answer = query(roles, update)
                assertEquals(403, answer.statusCode(), "$roles: $update: ${answer.bodyAsString()}")
                assertEquals(before, stored(), "$roles: $update")
            }
            val answer = query("view,$database-modify", update)
            assertEquals(200, answer.statusCode(), "$update: ${answer.bodyAsString()}")
            restore()
        }
    }

    private fun evaluated(text: String): String = "bit:eval(\"${text.replace("\"", "\"\"")}\")"

    @Test
    fun evaluatedUpdatesBelongToTheWholeRequest() = live {
        put("/other/r", "application/json", """[{"a":1}]""")
        val allowed = "replace json value of jn:doc('$JSON','r')[0].a with 9"
        val refused = "replace json value of jn:doc('other','r')[0].a with 9"
        for (depth in 1..2) {
            fun nested(text: String): String = (1..depth).fold(text) { query, _ -> evaluated(query) }
            for (text in listOf(
                nested("($allowed, $refused)"),
                "($allowed, insert json (${nested(refused)}, {'z':1}) into jn:doc('$JSON','r')[0])",
                "replace json value of jn:doc('other','r')[0].a with (${nested(allowed)}, 9)",
                "(${nested(allowed)}, xn:drop-resource('$XML','r'))"
            )) {
                val before = stored()
                val answer = query("view,$JSON-modify", text)
                assertEquals(403, answer.statusCode(), "$text: ${answer.bodyAsString()}")
                assertEquals(before, stored(), text)
            }
        }
        for (text in listOf("($allowed, $refused)", "($allowed, replace json value of jn:doc('$JSON','r')[1].a with (xn:drop-resource('$XML','r'),9))")) {
            val before = stored()
            assertEquals(403, query("view,$JSON-modify", text).statusCode())
            assertEquals(before, stored())
        }
    }

    @Test
    fun evaluatedUpdatesRecordRequestMetadata() = live {
        for ((database, type, document, change) in listOf(
            listOf(JSON, "application/json", "[1,2]", "delete json jn:doc('$JSON','timed')[0]"),
            listOf(XML, "application/xml", "<a><b/></a>", "delete node xn:doc('$XML','timed')/a/b")
        )) {
            put("/$database/timed?commitTimestamp=2019-01-01T00:00:00Z", type, document)
            val timestamp = "2020-01-01T00:00:00.123456Z"
            val answer = query("view,$database-modify", evaluated(change),
                "/?commitMessage=evaluated&commitTimestamp=$timestamp")
            assertEquals(200, answer.statusCode(), answer.bodyAsString())
            val response = send(HttpMethod.GET, "/$database/timed/history", administrator, null, "")
            assertEquals(200, response.statusCode(), response.bodyAsString())
            val revision = response.bodyAsJsonObject()!!.getJsonArray("history").getJsonObject(0)
            assertEquals(2, revision.getInteger("revision"))
            assertEquals("evaluated", revision.getString("commitMessage"))
            assertEquals(timestamp, revision.getString("revisionTimestamp"))
        }
    }

    @Test
    fun evaluatedUpdatesKeepRightsAndWindowRefusals() = live {
        for (text in listOf("delete json jn:doc('$JSON','r')[0]", "delete node xn:doc('$XML','r')/a/b")) {
            val before = stored()
            assertEquals(403, query("view", evaluated(text)).statusCode())
            assertEquals(before, stored())
            assertEquals(400, query("view,modify", evaluated(text), window = true).statusCode())
            assertEquals(before, stored())
        }
        assertEquals(200, query("view", evaluated("for \$i in 1 to 3 return \$i")).statusCode())
    }

    @Test
    fun privateImportStagingUsesOnlyTheTargetRight() = live {
        for ((database, prefix, content) in listOf(Triple(JSON, "jn", "[3,4]"), Triple(XML, "xn", "<a><b>3</b></a>"))) {
            val change = "count($prefix:import('$database','r','$content'))"
            for (roles in listOf("view,modify", "view,$database-modify")) {
                restore()
                val before = stored()
                assertEquals(403, query("view", change).statusCode())
                assertEquals(before, stored())
                val current = send(HttpMethod.GET, "/$database/r", administrator, null, "").getHeader("ETag")
                assertTrue(!current.isNullOrEmpty())
                val answer = query(roles, change, "/$database/r", match = current)
                assertEquals(200, answer.statusCode(), answer.bodyAsString())
                val newHead = send(HttpMethod.GET, "/$database/r", administrator, null, "").getHeader("ETag")
                assertTrue(current != newHead)
                val after = stored()
                assertEquals(412, query(roles, change, "/$database/r", match = current).statusCode())
                assertEquals(after, stored())
                val unconditional = query(roles, change)
                assertEquals(200, unconditional.statusCode(), unconditional.bodyAsString())
                assertFalse(stored().keys.any { it.contains(".sirix-import-") })
            }
        }
    }

    @Test
    fun replacementStagingKeepsTheReplacementRights() = live {
        for ((database, prefix, content) in listOf(Triple(JSON, "jn", "[3]"), Triple(XML, "xn", "<n/>"))) {
            for (scope in listOf("", "$database-")) {
                val change = "$prefix:replace-resource-from('$database','r','$content')"
                val before = stored()
                assertEquals(403, query("view,${scope}modify", change).statusCode())
                assertEquals(before, stored())
                val roles = "view,${scope}modify,${scope}create,${scope}delete"
                val answer = query(roles, change)
                assertEquals(200, answer.statusCode(), answer.bodyAsString())
                assertFalse(stored().keys.any { it.contains(".sirix-import-") })
                restore()
            }
        }
    }

    /** Two databases, one right: what the caller may change is rolled back with what it may not. */
    @Test
    fun anUpdatingQueryRefusedOnOneDatabaseChangesNeither() = live {
        put("/other/r", "application/json", """[{"a":1}]""")
        val before = stored()
        for ((first, second) in listOf(JSON to "other", "other" to JSON)) {
            val answer = query(
                "view,$JSON-modify", "(delete json jn:doc('$first','r')[0], delete json jn:doc('$second','r')[0])"
            )
            assertEquals(403, answer.statusCode(), answer.bodyAsString())
            assertEquals(before, stored(), "$first before $second")
        }
    }

    /** An updating query of a caller without any right to change is refused before its first step runs. */
    @Test
    fun anUpdatingQueryIsRefusedBeforeItIsEvaluated() = live {
        val seen = evaluations
        val answer = query("view", "let \$seen := qrt:evaluated() return delete json jn:doc('$JSON','r')[0]")
        assertEquals(403, answer.statusCode(), answer.bodyAsString())
        assertEquals(seen, evaluations)
    }

    @Test
    fun aDatabaseIsRemovedWithTheDeleteRightAlone() = live {
        assertEquals(403, query("view,modify,create", "jn:drop-database('$JSON')").statusCode())
        assertTrue(Files.exists(storage.resolve(JSON)))
        assertEquals(200, query("view,$JSON-delete", "jn:drop-database('$JSON')").statusCode())
        assertFalse(Files.exists(storage.resolve(JSON)))
        // A database without a resource is a database: nothing else in it asks for the right.
        Databases.createJsonDatabase(DatabaseConfiguration(storage.resolve("empty")))
        assertEquals(403, query("view,modify,create", "jn:drop-database('empty')").statusCode())
        assertTrue(Databases.existsDatabase(storage.resolve("empty")))
        assertEquals(200, query("view,empty-delete", "jn:drop-database('empty')").statusCode())
        assertFalse(Databases.existsDatabase(storage.resolve("empty")))
    }

    @Test
    fun onlyWhatAQueryCreatedItselfMayItTakeBackWithTheCreateRight() = live {
        Databases.createJsonDatabase(DatabaseConfiguration(storage.resolve("empty")))
        for ((own, other) in listOf("mine" to "empty", "alsomine" to JSON)) {
            val removal = "jn:drop-database('$other')"
            val answer = query("view,create", "let \$mine := jn:store('$own','r','[1]') return $removal")
            assertEquals(403, answer.statusCode(), "$removal: ${answer.bodyAsString()}")
        }
        assertTrue(Databases.existsDatabase(storage.resolve("empty")))
        assertTrue(Files.exists(storage.resolve("$JSON/resources/r/data/sirix.data")))
    }

    /** The right to create covers taking back a creation that failed half way. */
    @Test
    fun aFailedCreationIsTakenBackWithTheCreateRightAlone() = live {
        val before = stored()
        val answer = query("view,create", "jn:store('fresh','r','[1,')")
        assertEquals(400, answer.statusCode(), answer.bodyAsString())
        assertEquals(before, stored())
        assertEquals(200, query("view,create", "jn:store('fresh','r','[1]')").statusCode())
    }

    @Test
    fun aRightOnANestedDatabaseIsNamedByItsWholePath() = live {
        assertEquals(200, query("view,create", "jn:store('tenant/$JSON','r','[1]')").statusCode())
        val before = stored()
        val update = "append json 2 into jn:doc('tenant/$JSON','r')"
        assertEquals(403, query("view,$JSON-modify", update).statusCode())
        assertEquals(before, stored())
        assertEquals(200, query("view,tenant/$JSON-modify", update).statusCode())
    }

    /** A name that leads out of the data directory carries no right of its own. */
    @Test
    fun aDatabaseOutsideTheDataDirectoryNeedsTheServerWideRight() = live {
        val outside = directory.resolve("outside")
        Databases.createJsonDatabase(DatabaseConfiguration(outside))
        Databases.openJsonDatabase(outside).use { it.createResource(ResourceConfiguration.newBuilder("r").build()) }
        Files.createSymbolicLink(storage.resolve("link"), outside)
        val change = "qrt:change('write link','$storage')"
        assertEquals(403, query("view,link-modify,outside-modify", change).statusCode())
        assertEquals(200, query("view,modify", change).statusCode())
    }

    /** REST-219 holds at the same boundary, after the right. */
    @Test
    fun aWindowRefusesAChangeByAnUnknownFunction() = live {
        val before = stored()
        for (name in CHANGES.keys) {
            val change = "qrt:change('$name','$storage')"
            val authorized = query(OfflineIdentityProvider.ALL_ROLES, change, window = true)
            assertEquals(400, authorized.statusCode(), "$name: ${authorized.bodyAsString()}")
            assertEquals(403, query("view", change, window = true).statusCode(), name)
            assertEquals(before, stored(), name)
        }
    }

    /** Counts who connects to it; nothing of the server has a reason to. */
    private class Listener : AutoCloseable {
        private val connections = AtomicInteger()
        private val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0).apply {
            createContext("/") { exchange ->
                connections.incrementAndGet()
                exchange.sendResponseHeaders(404, -1)
                exchange.close()
            }
            start()
        }
        val address = "http://${server.address.hostString}:${server.address.port}/m"
        val seen: Int get() = connections.get()

        override fun close() = server.stop(0)
    }

    /** The answers of every route that takes a query, for both kinds of result. */
    private suspend fun Server.answers(token: String, query: String): List<Pair<String, HttpResponse<Buffer>>> {
        val inPath = URLEncoder.encode(query, Charsets.UTF_8).replace("+", "%20")
        val inBody = JsonObject().put("query", query).encode()
        val places = listOf("/" to "application/json", "/" to "application/xml", "/$JSON/r" to "application/json",
            "/$XML/r" to "application/xml")
        return places.flatMap { (uri, format) ->
            listOf(
                "GET $uri as $format" to send(HttpMethod.GET, "$uri?query=$inPath", token, null, "", format),
                "POST $uri as $format" to send(HttpMethod.POST, uri, token, null, inBody, format)
            )
        }
    }

    /**
     * No role is a right to a file of the server, the data files of the databases included. The calls are
     * generated from the table the queries are compiled against, so an overload cannot be forgotten.
     */
    @Test
    fun aQueryOpensNoFileOfTheServer() = live {
        val named = Files.writeString(directory.resolve("named"), "<secret/>")
        Listener().use { listener ->
            val calls = listOf(named.toString(), listener.address).flatMap { name ->
                callsNaming(name) + "xn:serialize(<a/>,false(),'$name')"
            }
            refusedEverywhere(calls + calls.map { "bit:eval(\"$it\")" } + calls.map { "for \$i in 1 to 2 return $it" })
            assertEquals(0, listener.seen)
        }
        assertEquals("<secret/>", Files.readString(named))
        assertEquals(200, query("view", "xn:serialize(<a/>,false(),())").statusCode())
    }

    /** What a query can open without calling a function that opens files. */
    @Test
    fun aQueryOpensNothingTheServerWouldReadForIt() = live {
        Listener().use { listener ->
            val import = "import module namespace m = 'urn:m' at '${listener.address}'; 1"
            val declaring = "bit:parse('<!DOCTYPE a SYSTEM \"${listener.address}\"><a/>')"
            refusedEverywhere(listOf(
                import, "bit:eval(\"$import\")", "sdb:explain(\"$import\")", declaring,
                "bit:eval(\"${declaring.replace("\"", "\"\"")}\")", "bit:eval(\"jn:exists-database('/${listener.address}')\")"
            ))
            query("view", "bit:eval(\"jn:exists-database('${listener.address}')\")")
            assertEquals(0, listener.seen)
        }
        assertEquals(200, query("view", "count(bit:parse('<a/>'))").statusCode())
        assertEquals("""{"rest":[2]}""", query("view", "bit:eval(\"jn:doc('$JSON','r')[1].a + 0\")").bodyAsString())
    }

    /** A name that leads out of the data directory names a directory of the server and no database. */
    @Test
    fun aQueryOpensNoDatabaseOutsideTheDataDirectory() = live {
        val outside = directory.resolve("outside")
        Databases.createJsonDatabase(DatabaseConfiguration(outside))
        Databases.openJsonDatabase(outside).use { it.createResource(ResourceConfiguration.newBuilder("r").build()) }
        val relative = storage.relativize(outside).toString()
        refusedEverywhere(listOf(outside.toString(), relative, "$JSON/../$relative").flatMap { name ->
            listOf("jn:doc('$name','r')", "jn:exists-database('$name')", "xn:doc('$name','r')", "doc('$name')",
                "jn:json-doc('$name')", "jn:store('$name','n','[1]')", "xn:store('$name','n',<n/>)", "bit:drop('$name')")
        })
        assertTrue(Databases.existsDatabase(outside))
        Databases.openJsonDatabase(outside).use { assertFalse(it.existsResource("n")) }
    }

    private suspend fun Server.refusedEverywhere(queries: List<String>) {
        val before = stored()
        for (roles in listOf("view", OfflineIdentityProvider.ALL_ROLES)) {
            val token = identity.accessToken(roles)
            for (query in queries) for ((route, answer) in answers(token, query)) {
                assertEquals(403, answer.statusCode(), "$roles: $route: $query: ${answer.bodyAsString()}")
            }
        }
        assertEquals(before, stored())
    }

    /** The engine writes the derived companion of a valid-time resource itself, for whoever reads or writes the source. */
    @Test
    fun theEnginesOwnMaintenanceNeedsNoRightOfTheCaller() = live {
        put("/$JSON/t?validFromPath=from&validToPath=to", "application/json",
            """[{"from":"2020-01-01T00:00:00Z","to":"2021-01-01T00:00:00Z","n":1}]""")
        val read = "count(jn:valid-at('$JSON','t',xs:dateTime('2020-06-01T00:00:00Z')))"
        for (step in 1..2) {
            val seen = query("view", read)
            assertEquals(200, seen.statusCode(), seen.bodyAsString())
            val written = query("view,$JSON-modify", "replace json value of jn:doc('$JSON','t')[0].n with ${step + 1}")
            assertEquals(200, written.statusCode(), written.bodyAsString())
        }
    }

    private class Route(val method: HttpMethod, val uri: String, val type: String? = null, val body: String = "") {
        override fun toString() = "$method $uri"
    }

    private class Change(val database: String, val needs: Set<String>, val make: (Path) -> Unit)

    private object ChangeFunction : AbstractFunction(
        QNm(NAMESPACE, PREFIX, "change"),
        Signature(SequenceType(AtomicType.STR, Cardinality.One), TEXT, TEXT), true
    ) {
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence {
            val name = (arguments[0] as Str).stringValue()
            (if (name == "write link") LINKED_WRITE else CHANGES.getValue(name)).make(Path.of((arguments[1] as Str).stringValue()))
            return Str("done")
        }
    }

    private object EvaluatedFunction : AbstractFunction(
        QNm(NAMESPACE, PREFIX, "evaluated"), Signature(SequenceType(AtomicType.STR, Cardinality.One)), true
    ) {
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence {
            evaluations++
            return Str("evaluated")
        }
    }

    companion object {
        private const val JSON = "j"
        private const val XML = "x"
        private const val NAMESPACE = "https://sirix.io/test/query-rights"
        private const val PREFIX = "qrt"
        private val TEXT = SequenceType(AtomicType.STR, Cardinality.One)
        private val RIGHTS = listOf("create", "modify", "delete")

        @Volatile
        private var evaluations = 0

        /** The functions and expressions of the query language that change a resource or a database. */
        private val VIEWER_QUERIES = run {
            val json = "jn:doc('$JSON','r')"
            val xml = "xn:doc('$XML','r')"
            listOf(
                "jn:store('$JSON','n','[1]')", "jn:store('$JSON','r','[1]')", "jn:store('n','n','[1]')", "jn:load('$JSON','n','[1]')",
                "jn:import('$JSON','r',$json)", "jn:replace-resource('$JSON','r','[1]')", "jn:replace-resource-from('$JSON','r','[1]')",
                "jn:drop-database('$JSON')", "jn:drop-resource('$JSON','r')",
                "jn:create-name-index($json,'g')", "jn:create-path-index($json,'/[]/g')",
                "jn:create-cas-index($json,'xs:integer','/[]/a')", "jn:create-projection-index($json,'/[]',('/[]/a'))",
                "jn:create-temporal-aggregate-index($json,'/[]','g','max(a)')", "jn:create-valid-time-index($json)",
                "jn:drop-projection-index($json)", "jn:drop-temporal-aggregate-index($json)", "jn:drop-valid-time-index($json)",
                "sdb:commit($json)", "sdb:rollback($json)", "sdb:commit($xml)", "sdb:rollback($xml)",
                "xn:store('$XML','n',<n/>)", "xn:store('n','n',<n/>)", "xn:load('$XML','n','<n/>')", "xn:import('$XML','r','<n/>')",
                "xn:replace-resource('$XML','r',<n/>)", "xn:replace-resource-from('$XML','r','<n/>')", "xn:drop-resource('$XML','r')",
                "xn:create-name-index($xml,())", "xn:create-path-index($xml,'/a')", "xn:create-cas-index($xml,'xs:string','/a')",
                "xn:create-projection-index($xml,'/a','/a/b')", "xn:drop-projection-index($xml)",
                "bit:create('n')", "bit:drop('$XML')", "bit:store('n',<n/>)", "bit:store('$XML',<n/>,false())",
                "bit:eval(\"xn:drop-resource('$XML','r')\")", "bit:eval(\"bit:drop('$XML')\")",
                "replace json value of $json[0].a with 9", "delete json $json[0]", "append json 3 into $json",
                "insert json {\"z\":1} into $json[0]", "rename json $json[0].a as 'q'", "insert json 1 into $json at position 0",
                "insert node <n/> into $xml/a", "insert node <n/> before $xml/a/b", "insert nodes <n/> as first into $xml/a",
                "delete node $xml/a/b", "replace node $xml/a/b with <n/>", "replace value of node $xml/a/b with 'z'",
                "rename node $xml/a/b as 'q'", "if (1 = 1) then delete json $json[0] else ()",
                "declare updating function local:f() { delete node $xml/a/b }; local:f()",
                "for \$i in 1 to 2 let \$stored := jn:store('$JSON',concat('n',\$i),'[1]') return \$stored"
            )
        }

        private val WRITING_ROUTES = listOf(
            Route(HttpMethod.DELETE, "/"), Route(HttpMethod.DELETE, "/$JSON"), Route(HttpMethod.DELETE, "/$JSON/r"),
            Route(HttpMethod.DELETE, "/$JSON/r?nodeId=2"), Route(HttpMethod.DELETE, "/$XML/r"),
            Route(HttpMethod.PUT, "/n", "application/json"), Route(HttpMethod.PUT, "/n/r", "application/json", "[1]"),
            Route(HttpMethod.PUT, "/$JSON/r", "application/json", "[1]"), Route(HttpMethod.PUT, "/$XML/r", "application/xml", "<n/>"),
            Route(HttpMethod.POST, "/$JSON", "multipart/form-data; boundary=B"),
            Route(HttpMethod.POST, "/$JSON/r?nodeId=1&insert=asFirstChild", "application/json", "[1]"),
            Route(HttpMethod.POST, "/$XML/r?nodeId=1&insert=asFirstChild", "application/xml", "<n/>"),
            Route(HttpMethod.POST, "/$JSON/r/revert?revision=1", "application/json"),
            Route(HttpMethod.GET, "/$JSON/r?query=delete%20json%20$$%5B0%5D"), Route(HttpMethod.GET, "/$XML/r?query=delete%20node%20/a/b"),
            Route(HttpMethod.GET, "/?query=bit:drop('$XML')"),
            Route(HttpMethod.POST, "/$JSON/r", null, """{"query":"jn:drop-resource('j','r')"}""")
        )

        /** One call for every overload of the functions that open what their arguments name. */
        private fun callsNaming(name: String): List<String> = Functions().predefinedFunctions.entries.flatMap { (function, overloads) ->
            overloads.map { it.signature.params }.filter { parameters ->
                function.namespaceURI == IOFun.IO_NSURI ||
                    function.namespaceURI == Bits.BIT_NSURI && function.localName in setOf("load", "mkdir") ||
                    function == Load.DEFAULT_NAME && parameters.size == 2
            }.map { parameters ->
                val arguments = parameters.joinToString(",") { if (it.itemType == AtomicType.BOOL) "false()" else "'$name'" }
                "${function.prefix}:${function.localName}($arguments)"
            }
        }.also { assertTrue(it.size >= 10, it.toString()) }

        private fun json(storage: Path, database: String = JSON, use: (Database<JsonResourceSession>) -> Unit) =
            Databases.openJsonDatabase(storage.resolve(database)).use(use)

        private fun write(database: Database<JsonResourceSession>, resource: String) {
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    if (writer.hasFirstChild()) writer.moveToFirstChild()
                    if (writer.isDocumentRoot) {
                        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"))
                    } else {
                        writer.remove()
                    }
                    writer.commit()
                }
            }
        }

        /** One change for each way the engine takes one, with the rights the table of REST-226 gives it. */
        private val CHANGES: Map<String, Change> = mapOf(
            "write json" to Change(JSON, setOf("modify")) { storage -> json(storage) { write(it, "r") } },
            "write xml" to Change(XML, setOf("modify")) { storage ->
                Databases.openXmlDatabase(storage.resolve(XML)).use { database ->
                    database.beginResourceSession("r").use { session ->
                        session.beginNodeTrx().use { writer ->
                            writer.moveToFirstChild()
                            writer.remove()
                            writer.commit()
                        }
                    }
                }
            },
            "storage writer" to Change(JSON, setOf("modify")) { storage ->
                json(storage) { database ->
                    database.beginResourceSession("r").use { session ->
                        session.beginStorageEngineWriter(session.mostRecentRevisionNumber).close()
                    }
                }
            },
            "json index writer" to Change(JSON, setOf("modify")) { storage ->
                json(storage) { database -> database.beginResourceSession("r").use { it.getWtxIndexController<JsonIndexController>(1) } }
            },
            "xml index writer" to Change(XML, setOf("modify")) { storage ->
                Databases.openXmlDatabase(storage.resolve(XML)).use { database ->
                    database.beginResourceSession("r").use { it.getWtxIndexController<XmlIndexController>(1) }
                }
            },
            "create resource" to Change(JSON, setOf("create")) { storage ->
                json(storage) { assertTrue(it.createResource(ResourceConfiguration.newBuilder("n").build())) }
            },
            "create and write resource" to Change(JSON, setOf("create")) { storage ->
                json(storage) {
                    assertTrue(it.createResource(ResourceConfiguration.newBuilder("n").build()))
                    write(it, "n")
                    write(it, "n")
                }
            },
            "create and remove resource" to Change(JSON, setOf("create")) { storage ->
                json(storage) {
                    assertTrue(it.createResource(ResourceConfiguration.newBuilder("n").build()))
                    it.removeResource("n")
                }
            },
            "claim and write a taken resource" to Change(JSON, setOf("create", "modify")) { storage ->
                json(storage) {
                    assertFalse(it.createResource(ResourceConfiguration.newBuilder("r").build()))
                    write(it, "r")
                }
            },
            "claim and remove a taken resource" to Change(JSON, setOf("create", "delete")) { storage ->
                json(storage) {
                    assertFalse(it.createResource(ResourceConfiguration.newBuilder("r").build()))
                    it.removeResource("r")
                }
            },
            "replace resource" to Change(JSON, setOf("create", "modify", "delete")) { storage ->
                json(storage) { database ->
                    database.beginResourceReplacement("r").use { replacement ->
                        val staged = replacement.stagedResourceName()
                        assertTrue(database.createResource(ResourceConfiguration.newBuilder(staged).build()))
                        write(database, staged)
                        replacement.publish()
                    }
                }
            },
            "remove resource" to Change(JSON, setOf("delete")) { storage -> json(storage) { it.removeResource("r") } },
            "create database" to Change("n", setOf("create")) { storage ->
                assertTrue(Databases.createJsonDatabase(DatabaseConfiguration(storage.resolve("n"))))
            },
            "create and remove database" to Change("n", setOf("create")) { storage ->
                assertTrue(Databases.createJsonDatabase(DatabaseConfiguration(storage.resolve("n"))))
                Databases.removeDatabase(storage.resolve("n"))
            },
            "claim and remove a taken database" to Change(JSON, setOf("create", "delete")) { storage ->
                assertFalse(Databases.createJsonDatabase(DatabaseConfiguration(storage.resolve(JSON))))
                Databases.removeDatabase(storage.resolve(JSON))
            },
            "remove database" to Change(JSON, setOf("delete")) { storage -> Databases.removeDatabase(storage.resolve(JSON)) }
        )

        private val LINKED_WRITE = Change("link", setOf("modify")) { storage -> json(storage, "link") { write(it, "r") } }

        private var registered = false

        @Synchronized
        private fun register() {
            if (!registered) {
                Namespaces.predefine(PREFIX, NAMESPACE)
                Functions.predefine(ChangeFunction)
                Functions.predefine(EvaluatedFunction)
                registered = true
            }
        }

        private fun subsetsOf(rights: List<String>): List<Set<String>> =
            (0 until (1 shl rights.size)).map { bits -> rights.filterIndexed { index, _ -> bits and (1 shl index) != 0 }.toSet() }
    }
}
