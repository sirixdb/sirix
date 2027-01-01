package io.sirix.rest.crud

import io.brackit.query.atomic.QNm
import io.sirix.access.Databases
import io.sirix.api.NodeCursor
import io.sirix.api.ResourceSession
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlNodeReadOnlyTrx
import io.sirix.api.xml.XmlResourceSession
import io.sirix.diff.service.FMSEImport
import io.sirix.diff.service.JsonFMSEImport
import io.sirix.access.trx.node.IndexController
import io.sirix.access.trx.node.json.JsonIndexController
import io.sirix.access.trx.node.xml.XmlIndexController
import io.sirix.service.xml.shredder.XmlShredder
import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Combinators
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.constraints.Size
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-231 against a model: rounds of concurrent requests over several resources. The history of a
 * resource is the order that has to explain everything. Every request answered as successful is in it
 * once, after those of earlier rounds; one answered as failed is not in it; the model, led through that
 * order, has the content of every revision and explains every read.
 */
@Tag("offline")
class OverlappingUpdateProperty {

    /**
     * What a resource holds: one number that is changed in place, a list, what was put in front of the
     * number, and the names that have an index of their own.
     */
    data class Content(val number: Int, val list: List<Int>, val front: List<Int> = emptyList(), val indexes: Set<Int> = emptySet())

    /** One kind of request, as a query and as what it means for the content it is applied to. */
    enum class Kind(val json: (String, Int) -> String, val xml: (String, Int) -> String, val meaning: (Content, Int, Content) -> Content) {
        APPEND(
            { d, v -> "insert json $v into ov:meet($d)" },
            { d, v -> "insert node <e v='$v'/> into ov:meet($d)/a" },
            { now, v, _ -> now.copy(list = now.list + v) }
        ),
        ADD(
            { d, v -> "let \$d := ov:meet($d) return replace json value of \$d[0].n with \$d[0].n + $v" },
            { d, v -> "let \$d := ov:meet($d) return replace value of node \$d/a/n with xs:int(\$d/a/n) + $v" },
            { now, v, _ -> now.copy(number = now.number + v) }
        ),
        DOUBLE_READ_TWICE(
            { d, _ -> "let \$n := ov:meet($d)[0].n return replace json value of $d[0].n with \$n * 2" },
            { d, _ -> "let \$n := xs:int(ov:meet($d)/a/n) return replace value of node $d/a/n with \$n * 2" },
            { now, _, _ -> now.copy(number = now.number * 2) }
        ),
        COUNT(
            { d, _ -> "let \$d := ov:meet($d) return insert json count(\$d[]) into \$d" },
            { d, _ -> "let \$d := ov:meet($d) return insert node <e v='{count(\$d/a/n) + count(\$d/a/e)}'/> into \$d/a" },
            { now, _, _ -> now.copy(list = now.list + (now.list.size + 1)) }
        ),
        REMOVE(
            { d, v -> "let \$d := ov:meet($d) return if (count(\$d[]) gt 1) then delete json \$d[1] else insert json $v into \$d" },
            { d, v -> "let \$d := ov:meet($d) return if (exists(\$d/a/e)) then delete node subsequence(\$d/a/e, 1, 1) else insert node <e v='$v'/> into \$d/a" },
            { now, v, _ -> now.copy(list = if (now.list.isEmpty()) listOf(v) else now.list.drop(1)) }
        ),
        FROM_THE_FIRST_REVISION(
            { d, v -> "insert json $v into ov:meet(${d.dropLast(1)},1))" },
            { d, v -> "insert node <e v='$v'/> into ov:meet(${d.dropLast(1)},1))/a" },
            { _, v, first -> first.copy(list = first.list + v) }
        ),
        INDEX(
            { d, v -> "let \$d := ov:meet($d) let \$i := jn:create-name-index(\$d,'i$v') return insert json $v into \$d" },
            { d, v -> "let \$d := ov:meet($d) let \$i := xn:create-name-index(\$d,xs:QName('i$v')) return insert node <e v='$v'/> into \$d/a" },
            { now, v, _ -> now.copy(list = now.list + v, indexes = now.indexes + v) }
        ),
        ONLY_INDEX(
            { d, v -> "let \$d := ov:meet($d) let \$i := jn:create-name-index(\$d,'i$v') return sdb:commit(\$d,'$v')" },
            { d, v -> "let \$d := ov:meet($d) let \$i := xn:create-name-index(\$d,xs:QName('i$v')) return sdb:commit(\$d,'$v')" },
            { now, v, _ -> now.copy(indexes = now.indexes + v) }
        ),
        INSERT_ROUTE({ _, _ -> "" }, { _, _ -> "" }, { now, v, _ -> now.copy(list = listOf(v) + now.list) }),
        FIRST_CHILD_ROUTE({ _, _ -> "" }, { _, _ -> "" }, { now, v, _ -> now.copy(front = listOf(v) + now.front) }),
        MOVE({ _, _ -> "" }, { _, _ -> "" }, { now, v, _ -> now.copy(list = if (now.list.isEmpty()) listOf(v) else now.list.takeLast(1) + now.list.dropLast(1)) }),
        IMPORT({ _, _ -> "" }, { _, _ -> "" }, { now, v, _ -> Content(v, listOf(v), indexes = now.indexes) }),
        REVERT_ROUTE({ _, _ -> "" }, { _, _ -> "" }, { _, _, first -> first }),
        FAIL(
            { d, v -> "let \$d := ov:meet($d) return (insert json $v into \$d, delete json \$d[999])" },
            { d, v -> "let \$d := ov:meet($d) return (insert node <e v='$v'/> into \$d/a, if (exists(\$d)) then 1 idiv 0 else ())" },
            { now, _, _ -> now }
        ),
        READ(
            { d, _ -> "let \$d := ov:meet($d) return (0 + \$d[0].n, for \$i in 1 to count(\$d[]) - 1 return 0 + \$d[\$i])" },
            { d, _ -> "ov:meet($d)" },
            { now, _, _ -> now }
        );

        /** Whether the change is a query, which reads before it takes the writer. */
        val isQuery get() = this !in listOf(INSERT_ROUTE, FIRST_CHILD_ROUTE, MOVE, IMPORT, REVERT_ROUTE)
    }

    /** [both] changes `j` and `k`, in this order, in one request. */
    data class Request(val kind: Kind, val resource: Int, val both: Boolean) {
        val resources get() = if (both && kind == Kind.APPEND) listOf(0, 1) else listOf(resource)
    }

    /** [revision] is the one an import says it has made: it has no place for a message of its own. */
    private class Answered(val id: Int, val request: Request, val status: Int, val body: String, val revision: Int = -1)

    @Property(tries = 30)
    @Verifies("REST-231")
    fun theHistoryExplainsEveryAnswer(@ForAll("rounds") @Size(min = 1, max = 4) rounds: List<List<Request>>) = runBlocking {
        val (client, port) = server.endpoint()
        val name = "r${resources++}"
        for (database in DATABASES) {
            val created = client.request(HttpMethod.PUT, port, "127.0.0.1", "/$database/$name").putHeader("Authorization", "Bearer x")
                .putHeader("Content-Type", if (database == "x") "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (database == "x") "<a><n>1</n></a>" else """[{"n":1}]""")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
        }
        val first = Content(1, emptyList())
        val states = DATABASES.map { arrayListOf(first) }
        var id = 0
        for (round in rounds) {
            Overlap.expect(round.count { it.kind.isQuery })
            val numbers = DATABASES.map { nodeOfTheNumber(it, name) }
            val answers = coroutineScope {
                round.map { request -> ++id to request }
                    .map { (id, request) -> async { send(client, port, request, name, id, numbers[request.resource]) } }.awaitAll()
            }.associateBy { it.id }
            for (answered in answers.values) {
                val told = "${answered.request}: ${answered.status} ${answered.body}"
                when {
                    answered.request.kind == Kind.FAIL -> assertEquals(400, answered.status, told)
                    answered.isGone(round) -> assertEquals(404, answered.status, told)
                    else -> assertTrue(answered.status in 200..201, told)
                }
            }
            for ((resource, database) in DATABASES.withIndex()) {
                val state = states[resource]
                val before = state.size
                val imports = answers.values.filter { it.revision > 0 && resource in it.request.resources }.associate { it.revision to it.id }
                val saved = history(client, port, database, name, imports, before)
                assertEquals(
                    answers.values.filter { resource in it.request.resources && it.request.kind !in listOf(Kind.FAIL, Kind.READ) && it.status < 300 }.map { it.id }.toSet(),
                    saved.toSet(), "$database: what was saved of $round"
                )
                assertEquals(saved.toSet().size, saved.size, "$database: saved once, $round")
                for (change in saved) state += answers.getValue(change).request.kind.meaning(state.last(), change, first)
                for (revision in before..state.size) {
                    assertEquals(state[revision - 1], read(client, port, database, name, revision), "$database, revision $revision of $round")
                }
                for (read in answers.values.filter { it.request.kind == Kind.READ && resource in it.request.resources }) {
                    val seen = content(database, read.body)
                    assertTrue(state.drop(before - 1).any { it.number == seen.number && it.list == seen.list }, "$database: read $seen, saved $state")
                }
            }
        }
    }

    /** An import of the same round may have taken the node a route names away. */
    private fun Answered.isGone(round: List<Request>) = status == 404 &&
        (request.kind == Kind.INSERT_ROUTE || request.kind == Kind.FIRST_CHILD_ROUTE) &&
        round.any { it.kind == Kind.IMPORT && it.resource == request.resource }

    private suspend fun send(client: WebClient, port: Int, request: Request, name: String, id: Int, number: Long): Answered {
        val database = DATABASES[request.resource]
        val xml = database == "x"
        fun post(uri: String) = client.request(HttpMethod.POST, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer x")
        fun answered(answer: HttpResponse<Buffer>) = Answered(id, request, answer.statusCode(), answer.bodyAsString() ?: "")
        return when (request.kind) {
            Kind.MOVE -> withContext(Dispatchers.IO) { move(database, name, id) }.let { Answered(id, request, 200, "") }
            Kind.IMPORT -> withContext(Dispatchers.IO) { import(database, name, id) }.let { Answered(id, request, 200, "", it) }
            Kind.FIRST_CHILD_ROUTE -> answered(post("/$database/$name?nodeId=${if (xml) 1 else number}&insert=asFirstChild&commitMessage=$id")
                .putHeader("Content-Type", if (xml) "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (xml) "<f v='$id'/>" else """{"f$id":$id}""")).coAwait())
            Kind.INSERT_ROUTE -> answered(post("/$database/$name?nodeId=$number&insert=asRightSibling&commitMessage=$id")
                .putHeader("Content-Type", if (xml) "application/xml" else "application/json")
                .sendBuffer(Buffer.buffer(if (xml) "<e v='$id'/>" else "$id")).coAwait())
            Kind.REVERT_ROUTE -> answered(post("/$database/$name/revert").putHeader("Content-Type", "application/json")
                .sendBuffer(Buffer.buffer(JsonObject().put("targetRevision", 1).put("message", "$id").encode())).coAwait())
            else -> {
                val changes = request.resources.map {
                    val document = if (DATABASES[it] == "x") "xn:doc('x','$name')" else "jn:doc('${DATABASES[it]}','$name')"
                    (if (DATABASES[it] == "x") request.kind.xml else request.kind.json)(document, id)
                }
                answered(post("/").putHeader("Accept", if (xml) "application/xml" else "application/json").sendBuffer(
                    Buffer.buffer(JsonObject().put("query", changes.singleOrNull() ?: "(${changes.joinToString()})").put("commitMessage", "$id").encode())
                ).coAwait())
            }
        }
    }

    private fun databaseDirectory(database: String): Path = directory.resolve("sirix-data").resolve(database)

    private fun <V> withSession(database: String, name: String, block: (ResourceSession<*, *>) -> V): V =
        if (database == "x") Databases.openXmlDatabase(databaseDirectory(database)).use { it.beginResourceSession(name).use(block) }
        else Databases.openJsonDatabase(databaseDirectory(database)).use { it.beginResourceSession(name).use(block) }

    /** The element or the object that holds the number: an import can have put another one in its place. */
    private fun nodeOfTheNumber(database: String, name: String): Long = withSession(database, name) { session ->
        (session.beginNodeReadOnlyTrx() as NodeCursor).use {
            it.moveToNumber()
            it.nodeKey
        }
    }

    private fun NodeCursor.moveToNumber() {
        moveToDocumentRoot()
        moveToFirstChild()
        moveToFirstChild()
        // In XML the elements of FIRST_CHILD_ROUTE are its siblings.
        while (this is XmlNodeReadOnlyTrx && name.localName != "n") moveToRightSibling()
    }

    /** The last item of the list becomes its first one. */
    private fun move(database: String, name: String, id: Int) = withSession(database, name) { session ->
        when (session) {
            is JsonResourceSession -> session.beginNodeTrx().use { writer ->
                writer.moveToNumber()
                val number = writer.nodeKey
                writer.moveToParent()
                writer.moveToLastChild()
                val last = writer.nodeKey
                writer.moveTo(number)
                if (last == number) writer.insertNumberValueAsRightSibling(id) else writer.moveSubtreeToRightSibling(last)
                writer.commit("$id")
            }
            is XmlResourceSession -> session.beginNodeTrx().use { writer ->
                writer.moveToNumber()
                val number = writer.nodeKey
                writer.moveToParent()
                writer.moveToLastChild()
                val last = writer.nodeKey
                writer.moveTo(number)
                if (last == number) {
                    writer.insertElementAsRightSibling(QNm("e")).insertAttribute(QNm("v"), "$id")
                } else {
                    writer.moveSubtreeToRightSibling(last)
                }
                writer.commit("$id")
            }
            else -> error("no such resource: $database")
        }
    }

    /** The newest revision becomes another document, by the edits that turn the one into the other. */
    private fun import(database: String, name: String, id: Int): Int = withSession(database, name) { session ->
        when (session) {
            is JsonResourceSession -> JsonFMSEImport().importNewVersion(session, """[{"n":$id},$id]""")
            is XmlResourceSession -> FMSEImport().importNewVersion(
                session, XmlShredder.createStringReader("<a><n>$id</n><e v='$id'/></a>"), null
            )
            else -> error("no such resource: $database")
        }
    }

    private fun indexes(database: String, name: String, revision: Int): Set<Int> = withSession(database, name) { session ->
        val controller: IndexController<*, *> = when (session) {
            is JsonResourceSession -> session.getRtxIndexController<JsonIndexController>(revision)
            is XmlResourceSession -> session.getRtxIndexController<XmlIndexController>(revision)
            else -> error("no such resource: $database")
        }
        controller.indexes.indexDefs
            .filter { it.isNameIndex }.flatMap { it.included }.map { it.localName.drop(1).toInt() }.toSet()
    }

    /** The requests that are saved after revision [before], in the order of the revisions. */
    private suspend fun history(client: WebClient, port: Int, database: String, name: String, imports: Map<Int, Int>, before: Int): List<Int> =
        get(client, port, "/$database/$name/history", "application/json").let { JsonObject(it).getJsonArray("history") }
            .map { it as JsonObject }.sortedBy { it.getInteger("revision") }.drop(before)
            .map { imports[it.getInteger("revision")] ?: it.getString("commitMessage").toIntOrNull() ?: error("$database: no request made $it") }

    private suspend fun read(client: WebClient, port: Int, database: String, name: String, revision: Int): Content = content(
        database, get(client, port, "/$database/$name?revision=$revision", if (database == "x") "application/xml" else "application/json")
    ).copy(indexes = indexes(database, name, revision))

    private suspend fun get(client: WebClient, port: Int, uri: String, accept: String): String {
        val answer = client.request(HttpMethod.GET, port, "127.0.0.1", uri).putHeader("Authorization", "Bearer x").putHeader("Accept", accept)
            .send().coAwait()
        assertEquals(200, answer.statusCode(), "$uri: ${answer.bodyAsString()}")
        return answer.bodyAsString()!!
    }

    private fun content(database: String, text: String): Content = if (database == "x") {
        Content(Regex("<n[^>]*>\\s*(\\d+)\\s*</n>").find(text)!!.groupValues[1].toInt(), numbers("e", text), numbers("f", text))
    } else {
        // What READ answers is {"rest":[the number, the list]}, a resource is the document.
        if (text.startsWith("{")) {
            JsonObject(text).getJsonArray("rest").map { it as Int }.let { Content(it.first(), it.drop(1)) }
        } else {
            JsonArray(text).let { document ->
                val first = document.getJsonObject(0)
                Content(first.getInteger("n"), document.drop(1).map { it as Int }, first.fieldNames().filter { it != "n" }.map(first::getInteger))
            }
        }
    }

    private fun numbers(element: String, text: String) =
        Regex("<$element[^>]* v=\"(\\d+)\"").findAll(text).map { it.groupValues[1].toInt() }.toList()

    @Provide
    fun rounds(): Arbitrary<List<List<Request>>> = Combinators.combine(
        // Overlaps on one resource are the point, so most requests go to the first one.
        Arbitraries.of(Kind::class.java), Arbitraries.of(0, 0, 0, 1, 2), Arbitraries.of(true, false)
    ).`as`(::Request).list().ofMinSize(2).ofMaxSize(6).list()

    private companion object {
        val DATABASES = listOf("j", "k", "x")
        var resources = 0
        lateinit var directory: Path
        lateinit var server: SharedOfflineServer

        @JvmStatic
        @BeforeContainer
        fun startServer() {
            Overlap.register()
            directory = Files.createTempDirectory("overlapping-update")
            server = SharedOfflineServer(directory)
        }

        @JvmStatic
        @AfterContainer
        fun stopServer() {
            server.stop()
            directory.toFile().deleteRecursively()
        }
    }
}
