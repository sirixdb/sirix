package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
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
import java.net.URLEncoder
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-227 against a model: random requests change two resources, some with a writer a function opened
 * before, and some of them fail. The model is two lists: a request that succeeds appends its values, one
 * that fails appends nothing, and after every request both resources hold exactly their list.
 */
@Tag("offline")
class FailedQueryRequestProperty {

    /** How a request ends: without an error, in its evaluation, or when its updates are applied. */
    enum class End { SUCCEEDS, FAILS_EVALUATING, FAILS_APPLYING }

    data class Request(val opened: Set<Int>, val changed: List<Int>, val end: End, val evaluated: Boolean, val get: Boolean)

    @Property(tries = 40)
    @Verifies("REST-227")
    fun everyRequestIsSavedWholeOrNotAtAll(@ForAll("requests") @Size(min = 1, max = 8) requests: List<Request>) = runBlocking {
        val (client, port) = server.endpoint()
        val name = "r${resources++}"
        val model = DATABASES.map { ArrayList<Int>() }
        for (database in DATABASES) {
            val created = client.request(HttpMethod.PUT, port, "127.0.0.1", "/$database/$name").putHeader("Authorization", "Bearer x")
                .putHeader("Content-Type", "application/json").sendBuffer(Buffer.buffer("[0]")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())
        }
        for ((index, request) in requests.withIndex()) {
            val query = text(request, name, index + 1)
            val answer = send(client, port, query, request.get)
            assertEquals(if (request.end == End.SUCCEEDS) 200 else 400, answer.statusCode(), "$query: ${answer.bodyAsString()}")
            if (request.end == End.SUCCEEDS) request.changed.forEach { model[it].add(index + 1) }
            for ((position, database) in DATABASES.withIndex()) {
                val read = client.request(HttpMethod.GET, port, "127.0.0.1", "/$database/$name").putHeader("Authorization", "Bearer x")
                    .send().coAwait().bodyAsString()
                assertEquals(JsonArray(listOf(0) + model[position]), JsonArray(read), "$database after $query")
            }
        }
    }

    private fun text(request: Request, name: String, value: Int): String {
        fun document(database: Int) = "jn:doc('${DATABASES[database]}','$name')"
        val changes = request.changed.map { "insert json $value into ${document(it)}" }
        val updates = if (request.end == End.FAILS_APPLYING) changes + "delete json ${document(value % 2)}[999]" else changes
        val openers = request.opened.joinToString("") { "let \$i$it := jn:create-name-index(${document(it)}, 'a') " }
        val body = "(${updates.joinToString()})"
        // `1 idiv 0` comes after the changes in the order of the evaluation.
        val failing = if (request.end == End.FAILS_EVALUATING) "1 idiv 0" else "1"
        return when {
            request.evaluated -> "${openers}let \$e := bit:eval(\"$body\") return $failing"
            request.end == End.FAILS_EVALUATING -> "${openers}return (${(updates + failing).joinToString()})"
            else -> "${openers}return $body"
        }.let { if (request.opened.isEmpty() && !request.evaluated) it.removePrefix("return ") else it }
    }

    private suspend fun send(client: WebClient, port: Int, query: String, get: Boolean): HttpResponse<Buffer> = if (get) {
        client.request(HttpMethod.GET, port, "127.0.0.1", "/?query=${URLEncoder.encode(query, Charsets.UTF_8)}")
            .putHeader("Authorization", "Bearer x").send().coAwait()
    } else {
        client.request(HttpMethod.POST, port, "127.0.0.1", "/").putHeader("Authorization", "Bearer x")
            .sendBuffer(Buffer.buffer(JsonObject().put("query", query).encode())).coAwait()
    }

    @Provide
    fun requests(): Arbitrary<List<Request>> = Combinators.combine(
        Arbitraries.of(0, 1).set(),
        Arbitraries.of(0, 1).list().ofMinSize(1).ofMaxSize(3),
        Arbitraries.of(End::class.java),
        Arbitraries.of(true, false),
        Arbitraries.of(true, false)
    ).`as`(::Request).list()

    private companion object {
        val DATABASES = listOf("j", "k")
        var resources = 0
        lateinit var directory: Path
        lateinit var server: SharedOfflineServer

        @JvmStatic
        @BeforeContainer
        fun startServer() {
            directory = Files.createTempDirectory("failed-query-request")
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
