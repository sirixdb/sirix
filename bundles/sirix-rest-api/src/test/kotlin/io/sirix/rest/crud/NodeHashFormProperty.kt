package io.sirix.rest.crud

import io.sirix.rest.coroutineHandler
import io.sirix.rest.routerFailureHandler
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServer
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import net.jqwik.api.Arbitraries
import net.jqwik.api.Arbitrary
import net.jqwik.api.Assume
import net.jqwik.api.ForAll
import net.jqwik.api.Property
import net.jqwik.api.Provide
import net.jqwik.api.Tag
import net.jqwik.api.lifecycle.AfterContainer
import net.jqwik.api.lifecycle.BeforeContainer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import java.lang.Long.parseUnsignedLong

/**
 * REST-218, accepted form, over arbitrary node hashes. Half of them have a hexadecimal form without
 * a letter, which is a valid decimal integer too: the values where reading both bases would let one
 * header value name two hashes. Real stores produce such a hash too rarely to test with documents.
 *
 * The check runs behind the production failure mapping, so the status is the one a client sees.
 */
@Tag("offline")
class NodeHashFormProperty {

    @Property(tries = 300)
    fun theDecimalFormIsAcceptedBareAndQuoted(
        @ForAll("hashes") hash: Long, @ForAll quoted: Boolean, @ForAll legacyHeader: Boolean
    ) {
        val value = if (quoted) "\"$hash\"" else hash.toString()
        assertEquals(204, check(hash, if (legacyHeader) "ETag" else "If-Match", value).first)
    }

    @Property(tries = 300)
    fun theHexadecimalFormIsNeverReadInItsOwnBase(@ForAll("hashes") hash: Long, @ForAll quoted: Boolean) {
        Assume.that(hash !in 0L..9L) // one digit reads the same in both bases
        val hexadecimal = "%016x".format(hash)
        assertRefused(check(hash, "If-Match", if (quoted) "\"$hexadecimal\"" else hexadecimal))
    }

    @Property(tries = 300)
    fun anotherHashIsRefused(@ForAll("hashes") hash: Long, @ForAll("hashes") other: Long) {
        Assume.that(hash != other)
        assertRefused(check(hash, "If-Match", other.toString()))
    }

    @Provide
    fun hashes(): Arbitrary<Long> = Arbitraries.oneOf(
        Arbitraries.longs(),
        Arbitraries.strings().numeric().ofLength(16).map { parseUnsignedLong(it, 16) }
    )

    private fun assertRefused(response: Pair<Int, String>) {
        val (status, message) = response
        assertEquals(400, status, message)
        assertTrue(message.contains("If-Match"), message)
        assertTrue(message.contains("decimal"), message)
    }

    private fun check(hash: Long, header: String, value: String): Pair<Int, String> = runBlocking {
        val response = client.get(server.actualPort(), "127.0.0.1", "/$hash").putHeader(header, value).send().coAwait()
        response.statusCode() to response.bodyAsString().orEmpty()
    }

    private companion object {
        lateinit var vertx: Vertx
        lateinit var server: HttpServer
        lateinit var client: WebClient

        @JvmStatic
        @BeforeContainer
        fun start() = runBlocking {
            vertx = Vertx.vertx()
            val router = Router.router(vertx)
            router.get("/:hash").coroutineHandler(CoroutineScope(vertx.dispatcher())) { ctx ->
                checkNodeHashPrecondition(ctx, ctx.pathParam("hash")!!.toLong())
                ctx.response().setStatusCode(204).end()
            }
            router.route().failureHandler(routerFailureHandler())
            server = vertx.createHttpServer().requestHandler(router).listen(0).coAwait()
            client = WebClient.create(vertx)
        }

        @JvmStatic
        @AfterContainer
        fun stop() = runBlocking {
            client.close()
            vertx.close().coAwait()
            Unit
        }
    }
}
