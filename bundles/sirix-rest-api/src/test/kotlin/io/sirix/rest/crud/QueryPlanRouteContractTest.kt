package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-101 (spec/REST-api.md#rest-101--one-rest-schema-baseline): `plan=true` is honoured on both
 * GET query routes, so the body each answers must be one `openapi.yaml` describes. The validating
 * client of [io.sirix.rest.OpenApiResponses] fails any request whose response it does not.
 */
@Tag("offline")
@Timeout(120)
class QueryPlanRouteContractTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun aPlanRequestWrapsTheResultOnBothQueryRoutesAndAWindowUnwrapsItAgain() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, HOST, "/db/res").putHeader("Content-Type", "application/json")
                .sendBuffer(Buffer.buffer("""{"a":1}""")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())

            for (route in listOf(GLOBAL, SCOPED)) {
                val plain = read(client, port, route)
                assertEquals(setOf("rest"), plain.fieldNames(), route)

                val planned = read(client, port, "$route&plan=true")
                assertEquals(setOf("results", "plan"), planned.fieldNames(), route)
                assertEquals(plain, planned.getJsonObject("results"), route)

                val windowed = read(client, port, "$route&plan=true&startResultSeqIndex=0")
                assertEquals(setOf("results", "plan"), windowed.fieldNames(), route)
            }
        }
    }

    private suspend fun read(client: WebClient, port: Int, uri: String): JsonObject {
        val response = client.get(port, HOST, uri).send().coAwait()
        assertEquals(200, response.statusCode(), "$uri: ${response.bodyAsString()}")
        return requireNotNull(response.bodyAsJsonObject()) { "$uri: ${response.bodyAsString()}" }
    }

    private companion object {
        const val HOST = "127.0.0.1"
        const val GLOBAL = "/?query=jn:doc('db','res')"
        const val SCOPED = "/db/res?query=%24%24"
    }
}
