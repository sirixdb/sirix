package io.sirix.rest.crud

import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * REST-101 (spec/REST-api.md#rest-101--one-rest-schema-baseline): an empty `query` falls back to the
 * database listing on `POST /` just as on `GET /`, as the operation description in `openapi.yaml`
 * records, so that listing has to be one of the bodies the operation declares. The validating client
 * of [io.sirix.rest.OpenApiResponses] fails any request whose response the schema does not describe.
 */
@Tag("offline")
@Timeout(120)
class RootEmptyQueryListingTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun anEmptyQueryAnswersTheDatabaseListing() = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            val created = client.put(port, HOST, "/db/res").putHeader("Content-Type", "application/json")
                .sendBuffer(Buffer.buffer("""{"a":1}""")).coAwait()
            assertEquals(201, created.statusCode(), created.bodyAsString())

            val response = client.post(port, HOST, "/").sendJsonObject(JsonObject().put("query", "")).coAwait()
            assertEquals(200, response.statusCode(), response.bodyAsString())
            assertEquals("application/json", response.getHeader("Content-Type"))
            assertEquals(
                JsonObject("""{"databases":[{"name":"db","type":"json"}]}"""),
                response.bodyAsJsonObject(),
                response.bodyAsString()
            )
        }
    }

    private companion object {
        const val HOST = "127.0.0.1"
    }
}
