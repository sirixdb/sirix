package io.sirix.rest

import io.sirix.rest.crud.OfflineRestServer
import io.vertx.core.buffer.Buffer
import io.vertx.ext.web.client.HttpResponse
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * `/token` now refuses a missing JSON object body instead of passing a nullable Vert.x 5
 * [io.vertx.core.json.JsonObject] into the identity provider. The Keycloak suite never hits
 * that path; the offline verticle does.
 */
@Tag("offline")
class TokenJsonObjectBodyTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun emptyJsonContentTypeRequiresAJsonObjectBody() = runBlocking {
        assertMissingJsonObject("application/json")
    }

    @Test
    fun unspecifiedContentTypeRequiresAJsonObjectBody() = runBlocking {
        assertMissingJsonObject("text/plain")
    }

    private suspend fun assertMissingJsonObject(contentType: String) {
        OfflineRestServer.withHttp(directory) { client, port ->
            val response: HttpResponse<Buffer> = client.post(port, "127.0.0.1", "/token")
                .putHeader("Content-Type", contentType)
                .sendBuffer(Buffer.buffer())
                .coAwait()
            assertEquals(400, response.statusCode(), response.bodyAsString())
            val body = requireNotNull(response.bodyAsString())
            assertTrue(body.contains("A JSON object body is required"), body)
        }
    }
}
