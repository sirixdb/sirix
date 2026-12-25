package io.sirix.rest.crud

import io.sirix.spec.Verifies
import io.vertx.core.Vertx
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.HttpServer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * A read whose caller the identity provider does not vouch for is answered nothing about the resource,
 * by HEAD as by GET (REST-203) and for both formats. A local server stands in for the provider.
 */
@Tag("offline")
@Timeout(120)
class ReadAuthenticationTest {
    @TempDir
    lateinit var directory: Path

    @Test
    @Verifies("REST-203")
    fun aReadWithoutAnAuthorizedCallerIsRefusedByBothMethods() = runBlocking {
        RevisionHistoryFixture(directory)
        val vertx = Vertx.vertx()
        try {
            val provider = identityProvider(vertx)
            val configuration = JsonObject().put("auth.mode", "keycloak").put("client.id", "sirix").put("client.secret", "secret")
                .put("keycloak.url", "http://localhost:${provider.actualPort()}/realms/sirixdb")
            OfflineRestServer.withHttp(directory, configuration) { client, port ->
                for (format in listOf(RevisionHistoryFixture.Format.JSON, RevisionHistoryFixture.Format.XML)) {
                    // No token, one the provider rejects, and one it accepts without telling any role.
                    for (authorization in listOf(null, "Bearer rejected", "Bearer roleless")) {
                        val statuses = listOf(HttpMethod.GET, HttpMethod.HEAD).map { method ->
                            val request = client.request(method, port, "localhost", format.path).putHeader("Accept", format.contentType)
                            if (authorization != null) request.putHeader("Authorization", authorization)
                            val response = request.send().coAwait()
                            assertNull(response.getHeader(HttpHeaders.ETAG.toString()), "$method $format $authorization")
                            response.statusCode()
                        }
                        assertEquals(statuses[0], statuses[1], "$format $authorization")
                        // How the last one is refused is not specified; that it is served nothing is.
                        assertTrue(if (authorization == "Bearer roleless") statuses[0] >= 400 else statuses[0] == 401, "$format $authorization $statuses")
                    }
                }
            }
        } finally {
            vertx.close().coAwait()
        }
    }

    private suspend fun identityProvider(vertx: Vertx): HttpServer {
        val server = vertx.createHttpServer()
        server.requestHandler { request ->
            val issuer = "http://localhost:${server.actualPort()}/realms/sirixdb"
            request.body().onSuccess { body ->
                val answer = if (request.path()!!.endsWith("/.well-known/openid-configuration")) {
                    JsonObject().put("issuer", issuer).put("token_endpoint", "$issuer/token").put("authorization_endpoint", "$issuer/auth")
                        .put("introspection_endpoint", "$issuer/introspect")
                } else {
                    JsonObject().put("active", body.toString().contains("roleless"))
                }
                request.response().putHeader("Content-Type", "application/json").end(answer.encode())
            }
        }
        return server.listen(0).coAwait()
    }
}
