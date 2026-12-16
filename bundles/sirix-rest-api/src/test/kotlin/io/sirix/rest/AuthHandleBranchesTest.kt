package io.sirix.rest

import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpVersion
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authentication.Credentials
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.Mockito

/**
 * Offline coverage of [Auth.handle] branches the body-handler suite does not hit: the
 * auth.mode=none short-circuit, a missing or non-Bearer token, and an identity-provider failure.
 * Those are the returns Sonar's offline JaCoCo report sees as new code on the Kotlin 2.5.0 bump.
 */
@Tag("offline")
class AuthHandleBranchesTest {

    @Test
    fun noneAuthServesWithoutAToken() = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val response = exchange(vertx, NoneAuth, NoneAuth, authorization = null)
            assertEquals(200, response.statusCode())
            assertEquals("admin", response.bodyAsString())
        } finally {
            vertx.close().coAwait()
        }
    }

    @Test
    fun missingAuthorizationHeaderIsUnauthorized() = runBlocking {
        assertUnauthorized(authorization = null)
    }

    @Test
    fun nonBearerAuthorizationHeaderIsUnauthorized() = runBlocking {
        assertUnauthorized(authorization = "Basic not-a-bearer")
    }

    @Test
    fun authenticationFailureIsUnauthorized() = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val keycloak = Mockito.mock(OAuth2Auth::class.java)
            Mockito.`when`(keycloak.authenticate(Mockito.any(Credentials::class.java)))
                .thenReturn(Future.failedFuture("invalid token"))
            val authz = Mockito.mock(AuthorizationProvider::class.java)
            val response = exchange(vertx, keycloak, authz, authorization = "Bearer synthetic-test-token")
            assertEquals(401, response.statusCode())
        } finally {
            vertx.close().coAwait()
        }
    }

    private suspend fun assertUnauthorized(authorization: String?) {
        val vertx = Vertx.vertx()
        try {
            val keycloak = Mockito.mock(OAuth2Auth::class.java)
            val authz = Mockito.mock(AuthorizationProvider::class.java)
            val response = exchange(vertx, keycloak, authz, authorization)
            assertEquals(401, response.statusCode())
        } finally {
            vertx.close().coAwait()
        }
    }

    private suspend fun exchange(
        vertx: Vertx,
        keycloak: OAuth2Auth,
        authz: AuthorizationProvider,
        authorization: String?
    ): HttpResponse<Buffer> {
        val router = Router.router(vertx)
        val scope = CoroutineScope(vertx.dispatcher())
        router.get("/").coroutineHandler(scope) { ctx ->
            Auth(keycloak, authz, AuthRole.VIEW).handle(ctx)
            if (!ctx.failed()) {
                ctx.response().end(ctx.get<User>("user")!!.principal().getString("preferred_username"))
            }
        }
        router.route().failureHandler(routerFailureHandler())
        val server = vertx.createHttpServer().requestHandler(router).listen(0, "127.0.0.1").coAwait()
        val client = WebClient.create(
            vertx, WebClientOptions().setProtocolVersion(HttpVersion.HTTP_2).setHttp2ClearTextUpgrade(false)
        )
        try {
            val request = client.get(server.actualPort(), "127.0.0.1", "/")
            if (authorization != null) {
                request.putHeader("Authorization", authorization)
            }
            return request.send().coAwait()
        } finally {
            client.close()
            server.close().coAwait()
        }
    }
}
