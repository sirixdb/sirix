package io.sirix.rest.crud

import io.sirix.rest.OpenApiResponses
import io.sirix.rest.SirixVerticle
import io.vertx.core.Handler
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerOptions
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.kotlin.coroutines.coAwait
import org.mockito.AdditionalAnswers
import org.mockito.Mockito
import java.nio.file.Path

/**
 * The real verticle on an ephemeral port with authentication switched off, for tests that must go
 * through the HTTP routes rather than call a handler function. Shared by the PUT lifecycle and the
 * PUT precondition suites.
 */
internal object OfflineRestServer {

    /**
     * Run [block] against a started verticle whose storage root is [directory]; the resources land
     * under `<directory>/sirix-data`.
     */
    suspend fun withHttp(directory: Path, block: suspend (WebClient, Int) -> Unit) =
        withHttp(directory, JsonObject(), block)

    suspend fun withHttp(directory: Path, configuration: JsonObject, block: suspend (WebClient, Int) -> Unit) {
        val vertx = Vertx.vertx()
        // The server factory is the transport boundary: use a real ephemeral listener and retain
        // its public actualPort(), without exposing or reflecting on the verticle's private state.
        val listener = vertx.createHttpServer(HttpServerOptions().setSsl(false))
        val server = Mockito.mock(HttpServer::class.java, AdditionalAnswers.delegatesTo<Any>(listener))
        Mockito.`when`(server.requestHandler(Mockito.any<Handler<HttpServerRequest>>())).thenAnswer { call ->
            val router = call.getArgument<Handler<HttpServerRequest>>(0)
            // Keycloak authentication pauses the stream before coroutine dispatch. The offline
            // all-permissions identity skips that step, so supply the same paused transport here.
            listener.requestHandler { request -> request.pause(); router.handle(request) }
            server
        }
        val facade = Mockito.spy(vertx)
        Mockito.doReturn(server).`when`(facade).createHttpServer(Mockito.any(HttpServerOptions::class.java))
        val context = Mockito.spy(vertx.orCreateContext)
        Mockito.doReturn(JsonObject().put("auth.mode", "none").put("use.http", true).put("port", 0).mergeIn(configuration))
            .`when`(context).config()
        val previousHome = System.getProperty("user.home")
        val verticle = try {
            System.setProperty("user.home", directory.toString())
            SirixVerticle()
        } finally {
            System.setProperty("user.home", previousHome)
        }
        verticle.init(facade, context)
        try {
            val started = Promise.promise<Void>()
            verticle.start(started)
            started.future().coAwait()
            // Bound a missing HTTP response; this is a liveness limit, not a latency assertion.
            val client = OpenApiResponses.client(vertx, WebClientOptions().setIdleTimeout(10))
            try {
                block(client, listener.actualPort())
            } finally {
                client.close()
                val stopped = Promise.promise<Void>()
                verticle.stop(stopped)
                stopped.future().coAwait()
            }
        } finally {
            vertx.close().coAwait()
        }
    }
}
