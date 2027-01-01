package io.sirix.rest

import io.sirix.rest.crud.requireSwitches
import io.netty.handler.codec.http.HttpHeaderValues
import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.core.Future
import io.vertx.core.Handler
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.HttpServer
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.core.net.PemKeyCertOptions
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.User
import io.vertx.ext.auth.impl.UserImpl
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.auth.oauth2.OAuth2AuthorizationURL
import io.vertx.ext.auth.oauth2.OAuth2FlowType
import io.vertx.ext.auth.oauth2.Oauth2Credentials
import io.vertx.ext.auth.oauth2.authorization.KeycloakAuthorization
import io.vertx.ext.auth.oauth2.providers.KeycloakAuth
import io.vertx.ext.web.Route
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.ext.web.handler.CorsHandler
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.core.http.httpServerOptionsOf
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.ext.auth.oauth2.oAuth2OptionsOf
import kotlinx.coroutines.withTimeoutOrNull
import java.net.HttpURLConnection
import io.sirix.access.DatabasesInternals
import io.sirix.access.RuntimeRequirements
import io.sirix.rest.crud.QuerySnapshot
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requestedDescendantCounts
import io.sirix.rest.crud.AbstractCreateHandler.Companion.requireNoNameIndexes
import io.sirix.rest.crud.CreateMultipleResources
import io.sirix.rest.crud.DeleteHandler
import io.sirix.rest.crud.RevertHandler
import io.sirix.rest.crud.DiffHandler
import io.sirix.rest.crud.GetHandler
import io.sirix.rest.crud.HistoryHandler
import io.sirix.rest.crud.PathSummaryHandler
import io.sirix.rest.crud.HeadHandler
import io.sirix.rest.crud.requireNoPreconditionHeader
import io.sirix.rest.crud.requestJsonObject
import io.sirix.rest.crud.json.JsonCreate
import org.slf4j.LoggerFactory
import io.sirix.rest.crud.json.JsonUpdate
import io.sirix.rest.crud.xml.XmlCreate
import io.sirix.rest.crud.xml.XmlUpdate
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.UUID

class SirixVerticle : CoroutineVerticle() {
    companion object {
        private val logger = LoggerFactory.getLogger(SirixVerticle::class.java)

        /** Maximum time in milliseconds to wait for the HTTP server to close during shutdown. */
        private const val SHUTDOWN_TIMEOUT_MS = 30_000L

        private const val ACCESS_TOKEN = "access_token"
        private const val REFRESH_TOKEN = "refresh_token"

        /**
         * Response headers a cross-origin browser may read (`Access-Control-Expose-Headers`,
         * REST-220). Without this list a script sees only the CORS-safelisted response headers, so
         * the ETag and every Sirix-specific header would be unreadable to a web client on another
         * origin. Every response header `openapi.yaml` declares must be listed here: a new one is
         * added in the same change that documents it.
         */
        private val EXPOSED_RESPONSE_HEADERS: Set<String> = setOf(
            HttpHeaders.ETAG.toString(),
            "Sirix-Diff-Source",
            QuerySnapshot.MORE_HEADER,
            QuerySnapshot.SNAPSHOT_HEADER
        )
    }

    /** User home directory. */
    private val userHome = System.getProperty("user.home")

    /** Storage for databases: Sirix data in home directory. */
    private val location = Paths.get(userHome, "sirix-data")

    /** Reference to the HTTP server for graceful shutdown. */
    private var httpServer: HttpServer? = null

    private var diffAccumulationMaxOperations = 0L

    override suspend fun start() {
        // Before the server listens: otherwise a missing JVM option fails the first request instead (JAPI-115).
        RuntimeRequirements.check()

        // Auto-load config from sirix-docker-conf.json when no config is passed
        // (needed for native image where picocli -conf flag doesn't work)
        if (config.isEmpty) {
            val configFile = Path.of("sirix-docker-conf.json")
            if (Files.exists(configFile)) {
                logger.info("Loading config from {}", configFile.toAbsolutePath())
                val fileConfig = JsonObject(Files.readString(configFile))
                fileConfig.forEach { (key, value) -> config.put(key, value) }
            }
        }

        val accumulationLimit = config.getValue("diffAccumulationMaxOperations", 0)
        require(accumulationLimit is Int || accumulationLimit is Long) {
            "diffAccumulationMaxOperations must be a non-negative integer"
        }
        diffAccumulationMaxOperations = (accumulationLimit as Number).toLong()
        require(diffAccumulationMaxOperations >= 0) { "diffAccumulationMaxOperations must be non-negative" }

        val router = createRouter()

        // Start an HTTP/2 server
        val server = if (config.getBoolean("use.http", false)) {
            vertx.createHttpServer(
                httpServerOptionsOf()
                    .setSsl(false)
            )
        } else {
            vertx.createHttpServer(
                httpServerOptionsOf()
                    .setSsl(true)
                    .setUseAlpn(true)
                    .setKeyCertOptions(
                        PemKeyCertOptions().setKeyPath(location.resolve("key.pem").toString())
                            .setCertPath(
                                location.resolve("cert.pem").toString()
                            )
                    )
            )
        }

        httpServer = server
        listen(server, router)
    }

    override suspend fun stop() {
        logger.info("Graceful shutdown starting")

        // Close HTTP server: stops accepting new connections and waits for in-flight requests
        val serverClosed = httpServer?.let { server ->
            withTimeoutOrNull(SHUTDOWN_TIMEOUT_MS) {
                try {
                    server.close().coAwait()
                    logger.info("HTTP server closed successfully")
                    true
                } catch (e: Exception) {
                    logger.warn("Error closing HTTP server", e)
                    false
                }
            }
        }
        if (serverClosed == null && httpServer != null) {
            logger.warn("HTTP server close timed out after {} ms", SHUTDOWN_TIMEOUT_MS)
        }

        // Close all open Sirix databases to flush pending writes
        val openDatabases = DatabasesInternals.getOpenDatabases()
        if (openDatabases.isNotEmpty()) {
            logger.info("Closing {} open database path(s)", openDatabases.size)
            for ((path, databases) in openDatabases) {
                for (database in databases) {
                    try {
                        database.close()
                    } catch (e: Exception) {
                        logger.warn("Error closing database at {}", path, e)
                    }
                }
            }
        }

        logger.info("Graceful shutdown complete")
    }

    private suspend fun listen(server: HttpServer, router: Router) {
        server.requestHandler(router)
            .listen(config.getInteger("port", 9443)).coAwait()
    }

    /**
     * Resolves a configuration value with the following precedence:
     * 1. Environment variable (if set and non-blank)
     * 2. Vert.x config (from JSON config file or deployment options)
     * 3. Provided default value
     */
    private fun resolveConfig(envVar: String, configKey: String, default: String? = null): String? {
        val envValue = System.getenv(envVar)
        if (!envValue.isNullOrBlank()) {
            return envValue
        }
        return config.getString(configKey, default)
    }

    private suspend fun createRouter() = Router.router(vertx).apply {
        val oAuth2FlowType = OAuth2FlowType.valueOf(config.getString("oAuthFlowType", "PASSWORD"))

        // Authentication mode: "keycloak" (default, production) or "none" (local development —
        // no Keycloak required, every request runs as an all-permissions admin user).
        val authMode = (resolveConfig("SIRIX_AUTH_MODE", "auth.mode", "keycloak") ?: "keycloak")
            .trim().lowercase()

        val keycloak: OAuth2Auth
        val authz: AuthorizationProvider
        when (authMode) {
            "none" -> {
                logger.warn("**********************************************************************")
                logger.warn("* AUTHENTICATION IS DISABLED (auth.mode=none).                       *")
                logger.warn("* Every request is treated as an admin user with ALL permissions.   *")
                logger.warn("* This mode is for local development only — NEVER expose it to a    *")
                logger.warn("* network. Remove auth.mode=none / SIRIX_AUTH_MODE=none to restore  *")
                logger.warn("* the default Keycloak-based authentication.                        *")
                logger.warn("**********************************************************************")
                keycloak = NoneAuth
                authz = NoneAuth
            }

            "keycloak" -> {
                val clientSecret = resolveConfig("SIRIX_KEYCLOAK_CLIENT_SECRET", "client.secret")
                val clientId = resolveConfig("SIRIX_KEYCLOAK_CLIENT_ID", "client.id", "sirix")
                val keycloakUrl = resolveConfig("SIRIX_KEYCLOAK_URL", "keycloak.url")

                val oauth2Config = oAuth2OptionsOf()
                    .setSite(keycloakUrl)
                    .setClientId(clientId)
                    .setClientSecret(clientSecret)
                    .setTokenPath(config.getString("token.path"))
                    .setAuthorizationPath(config.getString("auth.path"))
                    .setJWTOptions(
                        JWTOptions().setAudience(
                            mutableListOf("account")
                        )
                    )

                keycloak = try {
                    KeycloakAuth.discover(vertx, oauth2Config).coAwait()
                } catch (e: Exception) {
                    // Fail fast with an actionable message instead of an opaque deployment error:
                    // an unreachable Keycloak is the single most common first-run failure.
                    logger.error(
                        "OpenID Connect discovery against Keycloak at '{}' failed ({}). " +
                                "Start Keycloak first (e.g. `docker compose up keycloak` — see docker-compose.yml) " +
                                "or, for local development without Keycloak, start the server with auth.mode=none " +
                                "(config key \"auth.mode\" or env var SIRIX_AUTH_MODE=none). See docs/QUICKSTART.md.",
                        keycloakUrl,
                        e.message
                    )
                    throw e
                }
                authz = KeycloakAuthorization.create()
            }

            else -> throw IllegalArgumentException(
                "Unknown auth.mode '$authMode' (supported values: \"keycloak\", \"none\")"
            )
        }

        val allowedHeaders = HashSet<String>()
        allowedHeaders.add("x-requested-with")
        allowedHeaders.add("Access-Control-Allow-Origin")
        allowedHeaders.add("origin")
        allowedHeaders.add("Content-Type")
        allowedHeaders.add("accept")
        allowedHeaders.add("X-PINGARUNER")
        allowedHeaders.add("Authorization")
        allowedHeaders.add("ETag")
        allowedHeaders.add(HttpHeaders.IF_MATCH.toString())
        allowedHeaders.add(HttpHeaders.IF_NONE_MATCH.toString())

        val allowedMethods = HashSet<HttpMethod>()
        allowedMethods.add(HttpMethod.GET)
        allowedMethods.add(HttpMethod.HEAD)
        allowedMethods.add(HttpMethod.POST)
        allowedMethods.add(HttpMethod.OPTIONS)

        allowedMethods.add(HttpMethod.DELETE)
        allowedMethods.add(HttpMethod.PATCH)
        allowedMethods.add(HttpMethod.PUT)

        var allowedOriginPattern = config.getString(
            "cors.allowedOriginPattern",
            "*"
        )
        val allowCredentials = config.getBoolean("cors.allowCredentials", false)
        // Reject the credentialed-wildcard combination at startup. A reflected/wildcard origin with
        // Access-Control-Allow-Credentials: true lets any site issue credentialed cross-origin
        // reads against the API (and bypasses the browser's "no * with credentials" guard). Require
        // an explicit origin list when credentials are enabled.
        require(!(allowCredentials && ("*" == allowedOriginPattern || ".*" == allowedOriginPattern))) {
            "cors.allowCredentials=true requires an explicit cors.allowedOriginPattern (not '*'/'.*')."
        }
        if ("*" == allowedOriginPattern) {
            allowedOriginPattern = ".*"
        }

        this.route().handler(
            CorsHandler.create()
                .addOriginWithRegex(allowedOriginPattern)
                .allowedHeaders(allowedHeaders)
                .allowedMethods(allowedMethods)
                .exposedHeaders(EXPOSED_RESPONSE_HEADERS)
                .allowCredentials(allowCredentials)
        )

        // Security headers
        this.route().handler { ctx ->
            ctx.response()
                .putHeader("X-Content-Type-Options", "nosniff")
                .putHeader("X-Frame-Options", "DENY")
                .putHeader("X-XSS-Protection", "0")
                .putHeader("Cache-Control", "no-store")
                .putHeader("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
                .putHeader("Referrer-Policy", "strict-origin-when-cross-origin")
                .putHeader("Permissions-Policy", "geolocation=(), camera=(), microphone=()")
            ctx.next()
        }

        // Metrics collection and /metrics endpoint (unauthenticated, like /health)
        MetricsHandler.install(this)

        // Health check endpoint (unauthenticated, for orchestration probes)
        get("/health").handler { ctx ->
            ctx.response()
                .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                .end("""{"status":"UP"}""")
        }

        // OpenAPI specification (unauthenticated, like /health and /metrics): static
        // documentation — the repository copy with this build's version substituted into
        // info.version (REST-101) — so serving it without a token is safe and lets
        // Swagger UI / client generators fetch it without a Keycloak round-trip.
        // Loaded once at router build; the byte array is immutable, so wrapping it per
        // request is allocation-cheap and avoids Netty buffer-reuse pitfalls.
        val openApiSpec = SirixVerticle::class.java.getResourceAsStream("/openapi.yaml")?.use { it.readBytes() }
        get("/openapi.yaml").handler { ctx ->
            if (openApiSpec == null) {
                ctx.fail(
                    HttpException(
                        HttpResponseStatus.NOT_FOUND.code(),
                        "openapi.yaml is missing from the classpath."
                    )
                )
            } else {
                ctx.response()
                    .putHeader(HttpHeaders.CONTENT_TYPE, "text/yaml; charset=utf-8")
                    .end(Buffer.buffer(openApiSpec))
            }
        }

        get("/user/authorize").coroutineHandler { rc ->
            if (oAuth2FlowType != OAuth2FlowType.AUTH_CODE) {
                throw HttpException(
                    HttpResponseStatus.BAD_REQUEST.code(),
                    "The authorization-code flow requires the server setting oAuthFlowType=AUTH_CODE."
                )
            }
            val redirectUri =
                rc.queryParam("redirect_uri").getOrElse(0) { config.getString("redirect.uri") }
            val state = rc.queryParam("state").getOrElse(0) { UUID.randomUUID().toString() }

            val authorizationUri = keycloak.authorizeURL(
                OAuth2AuthorizationURL()
                    .setRedirectUri(redirectUri)
                    .setState(state)
            )

            rc.response().putHeader("Location", authorizationUri)
                .setStatusCode(HttpURLConnection.HTTP_MOVED_TEMP)
                .end()
        }

        post("/token").handler(BodyHandler.create()).coroutineHandler { rc ->
            try {
                val dataToAuthenticate: JsonObject =
                    when (rc.request().getHeader(HttpHeaders.CONTENT_TYPE)) {
                        "application/json" -> requestJsonObject(rc)
                            ?: throw IllegalArgumentException("A JSON object body is required")
                        "application/x-www-form-urlencoded" -> formToJson(rc)
                        else -> requestJsonObject(rc)
                            ?: throw IllegalArgumentException("A JSON object body is required")
                    }

                when {
                    dataToAuthenticate.containsKey("refresh_token") -> refreshToken(keycloak, dataToAuthenticate, rc)
                    rc.queryParam("refresh_token") != null && rc.queryParam("refresh_token").isNotEmpty() -> {
                        val json = JsonObject()
                            .put("refresh_token", rc.queryParam("refresh_token"))
                        refreshToken(keycloak, json, rc)
                    }

                    else -> getToken(keycloak, dataToAuthenticate, rc, oAuth2FlowType)
                }
            } catch (e: DecodeException) {
                // A malformed request body is a CLIENT error, not a 500.
                rc.fail(
                    HttpException(
                        HttpResponseStatus.BAD_REQUEST.code(),
                        "\"application/json\" and \"application/x-www-form-urlencoded\" are supported Content-Types." +
                                "If none is specified it's tried to parse as JSON"
                    )
                )
            }
        }

        post("/logout").handler(BodyHandler.create()).coroutineHandler { rc ->
            handleLogout(rc, keycloak)
        }

        // "/"
        post("/")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.VIEW).handle(it)
                it.next()
            }.coroutineHandler {
                GetHandler(location, keycloak, authz).handle(it)
            }

        get("/").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            GetHandler(location, keycloak, authz).handle(it)
        }

        delete("/").coroutineHandler {
            Auth(keycloak, authz, AuthRole.DELETE).handle(it)
            it.next()
        }.coroutineHandler {
            DeleteHandler(location).handle(it)
        }

        // "/:database"
        // The staged upload files are the request's only body: release them when the response
        // ends, whether the bulk creation succeeded, failed or was refused (REST-210).
        val multipartBodyHandler = BodyHandler.create().setDeleteUploadedFilesOnEnd(true)
        post("/:database")
            .consumes("multipart/form-data")
            .handler {
                // REST-216, REST-214, REST-230, REST-221, REST-212: an unsupported hash kind, an unsupported
                // value of a switch, a nameIndex this route cannot serve and a precondition it
                // can bind to none of the resources its uploads may replace are refused before the
                // body handler stages a single upload file. requestedDescendantCounts validates the
                // hash kind first.
                requestedDescendantCounts(it)
                requireSwitches(it, "useDeweyIDs")
                requireNoNameIndexes(it)
                requireNoPreconditionHeader(it.request(), "a bulk creation of resources from an upload")
                multipartBodyHandler.handle(it)
            }
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.CREATE).handle(it)
                it.next()
            }.coroutineHandler {
                CreateMultipleResources(location).handle(it)
            }

        get("/:database").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            GetHandler(location, keycloak, authz).handle(it)
        }

        put("/:database")
            .consumes("application/xml")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.CREATE).handle(it)
                it.next()
            }.coroutineHandler {
                XmlCreate(location).handle(it)
            }
        put("/:database").consumes("application/json").coroutineHandler {
            Auth(keycloak, authz, AuthRole.CREATE).handle(it)
            it.next()
        }.coroutineHandler {
            JsonCreate(location).handle(it)
        }

        delete("/:database").coroutineHandler {
            Auth(keycloak, authz, AuthRole.DELETE).handle(it)
            it.next()
        }.coroutineHandler {
            DeleteHandler(location).handle(it)
        }

        // "/:database/:resource"
        // No `produces`: the format follows Accept and the stored type, as for GET (REST-203).
        head("/:database/:resource").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            HeadHandler(location).handle(it)
        }

        post("/:database/:resource")
            .consumes("application/xml")
            .produces("application/xml")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.MODIFY).handle(it)
                it.next()
            }.coroutineHandler {
                XmlUpdate(location).handle(it)
            }
        post("/:database/:resource")
            .consumes("application/json")
            .produces("application/json")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.MODIFY).handle(it)
                it.next()
            }.coroutineHandler {
                JsonUpdate(location).handle(it)
            }

        post("/:database/:resource")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.VIEW).handle(it)
                it.next()
            }.coroutineHandler {
                GetHandler(location, keycloak, authz).handle(it)
            }

        get("/:database/:resource").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            GetHandler(location, keycloak, authz).handle(it)
        }

        put("/:database/:resource").consumes("application/xml").coroutineHandler {
            Auth(keycloak, authz, AuthRole.CREATE).handle(it)
            it.next()
        }.coroutineHandler {
            XmlCreate(location).handle(it)
        }
        put("/:database/:resource").consumes("application/json").coroutineHandler {
            Auth(keycloak, authz, AuthRole.CREATE).handle(it)
            it.next()
        }.coroutineHandler {
            JsonCreate(location).handle(it)
        }

        delete("/:database/:resource").coroutineHandler {
            Auth(keycloak, authz, AuthRole.DELETE).handle(it)
            it.next()
        }.coroutineHandler {
            DeleteHandler(location).handle(it)
        }

        // "/:database/:resource/subroutes"
        post("/:database/:resource/revert")
            .consumes("application/json")
            .handler(BodyHandler.create())
            .coroutineHandler {
                Auth(keycloak, authz, AuthRole.MODIFY).handle(it)
                it.next()
            }.coroutineHandler {
                RevertHandler(location, authz).handle(it)
            }

        get("/:database/:resource/history").produces("application/json").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            HistoryHandler(location, authz).handle(it)
        }
        get("/:database/:resource/diff").produces("application/json").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            DiffHandler(location, authz, diffAccumulationMaxOperations).handle(it)
        }
        get("/:database/:resource/pathSummary").produces("application/json").coroutineHandler {
            Auth(keycloak, authz, AuthRole.VIEW).handle(it)
            it.next()
        }.coroutineHandler {
            PathSummaryHandler(location, authz).handle(it)
        }

        // REST-231: the routes above name the formats they take and give. A request that reaches one of
        // their paths in another format is told so, instead of that the path does not exist.
        put("/:database").handler(otherFormat(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE, "application/json, application/xml"))
        put("/:database/:resource")
            .handler(otherFormat(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE, "application/json, application/xml"))
        post("/:database").handler(otherFormat(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE, "multipart/form-data"))
        post("/:database/:resource/revert")
            .handler(otherFormat(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE, "application/json"))
        for (route in listOf("history", "diff", "pathSummary")) {
            get("/:database/:resource/$route").handler(otherFormat(HttpResponseStatus.NOT_ACCEPTABLE, "application/json"))
        }

        // Exception with status code
        route().handler { ctx ->
            ctx.fail(HttpException(HttpResponseStatus.NOT_FOUND.code()))
        }

        route().failureHandler(routerFailureHandler())
    }

    private fun otherFormat(status: HttpResponseStatus, supported: String) = Handler<RoutingContext> { ctx ->
        ctx.fail(HttpException(status.code(), "${status.reasonPhrase()}: this route supports $supported."))
    }

    /**
     * REST-229. Every path must TERMINATE the response: an onSuccess-only chain leaves the request hanging
     * until the client timeout whenever a revoke fails or the body names no token.
     */
    private fun handleLogout(rc: RoutingContext, keycloak: OAuth2Auth) {
        val tokens = try {
            issuedTokens(requireNotNull(requestJsonObject(rc)))
        } catch (e: Exception) {
            rc.fail(HttpException(HttpResponseStatus.BAD_REQUEST.code(), "Invalid logout payload."))
            return
        }
        val user = User.create(tokens)
        keycloak.revoke(user, ACCESS_TOKEN)
            .compose { if (tokens.containsKey(REFRESH_TOKEN)) keycloak.revoke(user, REFRESH_TOKEN) else Future.succeededFuture() }
            .onSuccess { rc.response().end() }
            .onFailure { err -> rc.fail(err) }
    }

    /**
     * The tokens [body] names, as the object `POST /token` returned or as a `principal`, whose members
     * may be spelled with a hyphen too.
     */
    private fun issuedTokens(body: JsonObject): JsonObject {
        val names = body.getJsonObject("principal") ?: body
        val access = names.getValue(ACCESS_TOKEN) ?: names.getValue("access-token")
        val refresh = names.getValue(REFRESH_TOKEN) ?: names.getValue("refresh-token")
        require(access is String && (refresh == null || refresh is String))
        val tokens = JsonObject().put(ACCESS_TOKEN, access)
        return if (refresh == null) tokens else tokens.put(REFRESH_TOKEN, refresh)
    }

    private suspend fun getToken(
        keycloak: OAuth2Auth,
        dataToAuthenticate: JsonObject,
        rc: RoutingContext,
        oAuth2FlowType: OAuth2FlowType
    ) {
        val credentials = Oauth2Credentials(dataToAuthenticate)
            .setFlow(oAuth2FlowType)
        val user = keycloak.authenticate(credentials).coAwait()
        jsonResponse(rc).end(user.principal().toString())
    }

    private fun refreshToken(
        keycloak: OAuth2Auth,
        dataToAuthenticate: JsonObject,
        rc: RoutingContext
    ) {
        val user = UserImpl(dataToAuthenticate, JsonObject())
        keycloak.refresh(user).onSuccess { refreshedUser ->
            jsonResponse(rc).end(refreshedUser.principal().toString())
        }.onFailure { err ->
            rc.fail(err)
        }
    }

    private fun jsonResponse(rc: RoutingContext) =
        rc.response().putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)

    private fun formToJson(rc: RoutingContext): JsonObject {
        val formAttributes = rc.request().formAttributes()
        val refreshToken: String? =
            formAttributes.get("refresh_token")
        if (refreshToken == null) {
            val code =
                formAttributes.get("code")
            val redirectUri =
                formAttributes.get("redirect_uri")
            val responseType =
                formAttributes.get("response_type")

            return JsonObject()
                .put("code", code)
                .put("redirect_uri", redirectUri)
                .put("response_type", responseType)
        } else {
            return JsonObject()
                .put("refresh_token", refreshToken)
        }
    }

    /**
     * An extension method for simplifying coroutines usage with Vert.x Web routers. Delegates to
     * the shared bridge in RequestFailureHandling.kt, which maps EVERY failure (Errors included)
     * to the request's failure handler.
     */
    private fun Route.coroutineHandler(fn: suspend (RoutingContext) -> Unit): Route =
        coroutineHandler(this@SirixVerticle, fn)
}
