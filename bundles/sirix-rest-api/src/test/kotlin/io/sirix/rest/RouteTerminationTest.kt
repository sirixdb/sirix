package io.sirix.rest

import io.sirix.rest.RouteProbe.Companion.BODIES
import io.sirix.rest.RouteProbe.Companion.JSON
import io.sirix.rest.RouteProbe.Companion.LIMIT_MS
import io.sirix.rest.RouteProbe.Companion.NO_ANSWER
import io.sirix.rest.RouteProbe.Companion.RESOURCE
import io.sirix.rest.RouteProbe.Companion.SEGMENTS
import io.sirix.rest.RouteProbe.Companion.STORED
import io.sirix.rest.RouteProbe.Companion.VALUES
import io.sirix.rest.RouteProbe.Companion.XML
import io.sirix.rest.RouteProbe.Request
import io.sirix.rest.crud.OfflineRestServer
import io.sirix.spec.Verifies
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.oauth2.OAuth2FlowType
import io.vertx.ext.web.Router
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.nio.file.Path

/**
 * REST-209: every request that reaches a route ends with a complete response.
 *
 * The requests come from the schema, not from the handlers: each documented operation is called on a
 * JSON resource, an XML resource and targets that do not exist, with one path segment, parameter,
 * header or body malformed at a time. A request the server leaves open fails with a timeout, and the
 * client refuses a response the schema does not describe. A route added to the schema is covered
 * without a change here. [RouteTerminationProperty] combines the faults.
 */
@Tag("offline")
@Timeout(600)
internal class RouteTerminationTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @MethodSource("operations")
    @Verifies("REST-209")
    @Verifies("REST-101")
    fun aMalformedRequestIsAnswered(operation: DocumentedOperation) = runBlocking {
        OfflineIdentityProvider.running { provider ->
            val token = provider.accessToken(OfflineIdentityProvider.ALL_ROLES)
            OfflineRestServer.withHttp(directory, provider.configuration()) { client, port ->
                assertAnswered(RouteProbe(client, port, directory, token), operation)
            }
        }
    }

    /** The routes that authenticate themselves run another branch when authentication is off. */
    @ParameterizedTest
    @MethodSource("authenticationOperations")
    @Verifies("REST-209")
    fun aMalformedRequestIsAnsweredWithoutAuthentication(operation: DocumentedOperation) = runBlocking {
        OfflineRestServer.withHttp(directory) { client, port ->
            assertAnswered(RouteProbe(client, port, directory, null), operation)
        }
    }

    @ParameterizedTest
    @EnumSource(OAuth2FlowType::class)
    @Verifies("REST-209")
    fun authorizeIsRefusedOutsideTheAuthorizationCodeFlow(flow: OAuth2FlowType) = runBlocking {
        OfflineIdentityProvider.running { provider ->
            OfflineRestServer.withHttp(directory, provider.configuration(flow.name)) { client, port ->
                val response = client.get(port, RouteProbe.HOST, "/user/authorize?state=s")
                    .followRedirects(false).timeout(LIMIT_MS).send().coAwait()
                if (flow == OAuth2FlowType.AUTH_CODE) {
                    assertEquals(302, response.statusCode())
                    assertTrue(response.getHeader("Location")!!.contains("state=s"), response.getHeader("Location"))
                } else {
                    assertEquals(400, response.statusCode(), response.bodyAsString())
                    val error = response.bodyAsJsonObject()!!
                    assertEquals(400, error.getInteger("statusCode"))
                    assertTrue(error.getString("message").contains("oAuthFlowType=AUTH_CODE"), response.bodyAsString())
                }
            }
        }
    }

    /** The oracle must notice what it is for: a route that sets a status and never ends. */
    @Test
    fun aRequestThatIsNeverAnsweredIsReported() = runBlocking {
        val operation = DocumentedOperation.all.first { it.id == "health" }
        val neverEnds = { router: Router ->
            router.clear().get("/health").handler { rc -> rc.response().statusCode = 200 }
            Unit
        }
        OfflineRestServer.withHttp(directory, JsonObject(), neverEnds) { client, port ->
            val failure = RouteProbe(client, port, directory, null).failure(Request(operation, "/health"), 200)
            assertTrue(failure!!.contains(NO_ANSWER), failure)
        }
    }

    /** Reports each kind of wrong answer once, and stops at the first request that gets none. */
    private suspend fun assertAnswered(probe: RouteProbe, operation: DocumentedOperation) {
        val failures = LinkedHashMap<String, String>()
        for (request in malformed(operation)) {
            probe.restoreResources()
            val failure = probe.failure(request) ?: continue
            failures.putIfAbsent(failure, request.toString())
            if (NO_ANSWER in failure) break
        }
        assertTrue(failures.isEmpty()) { failures.entries.joinToString("\n") { "${it.key}\n    first by ${it.value}" } }
    }

    private companion object {
        @JvmStatic
        fun operations(): List<DocumentedOperation> = DocumentedOperation.all

        @JvmStatic
        fun authenticationOperations(): List<DocumentedOperation> =
            DocumentedOperation.all.filter { it.path in setOf("/token", "/logout", "/user/authorize") }

        /** Every request that differs from the operation's plain request in one malformed place. */
        fun malformed(operation: DocumentedOperation): List<Request> {
            val requests = ArrayList<Request>()
            for (database in if ("{database}" in operation.path) STORED.keys else setOf("")) {
                val target = operation.uri(database, RESOURCE)
                val body = if (operation.bodyTypes.isEmpty()) null else "{}"
                val type = operation.bodyTypes.firstOrNull()?.let { mapOf("Content-Type" to it) }.orEmpty()
                requests += Request(operation, target, type, body)
                for (segment in SEGMENTS) {
                    requests += Request(operation, operation.uri(segment, RESOURCE), type, body)
                    requests += Request(operation, operation.uri(database, segment), type, body)
                }
                for (name in operation.queryParameters) {
                    for (value in VALUES) {
                        requests += Request(operation, "$target?$name=${URLEncoder.encode(value, StandardCharsets.UTF_8)}", type, body)
                    }
                    requests += Request(operation, "$target?$name", type, body)
                    requests += Request(operation, "$target?$name=1&$name=2", type, body)
                }
                for (name in operation.headerParameters) {
                    for (value in listOf("", "*", "abc", "W/\"1.1\"", "\"0000000000000001.1\"")) {
                        requests += Request(operation, target, type + (name to value), body)
                    }
                }
                for (accept in listOf("text/csv", XML, JSON, ";;")) {
                    requests += Request(operation, target, type + ("Accept" to accept), body)
                }
                for (contentType in operation.bodyTypes + listOf("text/csv", ";;", null)) {
                    for (malformed in BODIES) {
                        val header = if (contentType == null) emptyMap() else mapOf("Content-Type" to contentType)
                        requests += Request(operation, target, header, malformed)
                    }
                }
            }
            return requests
        }
    }
}
