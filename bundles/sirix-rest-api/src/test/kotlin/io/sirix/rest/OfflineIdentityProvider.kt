package io.sirix.rest

import io.vertx.core.Vertx
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerRequest
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import java.math.BigInteger
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.security.Signature
import java.security.interfaces.RSAPublicKey
import java.time.Instant
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap

/**
 * An OpenID provider in the test process, so that the verticle runs its real Keycloak branch without
 * a Keycloak: discovery, signing keys, the password, refresh and authorization-code grants and token
 * revocation, answered as Keycloak answers them. It signs its tokens with a key of its own, and the
 * verticle verifies them.
 *
 * It knows one password, [PASSWORD], and takes the user's name as a comma-separated list of the
 * roles the user holds, so a test states a user's rights where it asks for the token.
 */
internal class OfflineIdentityProvider private constructor(private val http: HttpServer, private val keys: KeyPair) {

    private val issuer = "http://$HOST:${http.actualPort()}/realms/sirixdb"

    /** The tokens a client asked to revoke. */
    val revoked: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** The configuration of a verticle that authenticates against this provider. */
    fun configuration(flow: String = "PASSWORD"): JsonObject = JsonObject()
        .put("auth.mode", "keycloak").put("keycloak.url", issuer).put("client.id", CLIENT).put("client.secret", "secret")
        .put("oAuthFlowType", flow).put("redirect.uri", "http://$HOST/callback")

    /** A signed access token of a user who holds [roles] and nothing else. */
    fun accessToken(roles: String): String {
        val granted = JsonArray(roles.split(',').filter { it.isNotEmpty() })
        val claims = JsonObject().put("iss", issuer).put("sub", SUBJECT).put("aud", "account")
            .put("exp", Instant.now().epochSecond + 600).put("preferred_username", "user")
            .put("realm_access", JsonObject().put("roles", granted))
        val header = JsonObject().put("alg", "RS256").put("typ", "JWT").put("kid", KEY)
        val signed = "${encoded(header.encode().toByteArray())}.${encoded(claims.encode().toByteArray())}"
        val signature = Signature.getInstance("SHA256withRSA").run {
            initSign(keys.private)
            update(signed.toByteArray())
            sign()
        }
        return "$signed.${encoded(signature)}"
    }

    private fun answer(request: HttpServerRequest) {
        when (request.path()!!.substringAfter("/realms/sirixdb")) {
            "/.well-known/openid-configuration" -> json(request, 200, discovery())
            "/certs" -> json(request, 200, JsonObject().put("keys", JsonArray().add(verificationKey())))
            "/token" -> withForm(request) { form -> grant(request, form) }
            "/revoke" -> withForm(request) { form ->
                val token = form.getValue("token")
                if (token != IRREVOCABLE) revoked += token
                request.response().setStatusCode(if (token == IRREVOCABLE) 503 else 200).end()
            }
            else -> request.response().setStatusCode(404).end()
        }
    }

    private fun discovery(): JsonObject = JsonObject().put("issuer", issuer)
        .put("authorization_endpoint", "$issuer/auth").put("token_endpoint", "$issuer/token")
        .put("revocation_endpoint", "$issuer/revoke").put("jwks_uri", "$issuer/certs")

    private fun verificationKey(): JsonObject {
        val public = keys.public as RSAPublicKey
        return JsonObject().put("kty", "RSA").put("use", "sig").put("alg", "RS256").put("kid", KEY)
            .put("n", unsigned(public.modulus)).put("e", unsigned(public.publicExponent))
    }

    private fun grant(request: HttpServerRequest, form: Map<String, String>) {
        val roles = when (form["grant_type"]) {
            "password" -> form["username"].takeIf { form["password"] == PASSWORD }
            "refresh_token" -> form["refresh_token"]?.takeIf { it.startsWith(REFRESH) && it !in revoked }?.removePrefix(REFRESH)
            "authorization_code" -> form["code"]
            else -> null
        }
        if (roles == null) {
            json(request, 401, JsonObject().put("error", "invalid_grant").put("error_description", "Invalid user credentials"))
        } else {
            json(request, 200, JsonObject().put("access_token", accessToken(roles)).put("refresh_token", REFRESH + roles)
                .put("token_type", "Bearer").put("expires_in", 600))
        }
    }

    private fun withForm(request: HttpServerRequest, use: (Map<String, String>) -> Unit) {
        require(request.method() == HttpMethod.POST)
        request.setExpectMultipart(true)
        request.endHandler { use(request.formAttributes().associate { it.key to it.value }) }
    }

    private fun json(request: HttpServerRequest, status: Int, body: JsonObject) {
        request.response().setStatusCode(status).putHeader("Content-Type", "application/json").end(body.encode())
    }

    companion object {
        const val PASSWORD = "correct"

        /** A token this provider fails to revoke. */
        const val IRREVOCABLE = "irrevocable"
        const val ALL_ROLES = "view,create,modify,delete"
        private const val HOST = "127.0.0.1"
        private const val CLIENT = "sirix"
        private const val KEY = "test"
        private const val REFRESH = "refresh:"
        private const val SUBJECT = "11111111-2222-3333-4444-555555555555"

        suspend fun <T> running(block: suspend (OfflineIdentityProvider) -> T): T {
            val vertx = Vertx.vertx()
            try {
                val http = vertx.createHttpServer()
                val keys = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
                lateinit var provider: OfflineIdentityProvider
                http.requestHandler { provider.answer(it) }.listen(0, HOST).coAwait()
                provider = OfflineIdentityProvider(http, keys)
                return block(provider)
            } finally {
                vertx.close().coAwait()
            }
        }

        private fun encoded(octets: ByteArray): String = Base64.getUrlEncoder().withoutPadding().encodeToString(octets)

        /** RFC 7518: the minimal big-endian octets of a key parameter. */
        private fun unsigned(value: BigInteger): String =
            encoded(value.toByteArray().dropWhile { it == 0.toByte() }.toByteArray())
    }
}
