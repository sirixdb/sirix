package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.rest.AuthRole
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import io.brackit.query.ErrorCode
import io.brackit.query.QueryContext
import io.brackit.query.QueryException
import io.brackit.query.compiler.CompileChain
import io.brackit.query.jdm.Item
import io.brackit.query.jdm.Sequence
import io.brackit.query.module.Module
import io.brackit.query.operator.TupleImpl
import io.brackit.query.util.serialize.Serializer
import io.brackit.query.util.serialize.StringSerializer
import java.io.PrintStream
import java.io.PrintWriter

/**
 * @author Johannes Lichtenberger
 */
@Suppress("unused")
class PermissionCheckingQuery {
    private val module: Module
    private var isPrettyPrint: Boolean = false
    private var isResultWindow: Boolean = false
    val keycloak: OAuth2Auth
    val user: User
    val authz: AuthorizationProvider

    /** The compile chain used to compile this query, stored for plan retrieval */
    var compileChain: CompileChain? = null
        private set

    constructor(module: Module, keycloak: OAuth2Auth, user: User, authz: AuthorizationProvider) {
        this.module = module
        this.keycloak = keycloak
        this.user = user
        this.authz = authz
    }

    constructor(query: String, keycloak: OAuth2Auth, user: User, authz: AuthorizationProvider) {
        val chain = CompileChain()
        this.module = chain.compile(query)
        this.compileChain = chain
        this.keycloak = keycloak
        this.user = user
        this.authz = authz
    }

    constructor(chain: CompileChain, query: String, keycloak: OAuth2Auth, user: User, authz: AuthorizationProvider) {
        this.module = chain.compile(query)
        this.compileChain = chain
        this.keycloak = keycloak
        this.user = user
        this.authz = authz
    }

    fun execute(ctx: QueryContext): Sequence? {
        return run(ctx, true)
    }

    fun evaluate(ctx: QueryContext): Sequence? {
        return run(ctx, false)
    }

    private fun run(ctx: QueryContext, lazy: Boolean): Sequence? {
        val body = module.body
            ?: throw QueryException(ErrorCode.BIT_DYN_INT_ERROR, "Module does not contain a query body.")
        if (body.isUpdating) {
            // val isAuthorized = user.isAuthorizedAwait(role.databaseRole(name))

            // FIXME: Better way?
            runBlocking {
                authz.getAuthorizations(user).coAwait()
                if (!RoleBasedAuthorization.create(AuthRole.MODIFY.keycloakRole()).match(user)) {
                    throw HttpException(HttpResponseStatus.FORBIDDEN.code(), "User is not allowed to modify the database")
                }
            }
            // REST-219: every page re-evaluates the query, so a windowed updating query would apply
            // and commit its updates once per page. Refuse it before evaluation and before any effect.
            if (isResultWindow) {
                throw HttpException(HttpResponseStatus.BAD_REQUEST.code(), RESULT_WINDOW_MUTATION_MESSAGE)
            }
        }

        val result = body.evaluate(ctx, TupleImpl())

        if (!lazy || body.isUpdating) {
            // iterate possibly lazy result sequence to "pull-in" all pending updates
            if (result != null && result !is Item) {
                result.iterate().use {
                    while (it.next() != null) {
                    }
                }
            }

            ctx.applyUpdates()
        }

        return result
    }

    fun serialize(ctx: QueryContext, out: PrintStream) {
        serialize(ctx, PrintWriter(out))
    }

    fun serialize(ctx: QueryContext, out: PrintWriter) {
        val result: Sequence? = run(ctx, true)
        StringSerializer(out).use { serializer ->
            serializer.isFormat = isPrettyPrint
            serializer.use {
                serializer.serialize(result)
            }
        }
    }

    fun serialize(ctx: QueryContext, serializer: Serializer) {
        val result: Sequence? = run(ctx, true)
        serializer.use {
            serializer.serialize(result)
        }
    }

    fun prettyPrint(): PermissionCheckingQuery {
        this.isPrettyPrint = true
        return this
    }

    /**
     * Mark this query as evaluated for a window of its result sequence: an updating query is then
     * refused with 400 before evaluation (REST-219). A `snapshot` is accepted only together with a
     * window (REST-403), so this marker refuses an updating query under one too (REST-404).
     */
    fun inResultWindow(): PermissionCheckingQuery {
        this.isResultWindow = true
        return this
    }

    companion object {
        /**
         * The one refusal message of REST-219 and REST-404, shared with [SessionMutationAuthorizer]:
         * it must hold for a mutating function call too, so it states what the caller did — asked
         * for a window or a snapshot on a query that changes data — rather than claiming the query
         * is updating.
         */
        internal const val RESULT_WINDOW_MUTATION_MESSAGE =
            "A result window (startResultSeqIndex) or a snapshot cannot be used with a query that changes " +
                "data or commits: every page re-evaluates the query, so the change would be applied once per " +
                "page, and a snapshot reads the database as of an earlier instant. Send the query without " +
                "startResultSeqIndex or snapshot."
    }
}
