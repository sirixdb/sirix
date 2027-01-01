package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import io.brackit.query.Query
import io.brackit.query.QueryContext
import io.brackit.query.compiler.CompileChain
import io.brackit.query.jdm.Sequence
import io.brackit.query.module.Module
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
        if (module.body?.isUpdating == true) {
            // REST-226: which right an update needs is decided where the engine takes it, for the
            // database it changes. A caller who may change nothing anywhere is refused before the
            // query is evaluated.
            runBlocking {
                authz.getAuthorizations(user).coAwait()
                if (!QueryRights.mayChangeAnything(user)) {
                    throw HttpException(HttpResponseStatus.FORBIDDEN.code(), "User is not allowed to modify the database")
                }
            }
            // REST-219: every page re-evaluates the query, so a windowed updating query would apply
            // and commit its updates once per page. Refuse it before evaluation and before any effect.
            if (isResultWindow) {
                throw HttpException(HttpResponseStatus.BAD_REQUEST.code(), RESULT_WINDOW_MUTATION_MESSAGE)
            }
        }

        // An updating query is evaluated here, once, and its updates are applied; the result is complete
        // (QRY-813). One execution spans everything, so a declared variable has one value.
        val query = Query(module)
        return if (lazy) query.execute(ctx) else query.evaluate(ctx)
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
        if (!module.body.isUpdating && ctx.updateList?.list()?.isNotEmpty() == true) ctx.applyUpdates()
    }

    fun serialize(ctx: QueryContext, serializer: Serializer) {
        val result: Sequence? = run(ctx, true)
        serializer.use {
            serializer.serialize(result)
        }
        if (!module.body.isUpdating && ctx.updateList?.list()?.isNotEmpty() == true) ctx.applyUpdates()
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
