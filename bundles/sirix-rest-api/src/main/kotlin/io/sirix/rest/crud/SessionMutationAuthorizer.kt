package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.query.MutationAuthorizer
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.handler.HttpException

/**
 * The request's answer to every mutation a query is about to perform, reached through
 * [io.sirix.query.MutationAuthorization] before the mutation takes effect.
 *
 * [resultWindow] marks a request that is served as a window of the result sequence. The server
 * evaluates the query again for every window, so such a request must not mutate at all: once the
 * caller is authorized, the mutation is refused with 400 (REST-219). The query-level
 * updating-expression check in [PermissionCheckingQuery] covers only queries the compiler
 * classifies as updating; mutating function calls (`jn:store`, `jn:load`, `jn:replace-resource`,
 * `sdb:commit`, `sdb:rollback`, index DDL) reach this boundary instead.
 */
internal class SessionMutationAuthorizer(
    private val user: User,
    private val authz: AuthorizationProvider,
    private val resultWindow: Boolean = false
) : MutationAuthorizer {
    override fun authorizeWrite(databaseName: String, resourceName: String) =
        authorize(databaseName, AuthRole.MODIFY)

    override fun authorizeCreate(databaseName: String, resourceName: String?) =
        authorize(databaseName, AuthRole.CREATE)

    override fun authorizeDelete(databaseName: String) =
        authorize(databaseName, AuthRole.DELETE)

    /** The role check first, so an unauthorized caller keeps receiving 403 rather than 400. */
    private fun authorize(databaseName: String, role: AuthRole) {
        Auth.checkIfAuthorized(user, databaseName, role, authz)

        if (resultWindow) {
            throw HttpException(
                HttpResponseStatus.BAD_REQUEST.code(),
                PermissionCheckingQuery.UPDATING_RESULT_WINDOW_MESSAGE
            )
        }
    }
}
