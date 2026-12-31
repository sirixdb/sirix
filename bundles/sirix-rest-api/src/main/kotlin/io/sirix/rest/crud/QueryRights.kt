package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.rest.AuthRole
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.web.handler.HttpException
import java.nio.file.Files
import java.nio.file.Path

/**
 * REST-226: the rights the caller of one query holds, asked for the directory of the database the
 * query is about to change.
 *
 * A role is granted server-wide (`modify`) or for one database (`tenant/orders-modify`). The database
 * is named by the path of its directory below [location], so a nested name is never confused with
 * another database of the same last segment. A database whose directory is not below [location], one
 * reached through a symbolic link for example, has no such name and needs the server-wide role.
 */
internal class QueryRights(private val user: User, private val location: Path) {

    /** Refuses with 403 unless the caller holds every one of [roles] for the database at [database]. */
    fun require(database: Path, vararg roles: AuthRole) {
        for (role in roles) {
            if (!holds(role.keycloakRole()) && !holdsForDatabase(database, role)) {
                throw HttpException(
                    HttpResponseStatus.FORBIDDEN.code(),
                    "The query was refused: it needs the right '${role.keycloakRole()}' on the database " +
                        "'${database.fileName}'."
                )
            }
        }
    }

    private fun holdsForDatabase(database: Path, role: AuthRole): Boolean {
        val root = canonical(location)
        val directory = canonical(database)
        if (directory == root || !directory.startsWith(root)) {
            return false
        }
        return holds(role.databaseRole(root.relativize(directory).joinToString("/")))
    }

    private fun holds(role: String): Boolean = RoleBasedAuthorization.create(role).match(user)

    companion object {
        private val CHANGING = listOf(AuthRole.CREATE, AuthRole.MODIFY, AuthRole.DELETE).map { it.keycloakRole() }

        /**
         * Whether [user] may change anything at all, server-wide or in any one database. It decides
         * nothing about a particular change; a caller for whom it is false is refused without
         * evaluating an updating query.
         */
        fun mayChangeAnything(user: User): Boolean {
            var found = false
            user.authorizations().forEach { _, authorization ->
                val role = (authorization as? RoleBasedAuthorization)?.role
                if (role != null && CHANGING.any { role == it || role.endsWith("-$it") }) {
                    found = true
                }
            }
            return found
        }

        /**
         * The path [path] leads to, its symbolic links resolved. The directory of a database that is
         * being created does not exist yet: then the nearest existing ancestor is resolved.
         */
        private fun canonical(path: Path): Path {
            val absolute = path.toAbsolutePath()
            if (Files.exists(absolute)) {
                return absolute.toRealPath()
            }
            val parent = absolute.parent ?: return absolute
            return canonical(parent).resolve(absolute.fileName).normalize()
        }
    }
}
