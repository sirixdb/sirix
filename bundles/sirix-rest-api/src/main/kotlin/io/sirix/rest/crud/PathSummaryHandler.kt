package io.sirix.rest.crud

import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.sirix.exception.SirixRevisionPrunedException
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.file.Path

/** Answers the typed path summary of one revision of a JSON or XML resource (REST-501 to REST-504). */
class PathSummaryHandler(private val location: Path, private val authz: AuthorizationProvider) {
    suspend fun handle(ctx: RoutingContext): Route {
        val databaseName = ctx.pathParam("database")!!
        val resourceName = ctx.pathParam("resource")!!

        PathValidation.validatePathParam(databaseName, "database")
        PathValidation.validatePathParam(resourceName, "resource")

        val user = ctx.get<User>("user")!!
        Auth.checkIfAuthorized(user, databaseName, AuthRole.VIEW, authz)

        val requested = requestedRevision(ctx.queryParam("revision"))
        val body = withContext(Dispatchers.IO) {
            try {
                read(databaseName, resourceName, requested)
            } catch (e: IllegalArgumentException) {
                // REST-503: the request is valid by now, so this is the engine's failure, not the client's.
                throw IllegalStateException("The path summary of $databaseName/$resourceName cannot be read", e)
            }
        }

        ctx.response().setStatusCode(200).putHeader(HttpHeaders.CONTENT_TYPE, "application/json").end(body)
        return ctx.currentRoute()!!
    }

    /**
     * The revision the request names, or null for the head. `toInt` alone would also take a sign and the
     * digits of other scripts (REST-501).
     */
    private fun requestedRevision(values: List<String>): Int? {
        if (values.isEmpty()) return null
        if (values.size > 1) throw HttpException(400, "revision must be given at most once")
        return values[0].takeIf { value -> value.all { it in '0'..'9' } }?.toIntOrNull()
            ?: throw HttpException(400, "revision must be a non-negative 32-bit integer")
    }

    private fun read(databaseName: String, resourceName: String, requested: Int?): Buffer {
        val path = location.resolve(databaseName)
        if (!Databases.existsDatabase(path)) throw HttpException(404, "Database not found")
        val type = Databases.getDatabaseType(path)
        val database: Database<*> = when (type) {
            DatabaseType.JSON -> Databases.openJsonDatabase(path)
            DatabaseType.XML -> Databases.openXmlDatabase(path)
        }
        return database.use {
            if (!database.existsResource(resourceName)) throw HttpException(404, "Resource not found")
            database.beginResourceSession(resourceName).use { session ->
                val head = session.mostRecentRevisionNumber
                val revision = requested ?: head
                if (revision > head) throw HttpException(400, "revision $revision is greater than the head $head")
                try {
                    summary(session, type, revision)
                } catch (e: SirixRevisionPrunedException) {
                    throw HttpException(410, "revision $revision was pruned", e)
                }
            }
        }
    }

    private fun summary(session: ResourceSession<*, *>, type: DatabaseType, revision: Int): Buffer {
        val out = StringBuilder("{\"revision\":").append(revision).append(",\"pathSummary\":[")
        if (session.resourceConfig.withPathSummary) {
            session.openPathSummary(revision).use { PathSummarySerializer(it, type, out).serialize() }
        } else {
            // No index to read, but the revision must still be a readable one (REST-503).
            session.beginStorageEngineReader(revision).close()
        }
        return Buffer.buffer(out.append("]}").toString())
    }
}
