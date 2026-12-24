package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.rest.crud.json.JsonDelete
import io.sirix.rest.crud.xml.XmlDelete
import java.nio.file.Files
import java.nio.file.Path

class DeleteHandler(private val location: Path) {
    suspend fun handle(ctx: RoutingContext): Route {
        // Validate before any destructive work: a bad nodeId must delete nothing.
        requireSubtreeNodeId(ctx)
        if (ctx.pathParam("resource") == null) {
            // REST-212: the token of one resource says nothing about a whole database, and a request
            // that removes one names no resource to bind it to.
            requireNoPreconditionHeader(ctx.request(), "a delete of a whole database")
        }

        if (ctx.pathParam("database") == null && ctx.pathParam("resource") == null) {
            val databases = withContext(Dispatchers.IO) {
                Files.list(location)
            }

            val databaseNames = databases.use {
                return@use databases.filter { Files.isDirectory(it) && Databases.existsDatabase(it) }.map {
                    it.toFile().name
                }.toList()
            }
            // Every database is judged before the first one is removed: the refusal of one of them
            // must leave all of them as they were. Handles still open on a database are force-closed
            // by its own removal (Databases.removeDatabase), so none is closed before that refusal.
            databaseNames.forEach { requireNoStrictResource(location.resolve(it)) }

            databaseNames.forEach { databaseName ->
                ctx.put("databaseName", databaseName)
                removeDatabase(databaseName, ctx)
            }
        } else {
            val databaseName = ctx.pathParam("database")

            if (databaseName == null) {
                throw IllegalStateException("No database name given.")
            }

            PathValidation.validatePathParam(databaseName, "database")

            val databasePath = location.resolve(databaseName)
            if (!Databases.existsDatabase(databasePath)) {
                throw HttpException(
                    HttpResponseStatus.NOT_FOUND.code(),
                    IllegalStateException("Database not found.")
                )
            }
            removeDatabase(databaseName, ctx)
        }

        ctx.response().setStatusCode(204).end()
        return ctx.currentRoute()!!
    }

    private suspend fun removeDatabase(
        databaseName: String,
        ctx: RoutingContext
    ) {
        val databasePath = location.resolve(databaseName)
        val databaseType = Databases.getDatabaseType(databasePath.toAbsolutePath())

        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") when (databaseType) {
            DatabaseType.JSON -> JsonDelete(location).handle(ctx)
            DatabaseType.XML -> XmlDelete(location).handle(ctx)
        }
    }
}