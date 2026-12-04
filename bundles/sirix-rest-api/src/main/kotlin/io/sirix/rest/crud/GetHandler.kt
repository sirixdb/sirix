package io.sirix.rest.crud

import io.vertx.core.Context
import io.vertx.core.http.HttpHeaders
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.auth.authorization.RoleBasedAuthorization
import io.vertx.ext.auth.oauth2.OAuth2Auth
import io.vertx.ext.web.Route
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.coAwait
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.rest.Auth
import io.sirix.rest.AuthRole
import io.sirix.rest.crud.json.JsonGet
import io.sirix.rest.crud.xml.XmlGet
import io.sirix.service.json.serialize.StringValue
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.stream.Collectors

@Suppress("RedundantLambdaArrow")
class GetHandler(
    private val location: Path,
    private val keycloak: OAuth2Auth,
    private val authz: AuthorizationProvider,
    private val diffAccumulationMaxOperations: Long = 0
) {
    suspend fun handle(ctx: RoutingContext): Route {
        val context = ctx.vertx().orCreateContext
        val databaseName: String? = ctx.pathParam("database")
        val resourceName: String? = ctx.pathParam("resource")

        if (databaseName != null) {
            PathValidation.validatePathParam(databaseName, "database")
        }
        if (resourceName != null) {
            PathValidation.validatePathParam(resourceName, "resource")
        }

        if (databaseName != null && resourceName != null) {
            val observer = DiffReadObservers.lookup(ctx)
            try {
                if (ctx.queryParam("diffAgainst").isNotEmpty()) {
                    DiffReadHandler(location, diffAccumulationMaxOperations).handle(ctx, databaseName, resourceName, observer)
                } else {
                    DiffReadHandler.rejectWithoutDiff(ctx)
                    dispatchByAcceptHeader(ctx.request().getHeader(HttpHeaders.ACCEPT) ?: "application/json", ctx)
                }
                return ctx.currentRoute()!!
            } finally {
                observer?.requestFinished()
            }
        }

        val jsonBody = ctx.body().asJsonObject()
        val query: String? = ctx.queryParam("query").getOrElse(0) {
            jsonBody?.getString("query")
        }

        val acceptHeader = ctx.request().getHeader(HttpHeaders.ACCEPT) ?: "application/json"

        if (databaseName == null && resourceName == null) {
            if (query.isNullOrEmpty()) {
                listDatabases(ctx, context)
            } else {
                executeGlobalQuery(ctx, context, acceptHeader, query, jsonBody)
            }
        } else if (databaseName != null && resourceName == null) {
            listResourcesOfDatabase(ctx, databaseName)
        } else {
            dispatchByAcceptHeader(acceptHeader, ctx)
        }

        return ctx.currentRoute()!!
    }

    private suspend fun executeGlobalQuery(
        ctx: RoutingContext,
        context: Context,
        acceptHeader: String,
        query: String,
        jsonBody: JsonObject?
    ) {
        val startResultSeqIndex = ctx.queryParam("startResultSeqIndex").getOrNull(0)?.toLong()
            ?: jsonBody?.getLong("startResultSeqIndex")
        val endResultSeqIndex = ctx.queryParam("endResultSeqIndex").getOrNull(0)?.toLong()
            ?: jsonBody?.getLong("endResultSeqIndex")

        val get = if (acceptHeader.contains("application/xml")) {
            XmlGet(location, keycloak, authz)
        } else {
            JsonGet(location, keycloak, authz)
        }

        val body = get.xquery(
            null, null, null, null, query, ctx, context,
            ctx.get("user") as User, startResultSeqIndex, endResultSeqIndex, jsonBody
        )

        if (body != null) {
            ctx.response().end(body)
        } else {
            ctx.response().end()
        }
    }

    private suspend fun listResourcesOfDatabase(ctx: RoutingContext, databaseName: String) {
        val databasePath = location.resolve(databaseName)
        if (!Databases.existsDatabase(databasePath)) {
            ctx.response().setStatusCode(404).end()
            return
        }
        Auth.checkIfAuthorized(ctx.get<User>("user")!!, databaseName, AuthRole.VIEW, authz)
        val buffer = StringBuilder()
        buffer.append("{")
        val databaseType = Databases.getDatabaseType(databasePath.toAbsolutePath()).stringType
        emitResourcesOfDatabase(buffer, databasePath, databaseType)

        if (!ctx.failed()) {
            buffer.append("}")
            val content = buffer.toString()
            val res = ctx.response().setStatusCode(200)
                .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                .putHeader(HttpHeaders.CONTENT_LENGTH, content.toByteArray(StandardCharsets.UTF_8).size.toString())
            res.write(content)
            res.end()
        }
    }

    private suspend fun dispatchByAcceptHeader(acceptHeader: String, ctx: RoutingContext) {
        if (acceptHeader.contains("application/xml")) {
            XmlGet(location, keycloak, authz).handle(ctx)
        } else {
            JsonGet(location, keycloak, authz).handle(ctx)
        }
    }

    private suspend fun listDatabases(ctx: RoutingContext, context: Context) {
        val user = ctx.get<User>("user")
        val hasGlobalView = RoleBasedAuthorization.create(AuthRole.VIEW.keycloakRole()).match(user)

        // ordered = false: read-only listing — don't serialize it behind every other blocking
        // task on this verticle context (ordered = true is a server-wide queue).
        context.executeBlocking(Callable {
            val databases = Files.list(location)

            val buffer = StringBuilder()

            buffer.append("{\"databases\":[")

            databases.use {
                val databasesList = it.collect(Collectors.toList())
                val databaseDirectories =
                    databasesList.filter { database -> Files.isDirectory(database) }.toList()

                // Filter databases by user's per-database or global permissions
                val accessibleDatabases = databaseDirectories.filter { database ->
                    hasGlobalView || RoleBasedAuthorization.create(
                        AuthRole.VIEW.databaseRole(database.fileName.toString())
                    ).match(user)
                }

                for ((index, database) in accessibleDatabases.withIndex()) {
                    val databaseName = database.fileName
                    val databaseType = Databases.getDatabaseType(database.toAbsolutePath()).stringType
                    buffer.append(
                        "{\"name\":\"${StringValue.escape(databaseName.toString())}\",\"type\":\"${
                            StringValue.escape(
                                databaseType
                            )
                        }\""
                    )

                    val withResources = ctx.queryParam("withResources")
                    if (withResources.isNotEmpty() && withResources[0]!!.toBoolean()) {
                        buffer.append(",")
                        emitResourcesOfDatabase(buffer, databaseName, databaseType)
                    }
                    buffer.append("}")

                    if (index != accessibleDatabases.size - 1)
                        buffer.append(",")
                }
            }

            buffer.append("]}")

            val content = buffer.toString()

            ctx.response().setStatusCode(200)
                .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                .end(content)
        }, false).coAwait()
    }

    private fun emitResourcesOfDatabase(
        buffer: StringBuilder,
        databasePath: Path,
        databaseType: String
    ) {
        val resolvedPath = if (databasePath.isAbsolute) databasePath else location.resolve(databasePath)
        
        val database: Database<*> = when (databaseType) {
            "json" -> Databases.openJsonDatabase(resolvedPath)
            "xml" -> Databases.openXmlDatabase(resolvedPath)
            else -> throw IllegalArgumentException("Unsupported database type: $databaseType")
        }

        database.use {
            buffer.append("\"resources\":[")
            emitCommaSeparatedResourceString(it, buffer)
            buffer.append("]")
        }
    }

    private fun emitCommaSeparatedResourceString(
        database: Database<*>,
        buffer: StringBuilder
    ) {
        val resources = database.listResources()

        for ((index, resource) in resources.withIndex()) {
            buffer.append("\"${resource.fileName}\"")
            if (index != resources.size - 1)
                buffer.append(",")
        }
    }
}