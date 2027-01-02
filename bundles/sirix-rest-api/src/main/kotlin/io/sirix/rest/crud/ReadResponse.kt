package io.sirix.rest.crud

import io.netty.handler.codec.http.HttpResponseStatus
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.trx.node.InternalResourceSession
import io.sirix.api.Database
import io.sirix.api.ResourceSession
import io.sirix.exception.SirixRuntimeException
import io.sirix.exception.SirixUsageException
import io.vertx.core.http.HttpHeaders
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import io.vertx.kotlin.coroutines.coAwait
import java.nio.file.Path
import java.util.concurrent.Callable

/*
 * The parts of the answer to a read of a resource that GET and HEAD share (REST-203): the format, the
 * addressed database, resource and revisions, and the headers of a 200. A rule is added here or for
 * neither method.
 */

/**
 * REST-203: a resource has one format, so a read is served in it unless `Accept` names only the other
 * one, which openDatabaseOrRefuse then answers 406. The header alone cannot choose: the full wildcard, which `fetch` sends by default, says
 * nothing about the format. The stored type is read only when the header leaves the format open.
 */
internal suspend fun isReadAsXml(ctx: RoutingContext, databasePath: Path): Boolean {
    val acceptHeader = ctx.request().getHeader(HttpHeaders.ACCEPT).orEmpty()
    val namesXml = acceptHeader.contains("application/xml")
    val namesJson = acceptHeader.contains("application/json")
    val admitsBoth = acceptHeader.contains("*/*") || acceptHeader.contains("application/*")
    if (namesXml != namesJson && !admitsBoth) {
        return namesXml
    }
    // ordered = false, as for every other blocking read. A missing database is refused by the read itself.
    return ctx.vertx().executeBlocking(Callable {
        Databases.existsDatabase(databasePath) && Databases.getDatabaseType(databasePath) == DatabaseType.XML
    }, false).coAwait()!!
}

/**
 * Opens the database a request addresses. A missing one answers 404, and one that is not stored in the
 * [requested] format [otherFormat]. Both are asked only after [open] failed, so a request that succeeds
 * does no work for the distinction.
 */
internal fun <D> openDatabaseOrRefuse(
    databasePath: Path, requested: DatabaseType, otherFormat: HttpResponseStatus, open: () -> D
): D = openDatabaseOrNotFound(databasePath) {
    try {
        open()
    } catch (e: SirixUsageException) {
        if (Databases.existsDatabase(databasePath)) {
            val stored = Databases.getDatabaseType(databasePath)
            if (stored != requested) {
                throw HttpException(
                    otherFormat.code(), "Database '${databasePath.fileName}' stores $stored resources, not $requested.", e
                )
            }
        }
        throw e
    }
}

/** Opens a database whose format the request does not decide; a missing one answers 404. */
internal fun <D> openDatabaseOrNotFound(databasePath: Path, open: () -> D): D = try {
    open()
} catch (e: SirixRuntimeException) {
    if (Databases.existsDatabase(databasePath)) {
        throw e
    }
    throw HttpException(HttpResponseStatus.NOT_FOUND.code(), "Database '${databasePath.fileName}' not found.", e)
}

/** Opens the database a request addresses in the format it is stored in; see [openDatabaseOrNotFound]. */
internal fun openStoredDatabaseOrNotFound(databasePath: Path): Database<*> = openDatabaseOrNotFound(databasePath) {
    if (Databases.getDatabaseType(databasePath) == DatabaseType.XML) {
        Databases.openXmlDatabase(databasePath)
    } else {
        Databases.openJsonDatabase(databasePath)
    }
}

/** Opens the resource a request addresses; a missing one answers 404, as in [openDatabaseOrNotFound]. */
internal fun <T : ResourceSession<*, *>> Database<T>.beginSessionOrNotFound(resource: String): T = try {
    beginResourceSession(resource)
} catch (e: SirixUsageException) {
    if (existsResource(resource)) {
        throw e
    }
    throw HttpException(HttpResponseStatus.NOT_FOUND.code(), "Resource '$resource' not found.", e)
}

/**
 * Refuses a revision whose content retention pruned, as opening it would, without opening it: the
 * session holds the index of its revisions in memory, so this reads no page. A session that another
 * one wraps does not offer that check and is asked by opening the revision.
 */
internal fun requireReadable(manager: ResourceSession<*, *>, revisions: IntArray) {
    for (revision in revisions) {
        if (manager is InternalResourceSession<*, *>) {
            manager.assertAccess(revision)
        } else {
            manager.beginNodeReadOnlyTrx(revision).close()
        }
    }
}

/**
 * Headers of a 200 that serializes [revisions]. REST-205: exactly one revision carries that
 * revision's token, whatever the resource's hash configuration; several carry none, because no
 * single revision identifies the response.
 */
internal fun putReadHeaders(
    ctx: RoutingContext, contentType: String, manager: ResourceSession<*, *>, revisions: IntArray
) {
    val response = ctx.response()
    response.setStatusCode(HttpResponseStatus.OK.code())
    response.putHeader(HttpHeaders.CONTENT_TYPE, contentType)
    if (revisions.size == 1) {
        response.putHeader(HttpHeaders.ETAG, ConditionalToken.entityTag(manager.resourceConfig, revisions[0]))
    }
}
