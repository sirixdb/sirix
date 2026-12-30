package io.sirix.rest.crud

import io.sirix.rest.crud.json.JsonHead
import io.sirix.rest.crud.xml.XmlHead
import io.vertx.ext.web.RoutingContext
import java.nio.file.Path

/** `HEAD /{database}/{resource}`: chooses the format as GET does (REST-203) and answers in it. */
class HeadHandler(private val location: Path) {
    suspend fun handle(ctx: RoutingContext) {
        val databaseName = ctx.pathParam("database")!!
        PathValidation.validatePathParam(databaseName, "database")
        if (isReadAsXml(ctx, location.resolve(databaseName))) {
            XmlHead(location).handle(ctx)
        } else {
            JsonHead(location).handle(ctx)
        }
    }
}
