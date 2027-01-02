package io.sirix.rest.crud.json

import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.json.JsonResourceSession
import io.sirix.rest.crud.AbstractHeadHandler
import io.vertx.ext.web.RoutingContext
import java.nio.file.Path

class JsonHead(location: Path) : AbstractHeadHandler<JsonResourceSession>(location) {
    override val contentType = "application/json"

    override val format = DatabaseType.JSON

    override fun openDatabase(dbFile: Path): Database<JsonResourceSession> = Databases.openJsonDatabase(dbFile)

    override fun requireServableBody(ctx: RoutingContext, manager: JsonResourceSession, revisions: IntArray, nodeId: Long?) {
        JsonReadShape.of(ctx).requireCursorInSubtree(manager, revisions, nodeId)
    }
}
