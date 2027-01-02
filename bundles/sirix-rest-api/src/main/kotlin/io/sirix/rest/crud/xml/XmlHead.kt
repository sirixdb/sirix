package io.sirix.rest.crud.xml

import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.api.xml.XmlResourceSession
import io.sirix.rest.crud.AbstractHeadHandler
import io.vertx.ext.web.RoutingContext
import java.nio.file.Path

class XmlHead(location: Path) : AbstractHeadHandler<XmlResourceSession>(location) {
    override val contentType = "application/xml"

    override val format = DatabaseType.XML

    override fun openDatabase(dbFile: Path): Database<XmlResourceSession> = Databases.openXmlDatabase(dbFile)

    override fun requireServableBody(ctx: RoutingContext, manager: XmlResourceSession, revisions: IntArray, nodeId: Long?) {
        maxLevelOf(ctx)
    }
}
