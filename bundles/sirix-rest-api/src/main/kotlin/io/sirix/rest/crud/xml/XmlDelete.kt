package io.sirix.rest.crud.xml

import io.vertx.ext.auth.User
import io.vertx.ext.auth.authorization.AuthorizationProvider
import io.vertx.ext.web.RoutingContext
import io.brackit.query.jdm.StructuredItemStore
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.rest.crud.AbstractDeleteHandler
import io.sirix.query.node.BasicXmlDBStore
import java.nio.file.Path

class XmlDelete(location: Path, private val authz: AuthorizationProvider) : AbstractDeleteHandler(location) {

    override fun createStore(ctx: RoutingContext): StructuredItemStore {
        return XmlSessionDBStore(
            ctx, BasicXmlDBStore.newBuilder().build(), ctx.get<User>("user")!!, authz, resultWindow = false
        )
    }

    override fun database(dbFile: Path, sirixDBUser: io.sirix.access.User): Database<*> {
        return Databases.openXmlDatabase(dbFile, sirixDBUser)
    }

    override fun getDatabaseType(): DatabaseType = DatabaseType.XML
}