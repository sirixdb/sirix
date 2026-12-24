package io.sirix.rest.crud.xml

import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.rest.crud.AbstractDeleteHandler
import java.nio.file.Path

class XmlDelete(location: Path) : AbstractDeleteHandler(location) {

    override fun database(dbFile: Path, sirixDBUser: io.sirix.access.User): Database<*> {
        return Databases.openXmlDatabase(dbFile, sirixDBUser)
    }
}
