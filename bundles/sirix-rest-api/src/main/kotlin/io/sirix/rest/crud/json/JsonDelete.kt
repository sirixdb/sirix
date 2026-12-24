package io.sirix.rest.crud.json

import io.sirix.access.Databases
import io.sirix.api.Database
import io.sirix.rest.crud.AbstractDeleteHandler
import java.nio.file.Path

class JsonDelete(location: Path) : AbstractDeleteHandler(location) {

    override fun database(dbFile: Path, sirixDBUser: io.sirix.access.User): Database<*> {
        return Databases.openJsonDatabase(dbFile, sirixDBUser)
    }
}
