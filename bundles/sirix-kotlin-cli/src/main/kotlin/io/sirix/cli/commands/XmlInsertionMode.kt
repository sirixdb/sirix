package io.sirix.cli.commands

import io.sirix.api.xml.XmlNodeTrx
import java.util.Locale
import javax.xml.stream.XMLEventReader

enum class XmlInsertionMode {
    AS_FIRST_CHILD {
        override fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsFirstChild(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    AS_RIGHT_SIBLING {
        override fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsRightSibling(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    AS_LEFT_SIBLING {
        override fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.insertSubtreeAsLeftSibling(xmlReader, XmlNodeTrx.Commit.No)
        }
    },
    REPLACE {
        override fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader) {
            wtx.replaceNode(xmlReader)
        }
    };

    /** Stages the change at the cursor and commits nothing: the caller publishes every mode alike. */
    abstract fun insert(wtx: XmlNodeTrx, xmlReader: XMLEventReader)

    companion object {
        fun getInsertionModeByName(name: String) = valueOf(name.replace('-', '_').uppercase(Locale.getDefault()))
    }
}
