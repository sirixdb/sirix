package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.access.trx.node.InternalNodeTrx;

public interface InternalXmlNodeTrx extends InternalNodeTrx<XmlNodeTrx>, XmlNodeTrx {

  /** Replace the current attribute using a name and value captured by an XDM caller. */
  XmlNodeTrx replaceAttribute(QNm name, String value);
}
