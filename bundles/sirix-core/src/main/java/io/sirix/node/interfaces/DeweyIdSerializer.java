package io.sirix.node.interfaces;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;

public interface DeweyIdSerializer extends RecordSerializer {
  byte[] deserializeDeweyID(BytesIn<?> source, byte[] previousDeweyID, ResourceConfiguration resourceConfig);

  void serializeDeweyID(BytesOut<?> sink, byte[] deweyID, byte[] nextDeweyID, ResourceConfiguration resourceConfig);
}
