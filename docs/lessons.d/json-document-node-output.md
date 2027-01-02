---
kind: row
---
| A JSON document node was printable where one serializer had a case for it, and an error in the other serializers and inside constructed values. | When a kind of item gets its own case in one serializer, test it in every serializer, alone and nested in constructed values. Comparing with the output of an equal value needs no expected text. | [JSON document node](postmortems/2027-01-json-document-node-output.md), `JsonDocumentNodeOutputTest` |
