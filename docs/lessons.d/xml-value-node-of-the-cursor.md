---
kind: row
---
| A public method without a test was rewritten for speed, and a cast between two interfaces that do not extend each other made it fail for every node. | A method of the public interface gets a test before it is rewritten, also when nothing in the repository calls it. | [Value node of the cursor](postmortems/xml-value-node-of-the-cursor.md), `XmlNameAndValueNodeTest` |
