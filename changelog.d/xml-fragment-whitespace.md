---
section: Fixed
---
- **An inserted XML fragment keeps its white space and its order.** A reader that holds only white
  space, or white space before its first element, stored nothing for it inside an element, and
  `replaceNode` removed the node and put nothing in its place (JAPI-318). Content that starts with a
  text and goes on with other nodes stood in the wrong order in front of a text; it now stands as it
  was given (JAPI-315). Only such an insertion, with a text behind the place, holds back automatic
  commits until it is complete. The calls of `XmlDBNode` that take a parser keep the white space at
  the ends of a text, too.
