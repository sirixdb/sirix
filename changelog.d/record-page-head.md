---
section: Fixed
---
- **A record page in the wrong place is refused.** A reader compares the key and the index type of the page
  it finds with the ones it looks for, and refuses flags it does not know and a header that contradicts itself.
  Before, an intact page of another place answered as if it were the right one, without a message (FMT-245).
