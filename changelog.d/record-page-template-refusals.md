---
section: Fixed
---
- **A record page with a wrong template is refused.** A record that named a template its page does not have was decoded with what an
  earlier page had left behind under that number, and a wrong number of fields, offsets out of order or the bit of a left out hash on a
  kind without one were not noticed (FMT-253). Decoding a record page with all its checks takes fewer instructions than before the checks.
