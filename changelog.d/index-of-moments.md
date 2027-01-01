---
section: Fixed
---
- **Indexes over dates, times and parts of dates.** A search of a whole `xs:date` or `xs:time` index, or of several of
  its paths, compared dates and times without the shift of their timezone and gave wrong nodes. An equality search of an
  `xs:gYear`, `xs:gYearMonth`, `xs:gMonth`, `xs:gMonthDay` or `xs:gDay` index finds `2020Z` for `2020`, too: a value
  without a timezone is one in UTC. Stored keys do not change.
