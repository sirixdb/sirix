---
section: Changed
---
- **Projection columns of integers and timestamps take less space where their values share a divisor
  or are few.** A row group's integers are stored as multiples of a common divisor or as positions in
  a sorted dictionary where that saves a tenth of the segment, and as before otherwise (FMT-231).
  Timestamps on whole days shrink from 17.2 to 7.2 MB in the bitemporal test store; timestamps with
  real seconds stay as large as they were. Filters compare the stored codes directly. Stores written
  before this change have to be loaded again.
