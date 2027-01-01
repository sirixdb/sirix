---
section: Fixed
---
- **The parts of a divided mutation analysis are sized by what their lines cost.** A line of a source that nearly every test covers counts as several lines, so its parts hold fewer; six of 43 parts of a large pull request held up to 400 such lines and ran out of their 80 minutes. A lane has at most 128 parts.
