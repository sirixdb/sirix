---
section: Added
---
- **A pull-request check refuses private text in added content.** `Private text gate` reads only
  what a pull request adds - the lines added against the merge base, the paths it creates, and its
  own title and body - and refuses absolute user directory paths, new files under a top-level
  `data/` directory and terms of `.github/private-text-terms.txt`, matched case-folded with every
  non-alphanumeric character dropped, whitespace included. It fails closed on input it cannot scan, prints the surface
  it saw, and allows a reviewed false positive only as an exact path and token pair. Rules PTG-101
  to PTG-109: [Verification](docs/VERIFICATION.md#private-text-gate).
