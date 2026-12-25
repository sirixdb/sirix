---
kind: row
---
| A record page carries its key, revision and index type, but no reader compared them with what it was looking for, and unknown flag bits were passed over. An intact page in the wrong place gave wrong records. | A page that names itself is compared with the request, and a bit without a meaning is refused by every reader of the page. Test with a valid page in the wrong place, not only with damaged bytes. | [A record page of another place](postmortems/record-page-of-another-place.md), `RecordPageHeadConformanceTest` |
