---
kind: row
---
| The normative REST schema disagreed with the server and named a version two pre-releases old, and no test noticed. | Validate the responses the existing suites already receive against the schema, and let the build write the version into it. A schema only people compare with the code drifts. | [REST schema drift](postmortems/rest-openapi-contract.md), `OpenApiResponses`, `OpenApiContractTest` |
