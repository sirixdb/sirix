---
section: Fixed
---
- **`GET /user/authorize` answers 400 when the server does not use the authorization-code flow.** The
  request used to hang. The error names the setting, `oAuthFlowType=AUTH_CODE`.
