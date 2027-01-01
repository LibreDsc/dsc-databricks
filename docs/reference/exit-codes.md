---
icon: lucide/list-ordered
---

# Exit codes

The `dsc-databricks` binary reports the outcome of every operation through
its exit code. The DSC engine surfaces non-zero exit codes as resource
errors.

## Codes

| Code | Name              | Meaning                                                                        |
|------|-------------------|--------------------------------------------------------------------------------|
| 0    | Success           | The operation completed successfully.                                          |
| 1    | Error             | A general error occurred.                                                      |
| 2    | Resource error    | The resource raised an error, for example a failed Databricks API call.        |
| 3    | JSON error        | Input or output could not be serialized as JSON.                               |
| 4    | Invalid input     | Required fields were missing or invalid. The message lists the missing fields. |
| 5    | Schema validation | The input failed schema validation.                                            |
| 6    | Not found         | The resource was not found where the operation required it to exist.           |

Failures of the Databricks API have their own codes, so the cause is visible
without reading the message:

| Code | Name              | Meaning                                                                        |
|------|-------------------|--------------------------------------------------------------------------------|
| 10   | Authentication    | Authentication failed (HTTP 401) or no credentials are configured.             |
| 11   | Permission denied | The API denied permission for the request (HTTP 403).                          |
| 12   | Conflict          | The object already exists or is in a conflicting state (HTTP 409).             |
| 13   | Invalid request   | The API rejected the request as invalid (any other HTTP 4xx).                  |
| 14   | Rate limited      | The API rate limit was reached (HTTP 429).                                     |
| 15   | Server error      | The API is unavailable or returned a server error (HTTP 5xx).                  |
| 16   | API not found     | The API did not find an object the request depends on (HTTP 404).              |

Every manifest advertises these codes with their descriptions. The DSC engine
prints the description next to the failure. When the input of an operation
carries a secret, recent engine versions hide the messages the resource
writes, and the exit code description is the only detail they show.

## Missing instances and failed lookups

A `get` for a missing instance is not an error: it returns exit code 0 with
`_exist: false` in the state. That answer is only given when the Databricks
API says the object does not exist. When the lookup itself fails, for example
because no credentials are configured, the token is not allowed to read the
object, or the API is unavailable, the operation fails with one of the codes
above instead of reporting the instance as missing.

## See also

- [Command line][01]
- [Resources][02]

<!-- Link references -->
[01]: cli.md
[02]: index.md
