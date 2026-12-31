# API reference

Two endpoints and one error format. Back to the [README](../README.md).

### `POST /payouts`

| | |
| --- | --- |
| Body | `{"amount": <decimal>, "currency": "<ISO 4217>"}` |
| `Idempotency-Key` header | Optional, up to 128 characters. Makes the call safe to retry, **with the same body** |
| `X-Correlation-Id` header | Optional. Reused if it matches `[A-Za-z0-9_-]{1,64}`, replaced otherwise |
| `201 Created` | A new payout was accepted |
| `200 OK` | This idempotency key had already created a payout. Nothing new happened |
| `400 Bad Request` | Validation or parse failure |
| `422 Unprocessable Entity` | This idempotency key was already used for a *different* request |

`amount` must be greater than zero with at most 15 integer digits and 4 decimal
places, matching the `numeric(19,4)` column. `currency` must be an upper case
code the JDK recognises, so `XYZ` and `brl` are both rejected.

**What an `Idempotency-Key` promises, and what happens when a caller breaks
it.** The key says "this is the same request again". The row stores a SHA-256 of
the canonical request behind it, the amount at scale 4 and the currency, and a
replay is compared against it:

- same key, same request: `200 OK` with the original payout, nothing created,
  no second event. `250.00` and `250` are the same request; the amount is
  normalised before it is hashed.
- same key, different amount or currency: `422` with type
  `urn:payout:error:idempotency-mismatch`. Not `409`, because a retry can never
  fix it: the same key with the same new body fails identically forever.
  Changing one of the two is the only way out.
- neither the key nor the existing payout's id is echoed back. The caller knows
  its own key, and the id belongs to the earlier request.

Rows written before the fingerprint column existed have none, and unknown is not
the same as different: those replay as they always did.

### `GET /payouts/{id}`

`200 OK` with the payout, or `404 Not Found`.

### Errors

Every failure is `application/problem+json` per RFC 7807, with two extension
members on all of them: `correlationId` and `timestamp`.

```json
{
  "type": "urn:payout:error:validation-failed",
  "title": "Validation failed",
  "status": 400,
  "detail": "The request body failed validation. See the errors field.",
  "instance": "/payouts",
  "correlationId": "demo-trace-1",
  "timestamp": "2026-07-27T10:15:30Z",
  "errors": [
    { "field": "currency", "message": "must be a valid ISO 4217 currency code, upper case" }
  ]
}
```

| `type` | Status | Meaning |
| --- | --- | --- |
| `urn:payout:error:validation-failed` | 400 | A field or parameter failed validation. See `errors` |
| `urn:payout:error:malformed-request` | 400 | Body is missing, not JSON, or a value would not bind |
| `urn:payout:error:payout-not-found` | 404 | No payout with that id |
| `urn:payout:error:conflict` | 409 | The request collided with existing state |
| `urn:payout:error:idempotency-mismatch` | 422 | The `Idempotency-Key` was already used for a different request |
| `urn:payout:error:internal-error` | 500 | A bug. Details are logged against the correlation id, never returned |

The `type` URI is the stable contract. `title` and `detail` are for humans and
may be reworded.

