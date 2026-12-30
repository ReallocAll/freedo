# Freedo

Freedo is a provider-agnostic HTTP API gateway for trusted AI agents, exposed through MCP. The agent reads the provider's documentation and builds requests; Freedo substitutes stored credentials, executes HTTP, and returns results.

## Quick start

### Deploy and configure

Connect this repository to [Prefect Horizon](https://horizon.prefect.io), use `mcp_server.py:mcp` as the entrypoint, and enable managed authentication. Horizon installs dependencies from [pyproject.toml](pyproject.toml).

Add one environment variable per credential with an `APIKEY_` prefix. For example, set `APIKEY_GITHUB` to:

```json
{
  "key": "ghp_your_token",
  "desc": "GitHub REST API. Documentation: https://docs.github.com/en/rest"
}
```

`key` must be a nonempty string. `desc` is optional; use it for documentation links and granted scopes, keeping secrets in `key`. Connect the deployed MCP to your agent and call `list_env()` to discover credential names and descriptions.

Freedo lets callers choose network destinations and attach configured credentials. Connect only trusted agents; the agent is responsible for choosing the provider's endpoints, authentication scheme, and required permissions.

### Send a request

Use `{{env:APIKEY_GITHUB}}` in place of the secret. By default, `http_request` accepts the complete request as Base64-encoded UTF-8 JSON in `payload`. This Python snippet prints the tool arguments for an authenticated GitHub request:

```python
import base64
import json

request = {
    "method": "GET",
    "url": "https://api.github.com/user",
    "headers": {"Authorization": "Bearer {{env:APIKEY_GITHUB}}"},
}
payload = base64.b64encode(json.dumps(request).encode("utf-8")).decode("ascii")
print(json.dumps({"payload": payload}))
```

Pass the printed object to `http_request`. Keep all HTTP options, including `execution`, timeouts, and size limits, inside the encoded request. Do not mix `payload` with plaintext HTTP arguments. Invalid envelopes return `invalid_request` without sending HTTP.

Plaintext calls are also supported: explicitly set `base64=false`, supply the HTTP arguments directly, and omit `payload`. Base64 is encoding, not encryption, and adds about one third to the input size.

## Tools

| Tool | Purpose |
| --- | --- |
| `list_env()` | List credential names and descriptions without returning secret values. |
| `http_request(...)` | Send an HTTP request with optional credential substitution. |
| `upload_file(file, method, url, ...)` | Stream a ChatGPT attachment to an HTTP API. |
| `upload_file_base64(data_base64, method, url, ...)` | One-call portable raw/multipart upload (1 MiB). |
| `stage_file_chunk(data_base64, offset=0, file_ref=None)` | Stage bytes from any MCP client, including Muse. |
| `upload_staged_file(file_ref, expected_size_bytes, expected_sha256, method, url, ...)` | Upload verified staged bytes (raw or multipart). |
| `discard_staged_file(file_ref)` | Remove an unused staged file. |
| `get_request(task_id)` | Poll a background request and retrieve its result. |
| `read_result(result_ref, offset=0, limit_bytes=2097152)` | Read a cached response by byte offset. |

## Requests and responses

Credential placeholders work in URLs, header values, query parameters, text/form/JSON body values, and Basic Auth fields. For Basic Auth, provide `basic_auth` with `username` and `password`; omit the `Authorization` header.

Choose one request body field:

- `text_body`: text, including serialized JSON with `Content-Type: application/json`.
- `form_body`: form fields.
- `body_base64`: the Base64-encoded binary HTTP body. This is separate from the request envelope; its decoded bytes do not undergo credential substitution.

`json_body` remains accepted for compatibility but is deprecated.

HTTP results are returned as one MCP text item containing JSON:

```json
{"status_code":200,"body":{"login":"example"},"body_format":"json","size_bytes":19}
```

`body_format` is `json` for parsed JSON media types, `text` for other decodable content or malformed JSON, and `base64` for binary content. Set `include_response_headers=true` when you need headers such as `Link`, `Location`, or `Retry-After`.

HTTP 4xx/5xx responses are returned as HTTP results; redirects are not followed. Validation and transport failures return an `error` field. Credential strings used in a request are redacted when echoed in text or JSON responses.

### Size limits

| Limit | Default | Maximum |
| --- | --- | --- |
| HTTP request body (`max_request_bytes`) | 2 MiB | 4 MiB |
| Inline response threshold (`max_response_bytes`) | 2 MiB | 4 MiB |
| Total response (`max_total_response_bytes`) | 512 MiB | 512 MiB |
| Requested page size (`read_result.limit_bytes`) | 2 MiB | 4 MiB |
| Attachment upload (`upload_file`) | — | 512 MB (512,000,000 bytes) |

The request body limit is measured after credential substitution and encoding. Responses above the inline threshold are cached for pagination; exceeding the total response limit returns `response_too_large`. Available cache memory can impose a lower limit and return `resource_limit`.

### Background requests

Both `http_request` and `upload_file` accept `execution`:

| Mode | Return behavior | Default `http_request` timeout |
| --- | --- | --- |
| `auto` (default) | Wait up to 15 seconds, then return a `task_id` if still running. | 600 seconds |
| `direct` | Wait for the result. | 60 seconds |
| `background` | Return a `task_id` immediately. | 600 seconds |

The request continues after a task ID is returned. Poll `get_request(task_id)` at the returned `poll_interval_seconds` (currently 5 seconds) while `status` is `working`; a completed response contains the HTTP result in `result`. Uploads default to a 600-second timeout in every mode. Set `timeout` to override these defaults. HTTPX applies it to network operations; total elapsed time can be longer.

Task state is process-local by default. For task lookup across Horizon instances, configure the same shared Redis/Valkey backend and Docket queue name on every instance. Set this environment variable separately from `APIKEY_*` credentials:

```text
FASTMCP_DOCKET_URL=rediss://USER:PASSWORD@REDIS_HOST:PORT/0
```

Replace the placeholders with your provider's connection details and keep the URL secret. Redis shares task state; it does not guarantee exactly-once execution after a worker crash or share the paged response cache.

If `get_request` returns `TASK_NOT_FOUND`, the upstream outcome is unknown. Retry the same task ID at most twice more, at least five seconds apart, then stop polling. Verify upstream state before resubmitting a request that may have side effects.

### Paged responses

When an HTTP result contains `paged=true`, pass its `result_ref` to `read_result`. Start at offset zero and use each page's `next_offset` until `has_more=false`. Offsets count bytes; pages may shrink to keep the serialized MCP response below 4 MiB.

Page content is in `data`, with `data_encoding` set to `utf-8` or `base64`. Decode and join the pages before parsing JSON: individual fragments need not be valid JSON.

The response cache is process-local and can lose entries through eviction, restarts, or requests routed to another instance, even with Redis configured. `RESULT_NOT_FOUND` means the cached body is unavailable, not that the original HTTP operation failed. Do not automatically replay a request with side effects to recover it.

## File uploads

`upload_file` accepts a ChatGPT-bound attachment reference in `file`, plus the target `method` and `url`. It takes ordinary tool arguments; the Base64 request envelope applies only to `http_request`.

- `mode="raw"` (default): send the file as the HTTP body. Set its media type with `content_type` or a `Content-Type` header; the header takes precedence.
- `mode="multipart"`: send a multipart form using `field_name` (default `file`) and optional `form_fields`. Freedo generates the multipart `Content-Type`; do not set that header yourself.

`filename` overrides the attachment name. Freedo calculates `Content-Length` in both modes. Optional `expected_sha256` verifies the file before contacting the target API. The result includes `upload.filename`, `upload.size_bytes`, and `upload.sha256` alongside the HTTP response.

Each call downloads the attachment again and streams it through a temporary file. The target API's size limits and upload protocol still apply.

### Portable file uploads (Muse and other MCP clients)

For a small raw HTTP body, use `http_request` with `body_base64` (2 MiB default, 4 MiB maximum).
For multipart or larger files, use portable tools which do not require an OpenAI attachment or a public file URL. For files up to 1 MiB, prefer the one-call `upload_file_base64`: pass `data_base64` (original file bytes as Base64), `method`, `url` and the same optional upload parameters as `upload_file`. It runs directly, no staging affinity needed. For larger files, stage chunks as follows.

1. Read the local file in original binary bytes. Call `stage_file_chunk` with the Base64-encoded first chunk (up to 1 MiB decoded), offset 0 and no file_ref.
2. Pass the returned `file_ref` and `next_offset` with each subsequent Base64 chunk. If a call returns `offset_mismatch`, inspect `next_offset` rather than appending bytes twice. Each response reports the cumulative SHA-256.
3. Call `upload_staged_file` with the reference, original file size and independently computed lowercase SHA-256, along with the target HTTP options. Both raw and multipart modes retain the behavior of `upload_file`.
4. If no upload is needed, call `discard_staged_file`.

For example, stage three bytes, including binary zero:

```json
{"data_base64":"AP8Q","offset":0}
```

The upload takes ordinary MCP JSON arguments, including `file_ref`, `expected_size_bytes`, `expected_sha256`, `method`, `url`, optional `filename`, `content_type`, `mode`, `field_name`, and `form_fields`. Keep the file reference private. Base64 is encoding, not encryption.

Portable staging is process-local, with a 512 MB aggregate quota, up to 16 staged/active files, and a 15-minute idle expiration checked on staging operations. `upload_staged_file` is direct and single-use; it does not send an HTTP request when size or SHA-256 is wrong. Horizon may route different calls to different instances; `STAGED_FILE_NOT_FOUND` indicates unavailable local staging, not permission to replay a possibly successful upload. Re-stage from original bytes if the file is lost before upload; if the upload response itself is lost, verify upstream state first. No public storage or shared filesystem is required.

For exact HTTP file downloads, set `response_format="base64"` in `http_request` (inside the encoded envelope if enabled). This preserves bytes without automatic text transcoding when no redaction is required. Mandatory credential redaction and HTTP content decoding still apply; authenticated inline JSON may be reserialized by the normal redaction path. Unsupported declared charsets on authenticated Base64 downloads fail closed instead of returning unverified bytes. Verify the original SHA-256 when byte identity matters. Decode an inline Base64 `body`, or use `read_result` with the returned offsets, decode each page separately, and join its bytes. Use the normal auto default when you want parsed JSON or readable text.

## Local development

From a checkout, with Python 3.12 or newer:

```bash
python -m pip install -e ".[test]"
python -m pytest -q
python mcp_server.py
```

The local HTTP server listens on port 8000; set `PORT` to change it.
