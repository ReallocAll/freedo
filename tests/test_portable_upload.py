"""Portable MCP staged uploads, including the actual tool entrypoint."""

import base64
import hashlib
import json

import httpx
import pytest
from fastmcp import Client

import server
from staged_upload import MAX_CHUNK_BYTES, StageError, StageStore


def encoded(data):
    return base64.b64encode(data).decode("ascii")


def append(store, data, ref=None, offset=0):
    return store.append(encoded(data), ref, offset)


def test_staging_bounds_integrity_and_single_use():
    store = StageStore(byte_limit=8, max_files=2)
    first = append(store, b"abc")
    ref = first["file_ref"]
    assert first["next_offset"] == 3
    with pytest.raises(StageError, match="offset_mismatch"):
        append(store, b"def", ref, 0)
    final = append(store, b"def", ref, 3)
    assert final["sha256"] == hashlib.sha256(b"abcdef").hexdigest()
    with pytest.raises(StageError, match="invalid_base64"):
        store.append("@@@", ref, 6)
    with pytest.raises(StageError, match="chunk_too_large"):
        append(store, b"x" * (MAX_CHUNK_BYTES + 1), ref, 6)
    with pytest.raises(StageError, match="resource_limit"):
        append(store, b"xxx", ref, 6)
    with pytest.raises(StageError, match="CONTENT_MISMATCH"):
        with store.consume(ref, 6, "0" * 64):
            pytest.fail("invalid file accepted")
    with store.consume(ref, 6, final["sha256"]) as item:
        assert item.stream.read() == b"abcdef"
        assert not store.discard(ref)
        with pytest.raises(StageError, match="resource_limit"):
            append(store, b"xxx")
    with pytest.raises(StageError, match="STAGED_FILE_NOT_FOUND"):
        append(store, b"", ref, 6)
    empty = append(store, b"")["file_ref"]
    assert store.discard(empty)
    assert not store.discard(empty)


def test_stage_expiry_and_entry_quota(monkeypatch):
    import staged_upload
    now = 100
    monkeypatch.setattr(staged_upload.time, "monotonic", lambda: now)
    store = StageStore(byte_limit=8, max_files=1, idle_seconds=10)
    ref = append(store, b"123")["file_ref"]
    with pytest.raises(StageError, match="resource_limit"):
        append(store, b"")
    now += 11
    with pytest.raises(StageError, match="STAGED_FILE_NOT_FOUND"):
        append(store, b"", ref, 3)
    new = append(store, b"12345678")["file_ref"]
    assert store.discard(new)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["raw", "multipart"])
async def test_portable_mcp_roundtrip(monkeypatch, mode):
    original = b"\x00\xff\x10portable\r\n" * 250
    seen = []
    monkeypatch.setattr(server, "STAGED_FILES", StageStore())
    monkeypatch.setenv("APIKEY_SAMPLE", '{"key":"portable-secret"}')

    async def handler(request):
        seen.append(request.url.host)
        body = await request.aread()
        assert request.headers["authorization"] == "Bearer portable-secret"
        assert int(request.headers["content-length"]) == len(body)
        if mode == "raw":
            assert body == original
        else:
            assert b'name="archive"; filename="example.bin"' in body
            assert original in body
            assert b'name="label"' in body and b"sample" in body
        return httpx.Response(201, json={"message": "portable-secret"})

    execute = server._execute_upload

    async def mock_execute(*args, **kwargs):
        return await execute(*args, **kwargs, transport=httpx.MockTransport(handler))

    monkeypatch.setattr(server, "_execute_upload", mock_execute)
    async with server.mcp._lifespan_manager(), Client(server.mcp) as client:
        definitions = {t.name: t for t in await client.list_tools()}
        for name in ("upload_file_base64", "stage_file_chunk", "upload_staged_file", "discard_staged_file"):
            definition = definitions[name].model_dump(by_alias=True)
            assert "openai/fileParams" not in (definition.get("_meta") or {})
        async def call(name, args):
            result = await client.call_tool(name, args)
            assert not result.is_error
            return json.loads(result.content[0].text)

        first = await call("stage_file_chunk", {"data_base64": encoded(original[:17])})
        ref = first["file_ref"]
        last = await call("stage_file_chunk", {
            "file_ref": ref, "offset": first["next_offset"],
            "data_base64": encoded(original[17:]),
        })
        args = {
            "file_ref": ref, "expected_size_bytes": len(original),
            "expected_sha256": hashlib.sha256(original).hexdigest(),
            "method": "PUT", "url": "https://upload.test/file",
            "mode": mode, "filename": "example.bin", "field_name": "archive",
            "form_fields": {"label": "sample"},
            "headers": {"Authorization": "Bearer {{env:APIKEY_SAMPLE}}"},
        }
        assert last["sha256"] == args["expected_sha256"]
        wrong = await call("upload_staged_file", {**args, "expected_size_bytes": 1})
        assert wrong["error"] == "CONTENT_MISMATCH"
        assert seen == []
        result = await call("upload_staged_file", args)
        assert result["status_code"] == 201
        assert result["upload"]["sha256"] == args["expected_sha256"]
        assert result["body"]["message"] == "[REDACTED]"
        assert seen == ["upload.test"]
        result = await call("upload_staged_file", args)
        assert result["error"] == "STAGED_FILE_NOT_FOUND"
        assert seen == ["upload.test"]
        assert not (await call("discard_staged_file", {"file_ref": ref}))["discarded"]
        direct_args = {k: v for k, v in args.items() if k not in ("file_ref", "expected_size_bytes")}
        direct = await call("upload_file_base64", {
            **direct_args, "data_base64": encoded(original),
        })
        assert direct["status_code"] == 201
        assert direct["upload"]["sha256"] == args["expected_sha256"]
        assert seen == ["upload.test", "upload.test"]
        mismatch = await call("upload_file_base64", {
            **direct_args, "data_base64": encoded(original),
            "expected_sha256": "0" * 64,
        })
        assert mismatch["error"] == "CONTENT_MISMATCH"
        assert seen == ["upload.test", "upload.test"]
