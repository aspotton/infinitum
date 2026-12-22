import json
import logging
import re

import httpx
import pytest

from infinitum.config import AppConfig
from infinitum.embeddings import EmbeddingClient


def _embedding_response() -> httpx.Response:
    return httpx.Response(200, json={"data": [{"embedding": [0.0, 0.0, 0.0]}]})


@pytest.mark.asyncio
async def test_embed_caps_input_to_max_input_chars():
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posted.append(json.loads(request.content)["input"])
        return _embedding_response()

    cfg = AppConfig()
    cfg.embeddings.enabled = True
    assert cfg.embeddings.max_input_chars == 4096
    client = EmbeddingClient(cfg.embeddings)
    await client.client.aclose()
    client.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        result = await client.embed("x" * (4096 + 256))
    finally:
        await client.close()
    assert result is not None
    assert posted == ["x" * 4096]


@pytest.mark.asyncio
async def test_embed_zero_cap_posts_full_text_verbatim():
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posted.append(json.loads(request.content)["input"])
        return _embedding_response()

    cfg = AppConfig()
    cfg.embeddings.enabled = True
    cfg.embeddings.max_input_chars = 0
    text = "y" * 9000
    client = EmbeddingClient(cfg.embeddings)
    await client.client.aclose()
    client.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        result = await client.embed(text)
    finally:
        await client.close()
    assert result is not None
    assert posted == [text]


@pytest.mark.asyncio
async def test_embed_whitespace_only_makes_no_request():
    # Pins guard placement: the truncation guard sits after the blank short-circuit.
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posted.append(json.loads(request.content)["input"])
        return _embedding_response()

    cfg = AppConfig()
    cfg.embeddings.enabled = True
    client = EmbeddingClient(cfg.embeddings)
    await client.client.aclose()
    client.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        result = await client.embed("   \n  ")
    finally:
        await client.close()
    assert result is None
    assert posted == []


@pytest.mark.asyncio
async def test_embed_failure_warning_names_class_and_duration(caplog):
    # Empty-message timeout: the discriminator must be the class name, not text.
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("")

    cfg = AppConfig()
    cfg.embeddings.enabled = True
    client = EmbeddingClient(cfg.embeddings)
    await client.client.aclose()
    client.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        with caplog.at_level(logging.WARNING, logger="infinitum.embeddings"):
            result = await client.embed("query text")
    finally:
        await client.close()
    assert result is None
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("embedding request failed" in m for m in warnings)
    assert any("ReadTimeout" in m for m in warnings)
    assert any(re.search(r"after \d+\.\ds ", m) for m in warnings)


@pytest.mark.asyncio
async def test_embed_disabled_makes_no_request():
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posted.append(json.loads(request.content)["input"])
        return _embedding_response()

    cfg = AppConfig()
    cfg.embeddings.enabled = False
    client = EmbeddingClient(cfg.embeddings)
    await client.client.aclose()
    client.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        result = await client.embed("some real content")
    finally:
        await client.close()
    assert result is None
    assert posted == []
