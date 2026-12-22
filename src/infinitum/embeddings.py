from __future__ import annotations

import logging
import time

import httpx
import numpy as np

from .config import EmbeddingConfig

log = logging.getLogger(__name__)


class EmbeddingClient:
    def __init__(self, config: EmbeddingConfig):
        self.config = config
        self.client = httpx.AsyncClient(timeout=config.timeout_seconds)

    async def close(self) -> None:
        await self.client.aclose()

    async def embed(self, text: str) -> np.ndarray | None:
        if not self.config.enabled or not text.strip():
            return None
        # ponytail: measured ceiling ~50ms embeds at the default cap; upgrade path
        # is a per-path cap if tail tokens ever prove to matter.
        if self.config.max_input_chars and len(text) > self.config.max_input_chars:
            text = text[: self.config.max_input_chars]
        url = self.config.base_url.rstrip("/") + "/embeddings"
        headers = {"Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        try:
            started = time.monotonic()
            response = await self.client.post(
                url,
                headers=headers,
                json={"model": self.config.model, "input": text},
            )
            response.raise_for_status()
            data = response.json()
            vector = data["data"][0]["embedding"]
            return np.asarray(vector, dtype=np.float32)
        except Exception as exc:  # graceful degradation is intentional here
            # Empty-message timeouts (httpx serializes anyio-raised timeouts to "")
            # make class name + duration the only version-independent discriminator.
            elapsed = time.monotonic() - started
            log.warning(
                "embedding request failed after %.1fs (%s): %s",
                elapsed,
                type(exc).__name__,
                exc,
            )
            return None
