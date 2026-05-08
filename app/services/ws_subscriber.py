"""
Gate.io Futures WebSocket subscriber.

Connects to wss://fx-ws.gateio.ws/v4/ws/usdt and subscribes to
futures.candlesticks channel for 1m interval, sharded across multiple
connections to stay under per-connection subscription soft limits.

Higher timeframes (3m/5m/.../1h) are derived from 1m by the scanner,
so we only need to subscribe to 1m here.
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Awaitable, Callable, List, Optional

import websockets

# Callback signatures
OnCandleHandler = Callable[[str, dict], Awaitable[None]]
OnReconnectHandler = Callable[[List[str]], Awaitable[None]]


class GateFuturesWsShard:
    """One persistent WS connection handling a slice of symbols."""

    def __init__(
        self,
        shard_id: int,
        url: str,
        symbols: List[str],
        on_candle: OnCandleHandler,
        on_reconnect: OnReconnectHandler,
        subscribe_chunk_delay_ms: int = 0,
    ):
        self.shard_id = shard_id
        self.url = url
        self.symbols = list(symbols)
        self.on_candle = on_candle
        self.on_reconnect = on_reconnect
        self.subscribe_chunk_delay_ms = max(0, int(subscribe_chunk_delay_ms))

        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()
        self.connected: bool = False
        self.last_msg_at: float = 0.0
        self.connect_count: int = 0
        self.last_error: str = ""

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass

    async def _run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                    max_size=2**22,
                ) as ws:
                    self.connected = True
                    self.connect_count += 1
                    backoff = 1.0
                    await self._subscribe_all(ws)
                    # Fire reconnect callback for gap-fill
                    try:
                        await self.on_reconnect(self.symbols)
                    except Exception as e:
                        self.last_error = f"on_reconnect: {type(e).__name__}: {e}"
                    await self._reader_loop(ws)
            except asyncio.CancelledError:
                return
            except Exception as e:
                self.last_error = f"{type(e).__name__}: {e}"
            finally:
                self.connected = False

            if self._stop.is_set():
                return
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 30.0)

    async def _subscribe_all(self, ws) -> None:
        for i, sym in enumerate(self.symbols):
            msg = {
                "time": int(time.time()),
                "channel": "futures.candlesticks",
                "event": "subscribe",
                "payload": ["1m", sym],
            }
            await ws.send(json.dumps(msg))
            if self.subscribe_chunk_delay_ms > 0 and (i + 1) % 25 == 0:
                await asyncio.sleep(self.subscribe_chunk_delay_ms / 1000.0)

    async def _reader_loop(self, ws) -> None:
        async for raw in ws:
            self.last_msg_at = time.time()
            try:
                data = json.loads(raw)
            except Exception:
                continue

            if data.get("channel") != "futures.candlesticks":
                continue
            event = data.get("event")
            if event == "subscribe":
                continue
            if event != "update":
                continue

            result = data.get("result")
            if not isinstance(result, list):
                continue

            for item in result:
                n = item.get("n", "")
                if not isinstance(n, str) or "_" not in n:
                    continue
                interval, _, symbol = n.partition("_")
                if interval != "1m" or not symbol:
                    continue
                try:
                    await self.on_candle(symbol, item)
                except Exception as e:
                    self.last_error = f"on_candle({symbol}): {type(e).__name__}: {e}"


class GateFuturesWsSubscriber:
    """Manages multiple shard connections covering the full symbol list."""

    def __init__(
        self,
        url: str,
        symbols_per_shard: int,
        on_candle: OnCandleHandler,
        on_reconnect: OnReconnectHandler,
        subscribe_chunk_delay_ms: int = 0,
    ):
        self.url = url
        self.symbols_per_shard = max(20, int(symbols_per_shard))
        self.on_candle = on_candle
        self.on_reconnect = on_reconnect
        self.subscribe_chunk_delay_ms = subscribe_chunk_delay_ms
        self.shards: List[GateFuturesWsShard] = []

    def start(self, symbols: List[str]) -> None:
        # Split into shards
        chunks: List[List[str]] = []
        for i in range(0, len(symbols), self.symbols_per_shard):
            chunks.append(symbols[i : i + self.symbols_per_shard])

        for i, chunk in enumerate(chunks):
            shard = GateFuturesWsShard(
                shard_id=i,
                url=self.url,
                symbols=chunk,
                on_candle=self.on_candle,
                on_reconnect=self.on_reconnect,
                subscribe_chunk_delay_ms=self.subscribe_chunk_delay_ms,
            )
            shard.start()
            self.shards.append(shard)

    async def stop(self) -> None:
        if not self.shards:
            return
        await asyncio.gather(
            *(s.stop() for s in self.shards), return_exceptions=True
        )
        self.shards.clear()

    def status_snapshot(self) -> dict:
        return {
            "shard_count": len(self.shards),
            "shards": [
                {
                    "id": s.shard_id,
                    "symbols": len(s.symbols),
                    "connected": s.connected,
                    "connect_count": s.connect_count,
                    "last_msg_at": s.last_msg_at,
                    "last_error": s.last_error,
                }
                for s in self.shards
            ],
        }
