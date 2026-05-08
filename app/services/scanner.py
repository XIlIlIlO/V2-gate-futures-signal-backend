"""
Market scanner — WS-driven real-time signal pipeline.

Architecture:
- Bootstrap: pulls full 2000 1m candles per symbol via REST on startup.
- Steady state: WS subscriber pushes 1m candle ticks (live + final).
  Each tick → merge → recompute 6 TF signals → diff vs previous → emit
  signal_upsert / signal_remove + candle_update events.
- Watchdog: periodically detects symbols whose last WS message is stale
  and triggers REST gap-fill.
- Integrity sweep: every 10s, full-fetches 2000 1m candles for 20 symbols
  in round-robin, repairs any inconsistency.

REST budget (5 rps cap, ~50/10s) is shared across bootstrap, gap-fill,
integrity sweep, and on-demand /api/candles.
"""
from __future__ import annotations

import asyncio
import time
from typing import Dict, List, Optional, Set, Tuple

from app.config import Settings
from app.models import Candle, Signal
from app.services.aggregator import (
    DERIVED_TIMEFRAMES, TIMEFRAME_SECONDS,
    aggregate_candles_incremental,
)
from app.services.futures_client import GateFuturesClient
from app.services.signal_engine import SignalEngine
from app.services.webhook import WebhookSender
from app.state import MarketState
from app.ws_manager import WebSocketManager


def _current_period_start(timeframe: str) -> int:
    now = int(time.time())
    period = TIMEFRAME_SECONDS.get(timeframe, 60)
    return (now // period) * period


def _parse_ws_candle(item: dict, multiplier: float) -> Optional[Candle]:
    """Parse a Gate futures.candlesticks update item into a Candle."""
    try:
        t = int(item["t"])
        o = float(item["o"])
        h = float(item["h"])
        l = float(item["l"])
        c = float(item["c"])
        v_contracts = float(item.get("v", 0) or 0)
        coin_volume = v_contracts * multiplier
        # Gate WS doesn't send quote volume — approximate as close × coin_volume
        quote_volume = c * coin_volume
        return Candle(
            time=t, open=o, high=h, low=l, close=c,
            volume=quote_volume, contract_volume=coin_volume,
        )
    except Exception:
        return None


class MarketScanner:
    def __init__(
        self,
        settings: Settings,
        futures_client: GateFuturesClient,
        state: MarketState,
        ws_manager: WebSocketManager,
        webhook_sender: WebhookSender,
    ):
        self.settings = settings
        self.futures_client = futures_client
        self.state = state
        self.ws_manager = ws_manager
        self.webhook_sender = webhook_sender
        self.engine = SignalEngine(min_score=settings.signal_min_score)

        self._stop_event = asyncio.Event()
        self._main_task: Optional[asyncio.Task] = None
        self._processor_task: Optional[asyncio.Task] = None
        self._watchdog_task: Optional[asyncio.Task] = None
        self._integrity_task: Optional[asyncio.Task] = None

        # Incremental aggregation cache: (symbol, tf) -> (prev_result, prev_1m_count)
        self._agg_cache: Dict[Tuple[str, str], Tuple[List[Candle], int]] = {}

        # Per-symbol async lock (prevents concurrent recompute for same symbol)
        self._sym_locks: Dict[str, asyncio.Lock] = {}

        # WS-driven recompute throttle
        self._dirty: Set[str] = set()
        self._latest_ws_candle: Dict[str, Candle] = {}
        self._last_recompute_at: Dict[str, float] = {}
        self._symbol_set: Set[str] = set()

        # Integrity sweep cursor
        self._sweep_idx: int = 0

        # Suppress broadcast during bootstrap to avoid flooding any client
        # that connects while we're seeding history.
        self._broadcast_signals: bool = False

    # ── Lifecycle ──────────────────────────────────────────────────

    def start(self) -> None:
        if self._main_task is None or self._main_task.done():
            self._main_task = asyncio.create_task(self._main())

    async def stop(self) -> None:
        self._stop_event.set()
        for t in (self._main_task, self._processor_task, self._watchdog_task, self._integrity_task):
            if t:
                t.cancel()
        for t in (self._main_task, self._processor_task, self._watchdog_task, self._integrity_task):
            if t:
                try:
                    await t
                except BaseException:
                    pass

    async def _main(self) -> None:
        try:
            await self.state.set_phase("loading_symbols")
            symbols = await self.futures_client.list_symbols()
            await self.state.set_symbols(symbols)
            self._symbol_set = set(symbols)

            if self.settings.bootstrap_on_start:
                await self._bootstrap()

            # Bootstrap done — enable broadcasting for incremental updates
            self._broadcast_signals = True
            await self.state.set_phase("ws_streaming")

            # Background tasks for steady-state operation
            self._processor_task = asyncio.create_task(self._processor_loop())
            self._watchdog_task = asyncio.create_task(self._watchdog_loop())
            self._integrity_task = asyncio.create_task(self._integrity_sweep_loop())

            await self._stop_event.wait()
        except asyncio.CancelledError:
            return
        except Exception as e:
            await self.state.add_error(f"scanner fatal: {type(e).__name__}: {e}")

    # ── Bootstrap ──────────────────────────────────────────────────

    async def _bootstrap(self) -> None:
        await self.state.set_phase("bootstrap")
        symbols = list(self.state.symbols)
        bootstrap_limit = self.settings.candle_limit_for("1m")

        for idx, symbol in enumerate(symbols, start=1):
            if self._stop_event.is_set():
                break
            try:
                candles = await self.futures_client.fetch_candles(symbol, "1m", bootstrap_limit)
                if candles:
                    # REST returns through the current period — keep all (live bar will be replaced by WS soon)
                    await self._apply_full_1m(symbol, candles)
            except Exception as e:
                await self.state.add_error(f"bootstrap {symbol}: {type(e).__name__}: {e}")
            if idx % 25 == 0:
                await self.state.set_phase(f"bootstrap_{idx}/{len(symbols)}")

    # ── WS event handlers (called from ws_subscriber) ──────────────

    async def on_ws_candle(self, symbol: str, raw_item: dict) -> None:
        """Called by GateFuturesWsSubscriber on every candle tick."""
        if symbol not in self._symbol_set:
            return
        multiplier = self.futures_client.multipliers.get(symbol, 1.0)
        candle = _parse_ws_candle(raw_item, multiplier)
        if candle is None:
            return

        self.state.mark_ws_message(symbol)
        # Save latest tick; processor loop will pick it up
        self._latest_ws_candle[symbol] = candle
        self._dirty.add(symbol)

    async def on_ws_reconnect(self, symbols: List[str]) -> None:
        """Called when a shard reconnects — fill the gap with REST."""
        for sym in symbols:
            if self._stop_event.is_set():
                break
            try:
                fill = await self.futures_client.fetch_candles(sym, "1m", 30)
                if fill:
                    await self._apply_rest_completed(sym, fill)
            except Exception as e:
                await self.state.add_error(f"reconnect-fill {sym}: {type(e).__name__}: {e}")

    # ── Background loops ───────────────────────────────────────────

    async def _processor_loop(self) -> None:
        """Drain dirty set; per-symbol throttled to avoid CPU storms."""
        tick = self.settings.processor_tick_ms / 1000.0
        min_interval = self.settings.recompute_min_interval_ms / 1000.0
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(tick)
                if not self._dirty:
                    continue
                now = time.monotonic()
                ready: List[str] = []
                for sym in list(self._dirty):
                    last = self._last_recompute_at.get(sym, 0.0)
                    if now - last >= min_interval:
                        ready.append(sym)
                for sym in ready:
                    self._dirty.discard(sym)
                    self._last_recompute_at[sym] = time.monotonic()
                    candle = self._latest_ws_candle.pop(sym, None)
                    if candle is None:
                        continue
                    try:
                        await self._merge_and_recompute(sym, [candle], live_ok=True)
                    except Exception as e:
                        await self.state.add_error(f"recompute {sym}: {type(e).__name__}: {e}")
            except asyncio.CancelledError:
                return
            except Exception as e:
                await self.state.add_error(f"processor loop: {type(e).__name__}: {e}")

    async def _watchdog_loop(self) -> None:
        interval = self.settings.watchdog_interval_sec
        stale_threshold = self.settings.watchdog_stale_sec
        max_per_round = self.settings.watchdog_max_per_round
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(interval)
                now = time.time()
                stale: List[Tuple[str, float]] = []
                for sym in self._symbol_set:
                    last = self.state.last_ws_msg_at.get(sym, 0.0)
                    age = now - last if last > 0 else 1e9
                    if age > stale_threshold:
                        stale.append((sym, age))
                if not stale:
                    continue
                stale.sort(key=lambda x: x[1], reverse=True)
                for sym, _age in stale[:max_per_round]:
                    if self._stop_event.is_set():
                        break
                    try:
                        fill = await self.futures_client.fetch_candles(sym, "1m", 30)
                        if fill:
                            await self._apply_rest_completed(sym, fill)
                    except Exception as e:
                        await self.state.add_error(f"watchdog {sym}: {type(e).__name__}: {e}")
            except asyncio.CancelledError:
                return
            except Exception as e:
                await self.state.add_error(f"watchdog loop: {type(e).__name__}: {e}")

    async def _integrity_sweep_loop(self) -> None:
        interval = self.settings.integrity_sweep_interval_sec
        batch = self.settings.integrity_sweep_batch_size
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(interval)
                symbols = list(self.state.symbols)
                if not symbols:
                    continue
                pulled: List[str] = []
                for _ in range(batch):
                    if self._sweep_idx >= len(symbols):
                        self._sweep_idx = 0
                    pulled.append(symbols[self._sweep_idx])
                    self._sweep_idx += 1
                for sym in pulled:
                    if self._stop_event.is_set():
                        break
                    try:
                        full = await self.futures_client.fetch_candles(
                            sym, "1m", self.settings.candle_limit_for("1m")
                        )
                        if full:
                            await self._integrity_check(sym, full)
                    except Exception as e:
                        await self.state.add_error(f"integrity {sym}: {type(e).__name__}: {e}")
            except asyncio.CancelledError:
                return
            except Exception as e:
                await self.state.add_error(f"integrity loop: {type(e).__name__}: {e}")

    # ── Core pipeline ──────────────────────────────────────────────

    def _get_sym_lock(self, symbol: str) -> asyncio.Lock:
        lock = self._sym_locks.get(symbol)
        if lock is None:
            lock = asyncio.Lock()
            self._sym_locks[symbol] = lock
        return lock

    async def _apply_full_1m(self, symbol: str, candles: List[Candle]) -> None:
        """
        Replace 1m candles entirely (used by bootstrap and on-demand fetch).
        Does NOT broadcast — clients receive the full state via REST/WS snapshot.
        """
        async with self._get_sym_lock(symbol):
            await self.state.set_candles(symbol, "1m", candles)
            await self._recompute_all_tfs_locked(
                symbol, candles, broadcast_candles=False, broadcast_signals=False,
            )

    async def _apply_rest_completed(self, symbol: str, candles: List[Candle]) -> None:
        """
        Apply REST-fetched candles, but DO NOT overwrite the live (current-period) bar
        that WS may already be tracking. Used by watchdog gap-fill and reconnect-fill.
        """
        cutoff = _current_period_start("1m")
        completed = [c for c in candles if c.time < cutoff]
        if not completed:
            return
        async with self._get_sym_lock(symbol):
            merged = await self.state.merge_candles(symbol, "1m", completed)
            await self._recompute_all_tfs_locked(symbol, merged, broadcast_candles=True)

    async def _merge_and_recompute(
        self, symbol: str, new_candles: List[Candle], live_ok: bool = True
    ) -> None:
        """Merge new 1m candles (incl. live bar) and recompute everything."""
        if not new_candles:
            return
        if not live_ok:
            cutoff = _current_period_start("1m")
            new_candles = [c for c in new_candles if c.time < cutoff]
            if not new_candles:
                return
        async with self._get_sym_lock(symbol):
            merged = await self.state.merge_candles(symbol, "1m", new_candles)
            await self._recompute_all_tfs_locked(symbol, merged, broadcast_candles=True)

    async def _integrity_check(self, symbol: str, fresh_full: List[Candle]) -> None:
        """Compare REST-fresh completed candles vs state; replace + recompute on diff."""
        cutoff = _current_period_start("1m")
        fresh_completed = [c for c in fresh_full if c.time < cutoff]
        if not fresh_completed:
            return

        async with self._get_sym_lock(symbol):
            state_1m = await self.state.get_candles(symbol, "1m", limit=2000)
            state_completed_map = {c.time: c for c in state_1m if c.time < cutoff}
            fresh_map = {c.time: c for c in fresh_completed}

            diff = False
            if len(state_completed_map) != len(fresh_map):
                diff = True
            else:
                for t, fc in fresh_map.items():
                    sc = state_completed_map.get(t)
                    if sc is None:
                        diff = True
                        break
                    if (sc.open != fc.open or sc.high != fc.high
                            or sc.low != fc.low or sc.close != fc.close):
                        diff = True
                        break

            if not diff:
                return

            # Preserve any live bar (>= cutoff) that WS has been tracking
            live_bars = [c for c in state_1m if c.time >= cutoff]
            combined = sorted(
                {c.time: c for c in (fresh_completed + live_bars)}.values(),
                key=lambda c: c.time,
            )
            await self.state.set_candles(symbol, "1m", combined)
            # Aggregation cache is now invalid — drop it for this symbol
            for tf in DERIVED_TIMEFRAMES:
                self._agg_cache.pop((symbol, tf), None)
            await self._recompute_all_tfs_locked(symbol, combined, broadcast_candles=True)

    async def _recompute_all_tfs_locked(
        self,
        symbol: str,
        merged_1m: List[Candle],
        broadcast_candles: bool,
        broadcast_signals: bool = True,
    ) -> None:
        """
        Caller must hold self._get_sym_lock(symbol).
        Recomputes signals for 1m + all derived TFs, diffs vs previous, emits
        upsert/remove events, broadcasts candle_update for changed last bars.

        broadcast_signals=False suppresses WS emission of signal events
        (state is still updated). Used by bootstrap and on-demand fetch.
        """
        if not merged_1m:
            return

        # Snapshot previous signals per (symbol, tf) for diffing
        prev_signals: Dict[str, List[Signal]] = {}
        for tf in ["1m"] + list(DERIVED_TIMEFRAMES):
            prev_signals[tf] = await self.state.get_signals(symbol, tf, limit=10000)

        prev_last_candles: Dict[str, Optional[Candle]] = {}
        if broadcast_candles:
            for tf in ["1m"] + list(DERIVED_TIMEFRAMES):
                cur = await self.state.get_candles(symbol, tf, limit=1)
                prev_last_candles[tf] = cur[-1] if cur else None

        # 1m signals
        signals_1m = self.engine.calculate_signals(symbol, "1m", merged_1m)

        # Derived TFs
        derived_updates: List[Tuple[str, List[Candle], List[Signal]]] = []
        broadcast_candle_list: List[Tuple[str, Candle]] = []
        new_signals_by_tf: Dict[str, List[Signal]] = {"1m": signals_1m}

        for tf in DERIVED_TIMEFRAMES:
            period = TIMEFRAME_SECONDS[tf]
            cache_key = (symbol, tf)
            prev_agg, prev_count = self._agg_cache.get(cache_key, ([], 0))
            aggregated = aggregate_candles_incremental(
                prev_agg, merged_1m, period, prev_count,
            )
            self._agg_cache[cache_key] = (aggregated, len(merged_1m))

            signals_tf = self.engine.calculate_signals(symbol, tf, aggregated)
            derived_updates.append((tf, aggregated, signals_tf))
            new_signals_by_tf[tf] = signals_tf

            if aggregated:
                broadcast_candle_list.append((tf, aggregated[-1]))

        # Persist candles + signals (single lock)
        derived_updates_with_1m: List[Tuple[str, List[Candle], List[Signal]]] = [
            ("1m", merged_1m, signals_1m)
        ] + derived_updates
        await self.state.batch_update_symbol(symbol, derived_updates_with_1m)

        # Broadcast candle_update for last bar of each TF if changed
        if broadcast_candles:
            if merged_1m and self._candle_changed(prev_last_candles.get("1m"), merged_1m[-1]):
                await self.ws_manager.broadcast_candle(symbol, "1m", merged_1m[-1])
            for tf, last in broadcast_candle_list:
                if self._candle_changed(prev_last_candles.get(tf), last):
                    await self.ws_manager.broadcast_candle(symbol, tf, last)

        # Diff and emit signal events for each TF
        emit = broadcast_signals and self._broadcast_signals
        for tf, new_sigs in new_signals_by_tf.items():
            await self._diff_and_emit_signals(symbol, tf, prev_signals[tf], new_sigs, emit=emit)

    async def _diff_and_emit_signals(
        self,
        symbol: str,
        timeframe: str,
        prev_list: List[Signal],
        new_list: List[Signal],
        emit: bool = True,
    ) -> None:
        """
        Compare prev vs new signals for one (symbol, timeframe).
        Emit signal_upsert for new/changed, signal_remove for disappeared.
        State is always updated; WS broadcast / webhook gated by `emit`.
        """
        prev_map = {s.id: s for s in prev_list}
        new_map = {s.id: s for s in new_list}

        broadcast = emit

        # Removed (in prev but not new): pos transition disappeared at that bar
        for sid in prev_map.keys() - new_map.keys():
            await self.state.remove_recent_signal(sid)
            if broadcast:
                await self.ws_manager.broadcast_signal_remove(sid, symbol, timeframe)

        # Added or changed
        for sid, sig in new_map.items():
            prev = prev_map.get(sid)
            if prev is None:
                status, _ = await self.state.upsert_recent_signal(sig)
                if status in ("added", "updated"):
                    if broadcast:
                        await self.ws_manager.broadcast_signal_upsert(sig, status=status)
                        if status == "added":
                            await self.webhook_sender.send_signal(sig)
            else:
                if prev.type != sig.type or prev.score != sig.score or prev.price != sig.price:
                    status, _ = await self.state.upsert_recent_signal(sig)
                    if status in ("added", "updated"):
                        if broadcast:
                            await self.ws_manager.broadcast_signal_upsert(sig, status=status)
                            # Don't re-fire webhook for in-bar flips — webhook only on first emergence
                            if status == "added":
                                await self.webhook_sender.send_signal(sig)

    # ── Public helpers (used by REST endpoints) ────────────────────

    async def fetch_symbol_timeframe(
        self, symbol: str, _timeframe: str, force_limit: Optional[int] = None
    ) -> None:
        """
        On-demand pull for a single symbol (used by /api/candles when missing).
        We always fetch 1m candles (higher TFs are derived); _timeframe is
        accepted positionally for caller convenience.
        """
        limit = force_limit or self.settings.candle_limit_for("1m")
        try:
            candles = await self.futures_client.fetch_candles(symbol.upper(), "1m", limit)
            if candles:
                await self._apply_full_1m(symbol.upper(), candles)
        except Exception as e:
            await self.state.add_error(f"fetch {symbol}: {type(e).__name__}: {e}")

    async def scan_once(self) -> None:
        """Manual full sweep (used by POST /api/scan/once). Reuses integrity logic."""
        symbols = list(self.state.symbols)
        for sym in symbols:
            if self._stop_event.is_set():
                break
            try:
                full = await self.futures_client.fetch_candles(
                    sym, "1m", self.settings.candle_limit_for("1m")
                )
                if full:
                    await self._integrity_check(sym, full)
            except Exception as e:
                await self.state.add_error(f"scan_once {sym}: {type(e).__name__}: {e}")

    async def scan_timeframe(self, timeframe: str, full_bootstrap: bool = False) -> None:
        # All TFs derive from 1m, so the requested timeframe is recorded as phase only.
        await self.state.set_phase(f"manual_scan:{timeframe}")
        if full_bootstrap:
            await self._bootstrap()
        else:
            await self.scan_once()
        await self.state.set_phase("ws_streaming")

    def _candle_changed(self, prev: Optional[Candle], current: Candle) -> bool:
        if prev is None:
            return True
        return (
            prev.time != current.time
            or prev.close != current.close
            or prev.high != current.high
            or prev.low != current.low
            or prev.volume != current.volume
        )
