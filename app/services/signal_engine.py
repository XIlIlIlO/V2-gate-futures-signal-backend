"""
UT Bot Alerts — faithful Python port of the TradingView Pine Script.
Full calculation every call. ATR + trailing stop is O(n) so fast enough.
"""
from __future__ import annotations

from typing import List, Optional

from app.models import Candle, Signal
from app.services.indicators import atr


class SignalEngine:
    def __init__(
        self,
        min_score: int = 70,
        key_value: float = 1.0,
        atr_period: int = 10,
        ema_period: int = 1,
    ):
        self.min_score = min_score
        self.key_value = key_value
        self.atr_period = atr_period
        self.ema_period = ema_period

    def calculate_signals(
        self, symbol: str, timeframe: str, candles: List[Candle]
    ) -> List[Signal]:
        n = len(candles)
        if n < self.atr_period + 2:
            return []

        closes = [c.close for c in candles]
        highs = [c.high for c in candles]
        lows = [c.low for c in candles]

        xATR = atr(highs, lows, closes, self.atr_period)

        trail_stop: List[Optional[float]] = [None] * n
        pos: List[int] = [0] * n

        for i in range(1, n):
            if xATR[i] is None:
                continue

            nLoss = self.key_value * xATR[i]
            prev_stop = trail_stop[i - 1]

            if prev_stop is None:
                trail_stop[i] = closes[i] - nLoss
                pos[i] = 1 if closes[i] > trail_stop[i] else -1
                continue

            prev_close = closes[i - 1]

            if closes[i] > prev_stop and prev_close > prev_stop:
                trail_stop[i] = max(prev_stop, closes[i] - nLoss)
            elif closes[i] < prev_stop and prev_close < prev_stop:
                trail_stop[i] = min(prev_stop, closes[i] + nLoss)
            elif closes[i] > prev_stop:
                trail_stop[i] = closes[i] - nLoss
            else:
                trail_stop[i] = closes[i] + nLoss

            if prev_close < prev_stop and closes[i] > trail_stop[i]:
                pos[i] = 1
            elif prev_close > prev_stop and closes[i] < trail_stop[i]:
                pos[i] = -1
            else:
                pos[i] = pos[i - 1]

        # Generate signals
        signals: List[Signal] = []
        for i in range(1, n):
            if trail_stop[i] is None or xATR[i] is None:
                continue

            prev_pos = pos[i - 1]
            c = candles[i]

            if pos[i] == 1 and prev_pos != 1:
                score = self._score(xATR[i], closes[i])
                if score >= self.min_score:
                    signals.append(Signal(
                        id=f"{symbol}:{timeframe}:{c.time}",
                        symbol=symbol, timeframe=timeframe, time=c.time,
                        price=c.close, type="BUY", score=score,
                        reason=f"BUY: UT Bot · ATR {xATR[i]:.6g} · Stop {trail_stop[i]:.6g}",
                        marker_position="belowBar", marker_shape="arrowUp",
                    ))
            elif pos[i] == -1 and prev_pos != -1:
                score = self._score(xATR[i], closes[i])
                if score >= self.min_score:
                    signals.append(Signal(
                        id=f"{symbol}:{timeframe}:{c.time}",
                        symbol=symbol, timeframe=timeframe, time=c.time,
                        price=c.close, type="SELL", score=score,
                        reason=f"SELL: UT Bot · ATR {xATR[i]:.6g} · Stop {trail_stop[i]:.6g}",
                        marker_position="aboveBar", marker_shape="arrowDown",
                    ))

        return signals

    def _score(self, atr_val: float, close: float) -> int:
        if close == 0 or atr_val == 0:
            return 70
        atr_pct = (atr_val / close) * 100
        score = 70
        if atr_pct > 0.5: score += 5
        if atr_pct > 1.0: score += 5
        if atr_pct > 2.0: score += 5
        if atr_pct > 3.0: score += 5
        nLoss_pct = (self.key_value * atr_val / close) * 100
        if nLoss_pct > 1.0: score += 5
        if nLoss_pct > 2.0: score += 5
        return min(100, score)
