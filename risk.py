"""
Risk engine for the trading bot.

Holds the canonical wallet balance + daily PnL counters and tells callers
whether a new entry is allowed under the user's caps:

  - Per-trade  : TP +3%, SL -2%   (defaults; per-trade override allowed)
  - Daily      : +30% lock-in profit, -20% lock-in loss (kill-switch)
                 The loss side is off unless the user switches it on.
  - Overall    : -20% of the day-start wallet, same switch as the daily loss

All percentages are relative to the day-start wallet snapshot, so the caps
are deterministic even as the wallet drifts during the session. The
day-start snapshot resets when the calendar day changes (handled in
ensure_day_rolled()).
"""

from __future__ import annotations
import json, logging, math, os, time
from dataclasses import dataclass, field
from datetime import date

logger = logging.getLogger(__name__)


@dataclass
class RiskConfig:
    daily_profit_pct:  float = 30.0  # overall profit lock-in, updated per user request
    daily_loss_pct:    float = 20.0  # overall loss cap, updated per user request
    overall_loss_pct:  float = 20.0  # kept aligned with daily_loss_pct — otherwise this
                                      # would still halt at the old threshold independently
    per_trade_tp_pct:  float = 3.0   # default take profit
    per_trade_sl_pct:  float = 2.0   # default stop loss
    capital_per_trade_pct: float = 1.0  # user spec: max 1% capital at risk/deployed per trade
    # Spec-mandated trade-frequency limits.
    max_trades_per_day:      int = 10   # hard ceiling
    consec_loss_pause_count: int = 3    # pause trading after this many losses in a row
    consec_loss_pause_min:   int = 30   # auto-resume after this many minutes


@dataclass
class RiskState:
    wallet:          float = 0.0   # current available margin (live, refreshed from /wallet/limits)
    day_start:       float = 0.0   # wallet snapshot at start of trading day
    day_start_date:  str = ""      # YYYY-MM-DD when day_start was captured
    realised_pnl:    float = 0.0   # booked PnL for the day
    trades_today:    int = 0
    wins_today:      int = 0
    losses_today:    int = 0
    consec_losses:   int = 0       # current streak; resets on any win
    pause_until_ts:  float = 0.0   # epoch-seconds; if > now, entries blocked (cooldown)
    pause_reason:    str = ""
    halted:          bool = False  # True when a cap fires
    halted_reason:   str = ""
    halted_by:       str = ""      # "loss" or "profit"
    loss_limit_on:   bool = False  # opt-in: the daily loss cap applies only when switched on
    config: RiskConfig = field(default_factory=RiskConfig)


class RiskEngine:
    def __init__(self, config: RiskConfig | None = None, settings_path: str = ""):
        self.s = RiskState(config=config or RiskConfig())
        self._settings_path = settings_path
        self._wallet_day = ""      # the days on which the wallet and P&L were
        self._pnl_day = ""         # last read, so a stale one isn't used
        self._open_cost = 0.0
        if settings_path and os.path.exists(settings_path):
            try:
                with open(settings_path) as f:
                    # "loss_limit_on", from when the limit was on by default, is
                    # ignored: only a choice made since then counts.
                    self.s.loss_limit_on = json.load(f).get("loss_limit_enabled") is True
            except (OSError, ValueError, AttributeError) as e:
                # A saved choice exists but can't be read. On is the safe guess.
                self.s.loss_limit_on = True
                logger.warning(f"[risk] settings unreadable, daily loss limit switched on: {e}")

    def set_loss_limit(self, on: bool) -> None:
        """Switch the daily loss cap on or off. It stays that way, restarts and
        new days included, until switched back. Per-trade stop losses, the
        profit lock-in, the trade cap and the losing-streak pause are separate."""
        self.s.loss_limit_on = bool(on)
        logger.warning(f"[risk] daily loss limit switched {'ON' if on else 'OFF'}")
        if not on and self.s.halted_by == "loss":
            self.s.halted, self.s.halted_reason, self.s.halted_by = False, "", ""
        self._evaluate_caps()
        if self._settings_path:
            tmp = self._settings_path + ".tmp"
            with open(tmp, "w") as f:
                json.dump({"loss_limit_enabled": self.s.loss_limit_on}, f)
            os.replace(tmp, self._settings_path)

    # ── lifecycle ────────────────────────────────────────────────────────
    def set_wallet(self, available_margin: float) -> None:
        """Called whenever /wallet/limits succeeds."""
        try:
            available_margin = float(available_margin)
        except (TypeError, ValueError):
            return
        self.s.wallet = available_margin
        self.ensure_day_rolled()
        self._wallet_day = date.today().isoformat()
        self._set_day_start()
        self._evaluate_caps()

    def _set_day_start(self) -> None:
        """Work out what the wallet held before today's trades: what is available
        now, plus what open positions cost, minus the day's booked P&L. Using the
        current balance alone would overstate a loss after a mid-day restart."""
        today = date.today().isoformat()
        if self.s.day_start > 0 or not (self._wallet_day == self._pnl_day == today):
            return
        start = self.s.wallet + self._open_cost - self.s.realised_pnl
        if start > 0:
            self.s.day_start = start
            self.s.day_start_date = today
            logger.info(f"[risk] day_start = ₹{start:.2f}")

    def ensure_day_rolled(self) -> None:
        today = date.today().isoformat()
        if self.s.day_start_date and self.s.day_start_date != today:
            logger.info(f"[risk] new day {today} (was {self.s.day_start_date}) — resetting counters")
            self.s.day_start = 0.0       # set again from today's first wallet and P&L
            self.s.day_start_date = today
            self.s.realised_pnl = 0.0
            self.s.trades_today = 0
            self.s.wins_today = 0
            self.s.losses_today = 0
            self.s.halted = False
            self.s.halted_reason = ""
            self.s.halted_by = ""

    # ── booking ──────────────────────────────────────────────────────────
    def book_trade(self, pnl: float) -> None:
        """Record a closed trade for the trade count, win/loss streak and wallet
        (best-effort; /wallet/limits replaces it with Kotak's figure). The day's
        P&L is not touched here: it comes only from sync_realised_pnl()."""
        try:
            pnl = float(pnl)
        except (TypeError, ValueError):
            return
        self.ensure_day_rolled()
        self.s.wallet += pnl
        self.s.trades_today += 1
        if pnl > 0:
            self.s.wins_today += 1
            self.s.consec_losses = 0  # any win resets the streak
        elif pnl < 0:
            self.s.losses_today += 1
            self.s.consec_losses += 1
            cfg = self.s.config
            if self.s.consec_losses >= cfg.consec_loss_pause_count:
                self.s.pause_until_ts = time.time() + cfg.consec_loss_pause_min * 60
                self.s.pause_reason = (
                    f"{self.s.consec_losses} losses in a row — "
                    f"pause {cfg.consec_loss_pause_min}m to reassess"
                )
                logger.warning(f"[risk] consec-loss pause: {self.s.pause_reason}")
        self._evaluate_caps()

    def sync_realised_pnl(self, realised: float, open_cost: float = 0.0) -> None:
        """Set the day's booked P&L from Kotak's position book. Open positions
        count only for the quantity already closed, so buying an option doesn't
        look like a loss."""
        try:
            realised = float(realised)
        except (TypeError, ValueError):
            return
        if not math.isfinite(realised):
            return
        self.ensure_day_rolled()
        self.s.realised_pnl = realised
        self._open_cost = open_cost
        self._pnl_day = date.today().isoformat()
        self._set_day_start()
        self._evaluate_caps()

    def _evaluate_caps(self) -> None:
        """Set halted=True with a reason if any cap is breached."""
        cfg = self.s.config
        if self.s.day_start <= 0:
            return
        pct = (self.s.realised_pnl / self.s.day_start) * 100.0
        if pct >= cfg.daily_profit_pct:
            self.s.halted, self.s.halted_by = True, "profit"
            self.s.halted_reason = f"daily profit cap hit (+{pct:.2f}% ≥ +{cfg.daily_profit_pct}%) — locking in"
            return
        if not self.s.loss_limit_on:
            return   # also covers overall_loss_pct, which measures the same day's loss
        if pct <= -cfg.daily_loss_pct:
            self.s.halted, self.s.halted_by = True, "loss"
            self.s.halted_reason = f"daily loss cap hit ({pct:.2f}% ≤ -{cfg.daily_loss_pct}%)"
            return
        # Overall drawdown is also evaluated against day_start as a baseline
        # (a full wallet history is overkill for a same-day options bot).
        if pct <= -cfg.overall_loss_pct:
            self.s.halted, self.s.halted_by = True, "loss"
            self.s.halted_reason = f"overall loss cap hit ({pct:.2f}% ≤ -{cfg.overall_loss_pct}%)"
            return

    # ── pre-trade checks ─────────────────────────────────────────────────
    def can_trade(self, required_margin: float = 0.0) -> tuple[bool, str]:
        """Returns (allowed, reason). reason is empty when allowed."""
        self.ensure_day_rolled()
        self._evaluate_caps()
        if self.s.halted:
            return False, self.s.halted_reason
        if self.s.wallet <= 0:
            return False, f"wallet is ₹{self.s.wallet:.2f} — cannot place new trades"
        # Max-trades-per-day ceiling (spec: 10).
        cfg = self.s.config
        if self.s.trades_today >= cfg.max_trades_per_day:
            return False, (
                f"daily trade cap hit ({self.s.trades_today}/"
                f"{cfg.max_trades_per_day}) — pausing till midnight"
            )
        # Consecutive-loss pause window. Auto-clears when ts passes.
        now = time.time()
        if self.s.pause_until_ts and now < self.s.pause_until_ts:
            remain = int(self.s.pause_until_ts - now)
            return False, f"{self.s.pause_reason} ({remain}s left)"
        if self.s.pause_until_ts and now >= self.s.pause_until_ts:
            # Pause expired — clear it and let the trader try again.
            self.s.pause_until_ts = 0.0
            self.s.pause_reason = ""
            self.s.consec_losses = 0
        if required_margin > 0 and required_margin > self.s.wallet:
            return False, (
                f"insufficient margin: trade needs ₹{required_margin:.2f}, "
                f"wallet has ₹{self.s.wallet:.2f}"
            )
        return True, ""

    def position_size(self, ltp: float, lot_size: int) -> dict:
        """Compute a wallet-aware lot count for a single options trade.

        Caps the deployed capital at config.capital_per_trade_pct of the
        current wallet. Returns the recommended lots, the resulting qty,
        and the cost.
        """
        cfg = self.s.config
        if ltp <= 0 or lot_size <= 0:
            return {"lots": 0, "qty": 0, "cost": 0.0, "reason": "invalid ltp/lot_size"}
        per_lot_cost = ltp * lot_size
        budget = self.s.wallet * (cfg.capital_per_trade_pct / 100.0)
        lots = max(0, int(budget // per_lot_cost))
        if lots == 0 and self.s.wallet >= per_lot_cost:
            lots = 1  # always allow at least 1 lot if it fits
        return {
            "lots":          lots,
            "qty":           lots * lot_size,
            "cost":          lots * per_lot_cost,
            "budget":        budget,
            "per_lot_cost":  per_lot_cost,
        }

    # ── reporting ────────────────────────────────────────────────────────
    def state(self) -> dict:
        s = self.s
        cfg = s.config
        if s.day_start > 0:
            pct = (s.realised_pnl / s.day_start) * 100.0
            tp_target = s.day_start * (cfg.daily_profit_pct / 100.0)
            sl_target = -s.day_start * (cfg.daily_loss_pct / 100.0)
        else:
            pct = 0.0
            tp_target = sl_target = 0.0
        return {
            "wallet":            s.wallet,
            "day_start":         s.day_start,
            "day_start_date":    s.day_start_date,
            "realised_pnl":      s.realised_pnl,
            "realised_pnl_pct":  pct,
            "trades_today":      s.trades_today,
            "wins_today":        s.wins_today,
            "losses_today":      s.losses_today,
            "loss_limit_on":     s.loss_limit_on,
            "halted":            s.halted,
            "halted_reason":     s.halted_reason,
            "caps": {
                "daily_profit_pct":      cfg.daily_profit_pct,
                "daily_loss_pct":        cfg.daily_loss_pct,
                "overall_loss_pct":      cfg.overall_loss_pct,
                "per_trade_tp_pct":      cfg.per_trade_tp_pct,
                "per_trade_sl_pct":      cfg.per_trade_sl_pct,
                "capital_per_trade_pct": cfg.capital_per_trade_pct,
            },
            "targets": {
                "daily_profit_inr": tp_target,
                "daily_loss_inr":   sl_target,
            },
        }

    def reset_day(self) -> None:
        """Manual reset (e.g. user clicks 'Start Fresh Day')."""
        self.s.day_start = self.s.wallet
        self.s.day_start_date = date.today().isoformat()
        self.s.realised_pnl = 0.0
        self.s.trades_today = 0
        self.s.wins_today = 0
        self.s.losses_today = 0
        self.s.halted = False
        self.s.halted_reason = ""
        self.s.halted_by = ""
        logger.info("[risk] manual day reset")
