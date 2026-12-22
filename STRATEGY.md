# Chart strategy

`strategy.py` decides from completed 5-minute NIFTY or SENSEX candles. It first names the kind of day, then trades only a setup that suits it.

| Kind of day | How it is recognised | What the bot does |
|---|---|---|
| Trend up / trend down | Price travels efficiently in one direction, ADX 22 or more, right side of the day's average | Buys CE / PE on an opening range breakout, a break of yesterday's high or low, or a bounce off the 20 EMA |
| Range | Two-sided, no clear direction | Waits |
| Choppy | Crosses its average 5 or more times in 90 minutes | Waits |
| Quiet | Range under 55% of usual for the time of day | Waits |
| Volatile | Range over 1.9 times usual without direction | Waits |

- Entries from 09:45 to 14:30, at most 3 a day, only within 90 seconds of a candle closing.
- Stop is 2 x ATR and target 6 x ATR on the index, converted to option premium for the contract being bought. These replace the page's sliders for automatic trades.
- Missing, late or broken candle data means no trade.
- RSI, MACD, pivots and news are still shown, but no longer decide trades.
- Volume confirmation is not used: the index has no traded volume of its own.

## Test results

**It is not profitable on recent data. No version of this makes a profit every day.**

One lot of 65, after taxes, exchange charges and 0.5% slippage each way, Kotak API brokerage at zero.

| Period | Option prices | Trades | Avg per trade | Total | Traded days won | Worst fall |
|---|---|---|---|---|---|---|
| Jun 2021 to Dec 2023 (mostly used for choosing) | Real | 466 | +2.50% | +Rs 69,005 | 49% | Rs 14,428 |
| **Jan 2024 to Jul 2026 (unseen)** | **Real** | **428** | **-1.06%** | **-Rs 35,091** | **42%** (120 won, 169 lost) | **Rs 52,494** |
| Jan 2024 to Dec 2026 (unseen) | Estimated | 509 | -0.04% | +Rs 24,643 | 47% | Rs 30,665 |

The previous rules (3% target, 3.5% stop), re-created on the same real prices for Jan 2024 to Jul 2026: about 5,900 trades, -1.64% each, -Rs 6.8 lakh on one lot, 8% of days won. The new rules lose far less, mainly by trading far less.

Method: setups, stop and target were chosen on 2017 to 2021, checked on 2022 and 2023, then run on 2024 onwards without further changes. That period has now been looked at, so it cannot count as unseen for a future version.

Tried and switched off: fading the edges of a range (-4.6% a trade on 2017 to 2021), fading a failed gap (lost in 2022 and 2023), failed breaks of yesterday's levels (about zero).

What the test cannot show: live spreads and missed fills, out-of-the-money contracts (the bot buys those when at-the-money does not fit the wallet), SENSEX, and 84 signals from 2024 onwards with no option candle to price them.

**Position size matters more than the signal.** Automatic trades are limited to one lot (`AUTO_MAX_LOTS` in `main.py`). Repeating the 2024 to 2026 trades with 95% of the wallet in each, as the bot did before, wipes the wallet out. At 10% per trade it halves. In a small wallet even one lot can be most of the money.

## Run it

```
git clone --depth 1 https://github.com/technovusin/nifty50-historical-data
python3 strategy_backtest.py nifty50-historical-data --from 2024-01-01
python3 strategy_backtest.py nifty50-historical-data --from 2024-01-01 --options OPTION_DIR
python3 -m unittest discover -s tests
```

`strategy_backtest.py` explains where the option files come from.
