# Chart strategy

`strategy.py` decides from completed 5-minute NIFTY or SENSEX candles. It first names the kind of day, then trades only a setup that suits it.

| Kind of day | How it is recognised | What the bot does |
|---|---|---|
| Trend up / trend down | Price travels efficiently in one direction, ADX 22 or more, right side of the day's average | Buys CE / PE on an opening range breakout, a break of yesterday's high or low, or a bounce off the 20 EMA |
| Range | Two-sided, no clear direction | Waits |
| Choppy | Crosses its average 5 or more times in 90 minutes | Waits |
| Quiet | Range under 55% of usual for the time of day | Waits |
| Volatile | Range over 1.9 times usual without direction | Waits |

- The 9, 20 and 50 EMAs must also be in order with the trade.
- Entries from 09:45 to 14:30, at most 3 a day, only within 90 seconds of a candle closing.
- Stop is 2 x ATR and target 6 x ATR on the index, converted to option premium for the contract being bought. These replace the page's sliders for automatic trades.
- Missing, late or broken candle data means no trade.
- RSI, MACD, support and resistance are shown on the page but do not decide trades, because they did not help in testing. News is not used.
- Nothing else can open an automatic trade. Every decision shows its reason.
- Volume confirmation is not used: the index has no traded volume of its own.

## Test results

**It is not profitable on recent data. No version of this makes a profit every day.**

One lot of 65 on real option prices, after taxes, exchange charges and 0.5% slippage each way, Kotak API brokerage at zero.

| Period | What was bought | Trades | Avg per trade | Total | Days won / lost | Worst fall |
|---|---|---|---|---|---|---|
| 2022 to 2023 (used for choosing) | At the money | 317 | +1.88% | +Rs 43,410 | 109 / 117 | Rs 9,544 |
| **Jan 2024 to Jul 2026** | **At the money** | **377** | **-0.56%** | **-Rs 21,334** | **117 / 147** | **Rs 38,007** |
| 2022 to 2023 (used for choosing) | What Rs 3,612 can afford | 322 | +4.26% | +Rs 32,821 | 111 / 115 | Rs 7,914 |
| **Jan 2024 to Jul 2026** | **What Rs 3,612 can afford** | **381** | **-0.19%** | **-Rs 9,866** | **117 / 147** | **Rs 23,045** |

Before the EMA check, 2024 to 2026 at the money was 428 trades and -Rs 35,091. The rules before this strategy (3% target, 3.5% stop) lost about Rs 6.8 lakh there.

### A wallet of Rs 3,612

It usually buys a strike about 150 points out of the money for about Rs 2,850, most of the wallet, with a typical stop 26% below. The totals above assume the wallet is topped back up. Without that, starting in each month from January 2024 and trading for three months, the wallet fell below Rs 1,000 in 21 of 27 starts and grew in 5.

### Technicals tried as an extra condition

Average per trade. 2017 to 2021 uses estimated option prices; the others use real ones.

| Condition | 2017 to 2021 | 2022 to 2023 | 2024 to 2026 | Kept |
|---|---|---|---|---|
| None | +2.23% | +1.31% | -1.06% | |
| 9, 20 and 50 EMAs in order | +2.98% | +1.88% | -0.56% | Yes |
| RSI on the right side, not extreme | +1.16% | +0.87% | | No |
| MACD agrees | +2.47% | +1.06% | | No |
| Not far from the day's average | +1.09% | -0.99% | | No |
| Room to the next support or resistance | +4.70% | +0.27% | | No |
| ADX 30 or more | +2.75% | +0.95% | | No |
| Plus and minus DI agree | +2.31% | +1.61% | | No |
| Day's range not already stretched | +0.31% | +2.41% | | No |
| Entries before noon only | +0.75% | -0.06% | | No |
| Option volume above its recent average | no data | +3.44% | -2.29% | No |

A condition was kept only if it helped in both of the first two periods. "On the right side of the day's average" is already part of recognising a trend. The EMA gain is small and could be luck: ten conditions were tried.

### Range, choppy, quiet and volatile days

Five approaches were tried: Bollinger band with RSI, fading the day's edges back to its average, rejection at pivots, breakout from a tight range, and an EMA cross with MACD and RSI. On range days all five lost or broke even in both 2017 to 2021 and 2022 to 2023. On the other days none was convincingly positive in both; the closest, the EMA cross on choppy days, had 24 trades in 2022 to 2023 and lost Rs 939. So the bot waits.

### What the test cannot show

Live spreads and missed fills, SENSEX, and 74 signals from 2024 onwards with no option candle to price them. The base rules had already been run on 2024 to 2026 once, so that period is no longer fully unseen.

**Position size matters more than the signal.** Automatic trades are limited to one lot (`AUTO_MAX_LOTS` in `main.py`).

## Run it

```
git clone --depth 1 https://github.com/technovusin/nifty50-historical-data
python3 strategy_backtest.py nifty50-historical-data --from 2024-01-01
python3 strategy_backtest.py nifty50-historical-data --from 2024-01-01 --options OPTION_DIR
python3 strategy_backtest.py nifty50-historical-data --from 2024-01-01 --options OPTION_DIR --wallet 3612
python3 -m unittest discover -s tests
```

`strategy_backtest.py` explains where the option files come from.
