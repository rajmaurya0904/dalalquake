# DalalQuake

**See which Indian stocks could move sharply tomorrow, and why, before the market opens.**

Many big moves on Dalal Street have a first tremor: the filing, order win, stake sale or results date that shows up
before the stock jumps or falls. DalalQuake scans NSE and BSE for those tremors and ranks them.

![Likely movers for the next session, each with a chance, a direction and the reason](docs/movers.png)

## The problem

- **Too much news, too little time.** On 25 December 2026, one scan found 339 NSE and BSE stocks with fresh news or an event before the next session. Nobody reads all of that.
- **It is scattered.** NSE filings, BSE filings, bulk deals, results calendars and news sites all live in different places.
- **Headlines do not tell you what matters.** A ₹100 crore order is huge for a ₹400 crore company and nothing for Larsen & Toubro.
- **"Big order, stock will fly" is rarely tested.** Most alerts never show how often that kind of news moved a stock before.

## What DalalQuake does

| You want to know | DalalQuake shows |
|---|---|
| What could move tomorrow? | Stocks ranked by the chance of a 5%+ move, with direction and the reason |
| Is this order big? | Order value read from the filing's PDF, as a share of the company's market cap |
| What is coming up? | Results, dividends, board meetings, expiries, RBI, US Fed and Budget dates |
| Who is buying or selling? | Named buyers and sellers in bulk and block deals |
| Were the results good? | Profit and sales against a year ago, read from the company's filing |
| What just landed? | An alert within about two minutes when results, a big order or a stake sale is filed while the market is open |
| Does this kind of news really move stocks? | How often it did over the past year, next to the usual rate |
| Can I trust the list? | A daily scorecard: every list is saved before the market opens and graded after it closes |

It runs on your own computer, uses only Python's standard library, and needs no API keys.

> **Research tool, not investment advice.** Scores are estimates from past data and are often wrong.
> Companies in the screenshots are examples from one scan, not recommendations.

## Screenshots

**Orders and deals:** every order won or cancelled, debt repaid and big deal, sized against the company.

![Orders and deals tab](docs/orders.png)

**Important dates:** what is scheduled, stock by stock.

![Important dates tab](docs/dates.png)

**Track record:** what each kind of news did over the past year, including where buying after it lost money.

![Track record tab](docs/record.png)

## Run it

1. Install Python 3.13 and download this repository:
   `git clone https://github.com/rajmaurya0904/dalalquake.git`
2. Double-click `start.bat`. The dashboard opens at http://127.0.0.1:8765 and rescans every 15 minutes while the window stays open.
   On macOS or Linux run `python3 app.py --open` (written and tested on Windows only).

## Claude (optional)

If the Claude Code CLI is installed, the scanner runs it (`claude -p`) on your own login, so there is no API key. Runs count toward your plan's usage.
Each run gets no tools, plugins or MCP servers, because it reads text written by strangers.
Automatic scans ask Claude at most once an hour. "Scan now" always asks. Copy `.env.example` to `.env` to change the model or the gap.
If Claude is not signed in or hits a limit, the dashboard says so and scores on measured history only.

## How the chance is worked out

Every stock with ₹1 crore+ turnover gets a score, with or without news. A small model (logistic regression, plain Python) weighs how jumpy the
stock has been over its last 20 sessions, its size, its last day's volume and move, and the strongest news about it.
The weights ship in `model.json`, so a new install works at once. Where Claude has read the news, the figure shown is the average of the model's and Claude's.

Learned on the first 150 sessions of the year, then checked on the next 100, which it had not seen:

| Top 20 stocks each day | Picks | Moved 5%+ | Rate | Rate it promised |
|---|---|---|---|---|
| Every stock | 2000 | 738 | 36.90% | 34.13% |
| Only stocks with news | 2000 | 496 | 24.80% | 24.96% |
| Any stock, for comparison | 155807 | 8805 | 5.65% | |

Scores above 30% ran too high in that check and were scaled down to match it, so the last column is not an independent result for them.
The list says a stock may move sharply. It is much weaker at saying which way, and jumpy small companies fill the top of it.
Tick "With news or an event only" to leave the others out.

## Results season

Profit and sales come from the results file each company sends NSE, compared with the same quarter a year earlier. Of the results that moved a stock 5% or more:

| Results | Moves of 5%+ | Up | Down |
|---|---|---|---|
| Strong: profit up 25%+, sales up 15%+, profit also up on the last quarter | 310 | 229 (73.87%) | 81 |
| Weak: profit below last year | 338 | 68 (20.12%) | 270 |
| In between | 395 | 187 (47.34%) | 208 |

The split held in all three quarters tested (January to September 2026). The move is mostly in the opening price: buying strong results at the next open and selling
at the close lost 0.95% on average.

## Alerts while the market is open

With the dashboard open, new NSE and BSE filings are read every minute from 09:00 to 15:30. Only kinds that made a 5%+ move at least twice as likely are shown:
1 to 3 on the ordinary days checked, about 15 in results season. "Notify me on this computer" also sends them as browser notifications.
Those odds were measured on filings made while the market was shut.

**An alert warns of a swing. It is not a signal to buy.** We checked one-minute prices around 1,500 past filings made in market hours, 18 December 2025 to 24 December 2026 (1,310 results, 177 order wins, 13 stake sales).
From two minutes after the filing to the close, the price changed by -0.50% on average before costs, and rose in 39.80% of cases.

The first two minutes do show how much more swing to expect before the close:

| Move two minutes after the filing | Filings | Then swung another 5%+, up or down | Average change to the close |
|---|---|---|---|
| Fell 2%+ | 127 | 45.67% | -0.52% |
| Fell 0.5% to 2% | 228 | 32.02% | -0.34% |
| Within 0.5% | 666 | 14.26% | -0.33% |
| Rose 0.5% to 2% | 279 | 28.67% | -0.30% |
| Rose 2%+ | 200 | 52.00% | -1.48% |
| All | 1,500 | 27.33% | -0.50% |

This was a one-off test: `backtest.py` does not repeat it, and the dashboard does not show these figures.

## Orders, cancellations and big deals

The Orders and deals tab lists orders won, orders cancelled or changed, and named buyers and sellers in bulk and block deals.
Order values are read from the filing's PDF with `pdftotext`, which comes with Git for Windows. Without it, only values in headlines are used.

`python backtest.py fetch` downloads a year of history into `backtest.db` (well over 15 minutes, safe to stop and rerun).
`python backtest.py` runs the test on filings by NSE-listed companies and writes new weights to `model.json`. Do both every month or so to keep the scores current.

## What a year of history showed

18 December 2025 to 24 December 2026, 250 sessions, NSE filings, stocks with ₹1 crore+ turnover. Moves are against the rest of the market
that day, before brokerage, tax and slippage.

| News | Cases | Moved 5%+ next session | Usual rate | Opening jump | Buy at next open, hold 5 sessions |
|---|---|---|---|---|---|
| Results | 3916 | 27.99% | 6.05% | 0.10% | -1.03% |
| Results, strong | 985 | 31.47% | 7.97% | 2.48% | -1.18% |
| Results, weak | 1206 | 28.03% | 6.78% | -1.88% | -0.86% |
| Order worth 20%+ of market cap | 75 | 32.00% | 7.67% | 4.25% | -1.69% |
| Order worth 5 to 20% | 140 | 20.00% | 6.82% | 2.71% | -0.84% |
| Order worth under 1% | 160 | 4.38% | 5.56% | 0.64% | -1.25% |
| Order cancelled | 14 | 28.57% | 5.82% | 0.11% | -2.30% |

Big orders do move stocks, but the gain is in the opening jump: buying after it lost money on average.
This is one year and only companies still listed today, and 14 cancellations are too few to conclude anything.

## Data

No market data is included in this repository, only weights and totals worked out from it (`model.json`). The scanner downloads it from NSE, BSE and public news feeds to your computer.
Their terms apply to your use of it, so check them before you republish or sell anything built on it. Keep the request delays in place.

## Files

| File | Purpose |
|---|---|
| `scanner.py` | Sources, matching, rules, scoring, Claude |
| `app.py`, `index.html` | Dashboard. Local only, no login: add one before hosting it |
| `backtest.py` | One-year test of what each kind of filing did to the price; orders, cancellations, debt repayments and deals split by size |
| `model.json` | Score weights and the one-year test totals, written by `backtest.py` |
| `key_dates.csv` | Policy dates you can edit |
| `test_scanner.py` | Self-check: `python test_scanner.py` |

## License

MIT, see `LICENSE`.
