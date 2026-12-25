# DalalQuake

**See which Indian stocks could move sharply tomorrow, and why, before the market opens.**

Many big moves on Dalal Street have a first tremor: the filing, order win, stake sale or results date that shows up
before the stock jumps or falls. DalalQuake scans NSE and BSE for those tremors and ranks them.

![Likely movers for the next session, each with a chance, a direction and the news behind it](docs/movers.png)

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
| Does this kind of news really move stocks? | How often it did over the past year, next to the usual rate |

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
2. First time only: `python scanner.py backfill 12` (loads price and filing history, measures the track record)
3. Double-click `start.bat`. The dashboard opens at http://127.0.0.1:8765 and rescans every 15 minutes while the window stays open.
   On macOS or Linux run `python3 app.py --open` (written and tested on Windows only).

## Claude (optional)

If the Claude Code CLI is installed, the scanner runs it (`claude -p`) on your own login, so there is no API key. Runs count toward your plan's usage.
Each run gets no tools, plugins or MCP servers, because it reads text written by strangers.
Automatic scans ask Claude at most once an hour. "Scan now" always asks. Copy `.env.example` to `.env` to change the model or the gap.
If Claude is not signed in or hits a limit, the dashboard says so and scores on measured history only.

## How the chance is worked out

Rate at which stocks of that size move 5%+ against the day's median stock, multiplied by how much more often
stocks moved after the same type of filing and the same volume or price signal. Both come from the Track record tab.
That figure is capped at 40%, because higher scores did not hold up when tested.
Where Claude has read the news, the figure shown is the average of that and Claude's own estimate.
Run `python scanner.py backfill 12` weekly to extend the history.

## Orders, cancellations and big deals

The Orders and deals tab lists orders won, orders cancelled or changed, and named buyers and sellers in bulk and block deals.
Order values are read from the filing's PDF with `pdftotext`, which comes with Git for Windows. Without it, only values in headlines are used.

`python backtest.py fetch` downloads a year of history into `backtest.db` (about 15 minutes, safe to stop and rerun).
`python backtest.py` runs the test. It covers filings by NSE-listed companies. Results show in the Track record tab, and `python scanner.py calibrate` feeds them into the scores.

## What a year of history showed

18 December 2025 to 24 December 2026, 250 sessions, NSE filings, stocks with ₹1 crore+ turnover. Moves are against the rest of the market
that day, before brokerage, tax and slippage.

| News | Cases | Moved 5%+ next session | Usual rate | Opening jump | Buy at next open, hold 5 sessions |
|---|---|---|---|---|---|
| Results | 4195 | 26.41% | 6.08% | 0.09% | -0.96% |
| Order worth 20%+ of market cap | 74 | 32.43% | 7.71% | 4.27% | -1.66% |
| Order worth 5 to 20% | 140 | 20.00% | 6.82% | 2.71% | -0.84% |
| Order worth under 1% | 159 | 4.40% | 5.53% | 0.63% | -1.22% |
| Order cancelled | 14 | 28.57% | 5.82% | 0.11% | -2.30% |

Big orders do move stocks, but the gain is in the opening jump: buying after it lost money on average.
This is one year and only companies still listed today, and 14 cancellations are too few to conclude anything.

## Data

No market data is included in this repository. The scanner downloads it from NSE, BSE and public news feeds to your computer.
Their terms apply to your use of it, so check them before you republish or sell anything built on it. Keep the request delays in place.

## Files

| File | Purpose |
|---|---|
| `scanner.py` | Sources, matching, rules, scoring, Claude |
| `app.py`, `index.html` | Dashboard. Local only, no login: add one before hosting it |
| `backtest.py` | One-year test of what each kind of filing did to the price; orders, cancellations, debt repayments and deals split by size |
| `key_dates.csv` | Policy dates you can edit |
| `test_scanner.py` | Self-check: `python test_scanner.py` |

## License

MIT, see `LICENSE`.
