# Athelstane Terminal

A market news workstation, dark or light, focused on **NASDAQ / S&P 500**. It scores each story
for market impact, says why in plain English, and writes a short daily digest.
Single Python file, **zero dependencies** (stdlib only). No API keys required.

It pulls free public RSS feeds (CNBC, MarketWatch, Yahoo Finance, Investing.com
and the Federal Reserve) and groups headlines about the same event. For everything else that
can move markets (energy, metals, crops, currencies, war, politics, trade, deals, crypto, health,
housing, shipping, disasters) it adds feeds from Bloomberg, WSJ, FT, specialist sites,
governments and central banks, plus Google News
searches of big publishers. From those, only headlines that match a market topic are kept.

## Run locally

```bash
python market_news.py
```

Then open <http://localhost:8765>.

## Features

- **News Feed**: newest first: time, headline, source, tickers, topic tags (`FED`, `ENR`, `TECH`...)
  and impact. Views: Top, Macro, Equities, Futures, Energy, All. Stories open beside the list, and
  the list keeps your place
- **Daily Digest**: a small newspaper with a lead story and photo, short sections, "Also notable",
  what your radar caught, and "What moved" across about 45 markets. New editions at 7:30am and
  4:30pm US Eastern; the last 10 are kept
- **Outlook**: what to watch next, how far each market may move in a day, and the interest rate path
  traders expect from the Fed
- **Portfolio**: type in your stocks to see their worth, gain or loss, news and upcoming
  earnings. Saved in your browser, or in your account if you sign in
- **Sign in with Google** (optional): your portfolio, watchlist, alerts, colors and text size on all your
  devices. Stored in Supabase, where each person can only read their own row
- **Earnings**: who reports in the next 7 trading days, with expected and actual profit per share
- **Charts**: chart, watchlist, macro board, world indices and sector heatmap
- **Events**: the reports and central bank decisions that can move markets, for the next month,
  each explained in one line
- **Movers** and **World Indices**
- **Market panel** on the right: indices, futures, yields, releases, earnings and your watchlist.
  Pick, reorder or fold its sections
- **Alerts** (prices and headlines, while the site is open) and **Settings** (colors, text size)
- Refreshes by itself (feeds every 1-5 min, screen every 30 s)

### How scoring works

1. Rules score every headline instantly, for free (topic, big-move words, how many
   publishers cover it; opinion and stock-tip articles score lower).
2. With a `GEMINI_API_KEY`, AI re-scores the strongest stories using live prices and the
   calendar, and adds the assets it expects to move (e.g. `Nasdaq +2`, scale -3 to +3).

Scores are estimates, not trading advice. In the digest, prices, links and events come from
the app's own data; the AI only writes the explanations. Photos are free-to-use pictures from
Wikimedia Commons, with credit.

"What moved" shows sigma (σ): today's move divided by that market's normal daily move over
3 months. Around 1 is normal, 2 or more is a big day. For futures, both days use the same
contract month, so a switch to the next month does not look like a move.

### Where the Outlook numbers come from

- **Expected move** = a "fear gauge" (VIX, VXN, MOVE, GVZ, OVX) divided by √252, the usual way to
  turn a yearly figure into one day. It is an estimate.
- **Rate path** = Fed funds futures. A month without a Fed meeting gives the expected rate
  directly; a month with one is split into the days before and after it.

Prices come from Yahoo Finance and can be delayed, so the site always shows when they last traded.

## The look

Every color and size is a variable at the top of the `<style>` block in `market_news.py`. Dark and
light are two sets of the same variables. The layout has three sizes: desktop (menu, news, market
panel), narrower windows (icon menu, panel as a drawer) and phones (bar at the bottom).

## Commands (type in the search box, press Enter)

| Code | Action |
|------|--------|
| `SYMBOL` | Load chart + news (e.g. `AAPL`, `NQ`, `SPX`, `BTC`) |
| `DIG` | Daily digest |
| `OUT` | Outlook |
| `PORT` | Your portfolio |
| `ERN` | Company earnings |
| `IMP` | Top impact news |
| `GP sym` | Graph price for a symbol |
| `DES` / `Q sym` | Quote & description card |
| `MOV` / `MOST` | Top mega-cap gainers & losers on the day |
| `WEI` | World equity indices (global monitor) |
| `ECO` | Economic calendar for the next month |
| `TOP` / `N` | All news &nbsp;·&nbsp; `HOT` — biggest stories &nbsp;·&nbsp; `MKT` — stock market news |
| `CN sym` | Company news for a ticker |
| `MACRO` / `FED` / `TECH` / `FIN` | Jump to a news tab (also `ENERGY`, `FUT`) |
| `W` / `ADD sym` · `DEL sym` | Watchlist add / remove. Stocks and ETFs; `ADD CSPX` finds `CSPX.L` in London by itself |
| `ALRT sym price` | Set a price alert (e.g. `ALRT NQ 30500`) |
| `HELP` | Full function menu |

Any other words search the news. Press `/` for the search box, arrow keys to move through
headlines, `Enter` to open one, `Esc` to close it, `[` for the menu and `]` for the market panel.

## The Events calendar

The 2027 dates are built in, from the White House list of
[Principal Federal Economic Indicators](https://www.whitehouse.gov/wp-content/uploads/2026/10/FY2027-PFEI.pdf)
and the central banks' published meeting dates. Twice a day the app also checks the live schedules
of the BEA, the Census Bureau and the Federal Reserve, which replace any date that has moved.

The Labor Department (jobs, CPI, PPI) has no live check, because its site refuses automated
visits. **Each autumn, add the next year's dates** to `OFFICIAL_2027`, `FED_DECISIONS_2027` and
`CENTRAL_BANKS_2027`. The calendar shows dates only, not forecasts or results.

## Configure

Edit the top of `market_news.py`:

- `FEEDS` — add/remove RSS sources
- `WIDE_FEEDS` — more feeds, filtered to market topics
- `OFFICIAL_FEEDS` — governments and central banks, each with its own topic tag
- `TOPIC_SEARCHES`, `TOPIC_SITES` — Google News searches and the publishers to use
- `HOT_TERMS` — tune which headlines get flagged
- `REFRESH_FAST` / `REFRESH_SLOW` — how often feeds are re-pulled
- `IMPACT_RULES`, `TAG_RULES` — tune the scores and tags
- `MOVE_GROUPS` — markets shown in "What moved"
- `RADAR_TOPICS` — topics the digest watches for you
- `DIGEST_AM`, `DIGEST_PM` — when digests are made (US Eastern time)

Optional environment variables:

- `GEMINI_API_KEY` — free key from <https://aistudio.google.com/apikey>. Turns on AI scores,
  AI digests and article summaries
- `FINNHUB_API_KEY` — free key from <https://finnhub.io/register>. Adds news per company
  and a backup source for the Earnings page
- `SUPABASE_SECRET_KEY` — keeps article summaries, AI scores and digests after a restart. Run `summaries_table.sql`
  in Supabase first. This key can read everything in the project, so set it only on the server
- `CACHE_FILE` — where scores and digests are saved (default `.terminal_cache.json`)

## Deploy (free)

The app reads `$PORT` and binds `0.0.0.0` automatically, so it runs on most
Python hosts unchanged. A `render.yaml` blueprint is included for
[Render](https://render.com)'s free tier — connect this repo as a new
**Web Service** and it deploys automatically.
