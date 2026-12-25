"""One-year test of what each kind of filing did to the share price, with orders, cancellations and big buy/sell deals in detail.

  python backtest.py fetch    download the history into backtest.db (about 15 minutes, safe to stop and rerun)
  python backtest.py sizes    only read order values out of the filings (fetch does this too)
  python backtest.py          run the test and hand the result to the dashboard
"""
import json, random, sys, time
from collections import defaultdict
from datetime import date, datetime, timedelta
from statistics import mean, median
import scanner as S

LIVE = S.DB
S.DB = S.ROOT / "backtest.db"       # history stays out of the live database
SESSIONS = 250                      # about one year of trading
API = "https://www.nseindia.com/api/"


def months(first):
    a, end = date.fromisoformat(first), S.now().date()
    while a <= end:
        b = min((a.replace(day=1) + timedelta(32)).replace(day=1) - timedelta(1), end)
        yield a, b
        a = b + timedelta(1)


def get(url, tries=4):
    for k in range(tries):
        try:
            return S.get(url)
        except (TimeoutError, OSError):
            if k == tries - 1:
                raise
            time.sleep(5 * 2 ** k)


def fetch():
    c = S.db()
    S.load_master(c)
    held = c.execute("SELECT COUNT(DISTINCT d) FROM prices").fetchone()[0]
    for n in range(50, SESSIONS + 41, 40) if held < SESSIONS else [SESSIONS]:
        S.load_prices(c, n)
        print("prices", *c.execute("SELECT COUNT(DISTINCT d),MIN(d) FROM prices").fetchone(), flush=True)
    M, done = S.Matcher(c), set(S.meta(c, "fetched") or [])
    first = c.execute("SELECT d FROM (SELECT DISTINCT d FROM prices ORDER BY d DESC LIMIT ?) ORDER BY d LIMIT 1", (SESSIONS + 1,)).fetchone()[0]

    def finish(key, n):
        done.add(key)
        S.meta(c, "fetched", sorted(done))
        c.commit()
        print(key, n, flush=True)

    # NSE filings and deals, one month per request
    for a, b in months(first):
        span = f"{a:%d-%m-%Y}&to_date={b:%d-%m-%Y}"
        for index in ("equities", "sme"):
            key = f"nse {index} {a} {b}"
            if key in done:
                continue
            n = 0
            for x in json.loads(get(f"{API}corporate-announcements?index={index}&from_date={span}")):
                title, body = f"{x['sm_name']}: {x['desc']}", x["attchmntText"] or ""
                if S.classify(title + " " + body)[0] != "routine":
                    n += S.save(c, M, "NSE announcements", title, body, x["attchmntFile"] or "", S.stamp(x["an_dt"]), [x["sm_isin"]])
            finish(key, n)
        key = f"deals {a} {b}"
        if key not in done:
            got = []
            for kind in ("bulk_deals", "block_deals"):
                got += S.rows(get(f"{API}historicalOR/bulk-block-short-deals?optionType={kind}&from={a:%d-%m-%Y}&to={b:%d-%m-%Y}&csv=true"))
            finish(key, S.save_deals(c, M, got)[0])

    sizes(c)


def sizes(c):
    """Reads the rupee value out of each order or debt filing."""
    left = None
    while S.order_sizes(c, "2000", limit=120, workers=6, only="src='NSE announcements'"):
        was, left = left, c.execute("SELECT COUNT(*) FROM items WHERE cat IN ('order win','order cancelled','order amended','debt repaid') AND crore IS NULL AND url LIKE '%.pdf' AND src='NSE announcements'").fetchone()[0]
        print("filings left to read", left, flush=True)
        if left == was:       # the same files keep failing
            break


# ---------------------------------------------------------------- the test
def cluster_range(xs, reps=1000):
    """95% range of the mean. Whole days are redrawn, since cases on one day move together."""
    by = defaultdict(list)
    for d, x in xs:
        by[d].append(x)
    days, rnd = [(sum(v), len(v)) for v in by.values()], random.Random(1)
    if len(days) < 5:
        return None
    m = []
    for _ in range(reps):
        s = rnd.choices(days, k=len(days))
        m.append(sum(a for a, _ in s) / sum(n for _, n in s))
    m.sort()
    return [m[int(reps * .025)], m[int(reps * .975)]]


def cases(c, alld, caps):
    """One case per stock and announcement: {isin, label, first session, whether the market was shut when it came out}."""
    at = {d: k for k, d in enumerate(alld)}
    after = {}

    def place(ts):
        """(index of the first session that can react, filed while the market was shut)"""
        d, t = ts[:10], ts[11:16]
        if d in at and "09:00" <= t < "15:30":
            return at[d], False
        if d not in after:
            after[d] = next((k for k, x in enumerate(alld) if x > d), None)
        return (at[d], True) if d in at and t < "09:00" else (after[d], True)

    out, last, deals, results = [], {}, defaultdict(float), set()
    for r in c.execute("SELECT ts,cat,crore,isin,title,body,url FROM items JOIN item_stocks ON item=id "
                       "WHERE cat NOT IN ('routine','other') AND src!='BSE announcements' ORDER BY ts"):
        k, shut = place(r["ts"])
        if k is None:
            continue
        i, cat = r["isin"], r["cat"]
        if cat == "results":
            results.add((i, k))
        if cat.startswith("bulk"):
            deals[i, k, cat] += r["crore"] or 0
        else:
            t = datetime.fromisoformat(r["ts"])
            old = last.get((i, cat))
            if old and t - old["t"] < timedelta(1):         # the same order filed on the other exchange, or repeated
                old["cr"] = max(old["cr"], r["crore"] or 0)
                continue
            last[i, cat] = x = {"i": i, "cat": cat, "k": k, "shut": shut, "t": t, "cr": r["crore"] or 0, "text": f"{r['title']}. {r['body']}"[:420], "url": r["url"]}
            out.append(x)
    for (i, k, cat), cr in deals.items():
        other = "bulk deal sell" if cat.endswith("buy") else "bulk deal buy"
        if (i, k, other) not in deals:
            out.append({"i": i, "cat": cat, "k": k, "shut": True, "cr": cr})
        elif cat.endswith("buy"):
            out.append({"i": i, "cat": "bulk deal, both sides named", "k": k, "shut": True, "cr": 0})
    out = [x for x in out if x["cat"] == "results" or (x["i"], x["k"]) not in results]       # results the same evening would take the credit
    for x in out:
        x["label"] = S.label(x["cat"], x["cr"], caps(x["i"], x["k"] - 1))
    return out


def run():
    c = S.db()
    S.reclassify(c)
    c.commit()
    alld = [r[0] for r in c.execute("SELECT DISTINCT d FROM prices ORDER BY d")]
    at, H = {d: k for k, d in enumerate(alld)}, defaultdict(dict)
    for r in c.execute("SELECT d,isin,open,close,prev,value FROM prices"):
        H[r["isin"]][at[r["d"]]] = (r["open"], r["close"], r["prev"], r["value"])
    sig = S.market_signals(c)
    # Today's market cap, walked back with the price, so a stock that has since doubled is not sized as if it already had
    now_cap, capd = {r["isin"]: r["mcap"] for r in c.execute("SELECT isin,mcap FROM stocks")}, {}
    for i, h in H.items():
        x, m = now_cap.get(i), {}
        for k in sorted(h, reverse=True):
            m[k] = x
            g = h[k][1] / h[k][2]
            if x and .7 < g < 1.3:
                x /= g
        capd[i] = m
    caps = lambda i, k: capd.get(i, {}).get(k)
    start = max(21, len(alld) - SESSIONS)

    # Every tradable stock on every session: what it did, against the middle stock that day
    F, cell, HOLD = {}, defaultdict(lambda: [0, 0]), 5
    for k in range(start, len(alld)):
        day = {}
        for i, h in H.items():
            if k not in h or k - 1 not in h or h[k - 1][3] < 1e7 or not h[k][0]:
                continue
            o, cl, pv, _ = h[k]
            e = k + HOLD - 1
            if abs(cl / pv - 1) >= .3:      # split or bonus not adjusted in the file
                continue
            hold = h[e][1] / o - 1 if e in h and all(j in h and abs(h[j][1] / h[j][2] - 1) < .3 for j in range(k, e + 1)) else None
            day[i] = [cl / pv - 1, o / pv - 1, cl / o - 1, hold]
        if len(day) < 100:
            continue
        # A move is judged against the middle stock, as in the live scores. A purchase is judged against the average
        # stock: averages run above the middle, so the middle would make buying anything look good.
        md = [(median if j < 2 else mean)([v[j] for v in day.values() if v[j] is not None] or [0]) for j in range(4)]
        for i, v in day.items():
            key = (S.size(caps(i, k - 1)), sig[alld[k - 1]].get(i, ("none",))[0])
            v = F[i, k] = [None if x is None else x - m for x, m in zip(v, md)] + [key]
            cell[key][0] += 1
            cell[key][1] += abs(v[0]) >= S.SHARP

    G, gone = defaultdict(list), []
    names = {r["isin"]: (r["nse"] or r["bse"], r["name"]) for r in c.execute("SELECT * FROM stocks")}
    for x in cases(c, alld, caps):
        k = x["k"]
        if k < start:
            continue
        react = F.get((x["i"], k)) if x["shut"] else None               # filed in market hours: the day's move mixes before and after
        entry = F.get((x["i"], k if x["shut"] else k + 1))              # first opening price after the filing
        if x["cat"] == "order cancelled" and (react or entry):
            m = F.get((x["i"], k))
            cap = caps(x["i"], k - 1)
            gone.append({"ts": x["t"].isoformat(), "symbol": names.get(x["i"], ("", ""))[0], "name": names.get(x["i"], ("", ""))[1], "text": x["text"], "url": x["url"], "crore": x["cr"], "share": x["cr"] / cap if x["cr"] and cap else None,
                         "shut": x["shut"], "session": alld[k], "move": m and m[0], "day": entry and entry[2], "hold": entry and entry[3]})
        if react or entry:
            for l in {x["label"], x["cat"] + ", all"} if x["cat"] in S.BANDS else {x["cat"]}:
                G[l].append((k, react, entry))
    cut = start + (len(alld) - start) * 6 // 10

    def rate(v):
        n, h = len(v), sum(abs(r[0]) >= S.SHARP for _, r in v)
        e = sum(cell[r[4]][1] / cell[r[4]][0] for _, r in v)
        return {"n": n, "sharp": h, "expected": e, "sharp_up": sum(r[0] >= S.SHARP for _, r in v), "up": sum(r[0] > 0 for _, r in v), "lift": (h + 5) / (e + 5)}
    out = {}
    for l, v in G.items():
        R = [(k, r) for k, r, _ in v if r]
        col = lambda j: [(k, e[j]) for k, _, e in v if e and e[j] is not None]
        o = rate(R)
        o |= {"early": rate([x for x in R if x[0] < cut]), "late": rate([x for x in R if x[0] >= cut]), "gap": mean(r[1] for _, r in R) if R else None}
        for name, j in (("day", 2), ("hold", 3)):
            xs = col(j)
            o[name] = {"n": len(xs), "mean": mean(x for _, x in xs) if xs else None, "median": median(x for _, x in xs) if xs else None,
                       "won": sum(x > 0 for _, x in xs), "range": cluster_range(xs)}
        out[l] = o
    every = [v for v in F.values()]
    bt = {"first": alld[start], "last": alld[-1], "sessions": len(alld) - start, "split": alld[cut], "hold": HOLD, "stock_days": len(every),
          "all_sharp": sum(abs(v[0]) >= S.SHARP for v in every), "groups": out, "cancelled": sorted(gone, key=lambda x: x["ts"], reverse=True), "at": S.now().isoformat()}
    S.DB = LIVE
    live = S.db()
    S.meta(live, "bt", bt)
    live.commit()
    return bt


def show(bt):
    pc = lambda x: "" if x is None else f"{x * 100:.2f}%"
    print(f"{bt['first']} to {bt['last']}, {bt['sessions']} sessions; all stock-days {bt['stock_days']}, moved 5%+ {bt['all_sharp']} ({pc(bt['all_sharp'] / bt['stock_days'])})")
    for x in bt["cancelled"]:
        print(x["ts"][:16], x["symbol"], x["crore"], pc(x["share"]), "shut" if x["shut"] else "open", "| move", pc(x["move"]), "| buy open to close", pc(x["day"]), "| hold", pc(x["hold"]), "|", x["text"][:170])
    print("group | cases | 5%+ | rate | expected | lift | early lift n | late lift n | up | gap | open to close n mean range | hold n mean median won range")
    for l, o in sorted(bt["groups"].items(), key=lambda x: -x[1]["lift"]):
        n = o["n"] or 1
        g = lambda t: f"{t['n']} {pc(t['mean'])} med {pc(t['median'])} won {pc(t['won'] / (t['n'] or 1))} [{', '.join(pc(x) for x in t['range'] or [])}]"
        print(f"{l} | {o['n']} | {o['sharp']} | {pc(o['sharp'] / n)} | {pc(o['expected'] / n)} | {o['lift']:.2f} | {o['early']['lift']:.2f} ({o['early']['n']}) | {o['late']['lift']:.2f} ({o['late']['n']}) | {pc(o['up'] / n)} | {pc(o['gap'])} | {g(o['day'])} | {g(o['hold'])}")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    {"fetch": fetch, "sizes": lambda: sizes(S.db())}.get("".join(sys.argv[1:2]), lambda: show(run()))()
