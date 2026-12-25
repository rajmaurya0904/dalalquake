"""One-year test of what each kind of filing did to the share price, with orders, cancellations and big buy/sell deals in detail.

  python backtest.py fetch    download the history into backtest.db (about 15 minutes, safe to stop and rerun)
  python backtest.py sizes    only read order values out of the filings (fetch does this too)
  python backtest.py figures  only read sales and profit out of the results filings (fetch does this too)
  python backtest.py          run the test and hand the result to the dashboard
"""
import json, math, random, sys, time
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
    figures(c)


def figures(c):
    """Sales and profit from every results filing, group accounts where the company has them. Starts with the quarter to March 2025, the first in this format."""
    M, F = S.Matcher(c), []
    liquid = {r[0] for r in c.execute("SELECT DISTINCT isin FROM prices WHERE value>=1e7")}
    a = date(2025, 4, 1)
    while a <= S.now().date():
        b = a + timedelta(6)
        F += [f for f in S.result_filings(f"from_date={a:%d-%m-%Y}&to_date={b:%d-%m-%Y}") if M.code.get(f["symbol"]) in liquid]
        a = b + timedelta(1)
    group = {(f["symbol"], f["q"]) for f in F if f["basis"] == "Consolidated"}
    F = [f for f in F if f["basis"] == "Consolidated" or (f["symbol"], f["q"]) not in group]
    print("results filings", len(F), flush=True)
    for k in range(0, len(F), 400):
        S.read_results(c, M, F[k:k + 400], workers=5)
        print("results read", k + 400, "of", len(F), flush=True)
    S.DB = LIVE         # the live scan compares against the same old quarters
    live = S.db()
    live.executemany("INSERT OR IGNORE INTO results VALUES(?,?,?,?,?,?)", [tuple(r) for r in c.execute("SELECT * FROM results")])
    live.commit()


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


def fit(X, y):
    """Logistic regression by Newton's method. X is a list of rows."""
    C = [list(v) for v in zip(*X)]
    m = [mean(v) for v in C]
    s = [math.sqrt(max(0, math.sumprod(v, v) / len(v) - a * a)) for v, a in zip(C, m)]
    s = [b if b > 1e-6 else 1.0 for b in s]                 # a column that never changes
    C = [[1.0] * len(y)] + [[(x - a) / b for x in v] for v, a, b in zip(C, m, s)]
    w, n = [0.0] * len(C), len(C)
    for _ in range(20):
        z = [0.0] * len(y)
        for b, v in zip(w, C):
            z = [a + b * x for a, x in zip(z, v)]
        p = [1 / (1 + math.exp(-max(-30, min(30, a)))) for a in z]
        r, q = [a - b for a, b in zip(y, p)], [a * (1 - a) for a in p]
        g = [math.sumprod(v, r) - (b if j else 0) for j, (v, b) in enumerate(zip(C, w))]
        A = [[0.0] * n + [g[j]] for j in range(n)]
        for j in range(n):
            qv = [a * b for a, b in zip(q, C[j])]
            for k in range(j, n):
                A[j][k] = A[k][j] = math.sumprod(qv, C[k]) + (j == k and j > 0)
        for j in range(n):                                  # solve A d = g
            k = max(range(j, n), key=lambda k: abs(A[k][j]))
            A[j], A[k] = A[k], A[j]
            for k in range(n):
                if k != j:
                    f = A[k][j] / A[j][j]
                    A[k] = [a - f * b for a, b in zip(A[k], A[j])]
        d = [A[j][n] / A[j][j] for j in range(n)]
        w = [a + b for a, b in zip(w, d)]
        if max(map(abs, d)) < 1e-6:
            break
    return {"w": w, "mean": m, "sd": s}


def learn(R):
    """R: (session, stock, own-history features, size, signal, news labels, moved 5%+). News is weighed on top of what the stock's own trading explains."""
    # Every big move, but only one quiet day in four: a quarter of the work, and shifting the intercept puts the odds right again.
    rnd = random.Random(1)
    few = [r for r in R if r[6] or rnd.random() < .25]

    def odds(rows):
        m = fit(rows, [float(r[6]) for r in few])
        m["w"][0] += math.log(.25)
        return m
    quiet = odds([S.features(*r[2:5]) for r in few])
    T = defaultdict(lambda: [0.0, 0.0])
    for r in R:
        if r[5]:
            e = S.predict(quiet, S.features(*r[2:5]))
            for l in r[5]:
                T[l][0] += r[6]
                T[l][1] += e
    lifts = {l: (h + 5) / (e + 5) for l, (h, e) in T.items()}
    return {"lifts": lifts, **odds([S.features(*r[2:6], lifts) for r in few])}


def score(m, r):
    return S.predict(m, S.features(*r[2:6], m["lifts"]))


def train(R, cut, days):
    """Learns on the earlier sessions, checks on the later ones it has not seen, then learns on everything for daily use."""
    m, by = learn([r for r in R if r[0] < cut]), defaultdict(list)
    for r in R:
        if r[0] >= cut:
            by[r[0]].append((score(m, r), r[2][-1], bool(r[5]), r[6]))
    check = {"first": days[cut], "last": days[-1], "sessions": len(by), "all": [sum(map(len, by.values())), sum(x[3] for v in by.values() for x in v)], "top": {}, "bands": []}
    for name, keep in (("every stock", lambda x: True), ("only stocks with news", lambda x: x[2])):
        top = [x for v in by.values() for x in sorted(filter(keep, v), reverse=True)[:20]]
        check["top"][name] = {"n": len(top), "sharp": sum(x[3] for x in top), "said": sum(x[0] for x in top)}
    every = [x for v in by.values() for x in v]
    for lo, hi in ((0, .02), (.02, .05), (.05, .1), (.1, .2), (.2, .3), (.3, .4), (.4, 1)):
        v = [x for x in every if lo <= x[0] < hi]
        if v:
            check["bands"].append({"lo": lo, "hi": hi, "n": len(v), "said": mean(x[0] for x in v), "got": mean(x[3] for x in v)})
    return learn(R) | {"check": check, "first": days[min(r[0] for r in R)], "last": days[-1], "at": S.now().isoformat()}


RESULTS = {"results", "results due", "strong results", "weak results", "results in between"}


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

    out, last, deals, results, due, seen = [], {}, defaultdict(float), set(), set(), set()
    figs = {tuple(r)[:3]: tuple(r)[3:] for r in c.execute("SELECT isin,q,basis,rev,pat FROM results")}
    for r in c.execute("SELECT * FROM results ORDER BY basis,at").fetchall():     # C, the whole group's figures, before S
        if (r["isin"], r["q"]) in seen:
            continue
        g, (k, shut) = S.growth(figs.get, r["isin"], r["q"], r["basis"]), place(r["at"])
        if g and k is not None:
            seen.add((r["isin"], r["q"]))
            out.append({"i": r["isin"], "cat": g["verdict"] or "results in between", "k": k, "shut": shut, "t": datetime.fromisoformat(r["at"]), "cr": 0, "text": "", "url": "", "q": r["q"]})
    for r in c.execute("SELECT ts,cat,crore,isin,title,body,url FROM items JOIN item_stocks ON item=id "
                       "WHERE cat NOT IN ('routine','other') AND src!='BSE announcements' ORDER BY ts"):
        k, shut = place(r["ts"])
        if k is None:
            continue
        i, cat = r["isin"], r["cat"]
        if cat == "results":
            results.add((i, k))
            if r["ts"][:10] in at and r["ts"][11:16] >= "09:00" and (i, r["ts"][:10]) not in due:     # the date is announced days ahead
                due.add((i, r["ts"][:10]))
                out.append({"i": i, "cat": "results due", "k": at[r["ts"][:10]], "shut": True, "t": datetime.fromisoformat(r["ts"]), "cr": 0, "text": "", "url": ""})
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
    out = [x for x in out if x["cat"] in RESULTS or (x["i"], x["k"]) not in results]       # results the same evening would take the credit
    for x in out:
        x["label"] = S.label(x["cat"], x["cr"], caps(x["i"], x["k"] - 1))
    return out


def run():
    c = S.db()
    S.reclassify(c)
    c.commit()
    alld = [r[0] for r in c.execute("SELECT DISTINCT d FROM prices ORDER BY d")]
    at, H = {d: k for k, d in enumerate(alld)}, defaultdict(dict)
    for r in c.execute("SELECT * FROM prices"):
        H[r["isin"]][at[r["d"]]] = (r["open"], r["close"], r["prev"], r["value"], (r["high"] - r["low"]) / r["prev"], r["vol"])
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
            o, cl, pv = h[k][:3]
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
    said = defaultdict(set)
    for x in cases(c, alld, caps):
        k = x["k"]
        if k < start:
            continue
        if x["shut"]:
            said[x["i"], k].add(x["label"])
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
    abn, R, nse = S.abnormal(c), [], {r["isin"] for r in c.execute("SELECT isin FROM stocks WHERE nse IS NOT NULL")}
    for (i, k), v in F.items():
        h = H[i]
        o = i in nse and S.own([(abn[alld[j]].get(i, (None,))[0], min(.4, h[j][4]), h[j][5], h[j][3]) for j in range(k - 21, k) if j in h])
        if o:
            R.append((k, i, o, caps(i, k - 1), v[4][1], said.get((i, k), ()), abs(v[0]) >= S.SHARP))
    model = train(R, cut, alld)
    S.MODEL_FILE.write_text(json.dumps(model | {"bt": {k: v for k, v in bt.items() if k != "cancelled"}}, indent=1), encoding="utf-8")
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
    {"fetch": fetch, "sizes": lambda: sizes(S.db()), "figures": lambda: figures(S.db())}.get("".join(sys.argv[1:2]), lambda: show(run()))()
