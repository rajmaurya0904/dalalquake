"""Run: python test_scanner.py"""
import json, sqlite3, tempfile
from pathlib import Path
import scanner as S

S.DB = Path(tempfile.mkdtemp()) / "t.db"
c = S.db()
c.executemany("INSERT INTO stocks VALUES(?,?,?,?,?,?,?)", [
    ("INE002A01018", "RELIANCE", "500325", "Reliance Industries Limited", 1700000, 1, 0),
    ("INE614G01033", "RPOWER", "532939", "Reliance Power Limited", 15000, 0, 0),
    ("INE062A01020", "SBIN", "500112", "State Bank of India", 900000, 1, 0),
    ("INE018A01030", "LT", "500510", "Larsen & Toubro Limited", 500000, 1, 0),
    ("INE111A01011", "GLOBAL", "1", "Global Limited", 100, 0, 0),
    ("INE555A01011", "BAJFINANCE", "5", "Bajaj Finance Limited", 600000, 1, 0),
    ("INE666A01011", "BAJAJHLDNG", "6", "Bajaj Holdings & Investment Limited", 100000, 0, 0),
    ("INE777A01011", "BANKINDIA", "7", "Bank of India", 60000, 1, 0),
    ("INE333A01011", "QUESTLAB", "3", "Quest Laboratories Limited", 100, 0, 0),
    ("INE444A01011", "MAHCORP", "4", "Maharashtra Corporation Limited", 100, 0, 0),
    ("INE222A01011", "BONDADA", "2", "Bondada Engineering Limited", 4000, 0, 0)])
M = S.Matcher(c)
sym = lambda t: [c.execute("SELECT nse FROM stocks WHERE isin=?", (i,)).fetchone()[0] for i in M.find(t)]

# matching
assert sym("Reliance Power jumps 5%") == ["RPOWER"]
assert sym("RIL, SBI and L&T in focus") == ["RELIANCE", "SBIN", "LT"]
assert sym("Global markets fall as oil rises") == []
assert sym("Bondada Engineering shares jump 17% on order") == ["BONDADA"]
assert sym("Quest Global files for IPO") == [] and sym("Quest shares jump") == ["QUESTLAB"]
assert sym("Company reclassifies Naresh Bajaj as promoter") == [] and sym("Bajaj Finance rises") == ["BAJFINANCE"]
assert sym("Reserve Bank of India issues directions") == [] and sym("Bank of India shares fall") == ["BANKINDIA"]
assert sym("Maharashtra onion farmers protest") == []
# classifying
assert S.classify("Oyo parent Prism moves to repay \u20b92,500 crore debt using IPO proceeds") == ("debt repaid", 1) and S.order_value("moves to repay \u20b92,500 crore debt") == 2500
assert S.classify("Notice issued to lenders for prepayment of a minimum amount")[0] == "debt repaid" and S.classify("Repayment of Commercial Paper")[0] == "routine"
assert S.classify("Defaults on the payment of interest/ repayment of principal amount on loans")[0] == "insolvency or default" and S.classify("Zaggle prepaid cards launched")[0] != "debt repaid"
k = lambda t: S.classify(t)[0]
assert k("Closure of Trading Window for financial results") == "routine"
assert k("Bondada bags order worth Rs 5,600 crore") == "order win"
assert k("USFDA issues Form 483 with 5 observations") == "USFDA"
assert k("Board Meeting Intimation for Unaudited Financial Results") == "results date set"      # results are not out yet
assert k("Board meeting scheduled to be held on January 12 to approve results for the quarter") == "results date set" and k("Outcome of Board Meeting: board approved the financial results") == "results"
assert k("Reply to Clarification- Financial results") == "routine"
assert S.classify("CBI raids company offices")[1] == -1
# money, dates, time zones
assert S.crore("order of Rs 5,600 crore and Rs 20 lakh") == 5600
assert S.crore("\u20b9250 million") == 25
assert S.dates_in("on 31/12/2026 or January 5, 2027 or 7th January, 2027 or 29-Dec-2026") == ["2026-12-29", "2026-12-31", "2027-01-05", "2027-01-07"]
assert S.stamp("Fri, 25 Dec 2026 01:47:19 GMT") == "2026-12-25T07:17:19"
assert S.stamp("Thu, 24 Dec 2026 18:45:00") == "2026-12-24T18:45:00"
assert S.stamp("24 Dec, 2026 +0530") == "2026-12-24T18:00:00"
assert k("Amendment or termination of order(s) or contract(s)") == "order amended"
assert k("Amendment or termination of order(s) or contract(s) received a Letter of Termination from SAIL. Contract") == "order cancelled"
assert k("cancellation of Order received from Ellume Energy") == "order cancelled" and k("Revocation of termination of contract") != "order cancelled" and k("Revocation of LOA") == "order cancelled" and k("Update on Revocation of Prohibition Order") != "order cancelled"
assert k("received an order from Assistant Commissioner of Central Tax. Award of Order / Receipt of Order") == "tax demand or litigation"
assert k("Regulation 30 of SEBI (LODR): receipt of order worth Rs 50 crore inclusive of GST") == "order win"
assert k("ABC Ltd: X FUND sold 5000 shares in bulk or block deal") == "bulk deal sell"
# order values and size bands
assert S.crore("P J Towers, 25 Dalal Street") is None and S.crore("worth Rs. 52,56,69,780/-") == 52.567
assert S.order_value("order book stands at Rs 4,100 crore. New orders of approx. Rs.1,000 Crores") == 1000
assert S.order_value("cumulative wins of Rs 250 crore. Broad consideration or size of the order(s) INR 29.34 Crore") == 29.34
assert S.order_value("contract worth USD 5 million") == 45 and S.order_value("no figure") == 0
assert S.label("order win", 30, 100) == "order win (20%+ of market cap)" and S.label("order win", 3, 100) == "order win (1 to 5% of market cap)" and S.label("order win", 0, 100) == "order win"
assert S.both_sides({"bulk deal buy", "bulk deal sell", "results"}) == {"bulk deal, both sides named", "results"}
assert k("Pact to upgrade and operate General Cargo Berth") == "other"
assert S.stamp("25-Dec-2026 12:47:55") == "2026-12-25T12:47:55"
# calendar: the meeting date is kept, the quarter-end date is not
S.forward_dates(c, "INE018A01030", "results", "Board meeting to be held on January 12, 2027 to approve results for the quarter ended December 31, 2026", "BSE announcements", "", "2026-12-24T18:00:00")
S.forward_dates(c, "INE062A01020", "results", "Board Meeting Intimation for results for the quarter ending 31/12/2026", "BSE announcements", "", "2026-12-24T18:00:00")
assert [tuple(r) for r in c.execute("SELECT d,isin,kind FROM events")] == [("2027-01-12", "INE018A01030", "results")]
# scoring: a jumpy stock and strong news both raise the chance, an unknown news type changes nothing, never past the ceiling
calm, wild = ([(a, .02, 1000, 5e7)] * 21 for a in (.005, .06))
assert S.own(calm[:3]) is None and S.own(wild)[2] == 1 and S.own(calm)[2] == 0
W = {"w": [-3, 1] + [0] * 11 + [1, 0, 0], "mean": [S.own(calm)[0]] + [0] * 14, "sd": [1] * 15, "lifts": {"big": 3.0, "order win (20%+ of market cap)": 2.7}}
pr = lambda h, *l: S.predict(W, S.features(S.own(h), 100, "none", l, {"big": 3.0, "dull": .5}))
assert len(S.features(S.own(calm), 100, "none", (), {})) == 15
assert pr(calm) == pr(calm, "never seen") == pr(calm, "dull") < pr(calm, "big") and pr(calm) < pr(wild)
S._latest["model"] = W
# learning finds the pattern it was given, and odds stay right although quiet days are thinned out
import backtest as B, math, random
S.DB = B.LIVE = S.Path(tempfile.mkdtemp()) / "t2.db"
rnd = random.Random(3)
R = []
for n in range(20000):
    jumpy = rnd.random() < .3
    o = [float(jumpy)] + [rnd.random() for _ in range(6)]
    R.append((n // 200, "x", o, 100, "none", {"big"} if n % 20 == 0 else (), rnd.random() < (.3 if n % 20 == 0 else .2 if jumpy else .04)))
m = B.learn(R)
got = lambda j, l=(): S.predict(m, S.features([float(j)] + [.5] * 6, 100, "none", l, m["lifts"]))
assert abs(got(1) - .2) < .03 and abs(got(0) - .04) < .015 and m["lifts"]["big"] > 1.8 and got(0, {"big"}) > .12, (got(1), got(0), got(0, {"big"}), m["lifts"])

# results figures: only the quarter itself is read, compared with the same quarter a year ago
xml = '<in-capmkt:RevenueFromOperations contextRef="FourD" decimals="0">900</in-capmkt:RevenueFromOperations><in-capmkt:RevenueFromOperations contextRef="OneD" decimals="0">120</in-capmkt:RevenueFromOperations><x:ProfitLossForPeriod contextRef="OneD">-5.5</x:ProfitLossForPeriod>'
assert S.result_figures(xml) == (120, -5.5) and S.result_figures("") == (None, None)
assert [S.quarter_ago("2026-03-31", n) for n in (0, 1, 4)] == ["2026-03-31", "2025-12-31", "2025-03-31"] and S.quarter_ago("2026-12-31", 1) == "2026-09-30" and S.quarter_ago("2026-09-30", 0) == "2026-09-30"
F = {("x", "2026-09-30", "C"): (120, 30), ("x", "2025-09-30", "C"): (100, 20), ("x", "2026-06-30", "C"): (110, 25), ("y", "2026-09-30", "C"): (120, -3), ("y", "2025-09-30", "C"): (100, -1), ("z", "2026-09-30", "C"): (1, 1)}
assert S.growth(F.get, "x", "2026-09-30", "C")["verdict"] == "strong results" and S.growth(F.get, "z", "2026-09-30", "C") is None
assert S.growth(F.get, "y", "2026-09-30", "C")["verdict"] == "weak results"        # a wider loss is worse, not growth

# an order headline belongs to the winner, and its own value beats figures in the article
S.save(c, M, "Mint Markets", "Bondada Engineering bags \u20b9103 crore order from State Bank of India", "order book of Rs 25,000 crore", "https://x.in/9", "2026-01-05T10:00:00")
assert [tuple(r) for r in c.execute("SELECT isin,crore FROM items JOIN item_stocks ON item=id WHERE url='https://x.in/9'")] == [("INE222A01011", 103.0)]

# Claude step with a stand-in reply: unknown ids and symbols are dropped, a failure is reported and keeps scores
since = S.last_close(c)
nxt = S.session_after(c, since.date())
ts = (since + S.timedelta(minutes=5)).isoformat()
c.executemany("INSERT INTO prices(d,isin,close,prev,high,low,vol,value) VALUES(?,?,?,?,?,?,?,?)", [(since.date().isoformat(), i, 100, 98, 101, 97, 1e6, 1e8) for i in ("INE222A01011", "INE018A01030")])
S.save(c, M, "ET Markets", "Bondada Engineering bags order worth Rs 5,600 crore", "", "https://x.in/1", ts)
S.save(c, M, "ET Markets", "Cabinet approves record rail spending", "", "https://x.in/2", ts)
hid = c.execute("SELECT id FROM items WHERE title LIKE 'Cabinet%'").fetchone()[0]
def fake(prompt):
    assert "INE222A01011" in prompt and hid in prompt
    v = {"p": 40, "direction": "up", "why": "x"}
    return {"stocks": [{"isin": "INE222A01011", **v}, {"isin": "FAKE", **v}], "knock_on": [{"symbol": "LT", "headline_id": hid, **v}, {"symbol": "NOPE", "headline_id": hid, **v}], "market": ["m"]}, 1.0
assert S.judge(c, M, ask=fake)["status"] == "ok"
assert {r[0] for r in c.execute("SELECT isin FROM verdicts")} == {"INE222A01011", "INE018A01030"}
got = {s["symbol"]: s for s in S.picks(c)["stocks"]}
assert got["BONDADA"]["dir"] == "up" and got["BONDADA"]["cats"] == ["order win (20%+ of market cap)"] and abs(got["BONDADA"]["p"] - (got["BONDADA"]["rule_p"] + .4) / 2) < 1e-9 and got["BONDADA"]["rule_p"] <= .51
S.save(c, M, "ET Markets", "Bondada Engineering wins second order", "", "https://x.in/3", ts)
def broken(_): raise RuntimeError("not signed in")
assert S.judge(c, M, ask=broken)["status"] == "ok"                 # asked moments ago, so not asked again
assert S.judge(c, M, ask=broken, force=True)["status"] == "error"
assert c.execute("SELECT COUNT(*) FROM verdicts").fetchone()[0] == 2

# scorecard: the list is frozen once the market opens, and graded only when prices for that day exist
real, nxt = S.now, nxt.isoformat()
S.now = lambda: S.datetime.fromisoformat(nxt + "T08:59:00")
assert S.save_picks(c) == 2 and S.grade(c)["sessions"] == 0 and S.grade(c)["waiting"] == [nxt]
S.now = lambda: S.datetime.fromisoformat(nxt + "T09:00:00")
assert S.save_picks(c) == 0 and c.execute("SELECT COUNT(*) FROM saved").fetchone()[0] == 2
c.executemany("INSERT INTO prices(d,isin,close,prev,high,low,vol,value) VALUES(?,?,?,?,?,?,?,?)", [(nxt, i, x, 100, x, 99, 1e6, 1e8) for i, x in (("INE222A01011", 110), ("INE018A01030", 100), ("INE062A01020", 100))])
g = S.grade(c)
assert g["sessions"] == 1 and g["groups"]["Top 20, every stock"]["n"] == 2 and g["groups"]["Top 20, every stock"]["sharp"] == 1
assert g["claude"]["n"] == 2 and abs(g["claude"]["Claude only"]["error"] - (.6 ** 2 + .4 ** 2) / 2) < 1e-9 and g["direction"]["Claude"] == {"n": 2, "right": 1}
# market hours: only strong kinds of filing, one row per stock and kind, nothing outside 09:00 to 15:30 or on a holiday
S.now = lambda: S.datetime.fromisoformat(nxt + "T11:00:00")
W["lifts"] |= {"results": 4.0, "weak results": 4.5, "dividend": 1.5}
for src, sub, tm in (("NSE", "Outcome of Board Meeting: financial results for the quarter", "10:05"), ("BSE", "Outcome of Board Meeting: financial results for the quarter", "10:07"), ("NSE", "Financial results", "08:55"), ("NSE", "Dividend declared", "10:30")):
    S.save(c, M, src + " announcements", "Larsen & Toubro Limited: " + sub, "", f"https://x.in/{tm}", f"{nxt}T{tm}:00", ["INE018A01030"])
S._latest.pop("at", None)
assert S.market_open(c) and [(x["symbol"], x["label"], x["ts"][11:16], x["lift"]) for x in S.alerts(c)] == [("LT", "results", "10:05", 4.0)]
q = "2026-09-30"
c.executemany("INSERT INTO results VALUES(?,?,?,?,?,?)", [("INE018A01030", q, "C", f"{nxt}T10:20:00", 100, 5), ("INE018A01030", "2025-09-30", "C", "2025-11-01T10:00:00", 100, 9)])
x = S.alerts(c)[0]
assert (x["label"], x["dir"], x["lift"]) == ("weak results", -1, 4.5)
c.execute("DELETE FROM verdicts")            # Claude's own call would come first
lt = next(s for s in S.picks(c)["stocks"] if s["symbol"] == "LT")
assert lt["dir"] == "down" and "weak results" in lt["cats"] and abs(lt["results"]["profit"] + 4 / 9) < 1e-9
S.now = lambda: S.datetime.fromisoformat(nxt + "T15:30:00")
assert not S.market_open(c)
S.now = lambda: S.datetime.fromisoformat(nxt + "T11:00:00")
S.meta(c, "holidays", {nxt: "holiday"})
assert not S.market_open(c) and S.alerts(c) == []
S.now = real
print("all checks passed")
