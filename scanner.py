"""
Early-Moves crypto scanner: Delta Exchange India (perpetuals) + CoinDCX (USDT spot).
7 clues, each scored -2..+2: vol, coil, flow, rs, orb, level, pos. Alerts via Telegram.
Run once:   python scanner.py
Loop 24/7:  python scanner.py --loop        (every SCAN_EVERY_MIN minutes)
Env vars (optional): TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
NOTE: endpoints were taken from public docs but not live-tested here; use --dry first.
"""
import os, sys, time, json, statistics as st
from concurrent.futures import ThreadPoolExecutor
import requests

# ============ CONFIG ============
TOP_N_DELTA   = 60      # top perpetuals by 24h turnover
TOP_N_COINDCX = 60      # top USDT pairs by 24h volume
INTERVAL      = "5m"
BARS          = 300     # ~25h of 5m candles
EARLY_MIN     = 10      # score >= this -> EARLY UP / EARLY DOWN
SIDE_MIN      = 8       # score >= this -> UP / DOWN
ALERT_MIN     = 8       # only alert at or above this
SCAN_EVERY_MIN = 5
REPEAT_MIN = 60          # re-alert the same coin after this many minutes
SCORE_JUMP = 2           # ...or sooner if its score moves by this much (or the side flips)
HEARTBEAT_HOURS = 6      # "scanner alive" message if nothing else was sent for this long
MIN_TURNOVER_USD = 300_000   # skip thin markets (24h turnover in USD)
EXCLUDE = {"PAXG","XAUT","SLVON","TQQQ","NVDA","TSLA","AAPL","MSTR","SPY","QQQ",
           "USDC","FDUSD","TUSD","DAI","USDT"}   # tokenized stocks/gold + stablecoins
WORKERS       = 4       # keep low to respect rate limits
STATE_FILE    = "state.json"
DELTA = "https://api.india.delta.exchange"
DCX   = "https://api.coindcx.com"
DCXP  = "https://public.coindcx.com"
# =================================

S = requests.Session()
S.headers["User-Agent"] = "early-moves-scanner/1.0"

def get(url, **kw):
    for i in range(3):
        try:
            r = S.get(url, timeout=15, **kw)
            if r.status_code == 429:
                time.sleep(1.5 * (i + 1)); continue
            r.raise_for_status()
            return r.json()
        except Exception:
            time.sleep(0.7 * (i + 1))
    return None

def base_coin(sym):
    s = sym.upper().split("-")[-1].split("_")[0]
    for q in ("BUSD", "USDT", "USD"):
        if s.endswith(q) and len(s) > len(q): return s[:-len(q)]
    return s

def keep(sym, turnover):
    if turnover < MIN_TURNOVER_USD: return False
    if sym.upper().endswith("BUSD"): return False       # tokenized stocks on Delta
    return base_coin(sym) not in EXCLUDE

# ---------- data: Delta India ----------
def delta_universe():
    j = get(f"{DELTA}/v2/tickers", params={"contract_types": "perpetual_futures"})
    rows = (j or {}).get("result", [])
    out = []
    for t in rows:
        try:
            out.append(dict(sym=t["symbol"], turnover=float(t.get("turnover_usd") or t.get("turnover") or 0),
                            oi=float(t.get("oi") or 0), price=float(t.get("close") or t.get("mark_price") or 0)))
        except Exception:
            pass
    out = [x for x in out if keep(x["sym"], x["turnover"])]
    out.sort(key=lambda x: x["turnover"], reverse=True)
    return out[:TOP_N_DELTA]

def delta_candles(sym):
    end = int(time.time()); start = end - BARS * 300
    j = get(f"{DELTA}/v2/history/candles",
            params={"resolution": INTERVAL, "symbol": sym, "start": start, "end": end})
    res = (j or {}).get("result") or []
    c = [dict(t=int(x["time"]), o=float(x["open"]), h=float(x["high"]), l=float(x["low"]),
              c=float(x["close"]), v=float(x["volume"])) for x in res]
    c.sort(key=lambda x: x["t"])
    return c[:-1]          # drop the still-forming candle

# ---------- data: CoinDCX ----------
def dcx_universe():
    det = get(f"{DCX}/exchange/v1/markets_details") or []
    tick = get(f"{DCX}/exchange/ticker") or []
    vol = {}
    for t in tick:
        try: vol[t["market"]] = float(t.get("volume") or 0) * float(t.get("last_price") or 0)
        except Exception: pass
    out = []
    for m in det:
        if m.get("status") != "active" or m.get("base_currency_short_name") != "USDT":
            continue
        name, pair = m.get("coindcx_name"), m.get("pair")
        if pair and name in vol:
            out.append(dict(sym=pair, turnover=vol[name], oi=0.0))
    out = [x for x in out if keep(x["sym"], x["turnover"])]
    out.sort(key=lambda x: x["turnover"], reverse=True)
    return out[:TOP_N_COINDCX]

DCX_DEBUG = {}

def agg5(c1):
    """Aggregate sorted 1m candles into 5m candles; drop the still-forming last one."""
    b = {}
    for x in c1:
        k = x["t"] // 300 * 300
        if k not in b:
            b[k] = dict(t=k, o=x["o"], h=x["h"], l=x["l"], c=x["c"], v=x["v"], oi=0.0)
        else:
            y = b[k]; y["h"] = max(y["h"], x["h"]); y["l"] = min(y["l"], x["l"])
            y["c"] = x["c"]; y["v"] += x["v"]
    out = [b[k] for k in sorted(b)]
    return out[1:-1] if len(out) > 2 else []     # drop partial first and forming last

def dcx_candles(pair):
    r = None
    for i in range(2):
        try:
            r = S.get(f"{DCXP}/market_data/candles",
                      params={"pair": pair, "interval": "1m", "limit": 1000}, timeout=15)
        except Exception as e:
            DCX_DEBUG.setdefault("err", type(e).__name__); return []
        if r.status_code != 429: break
        time.sleep(2)
    try: j = r.json()
    except Exception: j = None
    if r.status_code != 200 or not isinstance(j, list):
        DCX_DEBUG.setdefault("err", f"HTTP {r.status_code} {r.text[:90]!r} for {pair}"); return []
    c = []
    for x in j:
        try:
            t = int(x["time"]); t = t // 1000 if t > 10**12 else t
            c.append(dict(t=t, o=float(x["open"]), h=float(x["high"]), l=float(x["low"]),
                          c=float(x["close"]), v=float(x["volume"]), oi=0.0))
        except Exception:
            DCX_DEBUG.setdefault("parse", f"{pair} sample {str(x)[:90]!r}"); return []
    c = agg5(sorted(c, key=lambda x: x["t"]))
    if len(c) < 120: DCX_DEBUG.setdefault("short", f"{pair} only {len(c)} bars")
    return c

# ---------- the 7 clues (each returns -2..+2, or None if n/a) ----------
def sgn(x): return 1 if x > 0 else -1 if x < 0 else 0

def clue_vol(c):
    base = st.median([x["v"] for x in c[-49:-1]]) or 1e-9
    r = c[-1]["v"] / base
    d = sgn(c[-1]["c"] - c[-1]["o"])
    return d * (2 if r >= 3 else 1 if r >= 2 else 0)

def clue_coil(c):
    rng = lambda xs: max(x["h"] for x in xs) - min(x["l"] for x in xs)
    prior = c[-13:-1]
    avg_bar = st.mean(x["h"] - x["l"] for x in c[-100:]) or 1e-9
    if rng(prior) / (avg_bar * 12 ** 0.5 * 2.2) > 0.7: return 0     # not compressed
    last = c[-1]["c"]
    hi, lo = max(x["h"] for x in prior), min(x["l"] for x in prior)
    return 2 if last > hi else -2 if last < lo else 0

def clue_flow(c):
    num = den = 0.0
    for x in c[-3:]:
        r = (x["h"] - x["l"]) or 1e-9
        num += (x["c"] - x["o"]) / r * x["v"]; den += x["v"]
    f = num / (den or 1e-9)
    return sgn(f) * (2 if abs(f) > 0.7 else 1 if abs(f) > 0.4 else 0)

def ret(c, n=12): return (c[-1]["c"] / c[-1 - n]["c"] - 1) * 100

def clue_rs(c, btc_ret):
    d = ret(c) - btc_ret
    return sgn(d) * (2 if abs(d) > 1.0 else 1 if abs(d) > 0.5 else 0)

def clue_orb(c):
    day0 = c[-1]["t"] - c[-1]["t"] % 86400                       # UTC day open
    bars = [x for x in c if x["t"] >= day0]
    if len(bars) < 8: return 0                                    # range not formed yet
    orb = bars[:6]                                                # first 30 min
    hi, lo = max(x["h"] for x in orb), min(x["l"] for x in orb)
    atr = st.mean(x["h"] - x["l"] for x in c[-30:]) or 1e-9
    p = c[-1]["c"]
    if p > hi: return 2 if p - hi > 0.5 * atr else 1
    if p < lo: return -2 if lo - p > 0.5 * atr else -1
    return 0

def clue_level(c):
    ref = c[-288:-12] if len(c) > 300 else c[:-12]
    hi, lo = max(x["h"] for x in ref), min(x["l"] for x in ref)
    p = c[-1]["c"]
    if p > hi: return 2
    if p < lo: return -2
    if (hi - p) / p < 0.003: return 1
    if (p - lo) / p < 0.003: return -1
    return 0

def clue_pos(price_move, oi_now, oi_prev):
    if not oi_prev or not oi_now: return None
    ch = (oi_now / oi_prev - 1) * 100
    if ch <= 0.5: return 0
    return sgn(price_move) * (2 if ch > 2 else 1)

def score(clues):
    vals = [v for v in clues.values() if v is not None]
    up = sum(v for v in vals if v > 0); dn = -sum(v for v in vals if v < 0)
    s = max(up, dn); side = "UP" if up >= dn else "DOWN"
    if s >= EARLY_MIN: side = "EARLY " + side
    elif s < SIDE_MIN: side = "-"
    return s, up, dn, side

# ---------- scan ----------
def direction(side):
    return "UP" if "UP" in side else "DOWN"

def levels(c, d):
    """Mechanical entry/stop/targets from the last hour's swing and ATR (an estimate, not advice)."""
    last = c[-1]["c"]
    trs = [max(x["h"] - x["l"], abs(x["h"] - c[i - 1]["c"]), abs(x["l"] - c[i - 1]["c"]))
           for i, x in enumerate(c) if i > 0][-14:]
    atr = st.mean(trs)
    recent = c[-12:]
    if d == "DOWN":
        sl = max(max(x["h"] for x in recent) + 0.25 * atr, last + atr)
        risk = sl - last; t1, t2 = last - risk, last - 2 * risk
    else:
        sl = min(min(x["l"] for x in recent) - 0.25 * atr, last - atr)
        risk = last - sl; t1, t2 = last + risk, last + 2 * risk
    return dict(entry=last, sl=sl, t1=t1 if t1 > 0 else None, t2=t2 if t2 > 0 else None,
                risk_pct=risk / last * 100)

def fmt(p):
    return "-" if p is None else f"{p:.5g}"

def merge_hits(hits):
    """One entry per coin: the highest score is primary; the same coin on the other exchange is listed as 'also'."""
    groups = {}
    for r in hits:
        r["base"] = base_coin(r["sym"])
        groups.setdefault(r["base"], []).append(r)
    out = []
    for base, rs in groups.items():
        rs.sort(key=lambda r: (r["score"], r["src"] == "DELTA"), reverse=True)
        p = rs[0]
        p["also"] = [(x["src"], x["sym"], x["score"], x["side"]) for x in rs[1:]]
        out.append(p)
    out.sort(key=lambda r: r["score"], reverse=True)
    return out

def _scan_one(src, item, btc_ret, state):
    c = (delta_candles if src == "DELTA" else dcx_candles)(item["sym"])
    if len(c) < 120: return None
    clues = dict(vol=clue_vol(c), coil=clue_coil(c), flow=clue_flow(c), rs=clue_rs(c, btc_ret),
                 orb=clue_orb(c), level=clue_level(c), pos=None)
    if src == "DELTA":
        clues["pos"] = clue_pos(ret(c, 3), item["oi"], state.get(item["sym"]))
    s, up, dn, side = score(clues)
    lv = levels(c, "UP" if up >= dn else "DOWN")
    return dict(src=src, sym=item["sym"], price=c[-1]["c"], score=s, up=up, dn=dn, side=side, clues=clues, lv=lv)

def scan_one(src, item, btc_ret, state):
    try:
        return _scan_one(src, item, btc_ret, state)
    except Exception as e:
        print("skip", item.get("sym"), type(e).__name__)
        return None

def telegram(msg):
    tok, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        print(msg); return
    for i in range(4):
        try:
            r = S.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                       data={"chat_id": chat, "text": msg[:4000]}, timeout=20)
            if r.status_code == 200: return
            print("telegram status", r.status_code, r.text[:200])
        except Exception as e:
            print("telegram error:", type(e).__name__)
        time.sleep(3 * (i + 1))
    print("telegram failed; printing instead:\n" + msg)

def decide_alerts(hits, old, now):
    """Return (to_alert, new_alert_state). to_alert: list of (hit, tag)."""
    to_alert, new = [], {}
    for r in hits:
        k = r["base"]
        p = old.get(k)
        if p is None:
            tag = "NEW"
        elif direction(p["side"]) != direction(r["side"]):
            tag = f"FLIP from {direction(p['side'])}"
        elif abs(r["score"] - p["score"]) >= SCORE_JUMP:
            tag = f"was {p['score']}"
        elif now - p["t"] >= REPEAT_MIN * 60:
            tag = "STILL ON"
        else:
            new[k] = p                       # quiet repeat: keep last alerted record
            continue
        to_alert.append((r, tag))
        new[k] = dict(score=r["score"], side=r["side"], t=now)
    return to_alert, new

def run_once():
    state = {}
    if os.path.exists(STATE_FILE):
        try: state = json.load(open(STATE_FILE))
        except Exception: pass
    du, cu = delta_universe(), dcx_universe()
    print(f"universe: delta={len(du)} coindcx={len(cu)}")
    try: bc = delta_candles("BTCUSD")
    except Exception: bc = []
    btc_ret = ret(bc) if len(bc) > 20 else 0.0
    jobs = [("DELTA", i) for i in du] + [("DCX", i) for i in cu]
    with ThreadPoolExecutor(WORKERS) as ex:
        res = [r for r in ex.map(lambda a: scan_one(a[0], a[1], btc_ret, state.get("oi", {})), jobs) if r]
    now = time.time()
    res.sort(key=lambda r: r["score"], reverse=True)
    hits = merge_hits([r for r in res if r["score"] >= ALERT_MIN])
    to_alert, new_alerts = decide_alerts(hits, state.get("alerts", {}), now)
    nd = sum(1 for r in res if r["src"] == "DELTA"); nc = sum(1 for r in res if r["src"] == "DCX")
    head = (f"Early moves {time.strftime('%d-%b %H:%M UTC', time.gmtime())}  (BTC 1h {btc_ret:+.2f}%)\n"
            f"Scanned: Delta {nd}/{len(du)} | CoinDCX {nc}/{len(cu)}")
    if nc == 0 and DCX_DEBUG:
        head += "\nCoinDCX debug: " + " ; ".join(f"{k}={v}" for k, v in DCX_DEBUG.items())
    last_msg = state.get("last_msg", 0)
    msg = None
    if to_alert:
        lines = [head]
        for r, tag in to_alert[:10]:
            k = " ".join(f"{n}{'' if v is None else f'{v:+d}'}" for n, v in r["clues"].items())
            lv = r["lv"]
            lines.append(f"{r['side']:<10} {r['score']:>2} ({r['up']}↑ {r['dn']}↓) {r['src']}:{r['sym']} @ {fmt(r['price'])}  [{tag}]\n   {k}\n"
                         f"   Entry~{fmt(lv['entry'])} | SL {fmt(lv['sl'])} ({lv['risk_pct']:.1f}%) | T1 {fmt(lv['t1'])} | T2 {fmt(lv['t2'])}")
            for src, sym, sc, sd in r["also"]:
                lines.append(f"   also {src}:{sym} {sc} {sd}")
        if len(to_alert) > 10:
            lines.append(f"+{len(to_alert) - 10} more")
        msg = "\n".join(lines)
    elif now - last_msg >= HEARTBEAT_HOURS * 3600:
        msg = head + f"\nAlive: no new signals ({len(hits)} ongoing)."
    if msg:
        telegram(msg); last_msg = now
    json.dump({"oi": {i["sym"]: i["oi"] for i in du}, "t": now,
               "alerts": new_alerts, "last_msg": last_msg}, open(STATE_FILE, "w"))

if __name__ == "__main__":
    if "--loop" in sys.argv:
        while True:
            try: run_once()
            except Exception as e: print("error:", e)
            time.sleep(SCAN_EVERY_MIN * 60)
    else:
        run_once()
