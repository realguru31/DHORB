"""
Background worker: streams SPX / VIX1D / VIX 1-min bars from tastytrade, runs the DH ORB-H rules every second,
checks live option prices at the signal, and posts to Telegram. Runs in its own thread (Streamlit) or standalone:
    python worker.py        (reads secrets from environment variables or .streamlit/secrets.toml)
"""
import asyncio
import json
import math
import os
import threading
import time
import traceback
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import requests

import engine as E
from feed import EXTRA_FIELDS, DXLink, TastyAuth, spxw_chain
from ghstore import GitHubStore
from version import __version__

ET = ZoneInfo("America/New_York")
STATE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state")
os.makedirs(STATE_DIR, exist_ok=True)
SENT_FILE = os.path.join(STATE_DIR, "sent.json")
JOURNAL = os.path.join(STATE_DIR, "journal.jsonl")
HIST_CAL_DAYS = 60          # calendar days of 1-min history to load (20 trading days + spare)
FRESH_MIN = 10              # only alert events younger than this (minutes) – avoids stale alerts after a restart
ENTRY_READS = 12            # 5-s readings used for our entry credit and the QG pick (first minute, unchanged)
LADDER_READS = 60           # 5-s readings kept for research (5 minutes after the trigger)
SETTLE_FALLBACK = 16 * 60 + 15   # no official SPX close by then -> settle on the 15:59 bar, marked provisional
PUSH_AT = 16 * 60 + 16           # from then: day ZIP + win/loss report saved to GitHub (data branch)
REPORT_PATH = "data/report.csv"
REPORT_COLS = ["date", "status", "sig_time", "side", "short", "long", "decision", "why", "ratio", "thr", "vix1d_rise",
               "vix_open", "entry_credit", "contracts", "spx_close", "close_source", "intrinsic", "result",
               "pnl_per_contract", "pnl_total", "qg_likely", "qg_credit", "tracked", "bot_version"]


def f2(x, nd=2):
    return "–" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x:.{nd}f}"


class Worker:
    def __init__(self, secrets, cfg=None):
        self.s = secrets
        self.version = __version__
        self.cfg = dict(E.CFG, **(cfg or {}))
        self.auth = TastyAuth(secrets["TT_CLIENT_SECRET"], secrets["TT_REFRESH_TOKEN"])
        self.account = float(secrets.get("ACCOUNT_SIZE", 0) or 0)
        self.lock = threading.Lock()
        self.spx, self.v1d, self.vix = {}, {}, {}      # date -> arrays
        self.quotes, self.greeks = {}, {}
        self.sq_cache = {}
        self.chain, self.chain_date = {}, None
        self.sent = self._load_sent()
        self.state = dict(status="starting", feed="connecting", log=[], today={}, trade={}, history=[], updated=None)
        self.dx = None
        self.loop = None
        self._hist_cache = {}
        self.track_task = None
        self.subc = {}                   # (type, symbol) -> subscriber count (shared feed, ref-counted)
        self.rec = {}                    # date -> list of minute rows of 0.06-0.14 delta spreads (research)
        self.rec_syms = set()
        self.rec_last = None
        self.ladder = {}                 # strike -> [(credit, |delta|, i), ...] sampled every 5 s after the trigger (i = reading no.)
        self.lad_log = []                # 5-s ladder rows with bid/ask per leg (for the day ZIP)
        self.daily = {}                  # date -> (open, close) from SPX daily candles (official close for past days)
        self.close_bar = {}              # date -> close of the SPX 16:00 minute candle (the closing print), if any
        self.summary = {}                # dayId -> SPX official day close (Summary event)
        self.settled = {}                # date -> settlement used for today's result + report
        self.push_tries = {}             # date -> (attempts, last time) saving to GitHub
        tok = secrets.get("GH_TOKEN")
        self.gh = GitHubStore(tok, secrets.get("GH_REPO", "realguru31/dhorb"), secrets.get("GH_DATA_BRANCH", "data")) if tok else None

    # ---------------- persistence / telegram ----------------
    def _load_sent(self):
        try:
            with open(SENT_FILE) as f:
                return set(json.load(f))
        except Exception:
            return set()

    def _mark(self, key):
        self.sent.add(key)
        try:
            with open(SENT_FILE, "w") as f:
                json.dump(sorted(self.sent)[-400:], f)
        except Exception:
            pass

    def log(self, msg):
        line = f"{datetime.now(ET):%m-%d %H:%M:%S}  {msg}"
        with self.lock:
            self.state["log"] = ([line] + self.state["log"])[:200]

    @staticmethod
    def tg_safe(text):
        """escape &, <, > for Telegram HTML, then re-enable only our own formatting tags"""
        t = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        for tag in ("b", "i", "u", "code", "pre"):
            t = t.replace(f"&lt;{tag}&gt;", f"<{tag}>").replace(f"&lt;/{tag}&gt;", f"</{tag}>")
        return t

    @staticmethod
    def tg_plain(text):
        """last resort: no formatting at all"""
        for tag in ("b", "i", "u", "code", "pre"):
            text = text.replace(f"<{tag}>", "").replace(f"</{tag}>", "")
        return text

    def _tg_post(self, text, html):
        data = {"chat_id": self.s["TG_CHAT_ID"], "text": text, "disable_web_page_preview": True}
        if html:
            data["parse_mode"] = "HTML"
        r = requests.post(f"https://api.telegram.org/bot{self.s['TG_BOT_TOKEN']}/sendMessage", timeout=15, data=data)
        ok = bool(r.ok and r.json().get("ok"))
        return ok, (None if ok else f"{r.status_code} {r.text[:120]}")

    def telegram(self, text):
        """send with HTML (escaped); if Telegram still rejects it, resend as plain text so no alert is ever lost"""
        head = text.split("\n")[0]
        try:
            ok, err = self._tg_post(self.tg_safe(text), True)
            if ok:
                self.log("telegram sent: " + head)
                return True
            self.log(f"telegram HTML rejected ({err}) – resending as plain text: " + head)
            ok, err = self._tg_post(self.tg_plain(text), False)
            self.log(("telegram sent (plain): " if ok else f"telegram FAILED {err}: ") + head)
            return ok
        except Exception as e:
            self.log(f"telegram error: {e}")
            return False

    async def send(self, key, text):
        if key in self.sent:
            return
        self._mark(key)
        await asyncio.get_running_loop().run_in_executor(None, self.telegram, text)

    def journal(self, rec):
        try:
            with open(JOURNAL, "a") as f:
                f.write(json.dumps(rec, default=str) + "\n")
        except Exception:
            pass

    # ---------------- market data ----------------
    def on_event(self, typ, row):
        sym = str(row.get("eventSymbol", ""))
        if typ == "Candle":
            base = sym.split("{")[0]
            store = {"SPX": self.spx, "VIX1D": self.v1d, "VIX": self.vix}.get(base)
            if store is None or row.get("time") is None:
                return
            if "=d" in sym:                                   # SPX daily candle -> official close of past days
                if base == "SPX":
                    tu = datetime.fromtimestamp(float(row["time"]) / 1000, ZoneInfo("UTC"))
                    dd = (tu.date() if (tu.hour, tu.minute) == (0, 0) else tu.astimezone(ET).date()).isoformat()
                    o, c = _n(row.get("open")), _n(row.get("close"))
                    if c is not None:
                        self.daily[dd] = (o, c)
                return
            t = datetime.fromtimestamp(float(row["time"]) / 1000, ET)
            idx = t.hour * 60 + t.minute - 570
            if base == "SPX" and idx == 390 and _n(row.get("close")) is not None:
                self.close_bar[t.date().isoformat()] = _n(row.get("close"))   # 16:00 candle = closing print
            if not 0 <= idx < 390:
                return
            d = t.date().isoformat()
            vals = [_n(row.get(k)) for k in ("open", "high", "low", "close")]
            if vals[3] is None:
                return
            if base == "SPX":
                a = store.get(d)
                if a is None:
                    a = store[d] = np.full((390, 4), np.nan)
                a[idx] = [v if v is not None else np.nan for v in vals]
                self.sq_cache.pop(d, None)
            else:
                a = store.get(d)
                if a is None:
                    a = store[d] = np.full((390, 2), np.nan)   # open, close
                a[idx] = [vals[0] if vals[0] is not None else np.nan, vals[3]]
        elif typ == "Quote":
            self.quotes[sym] = (_n(row.get("bidPrice")), _n(row.get("askPrice")), time.time())
        elif typ == "Greeks":
            self.greeks[sym] = (_n(row.get("delta")), _n(row.get("volatility")), time.time())
        elif typ == "Summary" and sym == "SPX":
            for k_id, k_px in (("dayId", "dayClosePrice"), ("prevDayId", "prevDayClosePrice")):
                did, px = row.get(k_id), _n(row.get(k_px))
                if did is not None and px:
                    try:
                        self.summary[int(did)] = px
                    except (TypeError, ValueError):
                        pass

    # ---------------- settlement on the official SPX close ----------------
    def settle_close(self, d, live=False):
        """official SPX close for day d -> (price, source), or (None, None) if not known yet.
        SPXW 0DTE settles on the official close, which can differ from the 15:59 bar by several points
        (Dec 16 2026: 15:59 bar 6969.90, official 6974.08). Each source is sanity-checked against that day's bars.
        live=True (today, right after 16:00): the daily candle is trusted only from 16:10, when it has the final print."""
        b = self.spx.get(d)
        if b is None:
            return None, None
        v = b[:, 3][~np.isnan(b[:, 3])]
        if not len(v):
            return None, None
        last, open0 = float(v[-1]), (None if np.isnan(b[0, 0]) else float(b[0, 0]))
        near = lambda x, y, tol: x is not None and y is not None and abs(x / y - 1) <= tol
        px = self.summary.get((date.fromisoformat(d) - date(1970, 1, 1)).days)
        if near(px, last, 0.005):
            return px, "official (Summary)"
        now = datetime.now(ET)
        if not live or now.hour * 60 + now.minute >= 16 * 60 + 10:
            o, c = self.daily.get(d, (None, None))
            if near(c, last, 0.005) and (o is None or open0 is None or near(o, open0, 0.003)):
                return c, "official (daily candle)"
        px = self.close_bar.get(d)
        if near(px, last, 0.005):
            return px, "16:00 closing print"
        return None, None

    def apply_official(self, r, d):
        """re-settle an evaluated day (dashboard/history/chart) on the official close when known"""
        if r.get("status") == "signal" and r.get("short") is not None and r.get("close") is not None:
            px, src = self.settle_close(d)
            if px is not None:
                intr, cat = E.settle(r["side"], r["short"], px, self.cfg["width"])
                r.update(close=px, intr=intr, cat=cat, close_src=src)
        return r

    def hist_sqs(self, before, n):
        days = sorted(d for d, a in self.spx.items() if d < before and np.sum(~np.isnan(a[:, 3])) >= 300)[-n:]
        out = []
        for d in days:
            if d not in self.sq_cache:
                self.sq_cache[d] = E.returns_sq(self.spx[d][:, 3])
            out.append(self.sq_cache[d])
        return out

    def day_arrays(self, d):
        bars = self.spx.get(d, np.full((390, 4), np.nan))
        v1d = self.v1d.get(d, np.full((390, 2), np.nan))[:, 1]
        vx = self.vix.get(d, np.full((390, 2), np.nan))
        vix = vx[:, 1].copy()
        if not np.isnan(vx[0, 0]):
            vix[0] = vx[0, 0]           # VIX open = open of the 9:30 bar
        return bars, v1d, vix

    # ---------------- option prices at the signal ----------------
    async def option_check(self, r):
        side, S, em = r["side"], r["S"], r.get("em") or 30
        d = r["date"]
        if self.chain_date != d:
            self.chain = await asyncio.get_running_loop().run_in_executor(None, spxw_chain, self.auth, d)
            self.chain_date = d
        if not self.chain:
            return dict(err="no 0DTE chain")
        strikes = sorted(self.chain)
        if side == "put":
            ladder = [k for k in strikes if S - 3.2 * em - 20 <= k <= S]
        else:
            ladder = [k for k in strikes if S <= k <= S + 3.2 * em + 20]
        pc = 0 if side == "put" else 1
        syms = {k: self.chain[k][pc] for k in ladder}
        subs = [{"type": t, "symbol": s} for s in syms.values() for t in ("Quote", "Greeks")]
        t0 = time.time()
        await self.sub(subs)
        need = [syms.get(float(r["short"])), syms.get(float(r["long"]))]
        while time.time() - t0 < 8:
            await asyncio.sleep(0.5)
            if all(s and s in self.quotes and self.quotes[s][2] >= t0 for s in need) and time.time() - t0 > 2.5:
                break
        await self.unsub(subs)

        def mid(k):
            q = self.quotes.get(syms.get(float(k)))
            if not q or q[0] is None or q[1] is None:
                return None
            return (q[0] + q[1]) / 2

        def spread(k):
            w = self.cfg["width"]
            kl = k - w if side == "put" else k + w
            a, b = mid(k), mid(kl)
            return (round(a - b, 2), kl) if a is not None and b is not None else (None, kl)

        out = {}
        ks = float(r["short"])
        out["our_credit"], _ = spread(ks)
        g = self.greeks.get(syms.get(ks))
        out["our_delta"] = abs(g[0]) if g and g[0] is not None else None
        # bear call too thin -> one strike closer
        if side == "call" and (out["our_credit"] is None or out["our_credit"] < self.cfg["min_credit"]):
            k2 = ks - self.cfg["step"]
            c2, kl2 = spread(k2)
            out.update(alt_short=k2, alt_long=kl2, alt_credit=c2)
        deltas = {k: (abs(self.greeks[s][0]) if s in self.greeks and self.greeks[s][0] is not None else None) for k, s in syms.items()}
        kq = E.pick_qg_strike(side, S, deltas, self.cfg["max_delta"])
        if kq is not None:
            cq, klq = spread(kq)
            out.update(qg_short=kq, qg_long=klq, qg_credit=cq, qg_delta=deltas.get(kq))
        return out

    # ---------------- shared, ref-counted option subscriptions ----------------
    async def sub(self, subs):
        new = []
        for x in subs:
            k = (x["type"], x["symbol"])
            self.subc[k] = self.subc.get(k, 0) + 1
            if self.subc[k] == 1:
                new.append(x)
        if new:
            await self.dx.subscribe(new)

    async def unsub(self, subs):
        gone = []
        for x in subs:
            k = (x["type"], x["symbol"])
            if k in self.subc:
                self.subc[k] -= 1
                if self.subc[k] <= 0:
                    del self.subc[k]
                    gone.append({"type": x["type"], "symbol": x["symbol"]})
        if gone:
            await self.dx.unsubscribe(gone)

    # ---------------- research recorder: 0.06-0.14 delta spreads every minute, 10:15 ET to the 13:30 entry cutoff ----------------
    def _load_rec(self, d):
        """after a restart: reload today's recorded rows from disk so the day ZIP stays complete"""
        if self.rec.get(d):
            return
        p = os.path.join(STATE_DIR, f"spreads_{d}.csv")
        try:
            with open(p) as f:
                next(f)
                rows = []
                for line in f:
                    t, side, k, kl, dl, cr, spx = line.strip().split(",")
                    rows.append(dict(time=t, side=side, short=float(k), long=float(kl), delta=float(dl), credit=float(cr), spx=float(spx)))
            if rows:
                self.rec[d] = rows
                self.log(f"recorder: reloaded {len(rows)} rows from disk")
        except FileNotFoundError:
            pass
        except Exception as e:
            self.log(f"recorder reload failed: {e!r}")

    async def record_tick(self, now):
        if now.weekday() >= 5:
            return
        d, m = now.date().isoformat(), now.hour * 60 + now.minute
        if m < 10 * 60 + 14 or now.second < 3:
            return
        r = self.state.get("today") or {}
        end = self.cfg["cut"]                                   # always record until the 13:30 entry cutoff
        if r.get("status") == "signal":
            hh, mm = map(int, r["sig_time"].split(":"))
            end = max(end, hh * 60 + mm + 10)
        if m > end:
            if self.rec_syms:
                await self.unsub([{"type": t, "symbol": x} for x in self.rec_syms for t in ("Quote", "Greeks")])
                self.rec_syms = set()
                self.log(f"recorder stopped ({len(self.rec.get(d, []))} rows)")
            return
        if self.rec_last == (d, m):
            return
        self.rec_last = (d, m)
        if self.chain_date != d:
            self.chain = await asyncio.get_running_loop().run_in_executor(None, spxw_chain, self.auth, d)
            self.chain_date = d
        bars = self.spx.get(d)
        if bars is None or not np.any(~np.isnan(bars[:, 3])) or not self.chain:
            return
        S = float(bars[~np.isnan(bars[:, 3]), 3][-1])
        w, band = self.cfg["width"], 140
        puts = [k for k in self.chain if S - band - w <= k <= S]
        calls = [k for k in self.chain if S <= k <= S + band + w]
        want = {self.chain[k][0] for k in puts} | {self.chain[k][1] for k in calls}
        add = want - self.rec_syms
        if add:
            await self.sub([{"type": t, "symbol": x} for x in add for t in ("Quote", "Greeks")])
            self.rec_syms |= add
            if m == 10 * 60 + 14:
                self.log(f"recorder armed: {len(self.rec_syms)} option symbols")
        if m < 10 * 60 + 15:
            return
        lo, hi = self.cfg["qg_lo"] - 0.02, self.cfg["qg_hi"] + 0.02
        rows, ts = [], now.strftime("%H:%M")
        for side, ks, pc in (("put", puts, 0), ("call", calls, 1)):
            for k in ks:
                if (side == "put" and k < S - band) or (side == "call" and k > S + band):
                    continue
                g = self.greeks.get(self.chain[k][pc])
                if not g or g[0] is None or time.time() - g[2] > 180:
                    continue
                dl = abs(g[0])
                if lo <= dl <= hi:
                    cr = self._spread_mid(side, k)
                    if cr is not None:
                        rows.append(dict(time=ts, side=side, short=k, long=self._legs(side, k)[2], delta=round(dl, 3),
                                         credit=round(cr, 2), spx=round(S, 2)))
        if rows:
            self.rec.setdefault(d, []).extend(rows)
            try:
                p = os.path.join(STATE_DIR, f"spreads_{d}.csv")
                new = not os.path.exists(p)
                with open(p, "a") as f:
                    if new:
                        f.write("time,side,short,long,delta,credit,spx\n")
                    for x in rows:
                        f.write(f"{x['time']},{x['side']},{x['short']:.0f},{x['long']:.0f},{x['delta']},{x['credit']},{x['spx']}\n")
            except Exception:
                pass

    def rec_rows(self, d):
        return list(self.rec.get(d, []))

    def day_zip(self, d):
        """all of the day's data in one zip (for end-of-day matching against QuantGlide)"""
        import io, zipfile
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            rows = self.rec_rows(d)
            z.writestr("spreads_by_minute.csv", "time,side,short,long,delta,credit,spx\n" + "".join(
                f"{x['time']},{x['side']},{x['short']:.0f},{x['long']:.0f},{x['delta']},{x['credit']},{x['spx']}\n" for x in rows))
            b = self.spx.get(d)
            if b is not None:
                z.writestr("spx_1m.csv", "time,open,high,low,close\n" + "".join(
                    f"{hhmm_(i)},{b[i,0]:.2f},{b[i,1]:.2f},{b[i,2]:.2f},{b[i,3]:.2f}\n" for i in range(390) if not np.isnan(b[i, 3])))
            v1, vx = self.v1d.get(d), self.vix.get(d)
            if v1 is not None or vx is not None:
                z.writestr("vix1d_vix_1m.csv", "time,vix1d,vix\n" + "".join(
                    f"{hhmm_(i)},{'' if v1 is None or np.isnan(v1[i,1]) else round(float(v1[i,1]),2)},{'' if vx is None or np.isnan(vx[i,1]) else round(float(vx[i,1]),2)}\n"
                    for i in range(390)))
            snap = self.snapshot()
            today = snap.get("today") if (snap.get("today") or {}).get("date") == d else None
            trade = snap.get("trade") if (snap.get("trade") or {}).get("date") == d else None
            if trade and self.lad_log:
                cols = ["time", "n", "side", "short", "long", "delta", "s_bid", "s_ask", "l_bid", "l_ask", "mid", "nat", "ours"]
                z.writestr("ladder_5s.csv", ",".join(cols) + "\n" + "".join(
                    ",".join("" if x.get(c) is None else (f"{x[c]:.0f}" if c in ("short", "long") else str(x[c])) for c in cols) + "\n"
                    for x in list(self.lad_log)))
            z.writestr("our_signal.json", json.dumps(dict(version=__version__, date=d, today=today, trade=trade), indent=1, default=str))
            try:
                z.writestr("report_row.json", json.dumps(self.report_row(d), indent=1, default=_json))
            except Exception as e:
                z.writestr("report_row.json", json.dumps(dict(error=str(e))))
            z.writestr("bot_log.txt", "\n".join(reversed(snap.get("log", []))))
        return buf.getvalue()

    # ---------------- after the trigger: 1-minute credit sampling + P&L every 5 minutes ----------------
    def _mid(self, sym, since=0):
        q = self.quotes.get(sym)
        if not q or q[0] is None or q[1] is None or q[2] < since:
            return None
        return (q[0] + q[1]) / 2

    def _ba(self, sym):
        q = self.quotes.get(sym) if sym else None
        return (q[0], q[1]) if q else (None, None)

    def _legs(self, side, k):
        w, pc = self.cfg["width"], (0 if side == "put" else 1)
        kl = k - w if side == "put" else k + w
        a, b = self.chain.get(float(k)), self.chain.get(float(kl))
        return (a[pc] if a else None), (b[pc] if b else None), kl

    def _spread_mid(self, side, k, since=0):
        s1, s2, _ = self._legs(side, k)
        a, b = self._mid(s1, since), self._mid(s2, since)
        return round(a - b, 2) if a is not None and b is not None else None

    @staticmethod
    def _mode(vals):
        """most common value after rounding to $0.05 (ties -> closest to the median)"""
        if not vals:
            return None
        from collections import Counter
        r = [round(v * 20) / 20 for v in vals]
        c = Counter(r)
        top = max(c.values())
        tied = [v for v, n in c.items() if n == top]
        med = float(np.median(r))
        return round(min(tied, key=lambda v: abs(v - med)), 2)

    def _save_trade(self, tr):
        try:
            with open(os.path.join(STATE_DIR, f"trade_{tr['date']}.json"), "w") as f:
                json.dump(dict(tr, ladder={str(k): v for k, v in self.ladder.items()}, lad_log=self.lad_log), f, default=_json)
        except Exception:
            pass

    def qg_pick(self, tr=None):
        """QuantGlide comparison: spreads whose short delta is in [qg_lo, qg_hi]; likely pick = nearest qg_target"""
        tr = tr if tr is not None else self.state.get("trade") or {}
        lo, hi, tgt = self.cfg["qg_lo"], self.cfg["qg_hi"], self.cfg["qg_target"]
        cands = []
        for k, v in self.ladder.items():
            v = [x for x in v if len(x) < 3 or x[2] < ENTRY_READS]     # first minute only, as in v1.4.1
            if not v:
                continue
            dl = float(np.median([x[1] for x in v]))
            if lo <= dl <= hi:
                cr = [x[0] for x in v]
                cands.append(dict(short=k, long=self._legs(tr.get("side", "put"), k)[2], delta=round(dl, 3),
                                  credit=self._mode(cr), cmin=min(cr), cmax=max(cr)))
        cands.sort(key=lambda c: c["short"], reverse=(tr.get("side") == "put"))
        pick = min(cands, key=lambda c: abs(c["delta"] - tgt)) if cands else None
        tr["qg_cands"] = cands
        if pick:
            tr.update(qg_track_short=pick["short"], qg_track_long=pick["long"], qg_track_entry=pick["credit"], qg_track_delta=pick["delta"])
        return tr

    def set_qg_range(self, lo, hi):
        self.cfg["qg_lo"], self.cfg["qg_hi"] = float(lo), float(hi)
        with self.lock:
            tr = self.state.get("trade") or {}
            if tr:
                self.qg_pick(tr)
                self._save_trade(tr)

    async def post_trigger(self, d, r, tr, sample=True):
        """1) every 5 s for 5 min: our spread + ladder credits/deltas/bid-ask (entry + QG pick from the first minute); 2) every 5 min until 16:00: P&L"""
        try:
            side = r["side"]
            if self.chain_date != d:
                self.chain = await asyncio.get_running_loop().run_in_executor(None, spxw_chain, self.auth, d)
                self.chain_date = d
            if sample and tr.get("short") is not None:
                S, em = r["S"], r.get("em") or 30
                ks = sorted(self.chain)
                lad = [k for k in ks if S - 3.2 * em - 20 <= k <= S] if side == "put" else [k for k in ks if S <= k <= S + 3.2 * em + 20]
                pc = 0 if side == "put" else 1
                syms = {k: self.chain[k][pc] for k in lad}
                subs = [{"type": t, "symbol": x} for x in syms.values() for t in ("Quote", "Greeks")]
                await self.sub(subs)
                ours, self.ladder, self.lad_log = [], {k: [] for k in lad}, []
                lo, hi = self.cfg["lad_lo"], self.cfg["lad_hi"]
                for i in range(LADDER_READS):
                    await asyncio.sleep(5)
                    ts = datetime.now(ET).strftime("%H:%M:%S")
                    c = self._spread_mid(side, tr["short"])
                    if c is not None and i < ENTRY_READS:
                        ours.append(c)
                    for k, x in syms.items():
                        cr, g = self._spread_mid(side, k), self.greeks.get(x)
                        if cr is None or not g or g[0] is None:
                            continue
                        dl = abs(g[0])
                        self.ladder[k].append((cr, dl, i))
                        if lo <= dl <= hi or k == float(tr["short"]):
                            s1, s2, kl = self._legs(side, k)
                            (sb, sa), (lb, la) = self._ba(s1), self._ba(s2)
                            self.lad_log.append(dict(time=ts, n=i + 1, side=side, short=k, long=kl, delta=round(dl, 3),
                                                     s_bid=sb, s_ask=sa, l_bid=lb, l_ask=la, mid=cr,
                                                     nat=round(sb - la, 2) if sb is not None and la is not None else None,
                                                     ours=int(k == float(tr["short"]))))
                    if i == ENTRY_READS - 1:          # first minute done -> entry credit + QG pick, exactly as before
                        with self.lock:
                            tr.update(samples=ours, entry=self._mode(ours), smin=min(ours) if ours else None,
                                      smax=max(ours) if ours else None, sampled_at=datetime.now(ET).strftime("%H:%M"), pnl=[])
                            self.qg_pick(tr)
                            self.state["trade"] = tr
                        self._save_trade(tr)
                        self.log(f"entry credit sampled: {len(ours)} readings, most common ${tr.get('entry')}")
                await self.unsub(subs)
                self._save_trade(tr)
                self.log(f"5-s ladder done: {len(self.lad_log)} rows over {LADDER_READS * 5 // 60} min")
            # ---- P&L every 5 minutes until the close ----
            start = datetime.now(ET)
            while True:
                now = datetime.now(ET)
                close_t = now.replace(hour=16, minute=0, second=0, microsecond=0)
                if now.date().isoformat() != d or now >= close_t:
                    break
                nxt = start + timedelta(minutes=5 * (int((now - start).total_seconds() // 300) + 1))
                await asyncio.sleep(max(1, min((nxt - now).total_seconds(), (close_t - now).total_seconds())))
                if datetime.now(ET) >= close_t:
                    break
                legs = list(self._legs(side, tr["short"])[:2])
                if tr.get("qg_track_short") is not None:
                    legs += list(self._legs(side, tr["qg_track_short"])[:2])
                legs = [x for x in legs if x]
                t0 = time.time()
                await self.sub([{"type": "Quote", "symbol": x} for x in legs])
                await asyncio.sleep(4)
                await self.unsub([{"type": "Quote", "symbol": x} for x in legs])
                ours_now = self._spread_mid(side, tr["short"], t0)
                qg_now = self._spread_mid(side, tr["qg_track_short"], t0) if tr.get("qg_track_short") is not None else None
                spx = (self.state.get("today") or {})
                bars = self.spx.get(d)
                last = float(bars[~np.isnan(bars[:, 3]), 3][-1]) if bars is not None and np.any(~np.isnan(bars[:, 3])) else None
                row = dict(t=datetime.now(ET).strftime("%H:%M"), spx=last, ours=ours_now,
                           ours_pnl=round((tr["entry"] - ours_now) * 100, 0) if ours_now is not None and tr.get("entry") is not None else None,
                           qg=qg_now,
                           qg_pnl=round((tr["qg_track_entry"] - qg_now) * 100, 0) if qg_now is not None and tr.get("qg_track_entry") is not None else None)
                with self.lock:
                    tr.setdefault("pnl", []).append(row)
                self._save_trade(tr)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"P&L tracker error: {e!r}")

    def resume_trade(self):
        """after a restart: reload today's trade and keep tracking P&L"""
        d = datetime.now(ET).date().isoformat()
        p = os.path.join(STATE_DIR, f"trade_{d}.json")
        if not os.path.exists(p) or (self.track_task and not self.track_task.done()):
            return
        try:
            with open(p) as f:
                tr = json.load(f)
            self.ladder = {float(k): [tuple(x) for x in v] for k, v in (tr.pop("ladder", {}) or {}).items()}
            self.lad_log = tr.pop("lad_log", []) or []
            with self.lock:
                self.state["trade"] = tr
            if tr.get("entry") is not None:
                r = dict(side=tr["side"], S=tr.get("S"), em=tr.get("em"))
                self.track_task = asyncio.get_running_loop().create_task(self.post_trigger(d, r, tr, sample=False))
                self.log("resumed P&L tracking after restart")
        except Exception as e:
            self.log(f"resume failed: {e!r}")

    # ---------------- messages ----------------
    def msg_signal(self, r, oc, late=False):
        cfg = self.cfg
        side_txt = "BULL PUT" if r["side"] == "put" else "BEAR CALL"
        arrow = "▲" if r["side"] == "put" else "▼"
        pc = "P" if r["side"] == "put" else "C"
        short, long_ = r.get("short"), r.get("long")
        credit = oc.get("our_credit")
        trade_k = (short, long_, credit)
        note = ""
        if r["side"] == "call" and (credit is None or credit < cfg["min_credit"]) and oc.get("alt_credit") is not None \
                and oc["alt_credit"] >= cfg["min_credit"]:
            trade_k = (oc["alt_short"], oc["alt_long"], oc["alt_credit"])
            note = f"\n(our {f2(short,0)} paid only ${f2(credit)} → moved one strike closer)"
        credit_ok = trade_k[2] is not None and trade_k[2] >= cfg["min_credit"]
        go = r["gate"] and credit_ok
        head = ("🟢 <b>TRADE</b>" if go else "⚪ <b>SKIP</b>") + f" – {arrow} {side_txt}  {r['sig_time']} ET" + ("  (late alert)" if late else "")
        lines = [head]
        lines.append(f"{'Sell' if go else 'Spread'} <b>{f2(trade_k[0],0)} / {f2(trade_k[1],0)} {pc}</b> 0DTE · mid <b>${f2(trade_k[2])}</b>"
                     + (" ✓" if credit_ok else f" ✗ (< ${cfg['min_credit']:.2f})") + note)
        lines.append(f"SPX {f2(r['S'])} · EM {f2(r.get('em'),0)} pts · short Δ {f2(oc.get('our_delta'),3)}"
                     + ("" if r.get("confirmed") else " · wick-only break"))
        lines.append(f"Ratio {f2(r['ratio'])} {'✓' if r['okR'] else '✗'} (> {r['thr']}) · VIX1D {r['jump']:+.1f} {'✓' if r['okJ'] else '✗'} · VIX {f2(r['vix_open'],1)} {'✓' if r['okV'] else '✗'}")
        if not r["gate"]:
            lines.append(f"Skip reason: {r['why']}")
        if oc.get("qg_short") is not None:
            lines.append(f"QG-style (Δ≤{cfg['max_delta']}): {f2(oc['qg_short'],0)}/{f2(oc['qg_long'],0)} · ${f2(oc.get('qg_credit'))} · Δ {f2(oc.get('qg_delta'),3)}")
        if go:
            n = E.contracts(self.account, trade_k[2], cfg)
            if n is not None:
                lines.append(f"Size @{cfg['risk_pct']:.0f}%: <b>{n}</b> contracts (max loss ${(cfg['width']-trade_k[2])*100:,.0f} each)")
            lines.append("Limit at mid · lower $0.05 once if no fill · no stop · hold to close")
        lag = r.get("v1d_lag", 0)
        if lag and lag > 2:
            lines.append(f"⚠ VIX1D data {lag} min old at the signal – ratio may be off, check VIX1D before trading")
        if oc.get("err"):
            lines.append(f"⚠ option prices unavailable: {oc['err']} – check credit manually")
        return "\n".join(lines), go, trade_k

    # ---------------- main tick ----------------
    async def tick(self):
        now = datetime.now(ET)
        d = now.date().isoformat()
        if now.weekday() >= 5:
            # market closed: show the last complete trading day (no alerts)
            done = sorted(x for x, a in self.spx.items() if np.sum(~np.isnan(a[:, 3])) >= 300)
            if done:
                last = done[-1]
                r = self.apply_official(self.day_eval(last), last)
                r["shown_day"] = last
                with self.lock:
                    self.state.update(today=r, status=r.get("status"), updated=now)
            else:
                with self.lock:
                    self.state.update(status="weekend – waiting for history", updated=now)
            return
        open_t = now.replace(hour=9, minute=30, second=0, microsecond=0)
        secs = (now - open_t).total_seconds()
        n_done = int(max(0, min(390, (secs - 2) // 60)))
        bars, v1d, vix = self.day_arrays(d)
        while n_done > 0 and np.isnan(bars[n_done - 1, 3]) and secs - (n_done * 60) < 20:
            n_done -= 1                      # wait up to 20 s for the last bar to arrive
        hist = self.hist_sqs(d, self.cfg["look_n"])
        r = E.evaluate_day(d, bars, v1d, vix, hist, n_done, self.cfg) if secs > 0 else dict(date=d, status="pre-market", hist_days=len(hist))
        with self.lock:
            self.state.update(today=r, updated=now, status=r.get("status"))

        mins_since = lambda hh, mm: (now - now.replace(hour=hh, minute=mm, second=0, microsecond=0)).total_seconds() / 60

        # heartbeat (first tick of the day between 9:00 and 16:00)
        if 9 * 60 <= now.hour * 60 + now.minute < 16 * 60:
            await self.send(f"{d}:hb", f"🤖 <b>DH ORB-H bot v{__version__} running</b> – {d}\nHistory {len(hist)}/{self.cfg['look_n']} days · "
                                       f"feed OK{' · FOMC day: no trade' if d in E.FOMC else ''}")
        if secs <= 0:
            return
        if r.get("fomc") and n_done >= 1:
            await self.send(f"{d}:fomc", "🏛 FOMC day – no trade today")
        if "up" in r and f"{d}:levels" not in self.sent:
            if mins_since(10, 31) < FRESH_MIN:
                await self.send(f"{d}:levels", f"📏 <b>Range set</b> {f2(r['orL'])} – {f2(r['orH'])}\n"
                                               f"Triggers ▲ {f2(r['up'])}  ▼ {f2(r['dn'])}\n"
                                               f"VIX open {f2(r['vix_open'],1)} → ratio must be > {r['thr']} · VIX1D open {f2(r['v1d_open'])}")
            else:
                self._mark(f"{d}:levels")
        if r.get("status") == "signal" and f"{d}:signal" not in self.sent:
            age = mins_since(*map(int, r["sig_time"].split(":")))
            if age < 30:
                self._mark(f"{d}:signal")
                vv = ~np.isnan(v1d[: r["sig_idx"] + 1])
                r["v1d_lag"] = int(r["sig_idx"] - np.flatnonzero(vv)[-1]) if vv.any() else 999
                try:
                    oc = await self.option_check(r) if r.get("short") is not None else dict(err="no VIX1D")
                except Exception as e:
                    oc = dict(err=str(e)[:80])
                text, go, tk = self.msg_signal(r, oc, late=age > FRESH_MIN)
                tr = dict(date=d, go=go, side=r["side"], short=tk[0], long=tk[1], credit=tk[2], S=r["S"], em=r.get("em"),
                          sig_time=r["sig_time"], **oc)
                with self.lock:
                    self.state["trade"] = tr
                self.journal(dict(r, **oc, go=go, traded=tk))
                await self.send(f"{d}:signal_msg", text)
                if tk[0] is not None:
                    self.track_task = asyncio.get_running_loop().create_task(self.post_trigger(d, r, tr))
            else:
                self._mark(f"{d}:signal")
        if r.get("status", "").startswith("no breakout") and f"{d}:nobreak" not in self.sent:
            if mins_since(13, 30) < FRESH_MIN:
                await self.send(f"{d}:nobreak", f"⏹ No breakout by 13:30 – <b>no trade today</b>\nRange {f2(r['orL'])} – {f2(r['orH'])}")
            else:
                self._mark(f"{d}:nobreak")
        m_now = now.hour * 60 + now.minute
        if n_done >= 390 and r.get("status") == "signal" and r.get("short") is not None and f"{d}:result" not in self.sent:
            px, src = self.settle_close(d, live=True)
            if px is None and m_now >= SETTLE_FALLBACK:
                px, src = r["close"], "provisional – 15:59 bar (official close not received)"
            if px is not None:
                st_ = self.settlement(d, r, px, src)
                res = "✅ WIN (full credit)" if st_["cat"] == 0 else ("❌ MAX LOSS" if st_["cat"] == 2 else f"❌ LOSS ({st_['intr']:.2f} pts ITM)")
                pre = "" if st_["go"] else "skipped – would have been: "
                lines = [f"🏁 {pre}{res}",
                         f"{'Bull put' if r['side']=='put' else 'Bear call'} {f2(st_['short'],0)}/{f2(st_['long'],0)} · "
                         f"SPX close <b>{f2(px)}</b> ({src})"]
                if st_["go"] and st_["pnl"] is not None:
                    tot = f" · × {st_['n']} = <b>${st_['pnl'] * st_['n']:+,.0f}</b>" if st_["n"] else ""
                    lines.append(f"Entry ${f2(st_['entry'])} → P&L <b>${st_['pnl']:+,.0f}</b>/contract{tot}")
                await self.send(f"{d}:result", "\n".join(lines))
        # day ZIP + win/loss report to GitHub (data branch) after the close – no browser needed
        settled = r.get("status") != "signal" or f"{d}:result" in self.sent
        if self.gh and m_now >= PUSH_AT and settled and f"{d}:gh" not in self.sent and d in self.spx:
            tries, last = self.push_tries.get(d, (0, 0))
            if tries < 3 and time.time() - last > 300:
                self.push_tries[d] = (tries + 1, time.time())
                ok = await asyncio.get_running_loop().run_in_executor(None, self.push_day, d)
                if ok:
                    self._mark(f"{d}:gh")

    # ---------------- settlement, daily report, GitHub ----------------
    def settlement(self, d, r, px, src):
        tr = self.state.get("trade") or {}
        live = tr.get("date") == d and tr.get("short") is not None
        short, long_ = (tr["short"], tr["long"]) if live else (r["short"], r.get("long"))
        go = tr.get("go") if live else r.get("gate")
        entry = (tr.get("entry") if tr.get("entry") is not None else tr.get("credit")) if live else None
        intr, cat = E.settle(r["side"], short, px, self.cfg["width"])
        pnl = round((entry - intr) * 100) if (go and entry is not None) else None
        n = E.contracts(self.account, entry, self.cfg) if (go and entry) else None
        st_ = dict(px=px, src=src, short=short, long=long_, go=bool(go), entry=entry, intr=round(intr, 2), cat=cat,
                   pnl=pnl, n=n, live=live)
        self.settled[d] = st_
        return st_

    def day_eval(self, d):
        """full-day evaluation of any loaded day (same as the dashboard history)"""
        days = sorted(x for x, a in self.spx.items() if x < d and np.sum(~np.isnan(a[:, 3])) >= 300)[-self.cfg["look_n"]:]
        hist = [self.sq_cache.setdefault(q, E.returns_sq(self.spx[q][:, 3])) for q in days]
        bars, v1d, vix = self.day_arrays(d)
        return E.evaluate_day(d, bars, v1d, vix, hist, 390, self.cfg)

    def report_row(self, d):
        r = self.day_eval(d)
        row = dict(date=d, status=r.get("status"), bot_version=__version__, tracked="rebuilt")
        if r.get("status") != "signal":
            return row
        st_ = self.settled.get(d)
        if st_ is None:
            px, src = self.settle_close(d)
            if px is None and r.get("close") is not None:
                px, src = r["close"], "provisional – 15:59 bar"
            st_ = self.settlement(d, r, px, src) if px is not None else None
        tr = self.state.get("trade") or {}
        live = tr.get("date") == d and tr.get("short") is not None
        row.update(sig_time=r["sig_time"], side="bull put" if r["side"] == "put" else "bear call",
                   decision="TRADE" if (st_["go"] if st_ else r["gate"]) else "SKIP", why=r.get("why") or "",
                   ratio=f2(r.get("ratio")), thr=r.get("thr"), vix1d_rise=f2(r.get("jump")), vix_open=f2(r.get("vix_open"), 1),
                   tracked="live" if live else "rebuilt (bot not running at the signal)")
        if st_:
            res = {0: "WIN", 1: "LOSS", 2: "MAX LOSS"}[st_["cat"]]
            row.update(short=f2(st_["short"], 0), long=f2(st_["long"], 0), spx_close=f2(st_["px"]), close_source=st_["src"],
                       intrinsic=f2(st_["intr"]), result=res if st_["go"] else f"would {res}",
                       entry_credit=f2(st_["entry"]) if st_["entry"] is not None else "",
                       contracts=st_["n"] if st_["n"] is not None else "",
                       pnl_per_contract=st_["pnl"] if st_["pnl"] is not None else "",
                       pnl_total=(st_["pnl"] * st_["n"]) if (st_["pnl"] is not None and st_["n"]) else "")
        else:
            row.update(short=f2(r.get("short"), 0), long=f2(r.get("long"), 0))
        if live and tr.get("qg_track_short") is not None:
            row.update(qg_likely=f"{f2(tr['qg_track_short'],0)}/{f2(tr['qg_track_long'],0)}", qg_credit=f2(tr.get("qg_track_entry")))
        return row

    def push_day(self, d):
        """save the day ZIP and update data/report.csv on the GitHub data branch (adds rebuilt rows for missed days)"""
        import csv, io
        try:
            rows = {}
            old, _ = self.gh.get(REPORT_PATH)
            if old:
                for x in csv.DictReader(io.StringIO(old.decode())):
                    rows[x["date"]] = x
            for q in [x["date"] for x in (self.state.get("history") or [])]:
                if q not in rows and q < d:
                    rows[q] = self.report_row(q)          # days the bot missed or before this version
            rows[d] = self.report_row(d)                 # today's live row always wins
            buf = io.StringIO()
            w = csv.DictWriter(buf, fieldnames=REPORT_COLS, extrasaction="ignore")
            w.writeheader()
            for q in sorted(rows):
                w.writerow({k: rows[q].get(k, "") for k in REPORT_COLS})
            self.gh.put(f"data/zips/dh_orb_{d}.zip", self.day_zip(d), f"DH ORB-H {d}: day data (v{__version__})")
            row = rows[d]
            self.gh.put(REPORT_PATH, buf.getvalue().encode(),
                        f"DH ORB-H {d}: {row.get('decision') or row.get('status')} {row.get('result', '')}".strip())
            self.log(f"saved to GitHub: day ZIP + report row for {d}")
            self.gh_err = None
            return True
        except Exception as e:
            self.gh_err = f"{type(e).__name__}: {e}"[:300]
            self.log(f"GitHub save failed: {self.gh_err}"[:200])
            return False

    def test_github(self):
        """dashboard button: run the real end-of-day save for the last complete trading day -> (ok, message)"""
        if not self.gh:
            return False, "GH_TOKEN secret missing – add it in Streamlit secrets and reboot"
        now = datetime.now(ET)
        today = now.date().isoformat()
        after_close = now.weekday() < 5 and now.hour * 60 + now.minute >= PUSH_AT
        days = sorted(d for d, a in self.spx.items() if np.sum(~np.isnan(a[:, 3])) >= 300 and (d < today or after_close))
        if not days:
            return False, "no complete trading day loaded yet – wait a minute after the reboot and try again"
        d = days[-1]
        ok = self.push_day(d)
        if not ok:
            return False, f"save for {d} failed: {getattr(self, 'gh_err', '?')}"
        row = self.report_row(d)
        return True, (f"saved {d} to GitHub (branch '{self.gh.branch}'): data/report.csv + data/zips/dh_orb_{d}.zip · "
                      f"{row.get('decision') or row.get('status')} {row.get('result', '')} · close {row.get('spx_close', '–')} "
                      f"({row.get('close_source', '–')})")

    # ---------------- history for the dashboard ----------------
    def history(self, n=15):
        days = sorted(d for d, a in self.spx.items() if np.sum(~np.isnan(a[:, 3])) >= 300)
        today = datetime.now(ET).date().isoformat()
        out = []
        for j, d in enumerate(days):
            if d >= today or j < 5:
                continue
            if d in self._hist_cache:
                out.append(self._hist_cache[d]); continue
            bars, v1d, vix = self.day_arrays(d)
            hist = [self.sq_cache.setdefault(q, E.returns_sq(self.spx[q][:, 3])) for q in days[max(0, j - self.cfg["look_n"]):j]]
            r = self.apply_official(E.evaluate_day(d, bars, v1d, vix, hist, 390, self.cfg), d)
            row = dict(date=d, hist=len(hist))
            if r.get("status") == "signal":
                row.update(signal=f"{'▲ put' if r['side']=='put' else '▼ call'} {r['sig_time']}", strikes=f"{f2(r.get('short'),0)}/{f2(r.get('long'),0)}",
                           decision="TRADE" if r["gate"] else f"skip – {r['why'] or 'ratio ' + f2(r['ratio'])}",
                           result={0: "WIN", 1: "LOSS", 2: "MAX LOSS"}.get(r.get("cat"), "–") if r["gate"] else
                           ("(would win)" if r.get("cat") == 0 else "(would lose)"))
            else:
                row.update(signal=r.get("status"), strikes="–", decision="NO TRADE", result="–")
            self._hist_cache[d] = row
            out.append(row)
        return out[-n:][::-1]

    # ---------------- chart data for the dashboard ----------------
    def available_days(self, n=15):
        days = sorted((d for d, a in self.spx.items() if np.sum(~np.isnan(a[:, 3])) > 0), reverse=True)
        return days[:n]

    def chart_day(self, d):
        """candles (ET wall-clock as epoch seconds) + levels + signal for one day"""
        if d not in self.spx:
            return None
        bars, v1d, vix = self.day_arrays(d)
        days = sorted(x for x, a in self.spx.items() if x < d and np.sum(~np.isnan(a[:, 3])) >= 300)[-self.cfg["look_n"]:]
        hist = [self.sq_cache.setdefault(q, E.returns_sq(self.spx[q][:, 3])) for q in days]
        today = datetime.now(ET).date().isoformat()
        n_done = (self.state.get("today") or {}).get("n_done", 390) if d == today else 390
        r = E.evaluate_day(d, bars, v1d, vix, hist, n_done, self.cfg)
        if n_done >= 390:
            self.apply_official(r, d)
        y, m, dd = map(int, d.split("-"))
        base = int(datetime(y, m, dd, 9, 30).replace(tzinfo=ZoneInfo("UTC")).timestamp())   # ET wall time shown as UTC
        candles = [dict(time=base + i * 60, open=float(b[0]) if not np.isnan(b[0]) else float(b[3]), high=float(b[1]),
                        low=float(b[2]), close=float(b[3])) for i, b in enumerate(bars[:n_done]) if not np.isnan(b[3])]
        tr = self.state.get("trade") or {}
        out = dict(date=d, candles=candles, r=r, base=base)
        if d == today and tr.get("date") == d:
            out["trade"] = tr
        return json.loads(json.dumps(out, default=_json))

    # ---------------- run ----------------
    async def session(self):
        self.dx = DXLink(self.auth, self.on_event)
        await self.dx.connect()
        self.subc, self.rec_syms, self.rec_last = {}, set(), None
        ft = int((time.time() - HIST_CAL_DAYS * 86400) * 1000)
        await self.dx.subscribe([{"type": "Candle", "symbol": s, "fromTime": ft} for s in ("SPX{=m}", "VIX1D{=m}", "VIX{=m}")])
        t_conn = time.time()
        with self.lock:
            self.state["feed"] = "connected"
        self.log("feed connected, loading history…")
        self._load_rec(datetime.now(ET).date().isoformat())
        self.resume_trade()

        async def ticker():
            last_hist, extra_done, hist_logged = 0, False, False
            while True:
                await asyncio.sleep(1)
                if not extra_done and time.time() - t_conn > 15:
                    # official-close sources, requested separately so they can never hold up the minute history
                    extra_done = True
                    try:
                        await self.dx.setup_extra(EXTRA_FIELDS)
                        await self.dx.subscribe([{"type": "Candle", "symbol": "SPX{=d}", "fromTime": ft},
                                                 {"type": "Summary", "symbol": "SPX"}])
                    except Exception as e:
                        self.log(f"official-close feed not available: {e!r}"[:160])
                if not hist_logged and time.time() - t_conn > 30:
                    hist_logged = True
                    full = sum(1 for a in self.spx.values() if np.sum(~np.isnan(a[:, 3])) >= 300)
                    self.log(f"history loaded: {full} full SPX days, {len(self.spx)} days with bars, "
                             f"{len(self.v1d)} VIX1D days, {len(self.daily)} daily closes")
                await self.tick()
                try:
                    await self.record_tick(datetime.now(ET))
                except Exception as e:
                    self.log(f"recorder error: {e!r}")
                if time.time() - last_hist > 60:
                    h = self.history()
                    with self.lock:
                        self.state["history"] = h
                    last_hist = time.time()

        await asyncio.gather(self.dx.run(), ticker())

    async def main(self):
        backoff = 5
        while True:
            try:
                await self.session()
            except Exception as e:
                with self.lock:
                    self.state["feed"] = f"reconnecting ({type(e).__name__}: {str(e)[:60]})"
                self.log(f"feed error: {e!r}")
                traceback.print_exc()
            finally:
                if self.dx:
                    await self.dx.close()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    def start(self):
        def run():
            self.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.loop)
            self.loop.run_until_complete(self.main())
        t = threading.Thread(target=run, daemon=True, name="dh-orb-worker")
        t.start()
        return t

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(self.state, default=_json))


def hhmm_(i):
    m = 570 + i
    return f"{m // 60:02d}:{m % 60:02d}"


def _n(x):
    try:
        v = float(x)
        return v if v == v else None
    except (TypeError, ValueError):
        return None


def _json(o):
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, datetime):
        return o.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(o, tuple):
        return list(o)
    return str(o)


def load_secrets():
    keys = ["TT_CLIENT_SECRET", "TT_REFRESH_TOKEN", "TG_BOT_TOKEN", "TG_CHAT_ID", "ACCOUNT_SIZE", "GH_TOKEN", "GH_REPO", "GH_DATA_BRANCH"]
    s = {k: os.environ[k] for k in keys if k in os.environ}
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".streamlit", "secrets.toml")
    if len(s) < 4 and os.path.exists(p):
        import tomllib
        with open(p, "rb") as f:
            s = {**tomllib.load(f), **s}
    return s


if __name__ == "__main__":
    w = Worker(load_secrets())
    asyncio.run(w.main())
