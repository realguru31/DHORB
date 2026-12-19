# Changelog – DH ORB-H bot

## 1.4.5 – 2026-12-19
- History request back to exactly v1.4.2 (SPX, VIX1D, VIX 1-min candles, same feed setup). The official-close sources
  added in 1.4.3 (SPX daily candles + Summary) are now requested separately 15 s later, so they can't hold up the history
- Feed messages carrying several event types are now read in full (before, only the first type was read)
- Weekends: the dashboard shows the last trading day (range, signal, strikes, result, history count) instead of
  "weekend – no session"; no alerts are sent
- Bot log line 30 s after connecting: "history loaded: N full SPX days …" to confirm data arrived

## 1.4.4 – 2026-12-19
- Dashboard button "Test GitHub save (last trading day)": runs the real end-of-day save for the last complete trading day
  (official-close settlement, data/report.csv with backfilled days, day ZIP) and shows ✅ or the exact error
- Nothing else changed

## 1.4.3 – 2026-12-19
- Settlement fix: win/loss now uses the official SPX close (Summary event → SPX daily candle after 16:10 →
  16:00 closing print), not the 15:59 one-minute bar. Dec 16 2026 was reported WIN on the 15:59 bar (6969.90)
  but settled at 6974.08, 4.08 pts through our 6970 short = LOSS. If no official close arrives by 16:15 the
  result uses the 15:59 bar and says "provisional". Dashboard history and chart use the official close too
- 16:00 Telegram result now shows the close source, and for traded days the entry credit and P&L per contract and in total
- Day ZIP no longer goes to Telegram. From 16:16 ET it is saved to GitHub (branch `data`, `data/zips/`), together with
  `data/report.csv`: one row per day (signal, decision, strikes, entry credit, contracts, official close, intrinsic,
  result, P&L per contract and total, likely QuantGlide spread) for reconciling. Missed days are added as "rebuilt" rows.
  Needs the GH_TOKEN secret (fine-grained token, this repo only, Contents read & write); up to 3 tries, 5 min apart
- ZIP gains report_row.json
- Strategy, strikes, trade decisions and alerts unchanged

## 1.4.2 – 2026-11-04
- Day ZIP is posted to the Telegram channel automatically from 16:01 ET (up to 3 tries, 5 min apart), with a caption
  showing our spread, entry credit and the likely QuantGlide spread – no browser needed
- Dashboard download fixed (500 errors): "Prepare today's data (ZIP)" builds the file on click and keeps it in the
  session; the download button no longer reruns the page (`on_click="ignore"`), so live refreshes can't expire it.
  Requires streamlit ≥ 1.43
- Research recorder now always runs to the 13:30 entry cutoff (it used to stop 30 min after our signal);
  after a restart it reloads the day's rows from disk so the ZIP stays complete
- 5-second ladder after the trigger now runs 5 minutes (60 readings) instead of 1, for every short delta 0.05–0.13,
  with bid/ask of both legs, mid and natural credit → new `ladder_5s.csv` in the ZIP.
  Our entry credit and the QuantGlide pick still use the first minute only, exactly as before
- Dashboard: "$" amounts no longer turn into garbled math text
- Strategy, strikes, trade decisions and alerts unchanged

## 1.4.1 – 2026-11-02
- Fix: Telegram rejected the Nov 2 SKIP alert (error 400) because the text "(< $0.30)" contains a bare "<".
  All alerts are now escaped (&, <, >) with only our own bold/italic tags kept
- Safety net: if Telegram still rejects a message, it is resent immediately as plain text (no formatting), so no alert is lost;
  the bot log shows "telegram sent (plain)" when that happens
- "Send test alert" now includes the same symbols as real alerts (< > & $ Δ ≤ ≥ ✓ ✗ arrows) to prove they get through
- Strategy, strikes and trade decisions unchanged

## 1.4.0 – 2026-10-30
- Research recorder: from 10:15 ET, every minute, mid credit + delta of all 15-wide spreads with short delta
  0.06–0.14 (covers his 0.08–0.12 range), puts and calls, plus SPX – until 30 min after our signal (13:30 if none)
- Dashboard: "Spreads by minute" table with side/strike filters; "Download today's data (ZIP)" button
  (spreads_by_minute.csv, spx_1m.csv, vix1d_vix_1m.csv, our_signal.json, bot_log.txt)
- Option subscriptions are now shared/ref-counted so the recorder, entry sampling and P&L tracking never cancel each other
- Trading decision, strikes, alerts and P&L tracking unchanged

## 1.3.0 – 2026-10-27
- After a trigger: our spread is sampled every 5 s for 1 minute; entry credit = most common reading (to $0.05),
  with min/max shown
- P&L of our spread every 5 minutes until 16:00 (dashboard), per contract, % of max profit, × contracts
- QuantGlide comparison (display only): spreads with short delta in his quoted range (default 0.08–0.12, editable),
  sampled in the same minute; likely pick = delta nearest 0.10, its P&L tracked next to ours
- Login form with a Log in button
- Today's trade is saved, so P&L tracking resumes after a reboot
- Our trade decision and strikes are unchanged

## 1.2.3 – 2026-10-27
- Recent days table: skip decisions now show the actual reason (e.g. "skip – VIX1D +2.3", "skip – ratio 0.87 ≤ 1.2")
  instead of only the ratio

## 1.2.2 – 2026-10-27
- QuantGlide-style comparison strike: delta limit 0.095 → 0.105 (his Oct 27 trade 7680/7665 was at 0.101 delta).
  Display only – the traded strike is unchanged (1.16 × expected move).

## 1.2.1 – 2026-10-27
- Fix: dashboard crashed after a code update because the running bot was still the old version
  (now shows a "reboot to switch versions" banner instead)
- Replaced deprecated use_container_width

## 1.2.0 – 2026-10-27
- TradingView Lightweight Charts day chart (candles, range, triggers, signal, strikes, result) with day picker
- Dark theme across the app
- Version shown on the dashboard and in the morning Telegram message

## 1.1.0 – 2026-10-27
- Warning in the signal alert when the VIX1D value is more than 2 minutes old
- Loads 60 calendar days of 1-minute history (for the full 20-day ratio)

## 1.0.0 – 2026-10-27
- First release: tastytrade live feed, DH ORB-H rules, live mid credit check ($0.30 minimum, one strike closer on thin calls),
  QuantGlide-style delta strike, Telegram alerts (start, 10:31 levels, signal, 13:30 no trade, 16:00 result), Streamlit dashboard
