import asyncio, json, math, os, shutil, time
from datetime import datetime, timezone
import aiohttp

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MODELS_PATH = os.path.join(BASE_DIR, "models.json")
STATE_PATH = os.path.join(BASE_DIR, "data", "state.json")
BACKUP_DIR = os.path.join(BASE_DIR, "data", "backups")
ARCHIVE_DIR = os.path.join(BASE_DIR, "data", "archive")
DAILY_REPORT_PATH = os.path.join(BASE_DIR, "data", "daily_calibration.json")
WS_URL = "wss://stream.binance.com:9443/ws/!miniTicker@arr"
EXCLUDE = ("UPUSDT","DOWNUSDT","BEARUSDT","BULLUSDT","USDCUSDT","FDUSDUSDT","TUSDUSDT","BUSDUSDT","EURUSDT","USDPUSDT")
MIN_VOL = 1_500_000
MAX_SIGNALS = 4

def now_str():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")

def load_models():
    with open(MODELS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def init_state(models):
    return {
        "updated_at": now_str(),
        "scanned_pairs": 0,
        "params": {str(m["id"]): {"targetMul": m["targetMul"], "riskMul": m["riskMul"], "discount": m["discount"], "learn_events": 0} for m in models},
        "stats": {str(m["id"]): {"generated": 0, "skipped": 0} for m in models},
        "active": {str(m["id"]): {} for m in models},
        "history": {str(m["id"]): [] for m in models},
    }

def load_state(models):
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                st = json.load(f)
            base = init_state(models)
            for k in ("params", "stats", "active", "history"):
                base[k].update(st.get(k, {}))
            return base
        except Exception:
            pass
    return init_state(models)

def save_state_atomic(state):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, separators=(",", ":"))
    os.replace(tmp, STATE_PATH)

def archive_trade(model_id, record):
    os.makedirs(ARCHIVE_DIR, exist_ok=True)
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    path = os.path.join(ARCHIVE_DIR, f"trades_{day}.jsonl")
    entry = {"model_id": int(model_id), "ts_utc": datetime.now(timezone.utc).isoformat(), **record}
    with open(path, "a", encoding="utf-8") as af:
        af.write(json.dumps(entry, separators=(",", ":")) + "\n")

def write_daily_calibration(models, state):
    rows = []
    for m in models:
        mid = str(m["id"])
        hist = state["history"].get(mid, [])
        hits = sum(1 for x in hist if x.get("status") == "HIT")
        losses = sum(1 for x in hist if x.get("status") == "LOSS")
        closed = hits + losses
        win_rate = round((hits / closed) * 100, 2) if closed else 0.0
        net_ret = round(sum(float(x.get("ret", 0.0)) for x in hist), 3)
        p = state["params"].get(mid, {})
        rows.append({
            "id": m["id"], "name": m["name"], "closed": closed,
            "hits": hits, "losses": losses, "win_rate": win_rate,
            "net_ret": net_ret, "params": p
        })
    rows.sort(key=lambda r: (r["closed"] >= 10, r["win_rate"], r["net_ret"]), reverse=True)
    report = {
        "date_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "updated_at_utc": now_str(),
        "top_5_daily": rows[:5],
        "models": rows,
    }
    tmp = DAILY_REPORT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    os.replace(tmp, DAILY_REPORT_PATH)

def self_learn(state, model_id, outcome):
    p = state["params"][str(model_id)]
    p["learn_events"] += 1
    if outcome == "LOSS":
        p["riskMul"] = min(1.25, round(p["riskMul"] * 1.04, 4))
        p["discount"] = min(0.0035, round(p["discount"] * 1.08, 6))
    elif outcome == "HIT":
        p["targetMul"] = min(2.0, round(p["targetMul"] * 1.02, 4))

def score_coin(m, p_cfg, d, btc_mom):
    last = d["price"]
    open_p = d["open"] or last
    span = (d["high"] - d["low"]) or (last * 0.01)
    day_chg = ((last - open_p) / open_p) * 100
    day_range = (span / (d["low"] or last)) * 100
    range_pos = ((last - d["low"]) / span) * 100
    hist = d["history"]
    if len(hist) < 4 or d["qVol"] < MIN_VOL or day_range < 1.2:
        return None
    first = hist[0]["p"]
    prev = hist[-2]["p"]
    win_mom = ((last - first) / (first or 1)) * 100
    micro_mom = ((last - prev) / (prev or 1)) * 100
    score = 50.0
    cat = m["cat"]
    if cat == "Trend & Momentum":
        if day_chg > 18 and range_pos > 88:
            return None
        score += (16 if win_mom > 0.04 else -8) + (10 if 0.5 < day_chg < 14 else 0) + (7 if micro_mom >= 0 else -4)
    elif cat == "Mean Reversion":
        if range_pos > 65:
            return None
        score += (55 - range_pos) * 0.45 + (10 if day_chg < 1 else -4) + (8 if micro_mom >= 0 else 0)
        if m["logic"] == "pairs_lag" and btc_mom > 0 and win_mom < btc_mom:
            score += 10
    elif cat == "Volatility & Breakout":
        if day_range < 2.2:
            return None
        score += min(20, day_range * 2.2) + (12 if win_mom > 0.03 else -5) + (8 if 45 < range_pos < 86 else 0)
    elif cat == "Volume & Flow":
        if m["logic"] == "midcap" and d["qVol"] > 200_000_000:
            return None
        score += min(22, math.log10(max(1.0, d["qVol"])) * 3.1 - 12) + (10 if win_mom > 0.02 else -4) + (6 if range_pos < 75 else -5)
    else:
        if day_chg > 16 and range_pos > 82:
            return None
        score += (12 if range_pos < 60 else -6) + min(18, (win_mom / max(0.5, day_range * 0.2)) * 14) + (7 if d["qVol"] > 8_000_000 else 0)
        if m["logic"] == "risk_par" and d["qVol"] < 15_000_000:
            return None
    up = max(30, min(91, int(round(score + (((m["id"] * 17) % 11) - 5)))))
    if up < 62:
        return None
    base_target = max(0.0055, min(0.013, (day_range / 100.0) * 0.14))
    target_pct = base_target * p_cfg["targetMul"]
    loss_pct = base_target * p_cfg["riskMul"]
    buy_level = last * (1 - p_cfg["discount"])
    return {
        "upChance": up, "downChance": 100 - up,
        "buyLevel": buy_level,
        "sellTarget": buy_level * (1 + target_pct),
        "lossLimit": buy_level * (1 - loss_pct),
        "targetPct": target_pct * 100, "lossPct": loss_pct * 100,
    }

async def backup_loop(models, state):
    os.makedirs(BACKUP_DIR, exist_ok=True)
    while True:
        await asyncio.sleep(3600)
        if os.path.exists(STATE_PATH):
            stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
            shutil.copy2(STATE_PATH, os.path.join(BACKUP_DIR, f"state_{stamp}.json"))
            write_daily_calibration(models, state)
            files = sorted(os.listdir(BACKUP_DIR))
            for old in files[:-720]:
                try:
                    os.remove(os.path.join(BACKUP_DIR, old))
                except OSError:
                    pass

async def run():
    models = load_models()
    state = load_state(models)
    write_daily_calibration(models, state)
    market = {}
    last_save = 0.0
    asyncio.create_task(backup_loop(models, state))

    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(WS_URL, heartbeat=25) as ws:
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        arr = json.loads(msg.data)
                        t_now = now_str()
                        for t in arr:
                            sym = t.get("s", "")
                            if not sym.endswith("USDT") or any(sym.endswith(ex) for ex in EXCLUDE):
                                continue
                            price = float(t["c"])
                            d = market.get(sym)
                            if not d:
                                d = {"price": price, "open": float(t["o"]), "high": float(t["h"]), "low": float(t["l"]), "qVol": float(t["q"]), "history": [{"p": price, "t": t_now}]}
                                market[sym] = d
                            else:
                                d.update({"price": price, "open": float(t["o"]), "high": float(t["h"]), "low": float(t["l"]), "qVol": float(t["q"])})
                                if d["history"][-1]["p"] != price:
                                    d["history"].append({"p": price, "t": t_now})
                                    d["history"] = d["history"][-50:]

                            for m in models:
                                mid = str(m["id"])
                                sig = state["active"][mid].get(sym)
                                if not sig:
                                    continue
                                sig["price"] = price
                                if sig["status"] == "WATCHING" and price <= sig["buyLevel"]:
                                    sig["status"] = "FILLED"
                                    sig["filledAt"] = t_now
                                elif sig["status"] == "FILLED":
                                    if price >= sig["sellTarget"] or price <= sig["lossLimit"]:
                                        outcome = "HIT" if price >= sig["sellTarget"] else "LOSS"
                                        ret = ((price - sig["buyLevel"]) / sig["buyLevel"]) * 100
                                        rec = {
                                            "sym": sym, "status": outcome, "upChance": sig["upChance"], "downChance": sig["downChance"],
                                            "buyLevel": sig["buyLevel"], "filledAt": sig["filledAt"], "sellTarget": sig["sellTarget"],
                                            "lossLimit": sig["lossLimit"], "exitPrice": price, "closedAt": t_now, "ret": ret
                                        }
                                        archive_trade(m["id"], rec)
                                        state["history"][mid].insert(0, rec)
                                        state["history"][mid] = state["history"][mid][:50000]
                                        self_learn(state, m["id"], outcome)
                                        del state["active"][mid][sym]

                        btc = market.get("BTCUSDT")
                        btc_mom = ((btc["price"] - btc["history"][0]["p"]) / (btc["history"][0]["p"] or 1)) * 100 if btc and len(btc["history"]) >= 2 else 0.0
                        for m in models:
                            mid = str(m["id"])
                            act = state["active"][mid]
                            if len(act) >= MAX_SIGNALS:
                                continue
                            cands = []
                            skips = 0
                            for sym, d in market.items():
                                if sym in act:
                                    continue
                                s = score_coin(m, state["params"][mid], d, btc_mom)
                                if s:
                                    cands.append((sym, d["price"], s))
                                else:
                                    skips += 1
                            state["stats"][mid]["skipped"] += skips
                            cands.sort(key=lambda x: x[2]["upChance"], reverse=True)
                            for sym, price, s in cands[:MAX_SIGNALS - len(act)]:
                                act[sym] = {"sym": sym, "price": price, **s, "status": "WATCHING", "createdAt": t_now, "filledAt": None}
                                state["stats"][mid]["generated"] += 1

                        state["scanned_pairs"] = len(market)
                        state["updated_at"] = t_now
                        if time.monotonic() - last_save > 5.0:
                            save_state_atomic(state)
                            last_save = time.monotonic()
        except Exception:
            await asyncio.sleep(3)

if __name__ == "__main__":
    asyncio.run(run())
