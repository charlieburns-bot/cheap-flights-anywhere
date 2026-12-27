#!/usr/bin/env python3
"""Watch flexible flight dates. See --help for local JSON and Blob modes."""
import argparse, datetime as dt, json, os, re, subprocess, sys, tempfile, threading, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

WATCH, HISTORY, COUPONS, RUNS = "flight_watch", "flight_watch_history", "flight_coupons", "flight_watch_runs"
TODAY = dt.datetime.now(ZoneInfo("Europe/Madrid")).date()
# Airlines that don't sell through-tickets with others: mixing one into a leg means separate tickets.
NO_CONNECT = {"FR", "RK", "W4", "W6", "W9", "U2", "EC", "HV", "TO", "V7", "F9", "NK", "G4", "LS"}
MIN_DROP, MIN_DROP_PCT = 10, 0.10
CACHE_HOURS = 6
AIRLINE = {"FR": "Ryanair", "RK": "Ryanair UK", "VY": "Vueling", "IB": "Iberia", "TP": "TAP", "EI": "Aer Lingus", "U2": "easyJet", "EC": "easyJet Europe", "W4": "Wizz Air Malta", "W6": "Wizz Air", "W9": "Wizz Air UK", "HV": "Transavia", "TO": "Transavia France", "SK": "SAS", "DY": "Norwegian", "D8": "Norwegian", "V7": "Volotea", "BA": "British Airways", "KL": "KLM", "AF": "Air France"}
RESULT_FIELDS = ("best_price", "last_price", "alerted_price", "best_link", "best_found", "coupon_tip", "best_flight", "quote_source", "deal_dates")
MIN_STAY_HOURS = 40  # a weekend that comes home Sunday at dawn isn't one, unless the dates allow no more
# Rough one-way bus or train to Seville in dollars; counted only when the row also lists SVQ.
GROUND = {"XRY": 12, "AGP": 23, "FAO": 30, "MAD": 40}
STATS = {"kiwi_calls": 0, "kiwi_retries": 0, "google_calls": 0, "blob_calls": 0}
LOCK = threading.Lock()


def blob(op, body):
    with LOCK:
        STATS["blob_calls"] += 1
    r = subprocess.run(["blob", "platform", op, "--json", json.dumps(body)], capture_output=True, text=True, timeout=120)
    if r.returncode:
        raise RuntimeError(f"{op}: {(r.stderr or r.stdout)[:400]}")
    return json.loads(r.stdout or "{}")


def load():
    """The open watches and the active coupons, in one read."""
    d = blob("queryTables", {"sql": f"SELECT 'w' AS k, to_jsonb(t) AS r FROM {WATCH} t WHERE status IS NULL OR status NOT IN ('Paused','Ended') "
                                    f"UNION ALL SELECT 'c', to_jsonb(c) FROM {COUPONS} c WHERE status = 'Active'"})
    got = [(k, json.loads(r) if isinstance(r, str) else r) for k, r in d["rows"]]
    return sorted((r for k, r in got if k == "w"), key=lambda r: r["created_at"]), [r for k, r in got if k == "c"]


ONE = threading.Lock()  # Overlapping Kiwi requests made live searches less reliable.
kiwi_failures = 0
kiwi_gap = kiwi_finished = 0.0


def kiwi_response(raw):
    msg = next(json.loads(l.removeprefix("data:").strip()) for l in raw.splitlines() if l.removeprefix("data:").lstrip().startswith("{"))
    if msg.get("error") or msg.get("result", {}).get("isError"):
        raise ValueError("Kiwi returned a tool error")
    d = json.loads("".join(c.get("text", "") for c in msg["result"]["content"]))
    if d.get("error") or not isinstance(d.get("itineraries"), list):
        raise ValueError(str(d.get("error") or "missing itinerary list"))
    return d["itineraries"]


def kiwi(args):
    global kiwi_failures, kiwi_gap, kiwi_finished
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "search-flight", "arguments": {
        "sort": "price", "currency": "USD", "adults_hand_bags": 0, "adults_hold_bags": 0, **args}}}
    req = urllib.request.Request("https://mcp.kiwi.com", json.dumps(body).encode(), {
        "Content-Type": "application/json", "Accept": "application/json, text/event-stream", "User-Agent": "Mozilla/5.0"})
    with ONE:
        for attempt in range(3):
            if kiwi_failures >= 6:
                raise RuntimeError("Kiwi unavailable: paused after six consecutive failed calls")
            gap = max(kiwi_gap, 0.75 + attempt - 1 if attempt else 0)
            time.sleep(max(0, kiwi_finished + gap - time.monotonic()))
            STATS["kiwi_calls"] += 1; STATS["kiwi_retries"] += attempt > 0
            try:
                with urllib.request.urlopen(req, timeout=6) as response:
                    result = kiwi_response(response.read().decode())
                kiwi_failures = 0
                kiwi_gap = max(0, kiwi_gap - 0.08)
                return result
            except (OSError, ValueError, KeyError, TypeError, StopIteration) as e:
                kiwi_failures += 1
                kiwi_gap = min(1.5, max(0.75, kiwi_gap + 0.35))
                if attempt == 2:
                    raise RuntimeError(f"Kiwi: {str(e) or type(e).__name__}"[:200]) from e
            finally:
                kiwi_finished = time.monotonic()


day = lambda v: dt.date.fromisoformat(str(v)[:10]) if v else None
dmy = lambda d: d.strftime("%d/%m/%Y")
nice = lambda d: f"{d:%a %b} {d.day}"
codes = lambda v: ",".join(p.strip() for p in str(v).split(",") if p.strip())
when = lambda t: dt.datetime.fromisoformat(t[:19])


def separate(leg):
    c = {s["carrier"] for s in leg["segments"]}
    return len(c) > 1 and bool(c & NO_CONNECT)


def clock(t):
    d = dt.datetime.fromisoformat(t[:19])
    return f"{nice(d.date())} {d.hour % 12 or 12}:{d:%M} {d:%p}"


def describe(leg):
    airlines = " + ".join(dict.fromkeys(s["carrierName"] for s in leg["segments"]))
    stops = "nonstop" if leg["stops"] == 0 else f"{leg['stops']} stop via " + ", ".join(leg["route"][1:-1])
    return f"{leg['from']} to {leg['to']} {clock(leg['departureTime'])}, {stops}, {airlines}"


def safe_link(value, *hosts):
    url = urlsplit(value or "")
    return url.scheme == "https" and url.netloc in hosts


def pick(its, home, round_trip=False, priority=False):
    """The cheapest sensible fare, counting the bus or train when SVQ is an option and it uses another airport."""
    best = None
    for relaxed in (False, True):  # a short stay only when nothing longer exists
        for it in its:
            legs = [it[k] for k in ("outbound", "inbound") if it.get(k)]
            if not legs or round_trip and len(legs) != 2 or not safe_link(it.get("bookingUrl"), "kiwi.com", "www.kiwi.com"):
                continue
            if any(map(separate, legs)) or it.get("isSelfTransfer") or it.get("selfTransfer"):
                continue
            stay = when(legs[1]["departureTime"]) - when(legs[0]["arrivalTime"]) if len(legs) > 1 else dt.timedelta()
            if len(legs) > 1 and stay <= dt.timedelta():
                continue
            ends = [legs[0]["from"]] + [l["to"] for l in legs[1:]]
            ground = sum(GROUND.get(e, 0) for e in ends) if "SVQ" in home else 0
            fare = round(float(it["price"]), 2)
            if not 0 < fare:
                continue
            total = round(fare + ground, 2)
            short = len(legs) > 1 and stay < dt.timedelta(hours=MIN_STAY_HOURS)
            if short and not relaxed and not (priority and total < 50 and stay >= dt.timedelta(hours=24)):
                continue
            if best and (best["price"], -best["stay"]) <= (total, -stay):
                continue
            segs = [s for l in legs for s in l["segments"]]
            best = {"price": total, "stay": stay, "short_stay": short, "fare": fare, "ground": ground, "link": it["bookingUrl"], "source": "Kiwi",
                    "flight": "; back ".join(map(describe, legs)) + (f". ${fare:g} fare plus about ${ground} for the bus or train" if ground else ""),
                    "airlines": {s["carrier"] for s in segs}, "names": " + ".join(dict.fromkeys(s["carrierName"] for s in segs)),
                    "out": day(legs[0]["departureTime"]), "back": day(legs[1]["departureTime"]) if len(legs) > 1 else None,
                    "a": legs[0]["from"], "b": legs[0]["to"], "same": len(legs) < 2 or legs[1]["to"] == legs[0]["from"]}
        if best:
            break
    return best


def parse_google(data, round_trip):
    if not safe_link(data.get("link"), "www.google.com"):
        return None
    fares = []
    for flight in data.get("flights", []):
        m = re.match(r"^\d+: ([^$|]+?) \$([\d,]+(?:\.\d{2})?)\b", flight)
        if not m or round_trip and not ("(round trip)" in flight and "; back " in flight and "unverified" not in flight.lower()):
            continue
        air = list(dict.fromkeys(re.findall(r"\b([A-Z][A-Z0-9]|[0-9][A-Z]) \d{1,4}\b", flight)))
        if not air:
            continue
        names = " + ".join(dict.fromkeys(AIRLINE.get(c, m[1] if i == 0 else c) for i, c in enumerate(air)))
        fares.append((float(m[2].replace(",", "")), flight[m.start(1):].split(" | bags not listed")[0], data["link"], set(air), names))
    return min(fares, key=lambda f: f[0], default=None)


def google(best, nonstop):
    g = {"from": best["a"], "to": best["b"], "depart": str(best["out"])} | ({"return": str(best["back"])} if best["back"] else {}) | ({"nonstop": True} if nonstop else {})
    with LOCK:
        STATS["google_calls"] += 1
    try:
        return parse_google(blob("findFlights", g), bool(best["back"]))
    except Exception:
        return None


def prior_google(w):
    return w["quote_source"] == "Google Flights" or not w["quote_source"] and safe_link(w["best_link"], "www.google.com")


def check_google(w, best):
    # Recheck a prior Google winner and any potential alert; sample far-over-cap Kiwi rows every third day.
    baseline = w["alerted_price"] or w["best_price"]
    return (not w["last_price"] or prior_google(w) or best["price"] <= max(w["max_price"] or 0, 50) + 15
            or baseline is not None and baseline - best["price"] >= max(MIN_DROP, MIN_DROP_PCT * baseline)
            or (TODAY.toordinal() + sum(map(ord, w["destination"]))) % 3 == 0)


def search(w, crosscheck):
    """The cheapest fare for one row, or None when there truly is none."""
    d1, d2, r1, r2 = (day(w[k]) for k in ("depart_from", "depart_to", "return_from", "return_to"))
    d1 = max(d1, TODAY); d2 = max(d2 or d1, d1); r1 = r1 or r2
    home = codes(w["origin"]).upper().split(",")
    to = codes(w["destination"]).upper()
    q = {"flyFrom": ",".join(home), "flyTo": to, "departureDate": dmy(d1), "departureDateTo": dmy(d2),
         "max_sector_stopovers": 0 if w["nonstop"] else 1}
    if r1:
        r1 = max(r1, d1); q |= {"returnDate": dmy(r1), "returnDateTo": dmy(max(r2 or r1, r1))}
    its = kiwi(q)
    best = pick(its, home, bool(r1), w["priority"])
    # Kiwi's cheapest 15 may hide a better SVQ fare once ground costs are counted.
    if "SVQ" in home and len(home) > 1 and len(its) >= 15 and (not best or best["short_stay"] or best["price"] > float(its[-1]["price"])):
        try:
            svq = pick(kiwi(q | {"flyFrom": "SVQ"}), home, bool(r1), w["priority"])
            best = min(filter(None, (best, svq)), key=lambda b: (b["short_stay"] and not (w["priority"] and b["price"] < 50 and b["stay"] >= dt.timedelta(hours=24)), b["price"]), default=None)
        except RuntimeError:
            if not best:
                raise
    if not best:
        return None
    g = None
    if crosscheck and best["same"] and check_google(w, best):
        g = google(best | ({"b": to} if re.fullmatch("[A-Z]{3}", to) else {}), w["nonstop"])
    if g:
        fare, text, link, air, names = g
        if fare <= best["fare"]:
            best |= {"price": round(fare + best["ground"], 2), "fare": fare, "link": link, "source": "Google Flights", "airlines": air, "names": names,
                     "flight": text[:400] + (f" Plus about ${best['ground']} for the bus or train." if best["ground"] else "")}
        elif fare > 1.4 * best["fare"]:
            best["doubt"] = f" Google shows ${fare:g} for those dates."
    best["google_unconfirmed"] = crosscheck and prior_google(w) and g is None
    return best


def coupon_tip(best, coupons):
    """Discounts that fit this fare's airline, booking day, and travel dates."""
    tips = []
    for c in coupons:
        air = {x.strip().upper() for x in (c["airlines"] or "").split(",") if x.strip()}
        if air and not air & best["airlines"]:
            continue
        if c["title"] == "Ryanair with an ESNcard" and best.get("b") in {"MAD", "BCN", "PMI", "IBZ", "MAH", "ALC", "VLC", "BIO", "SCQ", "OVD", "SDR", "TFS", "TFN", "LPA"}:
            continue  # Spanish domestic departures from the Seville-area hub don't qualify.
        if c["title"] == "easyJet public UK-route sale" and best.get("b") not in {"LON", "LGW", "LTN", "LHR", "STN", "SEN", "MAN", "EDI", "BRS", "BFS", "BHX", "GLA", "LPL", "NCL"}:
            continue
        by, t1, t2 = day(c["book_by"]), day(c["travel_from"]), day(c["travel_to"])
        if (by and by < TODAY) or (t1 and best["out"] < t1) or (t2 and (best["back"] or best["out"]) > t2):
            continue
        if c["min_days_ahead"] and (best["out"] - TODAY).days < c["min_days_ahead"]:
            continue
        tips.append((not air, f"{c['title']}: {c['discount']}" + (f" (book by {nice(by)})" if by else "")))
    return "; ".join(t for _, t in sorted(tips)[:3])


def bracket(price):
    return 2 if price < 30 else 1 if price < 50 else 0


def news(w, best, fresh):
    """One reason per quote, preferring the strongest bracket. Compare declines with the last alert."""
    p, cap, told = best["price"], w["max_price"], None if fresh else w["alerted_price"]
    seen = {} if fresh or not w["deal_dates"] else json.loads(w["deal_dates"])
    if w["priority"] and best["back"] and (tier := bracket(p)):
        dates = f"{best['out']}/{best['back']}"
        prev = seen.get(dates, 0)
        seen[dates] = max(tier, prev)
        if tier > prev:
            return ("SUPER CHEAP — under $30 round trip" if tier == 2 else "under $50 round trip"), seen
    if cap and p <= cap and (told is None or told > cap):
        return f"at or below your ${cap:g} max", seen
    if (fresh or w["best_price"] is None) and not w["priority"]:
        return "first price", seen
    ref = None if fresh else (told if told is not None else w["best_price"])
    if ref is not None and ref - p >= max(MIN_DROP, MIN_DROP_PCT * ref):
        return f"down from ${ref:g}", seen
    return None, seen


def message(w, best, why):
    dates = nice(best["out"]) + (f" to {nice(best['back'])}" if best["back"] else ", one way")
    name = re.sub(r"\s+", " ", w["title"])[:100]
    line = f"{name}: ${best['price']:g}, {why}. {best['names'][:100]}, {dates}, {best['a']}–{best['b']}"
    if best["ground"]:
        line += f", incl. ~${best['ground']} ground travel"
    if best["short_stay"]:
        line += ", under 40h there"
    return line + "." + best.get("doubt", "") + f" Live quote, not checkout: {best['link']}"


KEYS = ("origin", "destination", "depart_from", "depart_to", "return_from", "return_to", "nonstop")
INPUTS = (*KEYS, "title", "max_price", "priority", "paused")
EVENT_DEFAULTS = dict.fromkeys((*RESULT_FIELDS, "search_key", "last_checked", "status"))


def validate(w):
    for field in ("origin", "destination"):
        if not re.fullmatch(r"[A-Z]{3}(?:,[A-Z]{3})*", codes(w[field]).upper()):
            raise ValueError("use comma-separated three-letter airport or city codes")
    for field in KEYS[2:6]:
        if w[field] is not None and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(w[field])):
            raise ValueError("use exact YYYY-MM-DD dates in each field")
    d1, d2, r1, r2 = (day(w[k]) for k in KEYS[2:6])
    if (d2 and d2 < d1) or (r1 and r2 and r2 < r1):
        raise ValueError("a date window ends before it starts")
    if (r2 or r1 or dt.date.max) < d1:
        raise ValueError("the return date is before the departure date")
    end = min(d2 or d1, r2 or r1 or dt.date.max)
    return end


def local_load(path, state_path):
    config = json.loads(path.read_text())
    state = json.loads(state_path.read_text()) if state_path.exists() else {"watches": {}, "history": []}
    watches = []
    for row in config["watches"]:
        ident = row["id"]
        if not isinstance(ident, str) or not ident or any(w["id"] == ident for w in watches):
            raise ValueError("each watch needs a unique nonempty string id")
        if not row.get("paused"):
            watches.append(EVENT_DEFAULTS | state["watches"].get(ident, {}) | {k: row.get(k) for k in INPUTS} | {"id": ident, "version": None, "status": "Watching"})
    return watches, config.get("coupons", []), state


def local_save(state, path, changes):
    for c in changes:
        if c["table"] == WATCH:
            state["watches"].setdefault(c["id"], {}).update(c["values"])
        elif c["table"] == HISTORY:
            state["history"].append(c["values"])
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        try:
            json.dump(state, f, indent=2)
            f.close()
            os.replace(f.name, path)
        finally:
            if os.path.exists(f.name):
                os.unlink(f.name)


def handoff(alerts):
    """Pass every deal with its link to the texting chat; never silently truncate."""
    intro = "Please text each distinct deal below once, with its link. 'SUPER CHEAP' is the under-$30 bracket.\n"
    groups, current, length = [], [], len(intro)
    for ident, line in alerts:
        if len(line) + len(intro) > 2000:
            groups.append([(ident, None)])
            continue
        if length + len(line) + 1 > 2000:
            groups.append(current); current, length = [], len(intro)
        current.append((ident, line)); length += len(line) + 1
    if current:
        groups.append(current)
    failed = set()
    for group in groups:
        try:
            if group[0][1] is None:
                raise ValueError("deal link too long for text handoff")
            blob("handToTexts", {"watching": "their Flight watch table", "text": intro + "\n".join(t for _, t in group)})
        except Exception as e:
            print(f"Alert handoff failed: {e}", file=sys.stderr)
            failed.update(i for i, _ in group)
    return failed


def run(args):
    t0 = time.monotonic()
    now = dt.datetime.now(dt.timezone.utc)
    if args.local:
        if args.local.resolve() == args.state.resolve():
            raise ValueError("configuration and state must be different files")
        watches, coupons, state = local_load(args.local, args.state)
    else:
        watches, coupons = load()
    changes, texts, notes, due, cached = [], [], [], [], 0
    def change(w, v):
        changes.append({"op": "change", "table": WATCH, "id": w["id"], "version": w["version"], "values": v})
    for w in watches:
        if not (w["origin"] and w["destination"] and w["depart_from"]):
            continue
        w["title"] = w["title"] or f"{w['origin']} to {w['destination']}"
        try:
            end = validate(w)
        except ValueError as e:
            note = f"Check this watch: {e}."
            notes.append(f"{w['title']}: {note}")
            if w["best_flight"] != note:
                change(w, {"best_flight": note})
            continue
        key = "|".join(str(w[k] or "") for k in KEYS)
        if end < TODAY:
            change(w, {"status": "Ended"})
        elif not args.force and key == w["search_key"] and w["last_checked"] and now - dt.datetime.fromisoformat(w["last_checked"]) < dt.timedelta(hours=CACHE_HOURS):
            cached += 1
        else:
            due.append((w, key))

    def attempt(x):
        try:
            return search(x[0], not args.local), None
        except Exception as e:
            return None, str(e)[:200]
    fares = failed = 0
    with ThreadPoolExecutor(max_workers=4) as pool:
        found = list(pool.map(attempt, due))
    for (w, key), (best, err) in zip(due, found):
        fresh = key != w["search_key"]  # a different search cannot inherit its old price history baseline
        stamp = {"last_checked": now.isoformat()}
        if err:
            failed += 1; notes.append(f"{w['title']}: search failed, {err}"); continue
        if not best:
            notes.append(f"{w['title']}: no qualifying flight in this search")
            empty = dict.fromkeys(RESULT_FIELDS) | {"search_key": key, "status": "Watching", "best_flight": "No qualifying flight in this search."}
            change(w, stamp | (empty if fresh else {}))
            continue
        fares += 1
        price = best["price"]
        why, seen = news(w, best, fresh)
        if not fresh and best["google_unconfirmed"] and w["last_price"] is not None and price > w["last_price"]:
            # Disagreement between sources is not a price rebound; a different cheap weekend is still news.
            if why:
                texts.append((w["id"], message(w, best, why)))
                stamp |= {"deal_dates": json.dumps(seen, separators=(",", ":")), "alerted_price": min(price, w["alerted_price"] or price)}
            change(w, stamp)
            notes.append(f"{w['title']}: ${price:g} Kiwi; previous Google quote could not be rechecked" + (f", {why}" if why else ""))
            continue
        cap = w["max_price"]
        deal = (cap and price <= cap) or (w["priority"] and best["back"] and bracket(price))
        v = {"last_price": price, "coupon_tip": coupon_tip(best, coupons) or None, "status": "Deal" if deal else "Watching",
             "quote_source": best["source"], "search_key": key, "deal_dates": json.dumps(seen, separators=(",", ":"))}
        if fresh or w["best_price"] is None or price < w["best_price"]:
            v |= {"best_price": price, "best_found": str(TODAY), "best_flight": best["flight"], "best_link": best["link"]}
        if why:
            v["alerted_price"] = price
            texts.append((w["id"], message(w, best, why)))
        elif fresh:
            v["alerted_price"] = None
        if fresh or price != w["last_price"]:
            changes.append({"op": "create", "table": HISTORY, "values": {"title": f"{w['title']}, {TODAY}", "watch": [w["id"]], "checked": now.isoformat(),
                            "price": price, "flight": best["flight"], "source": best["source"], "link": best["link"]}})
        change(w, {k: x for k, x in v.items() if x != w[k]} | stamp)
        notes.append(f"{w['title']}: ${price:g} {best['source']}{', ' + why if why else ''}")
    undelivered = set()
    if texts:
        if args.local or args.dry or args.no_text:
            notes.extend(f"ALERT: {line}" for _, line in texts)
        else:
            undelivered = handoff(texts)
            changes = [c for c in changes if c.get("id") not in undelivered and not undelivered.intersection(c["values"].get("watch", []))]
    stats = {"seconds": round(time.monotonic() - t0, 1), "watches": len(watches), "checked": len(due), "cached": cached, "fares_found": fares, "failed": failed, "texts": len(texts) - len(undelivered), **STATS}
    if not args.dry and (due or changes):
        if args.local:
            local_save(state, args.state, changes)
        else:
            changes.append({"op": "create", "table": RUNS, "values": {"title": f"{now:%Y-%m-%d %H:%M} UTC", "ran_at": now.isoformat(), **stats}})
            blob("writeRecords", {"changes": changes})  # atomic; a version conflict must not overwrite a newer trip
    print("\n".join(notes) or "Nothing due.")
    print(json.dumps(stats | {"alert_handoff_failed": len(undelivered)}))
    return int(bool(undelivered or due and failed == len(due)))


def test():
    def leg(a, b, t1, t2, *carriers):
        return {"from": a, "to": b, "departureTime": t1, "arrivalTime": t2, "stops": len(carriers) - 1, "route": [a, *"X" * (len(carriers) - 1), b],
                "segments": [{"carrier": c, "carrierName": c} for c in carriers]}
    def trip(price, a="SVQ", back="2027-01-31T18:00:00", home=None, *c):
        return {"price": price, "bookingUrl": "https://kiwi.com/example", "outbound": leg(a, "MXP", "2027-01-29T08:00:00", "2027-01-29T10:00:00", *(c or ("FR",))),
                "inbound": leg("MXP", home or a, back, back, "FR")}
    all3 = ["SVQ", "XRY", "AGP"]
    assert pick([trip(40, "AGP"), trip(60)], all3)["price"] == 60  # 40 + 46 bus loses to 60
    assert pick([trip(40, "AGP")], ["AGP"])["price"] == 40  # no Seville in the row: no bus counted
    assert pick([trip(40, "SVQ", home="XRY")], all3)["price"] == 52
    assert pick([trip(30, back="2027-01-30T06:00:00"), trip(50)], all3)["price"] == 50  # too short a stay
    assert pick([trip(30, back="2027-01-30T06:00:00")], all3)["price"] == 30  # unless it's all there is
    short = trip(29, back="2027-01-30T17:00:00")
    assert pick([short, trip(50)], all3, True)["price"] == 50
    assert pick([short, trip(50)], all3, True, True)["short_stay"]
    assert pick([trip(30, "SVQ", "2027-01-31T18:00:00", None, "FR", "VY")], all3) is None  # separate tickets
    assert pick([], all3) is None
    assert pick([trip(50), trip(50, back="2027-02-01T18:00:00")], all3)["back"] == dt.date(2027, 2, 1)  # a tie goes to the longer trip
    w = lambda best, told, cap: {"best_price": best, "alerted_price": told, "max_price": cap, "priority": False, "deal_dates": None}
    n = lambda p, *a, fresh=False: news(w(*a), {"price": p}, fresh)[0]
    assert n(90, None, None, 50) == "first price" and n(90, 80, 80, 50, fresh=True) == "first price"
    assert n(49, 57, 57, 50) == "at or below your $50 max" and n(48, 49, 49, 50) is None
    assert n(95, 100, 100, None) is None and n(90, 100, 100, None) == "down from $100"
    assert n(95, 100, 100, 90) is None and n(88, 95, 100, None) == "down from $100"
    assert [bracket(p) for p in (29.99, 30, 49.99, 50)] == [2, 1, 1, 0]
    b0 = {"out": TODAY, "back": TODAY + dt.timedelta(3)}
    w0 = w(None, None, 45) | {"priority": True}
    assert news(w0, b0 | {"price": 50}, True)[0] is None
    assert news(w0, {"price": 29, "back": None}, True)[0] == "at or below your $45 max"
    why, seen = news(w0, b0 | {"price": 49.99}, True)
    assert why == "under $50 round trip"
    previous = w(49, 49, None) | {"priority": True, "deal_dates": json.dumps(seen)}
    assert news(previous, b0 | {"price": 49}, False)[0] is None
    assert news(previous | {"deal_dates": None}, b0 | {"price": 49}, False)[0] == "under $50 round trip"  # no known same-date alert
    assert news(previous, b0 | {"price": 29.99}, False)[0].startswith("SUPER CHEAP")
    assert news(previous, b0 | {"price": 49, "back": TODAY + dt.timedelta(4)}, False)[0] == "under $50 round trip"
    payload = lambda d: 'data: ' + json.dumps({"result": {"content": [{"text": json.dumps(d)}]}})
    assert kiwi_response(payload({"itineraries": []})) == []
    for failure in ({"itineraries": [], "error": "blocked"}, {}):
        try:
            kiwi_response(payload(failure))
        except ValueError:
            pass
        else:
            raise AssertionError("provider failure was treated as no flights")
    g = {"link": "https://www.google.com/travel/flights", "flights": ["1: Ryanair $49 (round trip) | FR 8571; back W4 6309"]}
    assert parse_google(g, True)[-1] == "Ryanair + Wizz Air Malta"
    assert parse_google(g | {"flights": ["1: Ryanair $49 (round trip) | FR 8571"]}, True) is None
    assert pick([trip(30) | {"inbound": None}], all3, True) is None
    b = {"airlines": {"FR"}, "out": TODAY + dt.timedelta(20), "back": None}
    c = {"title": "R", "discount": "15%", "airlines": "FR,RK", "book_by": None, "travel_from": None, "travel_to": None, "min_days_ahead": 28}
    assert not coupon_tip(b, [c]) and coupon_tip(b | {"out": TODAY + dt.timedelta(30)}, [c]) == "R: 15%"
    assert not coupon_tip(b, [c | {"min_days_ahead": None, "book_by": str(TODAY - dt.timedelta(1))}])
    assert not coupon_tip(b | {"airlines": {"VY"}}, [c | {"min_days_ahead": None}])
    print("rules ok")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--local", type=Path, metavar="TRIPS_JSON", help="run without Blob; use public Kiwi quotes only")
    p.add_argument("--state", type=Path, default=Path("flight-watch-state.json"), help="local history and alert state file")
    p.add_argument("--force", action="store_true", help="recheck quotes from the last six hours")
    p.add_argument("--dry", action="store_true", help="never save or send anything")
    p.add_argument("--no-text", action="store_true", help="print alerts instead of sending them; still save them as reported")
    p.add_argument("--test", action="store_true", help="run offline checks")
    args = p.parse_args()
    if args.test:
        test()
        return 0
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
