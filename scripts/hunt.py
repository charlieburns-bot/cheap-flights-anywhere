#!/usr/bin/env python3
"""Weekend flight hunter from Seville (SVQ). Standard library only.

  hunt.py next 3 [opts]                 next 3 Thu->Sun weekends (Madrid date)
  hunt.py 2027-01-28 [opts]             one weekend, by its Thursday
  hunt.py 2027-03-19 --out 2027-03-19,2027-03-20 --back 2027-03-28,2027-03-29   a break / long weekend
  hunt.py kiwi FROM TO DATE [DATE_TO] [HH:MM_from]   any one-way, personal item only (FROM/TO may be comma lists)
  hunt.py sky FROM TO DATE              Skyscanner (Polish site) one route, in EUR
  hunt.py skiplag 2027-01-28 [--no-fri] [--to MAD,BCN] [--back-from VCE,PMI]   hidden-city sweep (slow, pure web: OK in background)
  hunt.py skip FROM TO DATE             Skiplagged incl. hidden-city, one route
  hunt.py predict FROM TO DATE PRICE_EUR   Skiplagged buy-now-or-wait

Run the main form in the FOREGROUND (it takes about a minute): Blob's CLI (findFlights, tables) fails in a backgrounded process.
opts: --skiplag (also run the hidden-city sweep inline; adds ~2 min)  --history-table flight_prices (Blob table of past fares; adds "typical" and saves today's)
      --no-fri (Friday is a class day)  --no-thu  --no-google  --no-sky  --returns N
      --history PATH (CSV of past outbound prices; adds "typical" and appends today's)

Sources: Kiwi.com MCP (fly-anywhere, personal-item-only fares, self-transfer), Blob findFlights (Google Flights),
Skyscanner via mcp.wondel.ai (skyscanner.pl, a second point of sale), Skiplagged MCP (hidden city, prediction).
"""
import json, sys, subprocess, urllib.request, re, datetime as dt, threading, time, os, csv, statistics
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from urllib.error import HTTPError

KIWI = "https://mcp.kiwi.com"
SKIP = "https://mcp.skiplagged.com/mcp"
SKY = "https://mcp.wondel.ai/skyscanner/mcp"
HOME = "SVQ"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
# Secondary airports with a ground link to/from Seville: (name, earliest Thu flight, ground link)
NEIGHBORS = {"XRY": ("Jerez", "15:00", "train ~1h15"), "AGP": ("Malaga", "16:00", "bus/train ~2-3h"),
             "FAO": ("Faro", "16:30", "bus ~3h"), "MAD": ("Madrid", "16:00", "high-speed train ~2h30")}
RETURN_TO = "SVQ,XRY,AGP,FAO,MAD"
STAPLES = ["LIS", "OPO", "BCN", "PMI", "LON", "PAR", "ROM", "MIL", "AMS", "DUB", "BER", "PRG", "BUD",
           "VCE", "NAP", "RAK", "TNG", "MLA", "ATH", "EDI", "BRU", "VIE"]
SKIP_OUT = ["MAD", "BCN", "LIS", "LON", "PAR"]   # hubs where SVQ->hub->beyond can undercut SVQ->hub
_KIWI_LOCK, _SKIP_LOCK = threading.Lock(), threading.Lock()
_KIWI_NEXT, _SKIP_NEXT = 0.0, 0.0


class SearchError(RuntimeError):
    def __init__(self, message, *, retryable=False, retry_after=0):
        super().__init__(" ".join(str(message).split())[:200] or "unspecified upstream error")
        self.retryable = retryable
        self.retry_after = retry_after


def upstream_error(message):
    retryable = re.search(r"\b(?:429|rate.limit(?:ed)?|too many requests|timed? out|temporar\w*|something went wrong)\b",
                          str(message), re.I)
    return SearchError(message, retryable=bool(retryable))


def check_error(data):
    error = data.get("error")
    if error or data.get("isError") or data.get("success") is False:
        raise upstream_error(error or data.get("message") or "upstream reported an error")


def read_object(text):
    try:
        data = json.loads(text)
    except (ValueError, TypeError) as e:
        raise SearchError("invalid JSON response", retryable=True) from e
    if not isinstance(data, dict):
        raise SearchError("expected a JSON object")
    check_error(data)
    return data


def result_list(data, key):
    items = data.get(key)
    if not isinstance(items, list):
        raise SearchError(f"response has no valid {key} list")
    return items


def rpc_result(raw, request_id):
    if raw.lstrip().startswith("{"):
        messages = [raw]
    else:
        messages = ["\n".join(line[5:].lstrip(" ") for line in event.splitlines() if line.startswith("data:"))
                    for event in re.split(r"\r?\n\r?\n", raw)]
    for text in filter(None, messages):
        msg = read_object(text)
        if msg.get("id") == request_id and isinstance(msg.get("result"), dict):
            return msg["result"]
    raise SearchError("missing MCP response", retryable=True)


def mcp(url, tool, args, timeout):
    hdr = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "User-Agent": UA}

    def post(body, extra=None):
        req = urllib.request.Request(url, json.dumps({"jsonrpc": "2.0", **body}).encode(), {**hdr, **(extra or {})})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as res:
                return res.headers.get("mcp-session-id"), res.read().decode()
        except HTTPError as e:
            after = e.headers.get("Retry-After", "") if e.headers else ""
            e.close()
            raise SearchError(f"HTTP {e.code}: {e.reason}", retryable=e.code in (408, 429, 500, 502, 503, 504),
                              retry_after=int(after) if after.isdecimal() else 0) from e
        except (OSError, HTTPException, UnicodeError) as e:
            raise SearchError(str(e) or type(e).__name__, retryable=True) from e

    headers = {}
    if url != KIWI:  # Kiwi accepts stateless tool calls; preserve initialization for the other providers.
        sid, raw = post({"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18",
                         "capabilities": {}, "clientInfo": {"name": "weekend-hunter", "version": "2"}}})
        rpc_result(raw, 1)
        headers = {"Mcp-Session-Id": sid} if sid else {}
        post({"method": "notifications/initialized"}, headers)
    _, raw = post({"id": 2, "method": "tools/call", "params": {"name": tool, "arguments": args}}, headers)
    result = rpc_result(raw, 2)
    content = result.get("content", [])
    if not isinstance(content, list) or any(not isinstance(c, dict) for c in content):
        raise SearchError("malformed MCP content")
    text = "".join(c["text"] for c in content if isinstance(c.get("text"), str)).strip()
    if result.get("isError"):
        raise upstream_error(text or "MCP tool reported an error")
    check_error(result)
    structured = result.get("structuredContent")
    if isinstance(structured, dict):
        check_error(structured)
        if not text:
            return json.dumps(structured)
    if not text:
        raise SearchError("empty MCP tool result", retryable=True)
    if re.match(r"^(?:error\b|failed\b|too many requests\b|rate.limit\b|something went wrong\b)", text, re.I):
        raise upstream_error(text)
    return text


def retry_search(call, delays):
    for delay in (*delays, None):
        try:
            return call()
        except SearchError as e:
            if delay is None or not e.retryable or e.retry_after > 12:
                raise
            time.sleep(max(delay, e.retry_after))

_RATES = {}
def rate(cur):  # EUR per unit of cur
    if not _RATES:
        try:
            r = json.loads(urllib.request.urlopen(urllib.request.Request(
                "https://api.frankfurter.app/latest?from=EUR&to=PLN,USD", headers={"User-Agent": UA}), timeout=10).read())
            _RATES.update({k: 1 / v for k, v in r["rates"].items()})
        except Exception:
            _RATES.update({"PLN": 0.234, "USD": 0.93})
    return _RATES.get(cur, 1)

def ddmmyyyy(d): return d.strftime("%d/%m/%Y")
def dname(d): return d.strftime("%a %b %-d")

def kiwi(args):
    global _KIWI_NEXT
    base = {"adults_hand_bags": 0, "adults_hold_bags": 0, "sort": "price", "currency": "EUR"}  # personal item only

    def search():
        global _KIWI_NEXT
        wait = _KIWI_NEXT - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _KIWI_NEXT = time.monotonic() + 0.5
        data = read_object(mcp(KIWI, "search-flight", {**base, **args}, timeout=12))
        items = result_list(data, "itineraries")
        try:
            for item in items:
                leg(item)  # validate fields before printing or staging any history from this payload
        except (KeyError, IndexError, TypeError, ValueError, AttributeError) as e:
            raise SearchError("invalid Kiwi itinerary") from e
        return items

    with _KIWI_LOCK:  # Kiwi rejects overlapping searches; back off for all workers, not just this caller.
        if _KIWI_NEXT - time.monotonic() > 12:
            raise SearchError("Kiwi is rate-limited; retry later")
        try:
            return retry_search(search, (1.5, 3))
        except SearchError as e:
            _KIWI_NEXT = max(_KIWI_NEXT, time.monotonic() + e.retry_after)
            raise

def leg(it):
    o = it["outbound"]; segs = o["segments"]
    carriers = "+".join(dict.fromkeys(s["carrierName"] for s in segs))
    via = "" if o["stops"] == 0 else " via " + ",".join(s["to"] for s in segs[:-1])
    st = " SELF-TRANSFER" if len({s["carrier"] for s in segs}) > 1 else ""
    hhmm = lambda t: t[5:16].replace("T", " ")
    bag = it.get("baggage", {})
    return (f"€{it['price']:.0f} {o['from']}->{o['to']} ({segs[-1]['toCity']}) {hhmm(o['departureTime'])}->{hhmm(o['arrivalTime'])} "
            f"{'nonstop' if o['stops']==0 else str(o['stops'])+' stop'}{via}{st} {carriers} | bag: personal{'+cabin' if bag.get('cabinBag') else ''} | {it.get('bookingUrl','')}")

def find_flights(to, depart, min_hour):
    data = blob_op("findFlights", {"from": HOME, "to": to, "depart": depart, "adults": 1, "tz": "Europe/Madrid"}, timeout=90)
    note = str(data.get("note") or "")
    if re.search(r"couldn.t be read|could not (?:be read|search)|unable to|search failed|rate.limit", note, re.I):
        raise SearchError(note)
    flights = result_list(data, "flights")
    if any(not isinstance(f, str) for f in flights):
        raise SearchError("invalid Google Flights result")
    parsed = [(f, re.search(r"SVQ (\d{1,2}):(\d\d) (AM|PM)", f)) for f in flights]
    if flights and not any(m for _, m in parsed):
        raise SearchError("cannot read Google Flights departure times")
    for f, m in parsed:  # cheapest first; first one leaving SVQ at min_hour or later
        if m and int(m.group(1)) % 12 + (12 if m.group(3) == "PM" else 0) >= min_hour:
            line = re.sub(r"^\d+: ", "", f).replace(" | bags not listed", "")
            p = re.search(r"\$([\d,]+)", line)
            eur = f" (~€{int(p.group(1).replace(',', '')) * rate('USD'):.0f})" if p else ""
            return f"{to}: {line}{eur}"
    return None


def sky(frm, to, date, min_hour=0):
    def search():
        return read_object(mcp(SKY, "skyscanner_search_flights", {"origin": frm, "destination": to,
                               "departure_date": date}, timeout=35))

    d = retry_search(search, (2,))
    items = result_list(d, "itineraries")
    try:
        its = sorted((i for i in items if int(i["legs"][0]["departure"][-5:-3]) >= min_hour),
                     key=lambda i: i["price_per_person"])
        if its:
            i = its[0]; l = i["legs"][0]; r = rate(d.get("currency") or "PLN")
            return (f"Skyscanner(.pl) {frm}->{to} {date}: €{i['price_per_person'] * r:.0f} ({i['price_per_person']} {d.get('currency')}) "
                    f"{', '.join(i['airlines'])} dep {l['departure'][-5:]} {l['stops']} stop{' SELF-TRANSFER' if i.get('self_transfer') else ''}"
                    f"{'' if d.get('search_complete') else ' (search incomplete)'} | {d.get('search_url','')}")
    except (KeyError, IndexError, TypeError, ValueError) as e:
        raise SearchError("invalid Skyscanner itinerary") from e
    if d.get("search_complete") is False:
        raise SearchError("search incomplete; no matching fares confirmed")
    return f"Skyscanner {frm}->{to} {date}: no fares"


def skip_call(args, tool="sk_flights_search"):
    """Skiplagged allows only a few calls a minute, including predictions."""
    global _SKIP_NEXT
    with _SKIP_LOCK:
        wait = _SKIP_NEXT - time.monotonic()
        if wait > 12:
            raise SearchError("Skiplagged is rate-limited; retry later")
        if wait > 0:
            time.sleep(wait)
        try:
            text = retry_search(lambda: mcp(SKIP, tool, args, timeout=25), (12,))
            if text.startswith("{"):
                read_object(text)  # some upstream errors are text blocks containing JSON
            return text
        except SearchError as e:
            _SKIP_NEXT = time.monotonic() + e.retry_after
            raise
        finally:
            _SKIP_NEXT = max(_SKIP_NEXT, time.monotonic() + 12)


def skiplag_rows(text, only_cheaper=True):
    rows, std = [], None
    for line in text.splitlines():
        line = line.strip()
        if not re.match(r"\|\s*€", line):
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        try:
            price, _, _, typ, air, segs = cells[:6]
            val = float(re.sub(r"[^0-9.]", "", price))
        except ValueError as e:
            raise SearchError("malformed Skiplagged fare table") from e
        if "Skiplagging" not in typ:
            std = val if std is None else min(std, val); continue
        segs = re.sub(r"\+\d\d:\d\d", "", segs).replace("<br/>", " ").replace("Outbound:", "").strip()
        rows.append((val, f"{price} {air} | {segs[:240]}"))
    if std is None and not rows:
        if re.fullmatch(r"(?:No flights|No results|No itineraries)(?: (?:found|available))?[.!]?", text.strip(), re.I) or any(
                line.strip() == "_No flights found for the selected filters._" for line in text.splitlines()):
            return []
        raise SearchError("missing Skiplagged fare table")
    if only_cheaper and std is None:
        raise SearchError("Skiplagged did not return a standard fare to compare")
    if std is not None:
        rows = [(v, r + f" | standard from €{std:.0f}") for v, r in rows if v < std or not only_cheaper]
    return [r for _, r in sorted(rows)[:2]]


def skiplag_search(args):
    return skiplag_rows(skip_call(args))


def load_hist(path):
    h = {}
    if path and os.path.exists(path):
        with open(path) as fh:
            for row in csv.reader(fh):
                if len(row) >= 4:
                    try: h.setdefault(row[2], []).append(float(row[3]))
                    except ValueError: pass
    return h


def blob_op(op, payload, timeout=120):
    try:
        r = subprocess.run(["blob", "platform", op, "--json", json.dumps(payload)], capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise SearchError(f"{op}: {e}") from e
    if r.returncode:
        raise SearchError(f"{op} exited {r.returncode}: {r.stderr or r.stdout}")
    return read_object(r.stdout)


def load_hist_table(table):
    """Median per destination from the price-history table (fares seen on earlier days)."""
    res = blob_op("queryTables", {"sql": f"SELECT dest, price_eur FROM {table} WHERE checked < CURRENT_DATE AND price_eur IS NOT NULL ORDER BY checked DESC LIMIT 20000"})
    h = {}
    try:
        for dest, price in result_list(res, "rows"): h.setdefault(dest, []).append(float(price))
    except (ValueError, TypeError) as e:
        raise SearchError("invalid price history row") from e
    return h


def write_hist_table(table, rows):
    for i in range(0, len(rows), 400):
        batch = rows[i:i + 400]
        res = blob_op("writeRecords", {"changes": [{"op": "create", "table": table, "values":
                      {"checked": r[0], "out_date": r[1], "dest": r[2], "price_eur": float(r[3])}} for r in batch]})
        if res.get("errors") or res.get("records") != len(batch):
            raise SearchError("price history write was not confirmed; check before retrying")

def typical(h, dest):
    v = h.get(dest, [])
    return f" [typical €{statistics.median(v):.0f} over {len(v)} checks]" if len(v) >= 3 else ""

def report_search(label, search, failures):
    try:
        return search()
    except SearchError as e:
        failure = f"{label}: search FAILED ({e})"
        print(f"- {failure}")
        failures.append(failure)
        return None


def weekend(out_days, back_days, opts):
    if not out_days:
        raise SearchError("no outbound dates configured")
    nret = opts["returns"]; hist_path = opts["history"]; table = opts["history_table"]
    failures = []
    print(f"# Trip: out {' / '.join(dname(d) for d in out_days)}; back {' / '.join(dname(d) for d in back_days)}. "
          f"Kiwi prices EUR, personal item only.")
    try:
        hist = load_hist_table(table) if table else load_hist(hist_path)
    except (SearchError, OSError) as e:
        failures.append(f"price history read: {e}")
        print(f"- {failures[-1]}")
        hist = {}
    with ThreadPoolExecutor(24) as ex, ThreadPoolExecutor(1) as sk:
        def win(d): return "12:00" if d.weekday() == 3 else "06:00"   # Thursday after class; other days any time
        f_out = {d: ex.submit(kiwi, {"flyFrom": HOME, "flyTo": "anywhere", "departureDate": ddmmyyyy(d),
                                     "dtime_from": win(d), "one_for_city": True}) for d in out_days}
        d0 = out_days[0]
        f_nb = {k: ex.submit(kiwi, {"flyFrom": k, "flyTo": "anywhere", "departureDate": ddmmyyyy(d0),
                                    "dtime_from": v[1] if d0.weekday() == 3 else "09:00", "one_for_city": True})
                for k, v in NEIGHBORS.items()}
        best = {}   # dest airport -> (price, day, itinerary)
        today = dt.date.today().isoformat(); new_hist = []
        outbound_complete = True
        for d, f in f_out.items():
            print(f"\n## OUTBOUND from SVQ {dname(d)} {win(d)}+ (Kiwi fly-anywhere, cheapest per city)")
            its = report_search(f"Kiwi SVQ outbound {d}", f.result, failures)
            if its is None:
                outbound_complete = False
                continue
            if not its:
                print("- none found")
            for it in its:
                a = it["outbound"]["to"]
                print("- " + leg(it) + typical(hist, a))
                new_hist.append([today, d.isoformat(), a, f"{it['price']:.0f}"])
                if a not in NEIGHBORS and (a not in best or it["price"] < best[a][0]): best[a] = (it["price"], d, it)
        ranked = sorted(best.items(), key=lambda kv: kv[1][0])
        top = [a for a, _ in ranked[:nret]]
        g = {}
        if opts["google"]:
            for d in out_days:
                cities = [a for a, v in ranked if v[1] == d][:10]
                targets = list(dict.fromkeys(cities + (STAPLES if d == d0 else [])))[:28]
                for t in targets: g[(d, t)] = ex.submit(find_flights, t, d.isoformat(), 12 if d.weekday() == 3 else 6)
        f_sky = {a: ex.submit(sky, HOME, a, best[a][1].isoformat(), 12 if best[a][1].weekday() == 3 else 6) for a in top[:4]} if opts["sky"] else {}
        b0, b1 = back_days[0], back_days[-1]
        f_ret = {a: ex.submit(kiwi, {"flyFrom": a, "flyTo": RETURN_TO, "departureDate": ddmmyyyy(b0),
                                     "departureDateTo": ddmmyyyy(b1)}) for a in top}
        do_skip = opts.get("skiplag")
        f_skip = {} if not do_skip else {(d, h): sk.submit(skiplag_search, {"origin": HOME, "destination": h, "departureDate": d.isoformat(),
                  "includeHiddenCity": True, "includeStandard": True, "departureTimeEarliest": 12 if d.weekday() == 3 else 6,
                  "sort": "price", "limit": 15, "currency": "EUR"}) for d in out_days for h in (SKIP_OUT if d == d0 else SKIP_OUT[:2])}
        f_skip_ret = {} if not do_skip else {a: sk.submit(skiplag_search, {"origin": a, "destination": "MAD", "departureDate": b0.isoformat(),
                      "includeHiddenCity": True, "includeStandard": True, "sort": "price", "limit": 15, "currency": "EUR"})
                      for a in top[:2] if a != "MAD"}
        if g:
            print("\n## GOOGLE FLIGHTS check (all airlines, one-way; Thu 12:00+ / other days any time)")
            got, errors = 0, []
            for (d, t), f in g.items():
                try:
                    r = f.result()
                except SearchError as e:
                    errors.append(f"{d} {HOME}->{t}: {e}")
                    continue
                if r: print(f"- {d.strftime('%a')} " + r); got += 1
            if errors:
                failures.extend(errors)
                print(f"- Google Flights searches FAILED: {len(errors)}/{len(g)} (e.g. {errors[0]})")
            elif not got:
                print("- no fares found in the departure windows checked")
        if f_sky:
            print("\n## SKYSCANNER check on the top picks (Polish point of sale, converted to EUR)")
            for a, f in f_sky.items():
                line = report_search(f"Skyscanner {HOME}->{a} {best[a][1]}", f.result, failures)
                if line is not None:
                    print("- " + line)
        print(f"\n## RETURNS {dname(b0)} to {dname(b1)} to SVQ / XRY / AGP / FAO / MAD (Kiwi, personal item; a weekday = arrive early for class)")
        if not f_ret:
            if not outbound_complete:
                print("- not searched: incomplete Kiwi outbound results")
            else:
                print("- not searched: no outbound picks to check")
        for a, f in f_ret.items():
            print(f"### from {a} (out €{best[a][0]:.0f} {best[a][1].strftime('%a')})")
            its = report_search(f"Kiwi return from {a} ({b0} to {b1})", f.result, failures)
            if its is None: continue
            if not its: print("- none found"); continue
            last = [i for i in its if i["outbound"]["departureTime"].startswith(b1.isoformat())]
            early = [i for i in last if i["outbound"]["arrivalTime"][11:13] < "11"][:2] if b1.weekday() < 5 else last[:2]
            first = [i for i in its if i["outbound"]["departureTime"].startswith(b0.isoformat())][:2]
            to_svq = [i for i in its if i["outbound"]["to"] == HOME][:1]
            seen = set()
            for i in its[:3] + first + early + to_svq:
                line = leg(i)
                key = i.get("id") if isinstance(i.get("id"), str) else line
                if key in seen: continue
                seen.add(key); print("- " + line)
        if do_skip:
            print("\n## HIDDEN-CITY (skiplag) SVQ->hub on a ticket to somewhere beyond (get off at the hub)")
            emit_skiplag([(f"{d.strftime('%a')} {HOME}->{h}", f.result) for (d, h), f in f_skip.items()]
                         + [(f"back {a}->MAD", f.result) for a, f in f_skip_ret.items()], failures)
        print("\n## NEIGHBOR AIRPORTS (secondary; flights late enough to reach by bus/train)")
        for k, f in f_nb.items():
            name, _, ground = NEIGHBORS[k]
            print(f"### {k} {name} ({ground} from Seville) {dname(d0)}")
            its = report_search(f"Kiwi {k} fly-anywhere {d0}", f.result, failures)
            if its is None: continue
            its = [i for i in its if i["outbound"]["to"] != HOME][:4]
            if not its: print("- none found")
            for i in its: print("- " + leg(i))
    if (table or hist_path) and not outbound_complete:
        print("\n(price history not saved: incomplete Kiwi SVQ outbound results)")
    elif new_hist:
        try:
            if table:
                write_hist_table(table, new_hist)
            if hist_path:
                os.makedirs(os.path.dirname(os.path.abspath(hist_path)), exist_ok=True)
                with open(hist_path, "a", newline="") as fh: csv.writer(fh).writerows(new_hist)
        except (SearchError, OSError) as e:
            failures.append(f"price history write: {e}")
            print(f"- {failures[-1]}")
    if failures:
        print(f"\nINCOMPLETE: {len(failures)} failed checks. Only the displayed fares were verified.")
    if not outbound_complete:
        print("REQUIRED OUTBOUND INCOMPLETE: a Seville outbound search failed.")
    return bool(failures)

def emit_skiplag(searches, failures):
    found = False
    before = len(failures)
    for label, search in searches:
        for row in report_search(f"Skiplagged {label}", search, failures) or []:
            print(f"- {label}: {row}")
            found = True
    if not found and len(failures) == before:
        print("- none cheaper than standard fares on these routes")


def parse_opts(argv):
    o = {"returns": 8, "history": None, "history_table": None, "google": "--no-google" not in argv, "sky": "--no-sky" not in argv,
         "fri": "--no-fri" not in argv, "skiplag": "--skiplag" in argv, "thu": "--no-thu" not in argv, "out": None, "back": None}
    for k in ("returns", "history", "history-table", "out", "back"):
        if f"--{k}" in argv: o[k.replace("-", "_")] = argv[argv.index(f"--{k}") + 1]
    o["returns"] = int(o["returns"])
    return o

def run_weekend(thu, o):
    if o["out"]: outs = [dt.date.fromisoformat(x) for x in o["out"].split(",")]
    else: outs = ([thu] if o["thu"] else []) + ([thu + dt.timedelta(1)] if o["fri"] else [])
    backs = [dt.date.fromisoformat(x) for x in o["back"].split(",")] if o["back"] else [thu + dt.timedelta(3), thu + dt.timedelta(4)]
    return weekend(outs, backs, o)


def run(a):
    if a[0] == "kiwi":
        d1 = dt.date.fromisoformat(a[3]); q = {"flyFrom": a[1], "flyTo": a[2], "departureDate": ddmmyyyy(d1)}
        if len(a) > 4: q["departureDateTo"] = ddmmyyyy(dt.date.fromisoformat(a[4]))
        if len(a) > 5: q["dtime_from"] = a[5]
        its = kiwi(q)
        if not its: print("- none found")
        for it in its[:8]: print("- " + leg(it))
    elif a[0] == "skiplag":  # hidden-city sweep, no Blob CLI needed
        thu = dt.date.fromisoformat(a[1]); o = parse_opts(a)
        days = ([thu] if o["thu"] else []) + ([thu + dt.timedelta(1)] if o["fri"] else [])
        hubs = a[a.index("--to") + 1].split(",") if "--to" in a else SKIP_OUT
        back_from = a[a.index("--back-from") + 1].split(",") if "--back-from" in a else []
        back = thu + dt.timedelta(3)
        print(f"## HIDDEN-CITY sweep for the {thu} weekend (shown only when cheaper than standard)")
        searches = [(f"{d.strftime('%a')} {HOME}->{h}", {"origin": HOME, "destination": h, "departureDate": d.isoformat(),
                     "departureTimeEarliest": 12 if d.weekday() == 3 else 6}) for d in days for h in hubs]
        searches += [(f"Sun {h}->MAD", {"origin": h, "destination": "MAD", "departureDate": back.isoformat()}) for h in back_from]
        if not searches:
            raise SearchError("no routes configured")

        def search(args):
            return skiplag_search({**args, "includeHiddenCity": True, "includeStandard": True,
                                   "sort": "price", "limit": 15, "currency": "EUR"})

        failures = []
        emit_skiplag([(label, lambda q=q: search(q)) for label, q in searches], failures)
        return bool(failures)
    elif a[0] == "sky":
        print(sky(a[1], a[2], a[3], int(a[4]) if len(a) > 4 else 0))
    elif a[0] == "skip":
        t = skip_call({"origin": a[1], "destination": a[2], "departureDate": a[3], "includeHiddenCity": True,
                       "includeStandard": True, "sort": "price", "limit": 15, "currency": "EUR"})
        print("\n".join(skiplag_rows(t, only_cheaper=False)) or t[:300])
    elif a[0] == "predict":
        t = skip_call({"origin": a[1], "destination": a[2], "departureDate": a[3],
                       "price": float(a[4]), "priceCurrency": "EUR", "currency": "EUR"}, tool="sk_price_prediction")
        prediction = "\n".join(l for l in t.splitlines() if l.strip() and "utm_" not in l)[:800]
        if not prediction or re.match(r"^(?:no prediction|unable to|not available)\b", prediction, re.I):
            raise SearchError("no price prediction available")
        print(prediction)
    elif a[0] == "next":
        n = int(a[1]) if len(a) > 1 and a[1].isdigit() else 3
        try:
            from zoneinfo import ZoneInfo; today = dt.datetime.now(ZoneInfo("Europe/Madrid")).date()
        except Exception: today = dt.date.today()
        d = today + dt.timedelta(1)
        while d.weekday() != 3: d += dt.timedelta(1)
        o = parse_opts(a)
        failed = False
        for k in range(n):
            failed |= run_weekend(d + dt.timedelta(7 * k), o)
            print()
        return failed
    else:
        return run_weekend(dt.date.fromisoformat(a[0]), parse_opts(a))
    return False


def main(argv):
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        return int(run(argv))
    except SearchError as e:
        print(f"{argv[0]}: search FAILED ({e})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
