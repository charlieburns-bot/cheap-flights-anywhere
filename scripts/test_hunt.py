"""Offline regression tests and a mock benchmark for the staged weekend hunter."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent


def load(path):
    spec = importlib.util.spec_from_file_location("hunt_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


h = load(HERE / "hunt.py")
BROKEN = {"itineraries": [], "resultsCount": 0, "error": "Something went wrong."}
EMPTY = {"itineraries": []}


def fare(origin="SVQ", dest="PMI", date="2027-01-28"):
    return {"id": "test", "price": 20, "outbound": {"from": origin, "to": dest, "stops": 0,
            "departureTime": date + "T15:00:00", "arrivalTime": date + "T16:30:00", "segments": [
                {"carrier": "TEST", "carrierName": "Test Airlines", "toCity": dest}]}}


class Response(io.BytesIO):
    def __init__(self, data, *, sse=False, headers=None):
        super().__init__((f"event: message\ndata: {json.dumps(data)}\n\n" if sse else json.dumps(data)).encode())
        self.headers = headers or {}


def payload(request_id, data, *, is_error=False, sse=True):
    return Response({"id": request_id, "result": {"isError": is_error,
                     "content": [{"type": "text", "text": data if isinstance(data, str) else json.dumps(data)}]}}, sse=sse)


class HuntTest(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.waits = []

        def sleep(seconds):
            self.waits.append(seconds)
            self.now += seconds

        clock = SimpleNamespace(monotonic=lambda: self.now, sleep=sleep)
        self.enterContext(patch.object(h, "time", clock))
        self.enterContext(patch.object(h, "_KIWI_NEXT", 0.0))
        self.enterContext(patch.object(h, "_SKIP_NEXT", 0.0))

    def cli(self, *args):
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            status = h.main(list(args))
        return status, out.getvalue() + err.getvalue()

    def test_kiwi_success_is_one_request_and_explicit_empty_is_success(self):
        with patch.object(h.urllib.request, "urlopen", return_value=payload(2, EMPTY)) as req:
            status, output = self.cli("kiwi", "SVQ", "PMI", "2027-01-28")
        self.assertEqual((status, output.strip()), (0, "- none found"))
        req.assert_called_once()
        body = json.loads(req.call_args.args[0].data)
        self.assertEqual(body["method"], "tools/call")
        self.assertEqual(body["params"]["arguments"]["adults_hand_bags"], 0)

    def test_kiwi_inner_error_is_retried_then_recovers_or_fails_explicitly(self):
        for recover in (True, False):
            with self.subTest(recover=recover), patch.object(h, "_KIWI_NEXT", 0):
                self.waits.clear()
                data = [BROKEN, {"itineraries": [fare()]}] if recover else [BROKEN] * 3
                with patch.object(h.urllib.request, "urlopen", side_effect=[payload(2, d) for d in data]) as req:
                    status, output = self.cli("kiwi", "SVQ", "PMI", "2027-01-28")
                self.assertEqual(req.call_count, len(data))
                self.assertEqual(self.waits, [1.5] if recover else [1.5, 3])
                self.assertEqual(status, int(not recover))
                self.assertIn("€20" if recover else "FAILED", output)
                self.assertNotIn("none found", output)

    def test_mcp_jsonrpc_and_tool_errors_are_not_itineraries(self):
        for response in (Response({"id": 2, "error": {"message": "invalid argument", "code": -32602}}),
                         payload(2, EMPTY, is_error=True),
                         Response({"id": 2, "result": {"content": [], "structuredContent": BROKEN}})):
            with self.subTest(response=response), patch.object(h.urllib.request, "urlopen", return_value=response):
                with self.assertRaises(h.SearchError):
                    h.mcp(h.KIWI, "search-flight", {}, timeout=1)

    def test_schema_failures_and_missing_list_are_not_empty(self):
        for data in ({}, {"itineraries": None}, {"itineraries": [{}]}, {"error": "invalid route", **EMPTY}):
            with self.subTest(data=data), patch.object(h.urllib.request, "urlopen", return_value=payload(2, data)) as req:
                self.assertRaises(h.SearchError, h.kiwi, {})
                req.assert_called_once()

    def test_kiwi_429_honors_retry_after_and_skips_long_pause(self):
        def limited(seconds):
            return HTTPError(h.KIWI, 429, "Too Many Requests", {"Retry-After": str(seconds)}, None)

        with patch.object(h.urllib.request, "urlopen", side_effect=[limited(4), payload(2, EMPTY)]) as req:
            self.assertEqual(h.kiwi({}), [])
            self.assertEqual(req.call_count, 2)
            self.assertEqual(self.waits, [4])
        with patch.object(h.urllib.request, "urlopen", side_effect=limited(120)) as req:
            self.assertRaisesRegex(h.SearchError, "429", h.kiwi, {})
            self.assertRaisesRegex(h.SearchError, "retry later", h.kiwi, {})
            req.assert_called_once()

    def test_kiwi_concurrent_callers_use_one_slot(self):
        times = []
        def reply(*args, **kwargs):
            times.append(self.now)
            return payload(2, EMPTY)
        with patch.object(h.urllib.request, "urlopen", side_effect=reply), ThreadPoolExecutor(6) as pool:
            self.assertEqual(list(pool.map(h.kiwi, [{}] * 6)), [[]] * 6)
        self.assertEqual(times, [100 + 0.5 * ix for ix in range(6)])

    def test_google_distinguishes_genuine_empty_and_failure(self):
        for code, data, expected in [(0, {"flights": []}, False), (0, {"error": "blocked", "flights": []}, True),
                                     (0, {"flights": [], "note": "Google Flights couldn't be read (page had no flights in it)"}, True),
                                     (0, {}, True), (1, {"flights": []}, True)]:
            with self.subTest(code=code, data=data), patch.object(h.subprocess, "run", return_value=SimpleNamespace(
                    returncode=code, stdout=json.dumps(data), stderr="")):
                if expected:
                    self.assertRaises(h.SearchError, h.find_flights, "PMI", "2027-01-28", 0)
                else:
                    self.assertIsNone(h.find_flights("PMI", "2027-01-28", 0))

    def test_skyscanner_empty_vs_failure(self):
        for data in (EMPTY, {**EMPTY, "error": "search rejected"}, {**EMPTY, "search_complete": False}, {}):
            with self.subTest(data=data), patch.object(h, "mcp", return_value=json.dumps(data)):
                status, output = self.cli("sky", "SVQ", "PMI", "2027-01-28")
                self.assertEqual(status, int(data != EMPTY))
                self.assertIn("no fares" if data == EMPTY else "FAILED", output)
                if data != EMPTY:
                    self.assertNotIn("no fares", output)

    def test_skiplagged_search_and_prediction_keep_stateful_handshake(self):
        def upstream(req, **kwargs):
            req_id = json.loads(req.data).get("id")
            if req_id == 1:
                return Response({"id": 1, "result": {"protocolVersion": "2025-06-18"}}, headers={"mcp-session-id": "test"})
            self.assertEqual(req.get_header("Mcp-session-id"), "test")
            return payload(2, "Buy now") if req_id == 2 else Response({})
        with patch.object(h.urllib.request, "urlopen", side_effect=upstream) as req:
            self.assertEqual(self.cli("predict", "SVQ", "PMI", "2027-01-28", "20"), (0, "Buy now\n"))
        self.assertEqual(req.call_count, 3)

    def test_skiplagged_empty_standard_and_failure(self):
        standard = "| €50 | 2h | 0 | Standard | TEST | SVQ-PMI |"
        hidden = "| €20 | 2h | 0 | Skiplagging | TEST | SVQ-PMI |"
        self.assertEqual(h.skiplag_rows("No flights found."), [])
        self.assertEqual(h.skiplag_rows("# Flight search results\n\n- Showing 0 of 0 results\n\n_No flights found for the selected filters._"), [])
        self.assertEqual(h.skiplag_rows(standard), [])
        self.assertIn("standard from €50", h.skiplag_rows(standard + "\n" + hidden)[0])
        self.assertRaises(h.SearchError, h.skiplag_rows, "Unexpected gateway page")
        self.assertRaises(h.SearchError, h.skiplag_rows, hidden)
        with patch.object(h, "skip_call", side_effect=[standard, h.SearchError("blocked")]):
            status, output = self.cli("skiplag", "2027-01-28", "--no-fri", "--to", "MAD", "--back-from", "PMI")
        self.assertEqual(status, 1)
        self.assertIn("PMI->MAD: search FAILED", output)
        self.assertNotIn("none cheaper", output)

    def test_partial_outbounds_print_verified_data_but_never_write_history(self):
        def kiwi(args):
            if args["flyFrom"] == "SVQ":
                if args["departureDate"].startswith("29"):
                    raise h.SearchError("blocked")
                return [fare()]
            if args["flyFrom"] in ("PMI", "AGP"):
                raise h.SearchError("blocked")
            return []
        with patch.object(h, "kiwi", side_effect=kiwi), patch.object(h, "load_hist_table", return_value={}), \
             patch.object(h, "write_hist_table") as write:
            status, output = self.cli("2027-01-28", "--history-table", "flight_prices", "--no-google", "--no-sky")
        self.assertEqual(status, 1)
        self.assertIn("€20 SVQ->PMI", output)
        self.assertIn("Kiwi SVQ outbound 2027-01-29: search FAILED", output)
        self.assertIn("Kiwi return from PMI (2027-01-31 to 2027-02-01): search FAILED", output)
        self.assertIn("Kiwi AGP fly-anywhere 2027-01-28: search FAILED", output)
        self.assertIn("price history not saved", output)
        self.assertIn("INCOMPLETE: 3 failed checks", output)
        write.assert_not_called()

    def test_optional_failure_does_not_invalidate_observed_price_history(self):
        def kiwi(args):
            return [fare()] if args["flyFrom"] == "SVQ" else []
        with patch.object(h, "kiwi", side_effect=kiwi), patch.object(h, "load_hist_table", return_value={}), \
             patch.object(h, "write_hist_table") as write, patch.object(h, "STAPLES", []), \
             patch.object(h, "find_flights", side_effect=h.SearchError("blocked")):
            status, output = self.cli("2027-01-28", "--no-fri", "--no-sky", "--history-table", "flight_prices")
        self.assertEqual(status, 1)
        self.assertIn("Google Flights searches FAILED: 1/1", output)
        write.assert_called_once()
        self.assertEqual(write.call_args.args[1][0][1:], ["2027-01-28", "PMI", "20"])

    def test_complete_empty_does_not_create_price_history(self):
        with patch.object(h, "kiwi", return_value=[]), patch.object(h, "find_flights", return_value=None), \
             patch.object(h, "STAPLES", ["PMI"]), patch.object(h, "load_hist_table", return_value={}), \
             patch.object(h, "write_hist_table") as write:
            status, output = self.cli("2027-01-28", "--history-table", "flight_prices")
        self.assertEqual(status, 0)
        self.assertIn("no fares found in the departure windows checked", output)
        self.assertNotIn("FAILED", output)
        write.assert_not_called()

    def test_inline_skiplag_fails_without_claiming_there_were_no_deals(self):
        with patch.object(h, "kiwi", return_value=[]), patch.object(h, "SKIP_OUT", ["MAD"]), \
             patch.object(h, "skip_call", side_effect=h.SearchError("blocked")):
            status, output = self.cli("2027-01-28", "--no-fri", "--no-google", "--no-sky", "--skiplag")
        self.assertEqual(status, 1)
        self.assertIn("Skiplagged Thu SVQ->MAD: search FAILED", output)
        self.assertNotIn("none cheaper", output)

    def test_history_write_reports_unconfirmed_changes_without_retrying(self):
        with patch.object(h, "blob_op", return_value={"records": 0}) as blob:
            with self.assertRaisesRegex(h.SearchError, "price history write was not confirmed"):
                h.write_hist_table("flight_prices", [["2026-12-26", "2027-01-28", "PMI", "20"]])
        blob.assert_called_once()

    def test_next_finishes_all_weekends_and_retains_failure(self):
        with patch.object(h, "run_weekend", side_effect=[True, False, False]) as weekend:
            status, _ = self.cli("next", "3")
        self.assertEqual(status, 1)
        self.assertEqual(weekend.call_count, 3)



if __name__ == "__main__":
    unittest.main()
