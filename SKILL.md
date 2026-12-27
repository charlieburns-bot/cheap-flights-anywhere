---
name: cheap-flights-anywhere
description: Find and watch cheap flights using flexible dates, nearby airports, backpack-only prices, and verified airline discount sources. Use for weekend trips, destination watches, fare drops, and airport alternatives. This skill never books or holds travel.
---

# Cheap Flights Anywhere

1. Ask for or infer a hub, date windows, a budget and baggage needs. State assumptions. For a weekend, make sure the itinerary actually leaves time at the destination. Search an outbound window and a separate return window, not every date pair by hand.
2. Use `python3 -I scripts/watch.py --local examples/seville.json --dry` as the model for a live check. Copy the JSON privately and adjust dates before running. Use `--state` to keep a watch between runs. Watch out for stale dates and incomplete searches. Do not rerun the same search just to make the result look more certain.
3. Compare the total including ground travel. Check real bus or rail timetables for late-night / early-morning departures, holiday service, and transfer buffers. State what you didn't verify. Never count a self-transfer as protected; book neither leg for the traveler.
4. Prioritize under $50 round trip and flag under $30 separately, when appropriate for the route. Suppress repeats, not real lower-bracket moves. Give the fare, airports, dates, airline, and link. Quote live estimates as estimates. Only the final carrier or seller checkout establishes the price and bag terms.
5. Check airline, student network, or airport sites for applicable discounts. Distinguish a free program, a paid membership, promo dates, and routes that don't qualify. Don't count savings from an untested coupon. Never buy a subscription or make a reservation.

See [README.md](README.md) for the command line, caching and alert state. For a broader look at a particular weekend, use `scripts/hunt.py` with a Thursday date; treat explicit provider failures as incomplete coverage. See [INTEGRATION.md](INTEGRATION.md) for the optional Blob tables and only use integrations already available to the traveler.
