# Cheap Flights Anywhere

A free, MIT-licensed agent skill and Python flight watcher. Search flexible dates and nearby airports, keep a local price history, and surface actual price drops without paying for an AI call each time. No booking, accounts, API key, or billing setup is required for the local tracker. Live quotes depend on the public Kiwi search service and are not guaranteed prices or availability.

## Run it

Requires Python 3.9+ and a time-zone database (standard on most macOS and Linux distributions). Run from the repository root:

```sh
python3 -I scripts/watch.py --test
python3 -I scripts/watch.py --local examples/seville.json --dry
python3 -I scripts/watch.py --local examples/seville.json --state ./flight-watch-state.json
```

Copy the example to a private JSON file and edit the dates and destinations. Each watch needs a unique `id`, `origin` and `destination` (comma-separated airport or city codes), and `depart_from` (ISO date). Use `depart_to`, `return_from`, and `return_to` for flexible windows. Omit both return dates for one-way. Set `nonstop: true` for nonstop; otherwise the search permits at most one stop. `paused: true` skips a watch. Dates and caps are your choices, not recommendations to book.

Set `priority: true` for two strict **USD round-trip** brackets: **under $50** and **SUPER CHEAP under $30**. The same dates won't trigger the same bracket twice. The lower bracket or a later drop of at least $10 **and** 10% can still qualify. `max_price` can also trigger an alert on a new quote at or below your cap. Other watches emit a first price. Local alerts are printed as `ALERT:` lines with dates, airline and a link; no messages are sent. The local state file stores last/best price, previously shown alerts, and price changes. Don’t share it if it contains private plans. Run one process per state file.

The search uses backpack-only fares. When SVQ is among your origins, rough ground costs are added for XRY ($12 per endpoint), AGP ($23), FAO ($30), and MAD ($40). This does **not** include destination airport transfers, hotels, or a live train/bus fare. The tracker prefers at least 40 hours on the ground and flags short stays. Changing airports, cheap fares with poor arrival times, or an airport bus that stops before you land can make an apparently cheap trip a bad deal.

Schedule the local command with any scheduler you already use; no model is needed for repeat runs. Six-hour reuse avoids repeated searches, `--force` bypasses that cache, and retries stop after repeated provider failure. A blocked response is **not** evidence that there are no flights. The tracker prints JSON run metrics. `--dry` does not write files, acknowledge alerts, or send anything.

## Agent skill and optional integrations

Install the repository as a skill in a compatible agent, or open [SKILL.md](SKILL.md) for the workflow. Local mode is standalone; `scripts/hunt.py` offers a separate weekend-anywhere sweep. Blob users can add a Google Flights exact-date cross-check and table/alert integration with their own workspace; see [integration notes](INTEGRATION.md). There are no preconfigured personal accounts, IDs, schedules, or destinations in the integration.

**Point of sale:** [Market-check guide and benchmark](MARKET-CHECKS.md). In a six-itinerary sample, country changes at a fixed EUR currency did not lower the Google Flights quote. Keep market checks on demand and verify the seller’s total and eligibility before relying on a difference.

**Discounts:** use official pages only and compare against the public fare before paying. [Ryanair × ESN](https://help.ryanair.com/hc/en-us/articles/12891285734033-Erasmus-Terms-and-Conditions) is an eligibility-based advance-booking benefit, not a general coupon. [Iberia Joven](https://joven.iberia.com/en/) is an under-30 program. Airline youth fares, subscription memberships, and sales have different rules; never assume a discount stacks or subtract it from a quote that was not priced with it.

**Design references:** [fli](https://github.com/punitarani/fli) for flexible search; [flight-deals](https://github.com/thisizmsk-png/flight-deals) for airport alternatives and checking candidate itineraries; [FlightPlanner](https://github.com/PruthvinBatham/FlightPlanner) for the broad-scan/shortlist/exact-check pattern; and the [GTFS Schedule reference](https://gtfs.org/documentation/schedule/reference/) for understanding holiday and late-night transit. The tracker does not import those projects and does not yet use live ground-transit feeds.
