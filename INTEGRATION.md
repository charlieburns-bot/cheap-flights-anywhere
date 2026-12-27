# Optional Blob integration

Local mode has no Blob dependency and is the easiest way to start. This integration is for people who already have Blob access and want the CLI to use their own tables, compare Google Flights on selected dates, and hand alerts (with links) to their existing texting chat. Table handles below are generic; create the tables in your own private space. Do not expose live trip data on GitHub.

| Table | Fields |
| --- | --- |
| `flight_watch` | `title`, `origin`, `destination` (text); `depart_from`, `depart_to`, `return_from`, `return_to`, `best_found` (date); `nonstop`, `priority` (checkbox); `max_price`, `last_price`, `best_price`, `alerted_price` (number, USD); `status` (New, Watching, Deal, Paused, Ended); `best_link` (URL); `best_flight`, `coupon_tip`, `search_key`, `quote_source`, `deal_dates` (text or long text); `last_checked` (date and time). |
| `flight_watch_history` | `title`, `source`, `flight` (text); `watch` (linked `flight_watch` row); `checked` (date and time); `price` (USD); `link` (URL). |
| `flight_coupons` | `title`, `discount`, `how`, `airlines` (comma-separated airline codes), `code` (text); `book_by`, `travel_from`, `travel_to`, `checked` (dates); `min_days_ahead` (number); `status` (Active, Expired); `link` (URL). |
| `flight_watch_runs` | `title` (text), `ran_at` (date and time), `seconds`, `watches`, `checked`, `cached`, `fares_found`, `failed`, `texts`, `kiwi_calls`, `kiwi_retries`, `google_calls`, `blob_calls` (numbers). |

Use `python3 -I scripts/watch.py --dry` once against the tables to inspect the result (no writes or text handoff). Run without `--dry` when ready. Set a one-at-a-time daily automation if you want periodic checks, and optionally add a table trigger for new watches with usable dates. Run the script in the foreground. Do not put credentials in code or in the automation message. Google Flights only checks selected exact itinerary dates and does not replace a whole-window search. The public Kiwi endpoint can throttle or change without notice.

Each successful batch uses one table read, selected Google checks, and one table write; unchanged cached runs make only the read. Alerts are grouped for delivery without dropping links. The hosted relay is not transactional with the table write; an ambiguous timeout or a concurrent edit after handoff can cause a repeated alert on a later run. Keep scheduling serial, and don't retry immediately on an ambiguous handoff. A new alert with a link goes to the user's texting chat for delivery, not straight to SMS.

For discounts, schedule a bounded official-source review and mark expired offers when their stated book-by or travel window ends. Never invent terms or scrape coupon-aggregator codes. The weekend hunt can use an optional `flight_prices` table for fare observations; see the hunter’s help for its search modes. These integrations are not needed for `--local`.
