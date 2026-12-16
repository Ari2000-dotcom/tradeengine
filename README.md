# Trade Executor

One order form that places the same limit order in many client accounts. Rust backend, React (MUI) screen.

## Run

    powershell -ExecutionPolicy Bypass -File run.ps1

Open http://127.0.0.1:8080 and sign in with `APP_TOKEN` from `.env`.

It starts in **test mode**: only `fake` accounts can trade. Real accounts can log in but cannot
preview, place, modify or cancel until `.env` has `LIVE_TRADING=true`.

## Using it

The screen works like a workbook. The tabs along the bottom are Trade, Order book, Positions, Clients and Alerts.

1. **Clients**: Add client, then type into the cells. Each cell is saved to the database when you leave it.
   Secrets show as dots; the eye button shows one client's values. Log in each client (daily).
2. **Trade**: pick the instrument, side, price and base lots, or build a sell basket with stop-losses.
3. Preview: each client's quantity and margin, and who is skipped.
4. Send within 30 seconds. In **Order book**, click an order to cancel or re-price its whole batch.

**Positions** shows, for open options: premium collected (sold) or paid (bought) = average price x quantity,
its current value = LTP x quantity, and the running P&L between them. Totals follow the column filters.
Fake clients have no market, so their LTP is simulated.

Lots = base lots x client multiplier, rounded down to whole lots. Exits use the positions actually held.

Every sheet: filter from a column's arrow, click a heading to sort (shift-click for several), drag a heading's
edge to resize, choose columns, search, select cells to see sum and average, Ctrl+C / Ctrl+V with Excel,
and download as CSV.

## Screen API

All calls need `Authorization: Bearer <APP_TOKEN>`. Instrument calls are in docs/INSTRUMENT_MASTER.md.

| Call | Does |
|---|---|
| `GET /api/snapshot?orders=&accounts=&positions=` | Waits up to 20 s for a change, then returns only the changed sections and orders |
| `POST /api/accounts` | Add a client |
| `PATCH /api/accounts/{id}` | Save one or more fields |
| `GET /api/accounts/{id}/secrets` | That client's proxy URL, API key, secret and PIN |
| `DELETE /api/accounts/{id}` | Delete, unless it has unfinished orders |
| `POST /api/accounts/{id}/login` | Start today's broker session |
| `POST /api/positions/refresh` | Ask the brokers for positions; returns at once, results arrive in the snapshot |
| `POST /api/preview`, `/api/send` | Single order |
| `POST /api/basket/preview`, `/api/basket/send`, `/api/basket/retry-stops` | Sell basket |
| `POST /api/modify`, `/api/cancel` | Change or cancel open orders |

Anyone who has the app password can read the saved client secrets, so keep it private.

## Real accounts

- Each client needs their own proxy with its own static Mumbai IP, registered with their broker.
  Only one declared family group may share an IP.
- The app checks that the proxy exits from that IP (via api.ipify.org). If not, the account is refused.
  It never falls back to the server's own IP.
- An `https://` or `socks5h://` proxy URL, or `http://` for an HTTP CONNECT proxy, all work.
  Broker traffic stays TLS-encrypted end to end through the proxy.
- Zerodha: paste the `request_token` from the redirect URL. Angel One: enter the TOTP, and set `SERVER_MAC`.
- Start with one account and one share.

## Not built yet

- Live test against Zerodha and Angel One (adapters follow their docs and SDK but are untested)
- Freeze limits for instruments only Zerodha lists (those orders are not split)
- Angel One commodity orders: off until tested with one lot (then set `ANGEL_COMMODITY=true` in `.env`)
- Broker push updates (status is polled every 2 seconds)
- Exit of CNC shares that have moved to holdings (only positions are read)
- Server deployment with HTTPS. It listens on this computer only; do not expose it without HTTPS.
