# Instrument master

One list of every instrument, built from both brokers' daily files. The rest of the backend
should only ever refer to an instrument by its `id`, and let the adapter pick the broker's fields.

## Sources (public, no login)

| Broker | URL |
|---|---|
| Zerodha | https://api.kite.trade/instruments (CSV) |
| Angel One | https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json |

## Matching

Rows are matched on **exchange + exchange token** (Zerodha `exchange_token`, Angel `token`).
A match is then checked: derivatives need the same type, expiry, strike and (except MCX) lot size;
equities need the same symbol, allowing Angel's suffix (`SBIN` = `SBIN-EQ`).
If the check fails, the brokers are **not** linked and the pair is listed under `conflicts`.

## Canonical record

| Field | Meaning |
|---|---|
| `id` | `NFO:54749`. Indices: `NSE:IDX:1001` |
| `display` | `NFO NIFTY 2027-01-25 FUT` |
| `exchange`, `exchange_token` | As published |
| `kind` | `EQUITY`, `FUTURE`, `OPTION`, `INDEX`, `SPOT` |
| `tradable` | false for indices and spot |
| `underlying`, `name` | `NIFTY`; company or contract name |
| `expiry`, `strike`, `option_type` | Derivatives only |
| `tick_size` | Rupees |
| `max_lots_per_order` | Freeze limit in lots, or null if unknown |
| `zerodha`, `angel` | `symbol`, `token`, `qty_per_lot`; null if that broker does not list it |

## Quantity: always think in lots

    quantity sent to a broker = lots x that broker's qty_per_lot

| Example: 2 lots | Zerodha | Angel One |
|---|---|---|
| NIFTY future (lot 65) | 130 | 130 |
| CRUDEOIL future (MCX) | 2 | 200 |

## Unit conversion from raw files

| Value | Zerodha | Angel One |
|---|---|---|
| Price, strike | rupees | paise (x100); currency segment x10,000,000 |
| Expiry | `2027-01-25` | `25JAN2027` |
| Freeze quantity | not published | published; first rejected size, so limit = value - 1 |

Prices are held as integers in units of 0.0000001 rupee, so tick checks have no rounding error.

## Daily life

- Loaded at start-up; reloaded after 08:30 IST when the date changes; or on demand.
- The two broker files are saved compressed in `instruments/<date>/` inside the data folder. Only the current day is kept: once a new day's files are downloaded and checked, the older ones are deleted. A list saved before 08:30 IST is fetched again from 08:30.
- A download with far fewer instruments than before is rejected and the old list stays.
- Exchange tokens can be reused after a contract expires, so an `id` is only safe for the current day.
  Saved orders keep their own symbol.

## API

| Call | Returns |
|---|---|
| `GET /api/instruments?q=nifty 25000 ce&exchange=NFO&kind=OPTION&limit=20` | Search |
| `GET /api/instruments/{id}` | One record |
| `GET /api/instruments/status` | Date, counts, conflicts, last error |
| `POST /api/instruments/refresh` | Download again |

## Still to be confirmed

- MCX: Angel's order unit (from third-party sources) and both freeze limits. Test with one lot.
- Freeze limits for Zerodha-only instruments are unknown.

## How orders use it

The ticket carries only `instrument_id`, side, product, order type, price, trigger and base lots.
For each account the engine picks the broker leg, sizes in lots, converts with `qty_per_lot`, splits at
`max_lots_per_order`, and stores the broker symbol on each order. Real accounts need today's list.
Exits are refused if a broker position is not a whole number of lots.
