# Sell basket with stop-loss

1 to 20 sell legs, sent to every selected account, on Zerodha and Angel One.

## Flow per account

1. Preview: every leg must be listed by the broker, and the margin for the **whole basket** must be free
   (`/margins/basket` on Zerodha, `margin/v1/batch` on Angel One). Otherwise the account is skipped.
2. Send: one SELL limit order per leg (split at the freeze limit). Up to 8 orders per client leave at once;
   the rest follow as the broker's per-second limit allows.
3. Watch: each broker pushes order updates over WebSocket, through that client's proxy
   (`backend/src/stream.rs`). The order book is also polled about every 1.1 seconds as a backup.
4. Protect: each newly filled quantity gets a BUY stop-loss limit order that rests at the exchange.
   A partial fill is covered at once; a later fill gets its own stop-loss.

## Stop-loss price

| Mode | Trigger |
|---|---|
| percent | fill price x (1 + value/100) |
| points | fill price + value |
| price | value |

Limit = trigger + gap. Both are rounded up to the tick.

## Safety rules

- A stop-loss is recorded before it is sent, so it is never placed twice.
- A rejected or cancelled stop-loss is **not** replaced automatically. It raises an alert; use "Retry".
- "Cancel all" and "Modify open" never touch stop-losses. Removing them is a separate, confirmed button.
- A timed-out order is never re-sent. It is matched by its tag or flagged.

## Broker rate limits (per client)

| Requests | Angel One publishes | Zerodha publishes |
|---|---|---|
| Place + modify + cancel | 9/s, 500/min, 1000/hour | 10/s, 400/min, 5000/day |
| Order book | 1/s | 10/s |
| Positions | 1/s | 10/s |
| Funds | 2/s | 10/s |

The server stays slightly below these (`backend/src/limits.rs`). An account without quota for both the
sells and their stop-losses is skipped at preview. Counts reset if the server restarts.

## Speed: 200 accounts x 18 legs

Stop-losses take order slots ahead of sells that are still waiting.

Benchmark with the fake broker (40-120 ms replies, polling only, one Windows PC):
3,600 sells and 3,114 stop-losses (the fake leaves some unfilled); median 1.4 s from sell to stop-loss,
all done in about 6 s. Run it with `cargo test --release bench -- --ignored --nocapture`.

## Limits of this version

- No targets yet.
- A stop that triggers but does not fill is flagged, not chased.
- There is always a gap between a fill and its stop-loss. It grows with more legs, because of the rate limits.
- The WebSocket code is tested on sample messages only, not against a live broker.
  Live updates need an http or socks5 proxy; with any other proxy type the server only polls.
- The server must be running and the account logged in for new fills to be protected.
- Stop-losses are day orders. NRML positions held overnight are not re-protected next morning.
- If you close a position in the broker app, cancel its stop-loss there too, or it can open a new position.
- To close from this screen: "Cancel stop-losses too", then use "Preview exit" under Single order.
