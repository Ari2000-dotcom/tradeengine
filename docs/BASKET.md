# Basket with stop-loss and target

Legs may be **buys or sells**. In each account the buys are accepted before the sells are sent. A buy leg's
stop-loss is below its fill and its target above; what is written below for a sell is mirrored.

## Price from market depth

Leave a leg's price empty and it is taken from Angel One's best five levels at the moment of sending: far enough
to cover the lots of **all** chosen accounts, plus one tick, and never more than "Max slip" points past the best
price. If not filled it is moved toward the market every 0.7 s, up to 4 times, inside the same limit, then left
resting. A typed price is used as it is. This needs a logged-in Angel One client (also for Zerodha orders).
Not yet tried with the live feed.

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

## Target

Optional for each leg (value 0 or empty = none): percent below the fill, points below it, or an exact price.
It is a BUY limit order, rounded down to the tick, placed right after the stop-loss for the same quantity.
Both rest at the broker. No GTT is used.

- Target filled: the stop-loss is cancelled. Stop-loss filled: the target is cancelled.
- Part fill on one: the other is reduced to what is still open.
- Stop-loss rejected or cancelled: its target is cancelled too.
- Target rejected or cancelled: the stop-loss stays.
- **Both can fill** in the second or so before the cancel reaches the broker. This raises an alert.
- The server must be running to cancel the other order. If it stops, a filled exit leaves the other one
  resting, and it can open a new bought position.
- A resting target plus stop-loss means two buy orders against one short. Not yet tried with a real broker;
  a broker may ask for margin for the second one or refuse it.

## Safety rules

- A stop-loss is recorded before it is sent, so it is never placed twice.
- A rejected or cancelled stop-loss is **not** replaced automatically. It raises an alert; use "Retry".
- "Cancel all" and "Modify open" never touch stop-losses or targets. Removing them is a separate, confirmed button.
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

- A stop that triggers but does not fill is flagged, not chased.
- There is always a gap between a fill and its stop-loss. It grows with more legs, because of the rate limits.
- The WebSocket code is tested on sample messages only, not against a live broker.
  Live updates need an http or socks5 proxy; with any other proxy type the server only polls.
- The server must be running and the account logged in for new fills to be protected.
- Stop-losses are day orders. NRML positions held overnight are not re-protected next morning.
- If you close a position in the broker app, cancel its stop-loss there too, or it can open a new position.
- To close from this screen: "Cancel stop-losses too", then use "Preview exit" under Single order.

## No half baskets

The whole basket's margin is checked first, and an account that is short gets no leg. In a hedged basket the sold legs are sent only once the bought legs have **filled**; if they do not within 5 seconds, or are refused, the sold legs are not sent and the unfilled hedge is cancelled. A leg the broker refuses anyway raises a red alert. A broker's "too many requests" answer is retried once after a second. No broker offers an all-or-nothing basket, so this cannot be a guarantee.

## Spare margin

New orders may use at most a set share of the free margin, 95% unless changed with **Use of margin** at the top of the screen. Preview and Send both apply it. Stop-losses, targets and exits are not limited by it.

## Margin after stop-losses

A basket preview also shows the margin the sold legs need if every hedge is closed by its stop-loss, the money lost if all stop-losses fill at their limits, and whether the free margin would still cover both. It is a warning only; it does not block the order.

## Live trading switch

The switch at the top of the screen is saved in the database and wins over `LIVE_TRADING` in `.env`. Off means no new orders. Stop-losses and targets for what already filled are still placed, changed and cancelled.

## Rules found by review

- A stop-loss and target carry one quantity: what the pair covers. A broker's figure replaces it only when it is smaller than anything the app can have asked for, which means the user reduced it; the app then places a stop-loss for the rest.
- A connected account's positions are still compared every 10 seconds, in case the live stream missed a message.
- The last 100 order requests of the hourly and daily quota are kept for stop-losses, cancels and closes.
- One engine per database (a lock file); a basket's prices cannot be changed all at once.

## Margin check

Margin is checked at Preview, separately for each account and all its legs together; an account that falls short gets no orders. At Send it is checked again against the free margin held in memory, with no call to the broker (`funds.rs`). Each send holds back what it used, and the figure is re-read in the background every second while the screen is open (every minute otherwise) and just after any order of the account moves, because neither broker pushes margin. Stop-losses, targets and exits are never held back by this.

## Skipped stop-loss

A stop-loss is a limit order, so a jump in price can leave it unfilled. The server watches every basket stop-loss and changes that same order to a market order (`guard.rs`):

- at once when the last price has reached the trigger and the best seller (buyer, for a sell stop) is past the limit;
- after 1 second when the broker shows it triggered and unfilled, even without a live price.

It asks only for the quantity the target has not already covered, tries again every 0.5 s up to 6 times, and then leaves a red alert. No new order is created. It needs the server running, and live prices need a logged-in Angel One client. A stop-loss the broker *rejects* has no order to change. The server then watches the price itself: once the trigger is reached (at once if it already was, or if the refusal says the price has passed it) it reads the positions, cancels the leg's target and closes what is still open with one market order. If the broker shows no position, or the close fails, only a red alert is raised. A stop-loss *cancelled* by the user is left alone.

## Staying in step with the broker

Each account with open basket legs is compared with the broker on every live order update and once a second (`sync.rs`): positions every time, the order book when a position looks short and otherwise every 5 seconds.

- A leg (or part of it) closed outside the app loses that much stop-loss and target, and any unfilled entry is cancelled once the leg is flat.
- From a live order update it acts at once: a new fill on the closing side of a leg, from an order that is not one of our basket orders. App orders carry the mark `TE` in their tag and are also looked up in the app's own records. Quantity you hold on top of the basket in the same contract is used up first.
- Without a live update (dropped connection) it needs two witnesses: a fill on the closing side that no basket order made, and a broker position smaller than the app expects. A smaller position with no such order only raises an alert.
- Price, trigger or quantity you change on a resting stop-loss or target is copied into the app. Cancelling one leaves a NO STOP-LOSS alert.
- New positions you open yourself are not given a stop-loss; see Broker books for them.
