import { useEffect, useMemo, useState } from "react";
import { Button, FormControlLabel, Switch } from "@mui/material";
import RefreshIcon from "@mui/icons-material/Refresh";
import { api, type Account, type Holdings, type Position, type Streams } from "./api";
import Sheet, { type Column } from "./Sheet";

type Row = Partial<Position> & {
  id: string; account: string; broker: string; client_id: string; changed: string; error: string;
  /** Open options only. "Premium" is average price x quantity; "value" is the same quantity at the LTP. */
  side?: "Sold" | "Bought"; lots?: number; collected?: number; paid?: number; value?: number;
  /** (LTP - average) x quantity, for any open position. */
  running?: number;
};

/** Option symbols of both brokers end in CE or PE; the exchange check keeps out shares such as RELIANCE. */
const isOption = (p: Position) => ["NFO", "BFO", "MCX", "CDS", "BCD", "NCO", "NCDEX"].includes(p.exchange) && /(CE|PE)$/.test(p.symbol);

function figures(p: Position): Partial<Row> {
  if (!p.quantity) return {};
  const units = Math.abs(p.quantity) * p.multiplier;
  const out: Partial<Row> = {
    side: p.quantity < 0 ? "Sold" : "Bought",
    lots: p.lot_size ? +(Math.abs(p.quantity) / p.lot_size).toFixed(2) : undefined,
    running: p.ltp != null && p.avg_price != null ? (p.ltp - p.avg_price) * p.quantity * p.multiplier : undefined,
  };
  if (isOption(p)) {
    if (p.avg_price != null) out[p.quantity < 0 ? "collected" : "paid"] = p.avg_price * units;
    if (p.ltp != null) out.value = p.ltp * units;
  }
  return out;
}

const money = (n: number) => n.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
type Num = "quantity" | "lots" | "lot_size" | "avg_price" | "ltp" | "collected" | "paid" | "value" | "running" | "pnl";
const num = (key: Num, title: string, width: number, decimals = true): Column<Row> => ({
  key, title, width, number: true, value: (r) => r[key] ?? null,
  text: (r) => (r[key] == null ? "" : decimals ? money(r[key]!) : String(r[key])),
});
const signed = (n: number | null | undefined) => ((n ?? 0) > 0 ? "good" : (n ?? 0) < 0 ? "bad" : undefined);

const columns: Column<Row>[] = [
  { key: "account", title: "Client", width: 150, value: (r) => r.account },
  { key: "symbol", title: "Symbol", width: 200, value: (r) => r.symbol ?? "" },
  { key: "side", title: "Side", width: 80, value: (r) => r.side ?? "", tone: (r) => (r.side === "Bought" ? "buy" : "sell") },
  num("lots", "Lots", 66, false),
  num("collected", "Premium collected", 140),
  num("paid", "Premium paid", 120),
  num("value", "Current value", 124),
  { ...num("running", "Running P&L", 116), tone: (r) => signed(r.running) },
  num("avg_price", "Avg price", 94),
  num("ltp", "LTP", 86),
  num("lot_size", "Lot size", 82, false),
  { ...num("quantity", "Net qty", 90, false), tone: (r) => ((r.quantity ?? 0) > 0 ? "buy" : (r.quantity ?? 0) < 0 ? "sell" : "muted") },
  { ...num("pnl", "Broker P&L", 108), tone: (r) => signed(r.pnl) },
  { key: "exchange", title: "Exchange", width: 90, value: (r) => r.exchange ?? "" },
  { key: "product", title: "Product", width: 84, value: (r) => r.product ?? "" },
  { key: "broker", title: "Broker", width: 90, value: (r) => r.broker },
  { key: "client_id", title: "Client ID", width: 110, value: (r) => r.client_id },
  { key: "changed", title: "Changed at", width: 104, value: (r) => r.changed },
  { key: "error", title: "Read error", width: 320, value: (r) => r.error, tone: (r) => (r.error ? "bad" : undefined) },
];
const rowId = (r: Row) => r.id;

/** Totals follow the filters, so filtering one client shows that client's premium. */
function totals(shown: Row[]) {
  const options = shown.filter((r) => r.collected != null || r.paid != null);
  const sum = (list: Row[], key: "collected" | "paid" | "value" | "running") => list.reduce((n, r) => n + (r[key] ?? 0), 0);
  const sold = options.filter((r) => r.side === "Sold"), bought = options.filter((r) => r.side === "Bought");
  // A total with a missing price would look right and be wrong, so it is left blank.
  const live = (list: Row[], key: "value" | "running") => (list.every((r) => r[key] != null) ? sum(list, key) : null);
  const box = (label: string, n: number | null, tone = "") => (
    <div><small>{label}</small><strong className={tone}>{n === null ? "-" : money(n)}</strong></div>
  );
  const pnl = live(options, "running");
  return (
    <>
      {box("Premium collected (sold)", sum(sold, "collected"))}
      {box("Sold: current value", live(sold, "value"))}
      {box("Premium paid (bought)", sum(bought, "paid"))}
      {box("Bought: current value", live(bought, "value"))}
      {box("Running premium P&L", pnl, pnl ? "tone-" + signed(pnl) : "")}
      {shown.some((r) => r.broker === "fake") && <div className="note">Test mode: LTP of fake clients is simulated.</div>}
    </>
  );
}

type Props = { visible: boolean; accounts: Account[]; holdings: Record<string, Holdings>; streams: Streams; onError: (m: string) => void };

export default function Positions({ visible, accounts, holdings, streams, onError }: Props) {
  const [auto, setAuto] = useState(true);
  const refresh = () => api("/positions/refresh", undefined, "POST").catch((e) => onError(e.message));

  // With the live order stream connected, positions are re-read when an order changes and prices come from the
  // market feed, so this is only a slow backup. Without the stream it asks every 3 seconds, as before.
  const liveOrders = streams.orders.length > 0;
  useEffect(() => {
    if (!visible) return;
    void refresh();
    if (!auto) return;
    const t = setInterval(refresh, liveOrders ? 60000 : 3000);
    return () => clearInterval(t);
  }, [visible, auto, liveOrders]);

  const rows = useMemo(() => accounts.flatMap((a): Row[] => {
    const h = holdings[a.id];
    if (!h) return [];
    const base = { account: a.name, broker: a.broker, client_id: a.client_id, changed: h.changed, error: h.error };
    const list = h.positions.map((p) => ({ ...base, ...p, ...figures(p), id: `${a.id}|${p.exchange}|${p.symbol}|${p.product}` }));
    return list.length || !h.error ? list : [{ ...base, id: `${a.id}|error` }];
  }), [accounts, holdings]);

  const loggedIn = accounts.filter((a) => a.logged_in).length;

  return (
    <Sheet name="positions" columns={columns} rows={rows} rowId={rowId} onError={onError}
      empty={loggedIn ? "No open positions." : "Log in a client to see positions."}
      summary={totals}
      toolbar={
        <>
          <Button variant="outlined" color="inherit" startIcon={<RefreshIcon />} onClick={refresh}>Refresh</Button>
          <FormControlLabel control={<Switch size="small" checked={auto} onChange={(e) => setAuto(e.target.checked)} />} label={liveOrders ? "Backup every 60 s" : "Every 3 seconds"} />
          <span className={"live-pill " + (streams.prices ? "on" : "")} title="Prices from Angel One's market data feed">{streams.prices ? "Live prices" : "Prices not live"}</span>
          <span className={"live-pill " + (liveOrders ? "on" : "")} title="Order updates pushed by the broker">{liveOrders ? "Live orders" : "Orders not live"}</span>
          <span className="note">{loggedIn} clients logged in</span>
        </>
      } />
  );
}
