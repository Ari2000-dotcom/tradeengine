import { useMemo, useState } from "react";
import { Button, TextField } from "@mui/material";
import CancelOutlinedIcon from "@mui/icons-material/CancelOutlined";
import EditOutlinedIcon from "@mui/icons-material/EditOutlined";
import ReplayIcon from "@mui/icons-material/Replay";
import { api, FINAL, type Order } from "./api";
import Sheet, { type Column } from "./Sheet";
import type { Run } from "./Trade";

/** Stored as "IST date, UTC time". Shown as IST. */
export const istTime = (created: string) => {
  const at = Date.parse(`1970-01-01T${created.slice(11)}`);
  return Number.isNaN(at) ? created : new Date(at + 19_800_000).toISOString().slice(11, 23);
};
const tone = (status: string) =>
  status === "COMPLETE" ? "good" : status === "REJECTED" || status === "UNKNOWN" ? "bad" : status === "CANCELLED" ? "muted" : "warn";
const text = (key: keyof Order, title: string, width: number): Column<Order> => ({ key, title, width, value: (o) => o[key] as string });
const num = (key: keyof Order, title: string, width: number, blankZero = false): Column<Order> =>
  ({ key, title, width, number: true, value: (o) => (blankZero && !o[key] ? null : (o[key] as number)) });

const columns: Column<Order>[] = [
  { key: "created", title: "Time", width: 104, value: (o) => istTime(o.created) },
  text("account", "Client", 140),
  text("display", "Instrument", 220),
  { key: "side", title: "Side", width: 66, value: (o) => o.side, tone: (o) => (o.side === "BUY" ? "buy" : "sell") },
  { key: "status", title: "Status", width: 140, value: (o) => o.status, tone: (o) => tone(o.status) },
  num("quantity", "Qty", 80),
  { key: "lots", title: "Lots", width: 70, number: true, value: (o) => +(o.quantity / o.qty_per_lot).toFixed(2) },
  num("filled", "Filled", 80),
  { key: "pending", title: "Pending", width: 84, number: true, value: (o) => (FINAL.includes(o.status) ? 0 : o.quantity - o.filled) },
  num("price", "Price", 90),
  num("trigger_price", "Trigger", 90, true),
  num("outside", "Closed at broker", 120, false),
  num("avg_price", "Avg price", 96, true),
  text("order_type", "Type", 70),
  text("product", "Product", 82),
  { key: "role", title: "Role", width: 90, value: (o) => (o.role === "SL" ? "Stop-loss" : o.role === "TGT" ? "Target" : o.role === "ENTRY" ? "Entry" : "Single") },
  text("message", "Message", 300),
  text("exchange", "Exchange", 90),
  text("symbol", "Broker symbol", 180),
  num("latency_ms", "Send ms", 84),
  text("broker_order_id", "Broker order id", 190),
  { key: "batch", title: "Batch", width: 100, value: (o) => o.batch.slice(0, 8) },
  text("tag", "Tag", 180),
  text("parent_tag", "Exit for tag", 180),
  text("token", "Token", 90),
  text("instrument_id", "Instrument id", 130),
  text("sl_rule", "Stop-loss and target rule", 260),
];
const orderId = (o: Order) => o.id;

type Props = { orders: Order[]; busy: boolean; run: Run; onError: (m: string) => void };

export default function Orders({ orders, busy, run, onError }: Props) {
  const [active, setActive] = useState<Order | null>(null);
  const [only, setOnly] = useState("");
  const [price, setPrice] = useState("");
  const [trigger, setTrigger] = useState("");

  const batch = only || active?.batch || "";
  const list = useMemo(() => orders.filter((o) => o.batch === batch), [orders, batch]);
  const rows = useMemo(() => (only ? list : orders), [only, list, orders]);
  const entries = list.filter((o) => o.role !== "SL" && o.role !== "TGT");
  const basket = list.some((o) => o.role);
  const open = list.some((o) => !FINAL.includes(o.status));
  const needsTrigger = entries[0]?.order_type === "SL";
  // Brokers count quantity differently, so totals are shown in lots.
  const lots = (q: (o: Order) => number) => +entries.reduce((n, o) => n + q(o) / o.qty_per_lot, 0).toFixed(2);

  const toolbar = !list.length ? <span className="note">Click any order to act on its whole batch.</span> : (
    <>
      <span className="batch" title={batch}>
        <b>{basket ? `Basket, ${new Set(entries.map((o) => o.display)).size} legs` : `${entries[0].side} ${entries[0].display || entries[0].symbol}`}</b>
        {" "}{lots((o) => o.filled)} of {lots((o) => o.quantity)} lots filled
      </span>
      <Button color="inherit" variant={only ? "contained" : "outlined"} onClick={() => setOnly(only ? "" : batch)}>{only ? "Show all orders" : "Only this batch"}</Button>
      {open && (
        <>
          {/* A basket has a different price on each leg, so one new price is offered only for a single order. */}
          {!basket && <>
          <TextField type="number" placeholder="New price" value={price} onChange={(e) => setPrice(e.target.value)} sx={{ width: 110 }} slotProps={{ htmlInput: { step: "any", "aria-label": "New price" } }} />
          {needsTrigger && <TextField type="number" placeholder="New trigger" value={trigger} onChange={(e) => setTrigger(e.target.value)} sx={{ width: 120 }} slotProps={{ htmlInput: { step: "any", "aria-label": "New trigger" } }} />}
          <Button variant="outlined" startIcon={<EditOutlinedIcon />} disabled={busy || !price || (needsTrigger && !trigger)}
            onClick={() => run(async () => {
              const r = await api("/modify", { batch, price: Number(price), trigger_price: Number(trigger || 0) });
              setPrice(""); setTrigger("");
              return r;
            })}>Modify open</Button>
          </>}
          <Button variant="outlined" color="error" startIcon={<CancelOutlinedIcon />} onClick={() => run(() => api("/cancel", { batch }))}>Cancel open</Button>
        </>
      )}
      {basket && (
        <>
          <Button variant="outlined" color="inherit" startIcon={<ReplayIcon />} disabled={busy} onClick={() => run(() => api("/basket/retry-stops", { batch }))}>Retry stop-losses</Button>
          <Button variant="outlined" color="error"
            onClick={() => window.confirm("Cancel this basket's stop-losses and targets? Sold positions will be unprotected.") && run(() => api("/cancel", { batch, stops: true }))}>Cancel stop-losses and targets too</Button>
        </>
      )}
    </>
  );

  return <Sheet name="orders" columns={columns} rows={rows} rowId={orderId} empty="No orders today." toolbar={toolbar} onActiveRow={setActive} onError={onError} />;
}
