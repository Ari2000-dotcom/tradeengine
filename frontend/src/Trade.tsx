import { useEffect, useMemo, useRef, useState } from "react";
import { Button, IconButton, MenuItem, Tab, Tabs, TextField, ToggleButton, ToggleButtonGroup } from "@mui/material";
import DeleteOutlineIcon from "@mui/icons-material/DeleteOutlined";
import { api, type Instrument } from "./api";
import { createPortal } from "react-dom";
import InstrumentPicker from "./InstrumentPicker";
import Sheet, { type Column } from "./Sheet";

export type Run = (work: () => Promise<unknown>) => Promise<void>;
type Props = { accountIds: number[]; busy: boolean; run: Run; margins: Record<number, number>; visible: boolean };

/** "Margin free" follows the account's current figure while a preview is on screen. */
const live = <L extends { account_id: number; available: number }>(lines: L[] | undefined, margins: Record<number, number>) =>
  (lines ?? []).map((l) => (l.account_id in margins ? { ...l, available: margins[l.account_id] } : l));

type Line = { account_id: number; account: string; side: string; lots: number; symbol: string; quantity: number; slices: number[];
  available: number; required: number; skip_reason: string };
type BasketLine = { account_id: number; account: string; required: number; available: number; stop_margin: number; stop_loss: number; skip_reason: string; legs: { lots: number; price: number; slices: number[] }[] };

const PLAN_SECONDS = 30;
const money = (n: number) => (n ? n.toLocaleString("en-IN", { maximumFractionDigits: 0 }) : "");
const lineId = (l: { account_id: number }) => l.account_id;

/** A preview is only good for 30 seconds; this counts them down. */
function useCountdown(planId: string | undefined) {
  const [left, setLeft] = useState(0);
  useEffect(() => {
    if (!planId) return setLeft(0);
    const end = Date.now() + PLAN_SECONDS * 1000;
    const tick = () => setLeft(Math.max(0, Math.ceil((end - Date.now()) / 1000)));
    tick();
    const t = setInterval(tick, 250);
    return () => clearInterval(t);
  }, [planId]);
  return left;
}

/** Checks margin in the background while the ticket is filled in, and again every 20 seconds, so that Send is ready.
 * `key` describes the ticket (null while incomplete). After a send, nothing is prepared until the ticket changes. */
function useAutoPreview<T>(key: string | null, ask: () => Promise<T>, show: (reply: T) => void) {
  const [note, setNote] = useState("");
  const held = useRef<string | null>(null);
  const latest = useRef({ key, ask, show });
  latest.current = { key, ask, show };
  useEffect(() => {
    setNote("");
    if (key === null) return;
    if (held.current !== key) held.current = null;
    let timer: number;
    let stop = false;
    const run = async () => {
      if (held.current !== key && document.visibilityState === "visible") {
        try {
          setNote("Checking margin...");
          const reply = await latest.current.ask();
          // The ticket may have changed, or been sent, while the broker was answering.
          if (!stop && latest.current.key === key && held.current !== key) latest.current.show(reply);
          if (!stop) setNote("");
        } catch (e) {
          if (!stop) setNote((e as Error).message);
        }
      }
      if (!stop) timer = window.setTimeout(run, 20_000);
    };
    timer = window.setTimeout(run, 600); // lets typing finish
    return () => { stop = true; clearTimeout(timer); };
  }, [key]);
  return { note, hold: () => { held.current = latest.current.key; } };
}

function result<R extends { skip_reason: string }>(): Column<R> {
  return { key: "result", title: "Result", width: 360, value: (l) => (l.skip_reason ? "Skipped: " + l.skip_reason : "Ready"), tone: (l) => (l.skip_reason ? "bad" : "good") };
}
const marginColumns = <R extends { required: number; available: number }>(): Column<R>[] => [
  { key: "required", title: "Margin needed", width: 130, number: true, value: (l) => l.required || null, text: (l) => money(l.required) },
  { key: "available", title: "Margin free", width: 130, number: true, value: (l) => l.available || null, text: (l) => money(l.available) },
];

const lineColumns: Column<Line>[] = [
  { key: "account", title: "Client", width: 130, value: (l) => l.account },
  { ...result<Line>(), width: 170 },
  { key: "lots", title: "Lots", width: 60, number: true, value: (l) => l.lots },
  { key: "quantity", title: "Broker qty", width: 90, number: true, value: (l) => l.quantity },
  ...marginColumns<Line>(),
  { key: "side", title: "Side", width: 62, value: (l) => l.side, tone: (l) => (l.side === "BUY" ? "buy" : "sell") },
  { key: "orders", title: "Orders", width: 70, number: true, value: (l) => l.slices.length },
  { key: "symbol", title: "Broker symbol", width: 180, value: (l) => l.symbol },
];
/** Whether the free margin, as it is now, would still cover the basket once stop-losses have filled. */
const afterStops = (l: BasketLine) => {
  if (!l.required) return "";
  const short = l.stop_margin + l.stop_loss - l.available;
  return short > 0 ? `Short by ${money(short)}` : "Covered";
};

const basketColumns: Column<BasketLine>[] = [
  { key: "account", title: "Client", width: 160, value: (l) => l.account },
  { key: "lots", title: "Lots per leg", width: 180, value: (l) => l.legs.map((x) => x.lots).join(", ") },
  { key: "orders", title: "Orders", width: 80, number: true, value: (l) => l.legs.reduce((n, x) => n + x.slices.length, 0) },
  { key: "prices", title: "Price per leg", width: 180, value: (l) => l.legs.map((x) => x.price || "market").join(", ") },
  ...marginColumns<BasketLine>(),
  { key: "stop_margin", title: "If hedge stops out", width: 140, number: true, value: (l) => l.stop_margin || null, text: (l) => money(l.stop_margin) },
  { key: "stop_loss", title: "Loss if all stops hit", width: 150, number: true, value: (l) => l.stop_loss || null, text: (l) => money(l.stop_loss) },
  { key: "after", title: "After stop-losses", width: 180, value: (l) => afterStops(l), tone: (l) => (afterStops(l).startsWith("Short") ? "warn" : "good") },
  result<BasketLine>(),
];

export default function Trade(props: Props) {
  const [mode, setMode] = useState<"single" | "basket">("single");
  // Each form is drawn in the entry card; its preview table goes into the results column.
  const [results, setResults] = useState<HTMLDivElement | null>(null);
  return (
    <div className={"trade" + (mode === "basket" ? " basket-mode" : "")}>
      <div className="entry" data-mode={mode}>
        <Tabs value={mode} onChange={(_, v) => setMode(v)} variant="fullWidth">
          <Tab value="single" label="Single order" />
          <Tab value="basket" label="Basket order" />
        </Tabs>
        {/* Both stay mounted, so switching does not lose what was typed. */}
        <div hidden={mode !== "single"}><Single {...props} visible={props.visible && mode === "single"} results={mode === "single" ? results : null} /></div>
        <div hidden={mode !== "basket"}><Basket {...props} visible={props.visible && mode === "basket"} results={mode === "basket" ? results : null} /></div>
      </div>
      <div className="results">
        <div className="preview" ref={setResults} />
      </div>
    </div>
  );
}

type FormProps = Props & { results: HTMLDivElement | null };

const blank = { side: "BUY", product: "MIS", order_type: "LIMIT", price: "", trigger_price: "", lots: "1" };

function Single({ accountIds, busy, run, margins, visible, results }: FormProps) {
  const [form, setForm] = useState(blank);
  const [instrument, setInstrument] = useState<Instrument | null>(null);
  const [plan, setPlan] = useState<{ plan_id: string; lines: Line[]; accounts: string } | null>(null);
  const left = useCountdown(plan?.plan_id);
  const set = (key: keyof typeof blank, value: string) => { setForm((f) => ({ ...f, [key]: value })); setPlan(null); };
  const products = instrument && instrument.kind !== "EQUITY" ? ["MIS", "NRML"] : ["MIS", "CNC"];
  const chosen = accountIds.join();
  // A preview made for a different set of clients must not be sendable.
  const current = plan && plan.accounts === chosen ? plan : null;
  const ready = useMemo(() => current?.lines.filter((l) => !l.skip_reason) ?? [], [current]);
  const orders = ready.reduce((n, l) => n + l.slices.length, 0);

  const n = (v: string) => Number(v || 0);
  const ask = async (exit: boolean) => ({ ...(await api<{ plan_id: string; lines: Line[] }>("/preview", { ...form, instrument_id: instrument!.id, exit,
    account_ids: accountIds, price: n(form.price), trigger_price: n(form.trigger_price), lots: n(form.lots) })), accounts: chosen });
  const filledIn = !!instrument && accountIds.length > 0 && n(form.price) > 0 && n(form.lots) > 0 && (form.order_type !== "SL" || n(form.trigger_price) > 0);
  const auto = useAutoPreview(visible && filledIn ? JSON.stringify([form, instrument?.id, chosen]) : null, () => ask(false), setPlan);
  const preview = (exit: boolean) => run(async () => {
    if (exit) auto.hold(); // an exit preview stays; a new order is not prepared over it
    setPlan(null);
    setPlan(await ask(exit));
  });
  const number = (key: "price" | "trigger_price" | "lots", label: string) => (
    <TextField type="number" label={label} value={form[key]} onChange={(e) => set(key, e.target.value)} slotProps={{ htmlInput: { step: "any", min: 0 } }} />
  );
  const cannot = busy || !accountIds.length || !instrument;

  return (
    <>
      <form className="ticket" data-side={form.side} onSubmit={(e) => { e.preventDefault(); if (!cannot) void preview(false); }}>
        <ToggleButtonGroup size="small" exclusive fullWidth value={form.side} onChange={(_, v) => v && set("side", v)}>
          <ToggleButton value="BUY" className="buy">Buy</ToggleButton>
          <ToggleButton value="SELL" className="sell">Sell</ToggleButton>
        </ToggleButtonGroup>
        <InstrumentPicker value={instrument} onPick={(i) => {
          setInstrument(i); setPlan(null);
          if (i) setForm((f) => ({ ...f, product: i.kind === "EQUITY" ? (f.product === "NRML" ? "MIS" : f.product) : (f.product === "CNC" ? "NRML" : f.product) }));
        }} />
        <div className="pair">
          <TextField select label="Product" value={form.product} onChange={(e) => set("product", e.target.value)}>
            {products.map((p) => <MenuItem key={p} value={p}>{p}</MenuItem>)}
          </TextField>
          <TextField select label="Order type" value={form.order_type} onChange={(e) => set("order_type", e.target.value)}>
            <MenuItem value="LIMIT">Limit</MenuItem><MenuItem value="SL">Stop-limit (SL)</MenuItem>
          </TextField>
          {number("price", "Limit price")}
          {number("lots", "Base lots")}
          {form.order_type === "SL" && number("trigger_price", "Trigger price")}
        </div>
        <Button type="submit" variant="contained" color={form.side === "BUY" ? "info" : "error"} disabled={cannot}>Preview order</Button>
        <Button color="inherit" variant="outlined" disabled={cannot} onClick={() => preview(true)}>Preview exit</Button>
      </form>
      {results && createPortal(
        <Sheet name="preview" columns={lineColumns} rows={live(current?.lines, margins)} rowId={lineId}
          empty={accountIds.length ? "Fill in the order to see each client's quantity and margin before sending." : "Select at least one enabled client to prepare an order."}
          toolbar={current ? (
            <>
              <Button variant="contained" color={current.lines.some((l) => l.side === "SELL") ? "error" : "info"}
                disabled={busy || !ready.length || !left}
                onClick={() => run(async () => { const id = current.plan_id; auto.hold(); setPlan(null); await api("/send", { plan_id: id }); })}>
                Send {orders} orders to {ready.length} clients
              </Button>
              <span className="note">{left ? `Expires in ${left}s` : "Expired. Preview again."}</span>
            </>
          ) : <strong>{auto.note || "Order preview"}</strong>} />, results)}
    </>
  );
}

type Leg = { instrument: Instrument; lots: string; price: string; sl_mode: string; sl_value: string; sl_gap: string;
  target_mode: string; target_value: string; side: string; max_slip: string };

function Basket({ accountIds, busy, run, margins, visible, results }: FormProps) {
  const [legs, setLegs] = useState<Leg[]>([]);
  const [product, setProduct] = useState("MIS");
  const [plan, setPlan] = useState<{ plan_id: string; lines: BasketLine[]; accounts: string } | null>(null);
  const [added, setAdded] = useState(0);
  const left = useCountdown(plan?.plan_id);
  const chosen = accountIds.join();
  const current = plan && plan.accounts === chosen ? plan : null;
  const ready = current?.lines.filter((l) => !l.skip_reason) ?? [];

  const change = (next: Leg[]) => { setLegs(next); setPlan(null); };
  const set = (n: number, key: keyof Leg, value: string) => change(legs.map((l, i) => (i === n ? { ...l, [key]: value } : l)));
  const add = (i: Instrument | null) => {
    if (!i) return;
    setAdded((n) => n + 1); // empties the search box for the next leg
    if (legs.length >= 20 || legs.some((l) => l.instrument.id === i.id)) return;
    const last = legs[legs.length - 1];
    change([...legs, { instrument: i, lots: last?.lots ?? "1", price: "", sl_mode: last?.sl_mode ?? "percent",
      sl_value: last?.sl_value ?? "30", sl_gap: last?.sl_gap ?? "5",
      target_mode: last?.target_mode ?? "percent", target_value: last?.target_value ?? "20",
      side: "SELL", max_slip: last?.max_slip ?? "0.5" }]);
  };
  const cell = (n: number, key: "lots" | "price" | "sl_value" | "sl_gap" | "target_value" | "max_slip", label: string) => (
    <td><input type="number" step="any" min="0" aria-label={`${label} ${n + 1}`} value={legs[n][key]} onChange={(e) => set(n, key, e.target.value)} /></td>
  );
  const complete = legs.length > 0 && legs.every((l) => l.lots && l.sl_value && l.sl_gap);
  const ask = async () => ({ ...(await api<{ plan_id: string; lines: BasketLine[] }>("/basket/preview", { product, account_ids: accountIds, legs: legs.map((l) => ({
    instrument_id: l.instrument.id, lots: Number(l.lots), side: l.side, price: Number(l.price || 0),
    market: !l.price, max_slip: Number(l.max_slip || 0), sl_mode: l.sl_mode,
    sl_value: Number(l.sl_value), sl_gap: Number(l.sl_gap),
    target_mode: l.target_mode, target_value: Number(l.target_value || 0) })) })), accounts: chosen });
  const key = visible && complete && accountIds.length
    ? JSON.stringify([product, chosen, legs.map((l) => ({ ...l, instrument: l.instrument.id }))]) : null;
  const auto = useAutoPreview(key, ask, setPlan);

  return (
    <>
      <div className="legs">
        <div className="legbar">
          <div className="add"><InstrumentPicker key={added} value={null} onPick={add} label="Add a leg" /></div>
          <TextField select label="Product" value={product} onChange={(e) => { setProduct(e.target.value); setPlan(null); }} sx={{ width: 110 }}>
            <MenuItem value="MIS">MIS</MenuItem><MenuItem value="NRML">NRML</MenuItem>
          </TextField>
          <Button variant="contained" disabled={busy || !complete || !accountIds.length}
            onClick={() => run(async () => { setPlan(null); setPlan(await ask()); })}>Preview for {accountIds.length} clients</Button>
        </div>
        <div className="legscroll">
          <table>
            <thead><tr><th></th><th>Leg</th><th>Side</th><th>Base lots</th><th>Price (empty = market)</th><th>Max slip</th><th>Stop-loss by</th><th>Value</th><th>Limit gap</th><th>Target by</th><th>Target</th><th></th></tr></thead>
            <tbody>
              {legs.map((l, n) => (
                <tr key={l.instrument.id}>
                  <th>{n + 1}</th><td className="name">{l.instrument.display}</td>
                  <td><select aria-label={`side ${n + 1}`} value={l.side} onChange={(e) => set(n, "side", e.target.value)}>
                    <option value="SELL">Sell</option><option value="BUY">Buy</option>
                  </select></td>
                  {cell(n, "lots", "lots")}{cell(n, "price", "price")}{cell(n, "max_slip", "max slippage")}
                  <td><select aria-label={`stop mode ${n + 1}`} value={l.sl_mode} onChange={(e) => set(n, "sl_mode", e.target.value)}>
                    <option value="percent">% from fill</option><option value="points">points from fill</option><option value="price">exact trigger</option>
                  </select></td>
                  {cell(n, "sl_value", "stop value")}{cell(n, "sl_gap", "limit gap")}
                  <td><select aria-label={`target mode ${n + 1}`} value={l.target_mode} onChange={(e) => set(n, "target_mode", e.target.value)}>
                    <option value="percent">% from fill</option><option value="points">points from fill</option><option value="price">exact price</option>
                  </select></td>
                  {cell(n, "target_value", "target value")}
                  <td className="act"><IconButton size="small" aria-label={`Remove leg ${n + 1}`} onClick={() => change(legs.filter((_, i) => i !== n))}><DeleteOutlineIcon fontSize="small" /></IconButton></td>
                </tr>
              ))}
              {!legs.length && <tr><td colSpan={12} className="none">Search above to add 1 to 20 legs. Each fill gets its own stop-loss and target. Empty price = taken from the market. Empty target = none.</td></tr>}
            </tbody>
          </table>
        </div>
      </div>
      {results && createPortal(
        <Sheet name="basket-preview" columns={basketColumns} rows={live(current?.lines, margins)} rowId={lineId} empty={accountIds.length ? "Add your basket legs to preview quantities, margin and protection for each client." : "Select at least one enabled client to prepare a basket."}
          toolbar={current ? (
            <>
              <Button variant="contained" color="error" disabled={busy || !ready.length || !left}
                onClick={() => run(async () => { const id = current.plan_id; auto.hold(); setPlan(null); await api("/basket/send", { plan_id: id }); })}>
                Send {legs.length} legs to {ready.length} clients
              </Button>
              <span className="note">{left ? `Expires in ${left}s` : "Expired. Preview again."}</span>
            </>
          ) : <strong>{auto.note || "Basket preview"}</strong>} />, results)}
    </>
  );
}
