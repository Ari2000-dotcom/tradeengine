import { useEffect, useMemo, useState } from "react";
import { Button, IconButton, MenuItem, Paper, TextField, ToggleButton, ToggleButtonGroup } from "@mui/material";
import DeleteOutlineIcon from "@mui/icons-material/DeleteOutlined";
import PeopleAltOutlinedIcon from "@mui/icons-material/PeopleAltOutlined";
import SendIcon from "@mui/icons-material/Send";
import VisibilityOutlinedIcon from "@mui/icons-material/VisibilityOutlined";
import { api, type Instrument } from "./api";
import InstrumentPicker from "./InstrumentPicker";
import Sheet, { type Column } from "./Sheet";

export type Run = (work: () => Promise<unknown>) => Promise<void>;
type Props = { accountIds: number[]; totalAccounts: number; busy: boolean; run: Run; onChooseClients: () => void };

type Line = { account_id: number; account: string; side: string; lots: number; symbol: string; quantity: number; slices: number[];
  available: number; required: number; skip_reason: string };
type BasketLine = { account_id: number; account: string; required: number; available: number; skip_reason: string; legs: { lots: number; slices: number[] }[] };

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

function result<R extends { skip_reason: string }>(): Column<R> {
  return { key: "result", title: "Result", width: 360, value: (l) => (l.skip_reason ? "Skipped: " + l.skip_reason : "Ready"), tone: (l) => (l.skip_reason ? "bad" : "good") };
}
const marginColumns = <R extends { required: number; available: number }>(): Column<R>[] => [
  { key: "required", title: "Margin needed", width: 130, number: true, value: (l) => l.required || null, text: (l) => money(l.required) },
  { key: "available", title: "Margin free", width: 130, number: true, value: (l) => l.available || null, text: (l) => money(l.available) },
];

const lineColumns: Column<Line>[] = [
  { key: "account", title: "Client", width: 160, value: (l) => l.account },
  { key: "side", title: "Side", width: 70, value: (l) => l.side, tone: (l) => (l.side === "BUY" ? "buy" : "sell") },
  { key: "lots", title: "Lots", width: 70, number: true, value: (l) => l.lots },
  { key: "symbol", title: "Broker symbol", width: 180, value: (l) => l.symbol },
  { key: "quantity", title: "Broker qty", width: 100, number: true, value: (l) => l.quantity },
  { key: "orders", title: "Orders", width: 80, number: true, value: (l) => l.slices.length },
  ...marginColumns<Line>(),
  result<Line>(),
];
const basketColumns: Column<BasketLine>[] = [
  { key: "account", title: "Client", width: 160, value: (l) => l.account },
  { key: "lots", title: "Lots per leg", width: 180, value: (l) => l.legs.map((x) => x.lots).join(", ") },
  { key: "orders", title: "Orders", width: 80, number: true, value: (l) => l.legs.reduce((n, x) => n + x.slices.length, 0) },
  ...marginColumns<BasketLine>(),
  result<BasketLine>(),
];

export default function Trade(props: Props) {
  const [mode, setMode] = useState<"single" | "basket">("single");
  return (
    <div className="trade">
      <div className="tradebar">
        <ToggleButtonGroup size="small" exclusive value={mode} onChange={(_, v) => v && setMode(v)}>
          <ToggleButton value="single">Single order</ToggleButton>
          <ToggleButton value="basket">Sell basket with stop-loss</ToggleButton>
        </ToggleButtonGroup>
        <Button color="inherit" variant="outlined" startIcon={<PeopleAltOutlinedIcon />} onClick={props.onChooseClients}>
          {props.accountIds.length} of {props.totalAccounts} clients selected
        </Button>
      </div>
      {/* Both stay mounted, so switching does not lose what was typed. */}
      <div className="panel" hidden={mode !== "single"}><Single {...props} /></div>
      <div className="panel" hidden={mode !== "basket"}><Basket {...props} /></div>
    </div>
  );
}

const blank = { side: "BUY", product: "MIS", order_type: "LIMIT", price: "", trigger_price: "", lots: "1" };

function Single({ accountIds, busy, run }: Props) {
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

  const preview = (exit: boolean) => run(async () => {
    setPlan(null);
    const n = (v: string) => Number(v || 0);
    const reply = await api<{ plan_id: string; lines: Line[] }>("/preview", { ...form, instrument_id: instrument!.id, exit, account_ids: accountIds,
      price: n(form.price), trigger_price: n(form.trigger_price), lots: n(form.lots) });
    setPlan({ ...reply, accounts: chosen });
  });
  const number = (key: "price" | "trigger_price" | "lots", label: string) => (
    <TextField type="number" label={label} value={form[key]} onChange={(e) => set(key, e.target.value)} slotProps={{ htmlInput: { step: "any", min: 0 } }} />
  );
  const cannot = busy || !accountIds.length || !instrument;

  return (
    <>
      <Paper variant="outlined" component="form" className="ticket" onSubmit={(e: React.FormEvent) => { e.preventDefault(); if (!cannot) void preview(false); }}>
        <InstrumentPicker value={instrument} onPick={(i) => {
          setInstrument(i); setPlan(null);
          if (i) setForm((f) => ({ ...f, product: i.kind === "EQUITY" ? (f.product === "NRML" ? "MIS" : f.product) : (f.product === "CNC" ? "NRML" : f.product) }));
        }} />
        <ToggleButtonGroup size="small" exclusive fullWidth value={form.side} onChange={(_, v) => v && set("side", v)}>
          <ToggleButton value="BUY" className="buy">Buy</ToggleButton>
          <ToggleButton value="SELL" className="sell">Sell</ToggleButton>
        </ToggleButtonGroup>
        <div className="two">
          <TextField select label="Product" value={form.product} onChange={(e) => set("product", e.target.value)}>
            {products.map((p) => <MenuItem key={p} value={p}>{p}</MenuItem>)}
          </TextField>
          <TextField select label="Order type" value={form.order_type} onChange={(e) => set("order_type", e.target.value)}>
            <MenuItem value="LIMIT">LIMIT</MenuItem><MenuItem value="SL">SL</MenuItem>
          </TextField>
          {number("price", "Limit price")}
          {number("lots", "Base lots")}
          {form.order_type === "SL" && number("trigger_price", "Trigger price")}
        </div>
        <Button type="submit" variant="contained" startIcon={<VisibilityOutlinedIcon />} disabled={cannot}>Preview for {accountIds.length} clients</Button>
        <Button color="inherit" variant="outlined" disabled={cannot} onClick={() => preview(true)}>Preview exit of held positions</Button>
      </Paper>
      <div className="preview">
        <Sheet name="preview" columns={lineColumns} rows={current?.lines ?? []} rowId={lineId}
          empty="Fill in the order and press Preview. Each client's quantity and margin appear here before anything is sent."
          toolbar={current ? (
            <>
              <Button variant="contained" color={current.lines.some((l) => l.side === "SELL") ? "error" : "info"} startIcon={<SendIcon />}
                disabled={busy || !ready.length || !left}
                onClick={() => run(async () => { const id = current.plan_id; setPlan(null); await api("/send", { plan_id: id }); })}>
                Send {orders} orders to {ready.length} clients
              </Button>
              <span className="note">{left ? `Expires in ${left}s` : "Expired. Preview again."}</span>
            </>
          ) : <strong>Preview</strong>} />
      </div>
    </>
  );
}

type Leg = { instrument: Instrument; lots: string; price: string; sl_mode: string; sl_value: string; sl_gap: string };

function Basket({ accountIds, busy, run }: Props) {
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
      sl_value: last?.sl_value ?? "30", sl_gap: last?.sl_gap ?? "5" }]);
  };
  const cell = (n: number, key: "lots" | "price" | "sl_value" | "sl_gap", label: string) => (
    <td><input type="number" step="any" min="0" aria-label={`${label} ${n + 1}`} value={legs[n][key]} onChange={(e) => set(n, key, e.target.value)} /></td>
  );
  const complete = legs.length > 0 && legs.every((l) => l.lots && l.price && l.sl_value && l.sl_gap);

  return (
    <div className="basket">
      <Paper variant="outlined" className="legs">
        <div className="legbar">
          <div className="add"><InstrumentPicker key={added} value={null} onPick={add} label="Add a sell leg" /></div>
          <TextField select label="Product" value={product} onChange={(e) => { setProduct(e.target.value); setPlan(null); }} sx={{ width: 110 }}>
            <MenuItem value="MIS">MIS</MenuItem><MenuItem value="NRML">NRML</MenuItem>
          </TextField>
          <Button variant="contained" startIcon={<VisibilityOutlinedIcon />} disabled={busy || !complete || !accountIds.length} onClick={() => run(async () => {
            setPlan(null);
            const reply = await api<{ plan_id: string; lines: BasketLine[] }>("/basket/preview", { product, account_ids: accountIds, legs: legs.map((l) => ({
              instrument_id: l.instrument.id, lots: Number(l.lots), price: Number(l.price), sl_mode: l.sl_mode,
              sl_value: Number(l.sl_value), sl_gap: Number(l.sl_gap) })) });
            setPlan({ ...reply, accounts: chosen });
          })}>Preview for {accountIds.length} clients</Button>
        </div>
        <div className="legscroll">
          <table>
            <thead><tr><th></th><th>Sell leg</th><th>Base lots</th><th>Sell price</th><th>Stop-loss by</th><th>Value</th><th>Limit gap</th><th></th></tr></thead>
            <tbody>
              {legs.map((l, n) => (
                <tr key={l.instrument.id}>
                  <th>{n + 1}</th><td className="name">{l.instrument.display}</td>
                  {cell(n, "lots", "lots")}{cell(n, "price", "sell price")}
                  <td><select aria-label={`stop mode ${n + 1}`} value={l.sl_mode} onChange={(e) => set(n, "sl_mode", e.target.value)}>
                    <option value="percent">% above fill</option><option value="points">points above fill</option><option value="price">exact trigger</option>
                  </select></td>
                  {cell(n, "sl_value", "stop value")}{cell(n, "sl_gap", "limit gap")}
                  <td className="act"><IconButton size="small" aria-label={`Remove leg ${n + 1}`} onClick={() => change(legs.filter((_, i) => i !== n))}><DeleteOutlineIcon fontSize="small" /></IconButton></td>
                </tr>
              ))}
              {!legs.length && <tr><td colSpan={8} className="none">Search above to add 1 to 20 sell legs. Each fill gets its own stop-loss.</td></tr>}
            </tbody>
          </table>
        </div>
      </Paper>
      <div className="preview">
        <Sheet name="basket-preview" columns={basketColumns} rows={current?.lines ?? []} rowId={lineId} empty="The basket preview appears here."
          toolbar={current ? (
            <>
              <Button variant="contained" color="error" startIcon={<SendIcon />} disabled={busy || !ready.length || !left}
                onClick={() => run(async () => { const id = current.plan_id; setPlan(null); await api("/basket/send", { plan_id: id }); })}>
                Sell {legs.length} legs in {ready.length} clients
              </Button>
              <span className="note">{left ? `Expires in ${left}s` : "Expired. Preview again."}</span>
            </>
          ) : <strong>Preview</strong>} />
      </div>
    </div>
  );
}
