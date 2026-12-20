import { useCallback, useEffect, useMemo, useState, useRef } from "react";
import { Button, MenuItem, Select, ToggleButton, ToggleButtonGroup, Tooltip } from "@mui/material";
import InfoOutlinedIcon from "@mui/icons-material/InfoOutlined";
import RefreshIcon from "@mui/icons-material/Refresh";
import { api, type Account, type BookRow, type Books as BooksReply, type Streams } from "./api";
import Sheet, { type Column } from "./Sheet";

const money = (n: number) => n.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
type Row = BookRow & { uid: string; underlying: string; expiry: string; expiryText: string; strike: number | null; kind: string };
const num = (key: "quantity" | "filled" | "price" | "avg_price", title: string, width: number, decimals: boolean): Column<Row> => ({
  key, title, width, number: true, value: (r) => r[key], text: (r) => (decimals ? money(r[key]) : String(r[key])),
});
const side = (r: Row) => (r.side === "BUY" ? "buy" as const : r.side === "SELL" ? "sell" as const : undefined);
const status = (r: Row) => (/COMPLETE/.test(r.status) ? "good" as const : /REJECT/.test(r.status) ? "bad" as const : /CANCEL/.test(r.status) ? "muted" as const : "warn" as const);

const contract: Column<Row>[] = [
  { key: "symbol", title: "Symbol", width: 200, value: (r) => r.symbol },
  { key: "underlying", title: "Index", width: 90, value: (r) => r.underlying },
  { key: "expiry", title: "Expiry", width: 110, value: (r) => r.expiry, text: (r) => r.expiryText },
  { key: "strike", title: "Strike", width: 90, number: true, value: (r) => r.strike, text: (r) => (r.strike == null ? "" : String(r.strike)) },
  { key: "kind", title: "CE / PE", width: 76, value: (r) => r.kind, tone: (r) => (r.kind === "CE" ? "good" : r.kind === "PE" ? "bad" : undefined) },
];
const orderColumns: Column<Row>[] = [
  { key: "time", title: "Time", width: 150, value: (r) => r.time },
  ...contract,
  { key: "side", title: "Side", width: 70, value: (r) => r.side, tone: side },
  num("quantity", "Qty", 80, false), num("filled", "Filled", 80, false), num("price", "Price", 90, true), num("avg_price", "Avg price", 96, true),
  { key: "status", title: "Status", width: 110, value: (r) => r.status, tone: status },
  { key: "order_type", title: "Order type", width: 120, value: (r) => r.order_type },
  { key: "product", title: "Product", width: 110, value: (r) => r.product },
  { key: "exchange", title: "Exchange", width: 84, value: (r) => r.exchange },
  { key: "order_id", title: "Order ID", width: 150, value: (r) => r.order_id },
  { key: "message", title: "Message", width: 360, value: (r) => r.message },
];
const tradeColumns: Column<Row>[] = [
  { key: "time", title: "Time", width: 100, value: (r) => r.time },
  ...contract,
  { key: "side", title: "Side", width: 70, value: (r) => r.side, tone: side },
  num("quantity", "Qty", 80, false), num("price", "Fill price", 96, true),
  { key: "value", title: "Value", width: 110, number: true, value: (r) => r.quantity * r.price, text: (r) => money(r.quantity * r.price) },
  { key: "product", title: "Product", width: 110, value: (r) => r.product },
  { key: "exchange", title: "Exchange", width: 84, value: (r) => r.exchange },
  { key: "order_id", title: "Order ID", width: 150, value: (r) => r.order_id },
  { key: "trade_id", title: "Trade ID", width: 120, value: (r) => r.trade_id },
];
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const WEEKLY_MONTH = "123456789OND";

/** Splits SENSEX26D1783800CE into underlying, expiry, strike and CE/PE. Weekly and monthly symbols of both brokers. */
function split(symbol: string, dated: boolean): Pick<Row, "underlying" | "expiry" | "expiryText" | "strike" | "kind"> {
  const none = { underlying: symbol, expiry: "", expiryText: "", strike: null, kind: "" };
  const day = dated ? /^([A-Z&-]+?)(\d{2})([A-Z]{3})(\d{2})(?:(\d+(?:\.\d+)?)(CE|PE)|FUT)$/.exec(symbol) : null;
  if (day) {
    const [, underlying, dd, mon, yy, strike, kind] = day;
    const month = MONTHS.findIndex((x) => x.toUpperCase() === mon);
    if (month >= 0) return { underlying, expiry: `20${yy}-${String(month + 1).padStart(2, "0")}-${dd}`, expiryText: `${dd} ${MONTHS[month]} 20${yy}`, strike: strike ? Number(strike) : null, kind: kind ?? "FUT" };
  }
  const weekly = /^([A-Z&-]+?)(\d{2})([1-9OND])(\d{2})(\d+(?:\.\d+)?)(CE|PE)$/.exec(symbol);
  if (weekly) {
    const [, underlying, yy, m, dd, strike, kind] = weekly;
    const month = WEEKLY_MONTH.indexOf(m);
    return { underlying, expiry: `20${yy}-${String(month + 1).padStart(2, "0")}-${dd}`, expiryText: `${dd} ${MONTHS[month]} 20${yy}`, strike: Number(strike), kind };
  }
  const monthly = /^([A-Z&-]+?)(\d{2})([A-Z]{3})(\d+(?:\.\d+)?)(CE|PE|FUT)$/.exec(symbol);
  if (monthly) {
    const [, underlying, yy, mon, strike, kind] = monthly;
    const month = MONTHS.findIndex((x) => x.toUpperCase() === mon);
    if (month < 0) return none;
    return { underlying, expiry: `20${yy}-${String(month + 1).padStart(2, "0")}`, expiryText: `${mon[0]}${mon.slice(1).toLowerCase()} 20${yy}`, strike: kind === "FUT" ? null : Number(strike), kind };
  }
  const future = /^([A-Z&-]+?)(\d{2})([A-Z]{3})FUT$/.exec(symbol);
  if (future) {
    const [, underlying, yy, mon] = future;
    const month = MONTHS.findIndex((x) => x.toUpperCase() === mon);
    return month < 0 ? none : { underlying, expiry: `20${yy}-${String(month + 1).padStart(2, "0")}`, expiryText: `${mon[0]}${mon.slice(1).toLowerCase()} 20${yy}`, strike: null, kind: "FUT" };
  }
  return none;
}

const rowId = (r: Row) => r.uid;
const DONE = ["COMPLETE", "REJECTED", "CANCELLED"];
type Pushed = Omit<BookRow, "trade_id">;

/** The order book kept current from the broker's pushed messages alone. A finished order is never reopened. */
function apply(books: BooksReply | null, changes: Pushed[]): BooksReply | null {
  if (!books?.orders || !changes.length) return books;
  const by = new Map(changes.map((c) => [c.order_id, c]));
  let changed = false;
  const orders = books.orders.map((o) => {
    const c = by.get(o.order_id);
    by.delete(o.order_id);
    if (!c || DONE.includes(o.status)) return o;
    const next = { ...o, status: c.status, quantity: c.quantity || o.quantity, price: c.price || o.price,
      ...(c.filled > o.filled && { filled: c.filled, avg_price: c.avg_price }), message: c.message || o.message };
    if (next.status === o.status && next.quantity === o.quantity && next.price === o.price && next.filled === o.filled) return o;
    changed = true;
    return next;
  });
  // Orders placed since the book was read.
  const added = [...by.values()].filter((c) => c.symbol).map((c) => ({ ...c, trade_id: "" }));
  return changed || added.length ? { ...books, orders: [...added, ...orders] } : books;
}

type Props = { visible: boolean; accounts: Account[]; streams: Streams; onError: (m: string) => void };

/** The broker's own order book and trade book for one logged-in client, whoever placed the orders. */
export default function Books({ visible, accounts, streams, onError }: Props) {
  const ready = useMemo(() => accounts.filter((a) => a.logged_in && a.broker !== "fake"), [accounts]);
  const [id, setId] = useState<number | "">("");
  const [which, setWhich] = useState<"orders" | "trades">("orders");
  const [data, setData] = useState<BooksReply | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => { if (id === "" || !ready.some((a) => a.id === id)) setId(ready[0]?.id ?? ""); }, [ready, id]);

  const connected = id !== "" && streams.orders.includes(id); // a reconnection reads the book once
  const shown = useRef(id);
  shown.current = id;
  const load = useCallback(async () => {
    if (id === "") return setData(null);
    setLoading(true);
    try { const reply = await api<BooksReply>(`/accounts/${id}/books`); if (shown.current === id) setData(reply); } // not a client switched away from
    catch (e) { onError((e as Error).message); }
    finally { setLoading(false); }
  }, [id, onError]);

  // The server answers this call when the broker pushes an order update, so the books reload on events.
  // If the live stream is down it answers every 10 seconds, and the books reload then instead.
  useEffect(() => {
    if (!visible || id === "") return;
    const stop = new AbortController();
    void (async () => {
      await load();
      let since: number | undefined;
      while (!stop.signal.aborted) {
        try {
          const r = await api<{ rev: number; live: boolean; changes: Pushed[] }>(`/accounts/${id}/books-wait${since === undefined ? "" : `?since=${since}`}`, undefined, "GET", stop.signal);
          setData((old) => apply(old, r.changes)); // the row changes from the pushed message, before any re-read
          // With the stream connected the rows change from the messages; the book is read again only without it.
          if (since !== undefined && !r.live) await load();
          since = r.rev;
        } catch (e) {
          if (stop.signal.aborted) return;
          await new Promise((done) => setTimeout(done, 3000));
        }
      }
    })();
    return () => stop.abort();
  }, [visible, id, load, which, connected]);

  const all = useMemo<Row[]>(() => {
    // Brokers leave the order id blank on pending orders, so identical-looking rows get a counter to keep every row id unique.
    const seen = new Map<string, number>();
    return ((which === "orders" ? data?.orders : data?.trades) ?? []).map((r) => {
      const base = `${r.order_id}|${r.trade_id}|${r.time}|${r.symbol}|${r.side}|${r.quantity}|${r.status}`;
      const n = seen.get(base) ?? 0;
      seen.set(base, n + 1);
      return { ...r, ...split(r.symbol, ready.find((a) => a.id === id)?.broker === "angel" && r.exchange !== "BFO"), uid: `${base}|${n}` };
    });
  }, [data, which, id, ready]);
  const [expiry, setExpiry] = useState("");
  const expiries = useMemo(() => [...new Map(all.filter((r) => r.expiry).map((r) => [r.expiry, r.expiryText])).entries()].sort(), [all]);
  const rows = expiry ? all.filter((r) => r.expiry === expiry) : all;
  const count = (test: (r: Row) => boolean) => rows.filter(test).length;
  const worth = (side: string) => rows.filter((r) => r.side === side).reduce((n, r) => n + r.quantity * r.price, 0);
  const pill = (label: string, value: string | number, tone = "") => <span key={label} className={"pill " + tone}><small>{label}</small><b>{value}</b></span>;
  const pills = which === "orders"
    ? [pill("Orders", rows.length), pill("Complete", count((r) => r.status === "COMPLETE"), "good"),
       pill("Cancelled", count((r) => /CANCEL/.test(r.status)), "muted"), pill("Rejected", count((r) => /REJECT/.test(r.status)), "bad"),
       pill("Open", count((r) => !/COMPLETE|CANCEL|REJECT/.test(r.status)), "warn")]
    : [pill("Fills", rows.length), pill("Bought", money(worth("BUY")), "buy"), pill("Sold", money(worth("SELL")), "sell")];
  const error = which === "orders" ? data?.orders_error : data?.trades_error;

  return (
    <Sheet name={"books-" + which} columns={which === "orders" ? orderColumns : tradeColumns} rows={rows} rowId={rowId} onError={onError}
      empty={ready.length ? (error ?? (which === "orders" ? "No orders today." : "No trades today.")) : "Log in a client to see the broker's books."}
      toolbar={
        <div className="books-bar">
          <label className="field">Client
            <Select size="small" value={id} displayEmpty onChange={(e) => setId(Number(e.target.value))} disabled={!ready.length} MenuProps={{ disableScrollLock: true }}>
              {!ready.length && <MenuItem value="">No logged-in clients</MenuItem>}
              {ready.map((a) => <MenuItem key={a.id} value={a.id}>{a.name}</MenuItem>)}
            </Select>
          </label>
          <label className="field">Expiry
            <Select size="small" value={expiry} displayEmpty onChange={(e) => setExpiry(e.target.value)} MenuProps={{ disableScrollLock: true }}>
              <MenuItem value="">All expiries</MenuItem>
              {expiries.map(([key, label]) => <MenuItem key={key} value={key}>{label}</MenuItem>)}
            </Select>
          </label>
          <span className="sep" />
          <ToggleButtonGroup size="small" exclusive value={which} onChange={(_, v) => v && setWhich(v)}>
            <ToggleButton value="orders">Order book</ToggleButton>
            <ToggleButton value="trades">Trade book</ToggleButton>
          </ToggleButtonGroup>
          <span className="sep" />
          <Button variant="outlined" color="inherit" startIcon={<RefreshIcon />} disabled={loading || id === ""} onClick={load}>Refresh</Button>
          <span className={"live-pill " + (id !== "" && streams.orders.includes(id) ? "on" : "")} title="The broker pushes each order update as it happens">
            {id === "" ? "No broker session" : streams.orders.includes(id) ? "Live" : "Not live: refreshing every 10 s"}
          </span>
          <span className="sep" />
          <span className="pills">{pills}</span>
          <Tooltip title="Today's orders and fills straight from the broker, including ones not placed in this app. The broker gives only the current day.">
            <InfoOutlinedIcon fontSize="small" className="info" />
          </Tooltip>
        </div>
      } />
  );
}
