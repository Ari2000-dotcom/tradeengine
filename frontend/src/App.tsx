import { memo, useCallback, useMemo, useState, type ReactNode } from "react";
import { Alert, Button, FormControlLabel, IconButton, Switch, Paper, TextField, Tooltip } from "@mui/material";
import LogoutIcon from "@mui/icons-material/Logout";
import PaletteOutlinedIcon from "@mui/icons-material/PaletteOutlined";
import KeyIcon from "@mui/icons-material/VpnKeyOutlined";
import { api, FINAL, useSnapshot, type Alert as Warning } from "./api";
import Books from "./Books";
import Clients from "./Clients";
import Orders from "./Orders";
import Positions from "./Positions";
import Sheet, { type Column } from "./Sheet";
import Terminal from "./Terminal";
import { ThemeSwitch } from "./ThemeMode";
import Appearance from "./AppearancePanel";
import Trade, { type Run } from "./Trade";

const alertColumns: Column<Warning & { n: number }>[] = [
  { key: "account", title: "Client", width: 160, value: (a) => a.account },
  { key: "display", title: "Instrument", width: 220, value: (a) => a.display },
  { key: "message", title: "What needs doing", width: 560, value: (a) => a.message, tone: () => "bad" },
  { key: "batch", title: "Batch", width: 100, value: (a) => a.batch.slice(0, 8) },
];
const alertId = (a: { n: number }) => a.n;

type Tab = "trade" | "orders" | "positions" | "books" | "clients" | "alerts";

/** Keeps a tab's contents alive but skips redrawing them while it stays out of sight. */
const Panel = memo(
  ({ label, hidden, children }: { label: string; hidden: boolean; children: ReactNode }) => (
    <section className="page" role="tabpanel" aria-label={label} hidden={hidden}>{children}</section>
  ),
  (before, after) => before.hidden && after.hidden,
);

export default function App() {
  const [signedIn, setSignedIn] = useState(!!sessionStorage.getItem("token"));
  const [password, setPassword] = useState("");
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [tab, setTab] = useState<Tab>("trade");
  const [off, setOff] = useState<Set<number>>(() => new Set(JSON.parse(sessionStorage.getItem("off") ?? "[]")));

  const showOrders = useCallback(() => setTab("orders"), []);
  const [looks, setLooks] = useState(false);
  const signOut = useCallback((why = "") => { sessionStorage.removeItem("token"); setSignedIn(false); setMessage(why); }, []);
  const { data, online, ready } = useSnapshot(signedIn, signOut, tab === "positions");
  const { live, margin_use, accounts, orders, alerts, positions, streams } = data;

  const run: Run = useCallback(async (work) => {
    setBusy(true); setMessage("");
    try {
      const reply = (await work()) as { errors?: string[] } | undefined;
      if (reply?.errors?.length) setMessage(reply.errors.join(" · "));
    } catch (e) {
      setMessage((e as Error).message);
    }
    setBusy(false);
  }, []);
  const exclude = (s: Set<number>) => { setOff(s); sessionStorage.setItem("off", JSON.stringify([...s])); };
  const selected = useMemo(() => accounts.filter((a) => a.enabled && !off.has(a.id)).map((a) => a.id), [accounts, off]);
  const margins = useMemo(() => Object.fromEntries(accounts.filter((a) => a.margin_free != null).map((a) => [a.id, a.margin_free!])), [accounts]);
  const alertRows = useMemo(() => alerts.map((a, n) => ({ ...a, n })), [alerts]);
  const open = orders.filter((o) => !FINAL.includes(o.status)).length;

  const showPassword = () => window.prompt("App password (select it to copy)", sessionStorage.getItem("token") ?? "");
  const brand = <div className="brand"><h1>Trade Executor</h1></div>;

  if (!signedIn)
    return (
      <div className="signin">
        <ThemeSwitch />
        <Paper variant="outlined" component="form" onSubmit={(e: React.FormEvent) => {
          e.preventDefault();
          sessionStorage.setItem("token", password);
          setPassword(""); setMessage(""); setSignedIn(true);
        }}>
          {brand}
          <p>Enter your app password to continue.</p>
          <TextField type="password" label="App password" autoFocus required value={password} onChange={(e) => setPassword(e.target.value)} />
          <Button type="submit" variant="contained">Sign in</Button>
          {message && <Alert severity="error">{message}</Alert>}
        </Paper>
      </div>
    );

  const tabs: { id: Tab; label: string; count?: number; bad?: boolean }[] = [
    { id: "trade", label: "Trade" },
    { id: "orders", label: "Order book", count: orders.length },
    { id: "positions", label: "Positions" },
    { id: "books", label: "Broker books" },
    { id: "clients", label: "Clients", count: accounts.length },
    { id: "alerts", label: "Alerts", count: alerts.length, bad: alerts.length > 0 },
  ];
  const panel = (id: Tab, content: ReactNode) => <Panel label={id} hidden={tab !== id}>{content}</Panel>;

  return (
    <div className={"app" + (live ? " live" : "")}>
      {/* Browser-style tabs: the open one joins the toolbar below it. */}
      <div className="tabstrip">
        {brand}
        <nav role="tablist" aria-label="Trading workspace">
          {tabs.map((t) => (
            <button key={t.id} type="button" role="tab" aria-selected={tab === t.id} className={(tab === t.id ? "on" : "") + (t.bad ? " bad" : "")} onClick={(e) => { setTab(t.id); e.currentTarget.scrollIntoView({ block: "nearest", inline: "nearest" }); }}>
              <span>{t.label}</span>{!!t.count && <span className="count">{t.count}</span>}
            </button>
          ))}
        </nav>
        <div className="strip-end">
          <span className={"link" + (online ? "" : " down")} role="status">{online ? "Connected" : ready ? "Connection lost" : "Connecting…"}</span>
          <Tooltip title="Appearance: colours, font and sizes"><IconButton size="small" aria-label="Appearance" onClick={() => setLooks(true)}><PaletteOutlinedIcon fontSize="small" /></IconButton></Tooltip>
          <ThemeSwitch />
          <Tooltip title="Show the app password"><IconButton size="small" aria-label="Show the app password" onClick={showPassword}><KeyIcon fontSize="small" /></IconButton></Tooltip>
          <Tooltip title="Sign out"><IconButton size="small" aria-label="Sign out" onClick={() => signOut()}><LogoutIcon fontSize="small" /></IconButton></Tooltip>
        </div>
      </div>

      <div className="work">
        <header className="top">
          <span className="note">{open} open {open === 1 ? "order" : "orders"}</span>
          <span className="space" />
          <Button color="inherit" variant="outlined" onClick={() => setTab("clients")}>{selected.length} of {accounts.length} clients</Button>
          <label className="margin" title="Send stops an order that would use more than this share of the free margin. The rest is spare against price moves.">Use of margin
            <select value={margin_use} disabled={!online} onChange={(e) => void run(() => api("/margin-use", { percent: Number(e.target.value) }))}>
              {[...new Set([100, 98, 95, 90, 80, 70, margin_use])].sort((a, b) => b - a).map((n) => <option key={n} value={n}>{n}%</option>)}
            </select>
          </label>
          <FormControlLabel className={live ? "tone-bad" : undefined} label={live ? "Live trading on" : "Live trading off"}
            title={live ? "Real orders are being sent. Switch off to stop new orders; stop-losses keep working." : "No new orders go to real accounts."}
            control={<Switch size="small" color="error" checked={live} disabled={busy || !online} onChange={(_, on) => {
              const question = on ? "Switch live trading ON? Orders you send will go to real accounts, with real money."
                : "Switch live trading off? No new orders will be sent. Stop-losses and targets already needed keep working.";
              if (window.confirm(question)) void run(() => api("/live", { on }));
            }} />} />
          <Button variant="outlined" color="error" disabled={cancelling || !online} onClick={async () => { setCancelling(true); await run(() => api("/cancel", {})); setCancelling(false); }}
            title="Cancels every open order. Stop-losses and targets are kept.">{cancelling ? "Cancelling..." : "Cancel all open"}</Button>
        </header>

        {message && <Alert severity="error" variant="outlined" onClose={() => setMessage("")} className="banner">{message}</Alert>}
        {alerts.length > 0 && tab !== "alerts" && (
          <Alert severity={alerts.some((a) => a.urgent) ? "error" : "warning"} variant={alerts.some((a) => a.urgent) ? "filled" : "outlined"} className="banner" action={<Button color="inherit" onClick={() => setTab("alerts")}>Open</Button>}>
            {alerts.length} need attention. First: {alerts[0].account}, {alerts[0].display}: {alerts[0].message}
          </Alert>
        )}

        <main>
          {panel("trade", <Trade visible={tab === "trade"} margins={margins} accountIds={selected} busy={busy} run={run} />)}
          {panel("orders", <Orders orders={orders} busy={busy} run={run} onError={setMessage} />)}
          {panel("positions", <Positions visible={tab === "positions"} accounts={accounts} holdings={positions} streams={streams} onError={setMessage} />)}
          {panel("books", <Books visible={tab === "books"} accounts={accounts} streams={streams} onError={setMessage} />)}
          {panel("clients", <Clients accounts={accounts} off={off} setOff={exclude} busy={busy} run={run} onError={setMessage} />)}
          {panel("alerts", <Sheet name="alerts" columns={alertColumns} rows={alertRows} rowId={alertId} empty="Nothing needs attention." toolbar={<strong>Alerts</strong>} />)}
        </main>
        <Terminal orders={orders} onOpen={showOrders} />
        <Appearance open={looks} onClose={() => setLooks(false)} />
      </div>
    </div>
  );
}
