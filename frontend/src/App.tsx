import { useCallback, useMemo, useState, type ReactNode } from "react";
import { Alert, Button, Chip, IconButton, Paper, TextField, Tooltip } from "@mui/material";
import BlockIcon from "@mui/icons-material/Block";
import LogoutIcon from "@mui/icons-material/Logout";
import MenuBookOutlinedIcon from "@mui/icons-material/MenuBookOutlined";
import NotificationsNoneIcon from "@mui/icons-material/NotificationsNone";
import PeopleAltOutlinedIcon from "@mui/icons-material/PeopleAltOutlined";
import ReceiptLongOutlinedIcon from "@mui/icons-material/ReceiptLongOutlined";
import SwapVertIcon from "@mui/icons-material/SwapVert";
import TableChartOutlinedIcon from "@mui/icons-material/TableChartOutlined";
import WalletOutlinedIcon from "@mui/icons-material/AccountBalanceWalletOutlined";
import { api, FINAL, useSnapshot, type Alert as Warning } from "./api";
import Books from "./Books";
import Clients from "./Clients";
import Orders from "./Orders";
import Positions from "./Positions";
import Sheet, { type Column } from "./Sheet";
import { ThemeSwitch } from "./ThemeMode";
import Trade, { type Run } from "./Trade";

const alertColumns: Column<Warning & { n: number }>[] = [
  { key: "account", title: "Client", width: 160, value: (a) => a.account },
  { key: "display", title: "Instrument", width: 220, value: (a) => a.display },
  { key: "message", title: "What needs doing", width: 560, value: (a) => a.message, tone: () => "bad" },
  { key: "batch", title: "Batch", width: 100, value: (a) => a.batch.slice(0, 8) },
];
const alertId = (a: { n: number }) => a.n;

type Tab = "trade" | "orders" | "positions" | "books" | "clients" | "alerts";

export default function App() {
  const [signedIn, setSignedIn] = useState(!!sessionStorage.getItem("token"));
  const [password, setPassword] = useState("");
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [tab, setTab] = useState<Tab>("trade");
  const [off, setOff] = useState<Set<number>>(() => new Set(JSON.parse(sessionStorage.getItem("off") ?? "[]")));

  const signOut = useCallback((why = "") => { sessionStorage.removeItem("token"); setSignedIn(false); setMessage(why); }, []);
  const { data, online, ready } = useSnapshot(signedIn, signOut);
  const { live, accounts, orders, alerts, positions, streams } = data;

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
  const alertRows = useMemo(() => alerts.map((a, n) => ({ ...a, n })), [alerts]);
  const open = orders.filter((o) => !FINAL.includes(o.status)).length;

  if (!signedIn)
    return (
      <div className="signin">
        <ThemeSwitch />
        <Paper variant="outlined" component="form" onSubmit={(e: React.FormEvent) => {
          e.preventDefault();
          sessionStorage.setItem("token", password);
          setPassword(""); setMessage(""); setSignedIn(true);
        }}>
          <h1><TableChartOutlinedIcon color="primary" />Trade Executor</h1>
          <TextField type="password" label="App password" autoFocus required value={password} onChange={(e) => setPassword(e.target.value)} />
          <Button type="submit" variant="contained">Sign in</Button>
          {message && <Alert severity="error">{message}</Alert>}
        </Paper>
      </div>
    );

  const tabs: { id: Tab; label: string; icon: ReactNode; count?: number; bad?: boolean }[] = [
    { id: "trade", label: "Trade", icon: <SwapVertIcon /> },
    { id: "orders", label: "Order book", icon: <ReceiptLongOutlinedIcon />, count: orders.length },
    { id: "positions", label: "Positions", icon: <WalletOutlinedIcon /> },
    { id: "books", label: "Broker books", icon: <MenuBookOutlinedIcon /> },
    { id: "clients", label: "Clients", icon: <PeopleAltOutlinedIcon />, count: accounts.length },
    { id: "alerts", label: "Alerts", icon: <NotificationsNoneIcon />, count: alerts.length, bad: alerts.length > 0 },
  ];
  const panel = (id: Tab, content: ReactNode) => <section className="page" role="tabpanel" aria-label={id} hidden={tab !== id}>{content}</section>;

  return (
    <div className="app">
      <header>
        <TableChartOutlinedIcon color="primary" />
        <h1>Trade Executor</h1>
        <Chip size="small" variant={live ? "filled" : "outlined"} color={live ? "error" : "default"} label={live ? "LIVE TRADING" : "Viewing only: real-account orders are off"}
          title={live ? undefined : "Real clients can log in and you can see their positions and books. Only fake clients can place orders. To allow real orders, set LIVE_TRADING=true in .env and restart."} />
        <span className={"link" + (online ? "" : " down")} role="status">{online ? "Connected" : ready ? "Connection lost. Retrying…" : "Connecting…"}</span>
        <span className="space" />
        <span className="note">{open} open orders</span>
        <Button variant="contained" color="error" startIcon={<BlockIcon />} disabled={busy || !online} onClick={() => run(() => api("/cancel", {}))}
          title="Cancels every open order. Stop-losses are kept.">Cancel all open</Button>
        <ThemeSwitch />
        <Tooltip title="Sign out"><IconButton size="small" aria-label="Sign out" onClick={() => signOut()}><LogoutIcon fontSize="small" /></IconButton></Tooltip>
      </header>

      {message && <Alert severity="error" variant="outlined" onClose={() => setMessage("")} className="banner">{message}</Alert>}
      {alerts.length > 0 && tab !== "alerts" && (
        <Alert severity="warning" variant="outlined" className="banner" action={<Button color="inherit" onClick={() => setTab("alerts")}>Open</Button>}>
          {alerts.length} need attention. First: {alerts[0].account}, {alerts[0].display}: {alerts[0].message}
        </Alert>
      )}

      <main>
        {panel("trade", <Trade accountIds={selected} totalAccounts={accounts.length} busy={busy} run={run} onChooseClients={() => setTab("clients")} />)}
        {panel("orders", <Orders orders={orders} busy={busy} run={run} onError={setMessage} />)}
        {panel("positions", <Positions visible={tab === "positions"} accounts={accounts} holdings={positions} streams={streams} onError={setMessage} />)}
        {panel("books", <Books visible={tab === "books"} accounts={accounts} streams={streams} onError={setMessage} />)}
        {panel("clients", <Clients accounts={accounts} off={off} setOff={exclude} busy={busy} run={run} onError={setMessage} />)}
        {panel("alerts", <Sheet name="alerts" columns={alertColumns} rows={alertRows} rowId={alertId} empty="Nothing needs attention." toolbar={<strong>Alerts</strong>} />)}
      </main>

      <nav role="tablist">
        {tabs.map((t) => (
          <button key={t.id} role="tab" aria-selected={tab === t.id} className={(tab === t.id ? "on" : "") + (t.bad ? " bad" : "")} onClick={() => setTab(t.id)}>
            {t.icon}{t.label}{t.count !== undefined && <span className="count">{t.count}</span>}
          </button>
        ))}
      </nav>

      {/* Shown in dark mode, as VS Code's status bar; it turns red when trading is live. */}
      <footer className={"statusbar" + (live ? " live" : "")}>
        <span role="status">{online ? "Connected" : ready ? "Connection lost. Retrying…" : "Connecting…"}</span>
        <span>{live ? "LIVE TRADING" : "Viewing only"}</span>
        <span>{open} open orders</span>
        <button type="button" onClick={() => setTab("alerts")}><NotificationsNoneIcon />{alerts.length} alerts</button>
        <span className="space" />
        <span>{selected.length} of {accounts.length} clients selected</span>
      </footer>
    </div>
  );
}
