import { useState } from "react";
import { Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, IconButton, TextField, Tooltip } from "@mui/material";
import CloudDoneOutlinedIcon from "@mui/icons-material/CloudDoneOutlined";
import CloudSyncOutlinedIcon from "@mui/icons-material/CloudSyncOutlined";
import DeleteOutlineIcon from "@mui/icons-material/DeleteOutlined";
import ErrorOutlineIcon from "@mui/icons-material/ErrorOutlineOutlined";
import LoginIcon from "@mui/icons-material/Login";
import PersonAddAltIcon from "@mui/icons-material/PersonAddAlt";
import VisibilityIcon from "@mui/icons-material/VisibilityOutlined";
import VisibilityOffIcon from "@mui/icons-material/VisibilityOffOutlined";
import { api, type Account, type Secrets } from "./api";
import Sheet, { type Column } from "./Sheet";
import type { Run } from "./Trade";

const MASK = "••••••••";
const accountId = (a: Account) => a.id;

type Props = {
  accounts: Account[]; off: Set<number>; setOff: (s: Set<number>) => void; busy: boolean; run: Run; onError: (m: string) => void;
};
type SaveState = { pending: number; error: boolean };

export default function Clients({ accounts, off, setOff, busy, run, onError }: Props) {
  const [revealed, setRevealed] = useState<Record<number, Secrets>>({});
  const [active, setActive] = useState<Account | null>(null);
  const [asking, setAsking] = useState<Account | null>(null);
  const [code, setCode] = useState("");
  const [state, setState] = useState<SaveState>({ pending: 0, error: false });

  const put = async (a: Account, change: Record<string, unknown>) => {
    setState((s) => ({ pending: s.pending + 1, error: false }));
    try {
      await api(`/accounts/${a.id}`, change, "PATCH");
      setState((s) => ({ ...s, pending: s.pending - 1 }));
    } catch (e) {
      setState((s) => ({ pending: s.pending - 1, error: true }));
      throw e;
    }
  };
  const number = (v: string) => {
    const n = Number(v);
    if (v.trim() === "" || !Number.isFinite(n)) throw new Error(`"${v}" is not a number`);
    return n;
  };

  const reveal = async (a: Account) => {
    if (revealed[a.id]) return setRevealed(({ [a.id]: _, ...rest }) => rest);
    try {
      const secrets = await api<Secrets>(`/accounts/${a.id}/secrets`);
      setRevealed((r) => ({ ...r, [a.id]: secrets }));
    } catch (e) {
      onError((e as Error).message);
    }
  };
  const login = (a: Account) => {
    // Fake accounts need no code, and Angel One accounts with a saved TOTP secret get their code made by the server.
    if (a.broker === "fake" || (a.broker === "angel" && a.has_totp_secret)) return run(() => api(`/accounts/${a.id}/login`, { code: "" }));
    if (a.login_url) window.open(a.login_url, "_blank", "noreferrer");
    setCode("");
    setAsking(a);
  };
  const toggle = (id: number) => { const s = new Set(off); if (!s.delete(id)) s.add(id); setOff(s); };

  const text = (key: "name" | "client_id" | "static_ip" | "family_group", title: string, width: number): Column<Account> =>
    ({ key, title, width, value: (a) => a[key], edit: { save: (a, v) => put(a, { [key]: v }) } });
  const secret = (key: keyof Secrets, title: string, width: number): Column<Account> => {
    const has = (a: Account) => a[`has_${key}`];
    const shown = (a: Account) => revealed[a.id]?.[key] ?? (has(a) ? MASK : "");
    return {
      key, title, width, value: shown,
      edit: {
        hidden: (a) => has(a) && !revealed[a.id],
        save: async (a, v) => {
          if (v === MASK) return; // a copied mask pasted back must not replace the real value
          await put(a, { [key]: v });
          setRevealed((r) => (r[a.id] ? { ...r, [a.id]: { ...r[a.id], [key]: v } } : r));
        },
      },
    };
  };

  const columns: Column<Account>[] = [
    text("name", "Client name", 160),
    { key: "use", title: "Use", width: 60, value: (a) => a.enabled && !off.has(a.id),
      render: (a) => <Checkbox size="small" sx={{ p: 0 }} checked={a.enabled && !off.has(a.id)} disabled={!a.enabled} onChange={() => toggle(a.id)} slotProps={{ input: { "aria-label": `use ${a.name}` } }} /> },
    { key: "enabled", title: "Enabled", width: 86, value: (a) => a.enabled, tone: (a) => (a.enabled ? undefined : "muted"),
      edit: { options: ["Yes", "No"], save: (a, v) => {
        if (!/^(yes|no)$/i.test(v)) return Promise.reject(new Error("use Yes or No"));
        return put(a, { enabled: v.toLowerCase() === "yes" });
      } } },
    { key: "broker", title: "Broker", width: 90, value: (a) => a.broker, edit: { options: ["fake", "zerodha", "angel"], save: (a, v) => put(a, { broker: v.toLowerCase() }) } },
    text("client_id", "Client ID", 130),
    { key: "multiplier", title: "Multiplier", width: 96, number: true, value: (a) => a.multiplier, edit: { save: (a, v) => put(a, { multiplier: number(v) }) } },
    { key: "session", title: "Session", width: 150, value: (a) => (a.logged_in ? (a.can_trade ? "Logged in" : "Logged in, no trading") : "Logged out"), tone: (a) => (a.logged_in ? "good" : "muted"),
      render: (a) => a.logged_in ? <span>{a.can_trade ? "Logged in" : "Logged in, no trading"}</span>
        : <Button variant="text" startIcon={<LoginIcon />} disabled={busy} onClick={() => login(a)} sx={{ py: 0, minHeight: 0 }}>Log in</Button> },
    { key: "margin", title: "Margin free", width: 120, number: true, value: (a) => a.margin_free,
      text: (a) => (a.margin_free == null ? "" : a.margin_free.toLocaleString("en-IN", { maximumFractionDigits: 0 })) },
    { key: "show", title: "Show", width: 78, value: (a) => (revealed[a.id] ? "Shown" : "Hidden"),
      render: (a) => (
        <IconButton size="small" sx={{ p: 0 }} aria-label={`${revealed[a.id] ? "Hide" : "Show"} credentials of ${a.name}`} onClick={() => reveal(a)}>
          {revealed[a.id] ? <VisibilityOffIcon fontSize="small" /> : <VisibilityIcon fontSize="small" />}
        </IconButton>
      ) },
    secret("api_key", "API key", 170),
    secret("api_secret", "API secret (Zerodha)", 170),
    secret("pin", "PIN (Angel One)", 130),
    secret("totp_secret", "TOTP secret (Angel One)", 190),
    secret("proxy_url", "Proxy URL (not needed for this server's IP)", 300),
    text("static_ip", "Static IP", 130),
    text("family_group", "Family group", 130),
    { key: "fake_funds", title: "Fake funds", width: 110, number: true, value: (a) => a.fake_funds, edit: { save: (a, v) => put(a, { fake_funds: number(v) }) } },
  ];

  const add = () => run(() => api("/accounts", {
    name: "New client", broker: "fake", client_id: "NEW-" + Date.now().toString(36).toUpperCase(), multiplier: 1,
    enabled: false, creds: { fake_funds: 100000 },
  }));
  const remove = () => {
    if (!active || !window.confirm(`Delete ${active.name} (${active.client_id}) and its saved credentials? This cannot be undone.`)) return;
    void run(async () => { await api(`/accounts/${active.id}`, undefined, "DELETE"); setActive(null); });
  };
  const logInAuto = () => run(async () => {
    const auto = (x: Account) => x.broker === "fake" || (x.broker === "angel" && x.has_totp_secret);
    for (const a of accounts.filter((x) => auto(x) && x.enabled && !x.logged_in)) await api(`/accounts/${a.id}/login`, { code: "" });
  });

  const toolbar = (
    <>
      <Button variant="contained" startIcon={<PersonAddAltIcon />} disabled={busy} onClick={add}>Add client</Button>
      <Button variant="outlined" color="inherit" startIcon={<LoginIcon />} disabled={busy} onClick={logInAuto}>Log in all automatic</Button>
      <Button variant="outlined" color="inherit" onClick={() => setOff(off.size ? new Set() : new Set(accounts.map((a) => a.id)))}>
        {off.size ? "Select all" : "Select none"}
      </Button>
      <Tooltip title="Delete the client of the selected cell"><span>
        <Button variant="outlined" color="error" startIcon={<DeleteOutlineIcon />} disabled={busy || !active} onClick={remove}>Delete</Button>
      </span></Tooltip>
      <span className={"autosave" + (state.error ? " tone-bad" : "")} role="status" title="Double-click or just type to edit. Saved as you leave the cell.">
        {state.pending ? <><CloudSyncOutlinedIcon fontSize="small" />Saving…</>
          : state.error ? <><ErrorOutlineIcon fontSize="small" />Not saved</>
          : <><CloudDoneOutlinedIcon fontSize="small" />Saved</>}
      </span>
    </>
  );

  return (
    <>
      <Sheet name="clients" columns={columns} rows={accounts} rowId={accountId} empty="No clients yet. Press Add client." toolbar={toolbar}
        onActiveRow={setActive} onError={onError} />
      <Dialog open={!!asking} onClose={() => setAsking(null)} maxWidth="xs" fullWidth>
        <form onSubmit={(e) => {
          e.preventDefault();
          const a = asking!;
          setAsking(null);
          void run(() => api(`/accounts/${a.id}/login`, { code }));
        }}>
          <DialogTitle>Log in {asking?.name}</DialogTitle>
          <DialogContent>
            <TextField autoFocus fullWidth required margin="dense" autoComplete="off" value={code} onChange={(e) => setCode(e.target.value)}
              label={asking?.broker === "zerodha" ? "request_token from the redirect URL" : "Current TOTP"} />
          </DialogContent>
          <DialogActions>
            <Button color="inherit" onClick={() => setAsking(null)}>Cancel</Button>
            <Button type="submit" variant="contained">Log in</Button>
          </DialogActions>
        </form>
      </Dialog>
    </>
  );
}
