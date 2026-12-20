import { startTransition, useEffect, useRef, useState } from "react";

export type Account = {
  id: number; name: string; broker: string; client_id: string; multiplier: number; enabled: boolean;
  static_ip: string; family_group: string; logged_in: boolean; login_url: string | null; can_trade: boolean; fake_funds: number;
  has_api_key: boolean; has_api_secret: boolean; has_pin: boolean; has_totp_secret: boolean; has_proxy_url: boolean; margin_free: number | null;
};
export type Secrets = { proxy_url: string; api_key: string; api_secret: string; pin: string; totp_secret: string };
export type Instrument = {
  id: string; display: string; exchange: string; kind: string; tradable: boolean; tick_size: number;
  max_lots_per_order: number | null;
};
export type Order = {
  id: number; batch: string; account_id: number; account: string; tag: string; broker_order_id: string; exchange: string;
  symbol: string; token: string; side: string; product: string; order_type: string; quantity: number; price: number;
  trigger_price: number; status: string; filled: number; avg_price: number; message: string; latency_ms: number;
  created: string; instrument_id: string; display: string; qty_per_lot: number; role: string; parent_tag: string; sl_rule: string; outside: number;
};
export type BookRow = {
  time: string; symbol: string; exchange: string; product: string; side: string; order_type: string; quantity: number;
  filled: number; price: number; avg_price: number; status: string; order_id: string; trade_id: string; message: string;
};
export type Books = { orders: BookRow[] | null; orders_error: string | null; trades: BookRow[] | null; trades_error: string | null };
export type Alert = { batch: string; account: string; display: string; message: string; urgent: boolean };
export type Position = {
  exchange: string; symbol: string; product: string; quantity: number;
  avg_price: number | null; ltp: number | null; pnl: number | null; multiplier: number; lot_size: number | null; token?: string;
};
export type Holdings = { positions: Position[]; error: string; changed: string };

export type Streams = { orders: number[]; prices: boolean };
export type Snapshot = {
  live: boolean; margin_use: number; streams: Streams; accounts: Account[]; orders: Order[]; alerts: Alert[]; positions: Record<string, Holdings>;
};
type Rev = { orders: number; accounts: number; positions: number };

export const FINAL = ["COMPLETE", "REJECTED", "CANCELLED"];

export class Unauthorized extends Error {}

export async function api<T = unknown>(path: string, body?: unknown, method = body ? "POST" : "GET", signal?: AbortSignal): Promise<T> {
  const res = await fetch("/api" + path, {
    method, signal,
    headers: { Authorization: "Bearer " + (sessionStorage.getItem("token") ?? ""), "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({ error: "server returned HTTP " + res.status }));
  if (res.status === 401) throw new Unauthorized(data.error);
  if (!res.ok) throw new Error(data.error ?? "request failed");
  return data as T;
}

const empty: Snapshot = { live: false, margin_use: 95, streams: { orders: [], prices: false }, accounts: [], orders: [], alerts: [], positions: {} };

/** Puts changed and new orders into the list, newest first. */
function merge(old: Order[], changed: Order[]) {
  if (!changed.length) return old;
  const byId = new Map(changed.map((o) => [o.id, o]));
  const kept = old.map((o) => { const next = byId.get(o.id); byId.delete(o.id); return next ?? o; });
  return byId.size ? [...byId.values(), ...kept].sort((a, b) => b.id - a.id) : kept;
}

/** Long-polls the server, which answers as soon as something changes. */
export function useSnapshot(signedIn: boolean, onUnauthorized: (message: string) => void, positions: boolean) {
  const [data, setData] = useState<Snapshot>(empty);
  const [online, setOnline] = useState(false);
  const [ready, setReady] = useState(false);
  const wanted = useRef(positions);
  const asking = useRef<AbortController | null>(null);
  // Opening the Positions screen drops the waiting request, so that the figures come at once.
  useEffect(() => { wanted.current = positions; if (positions) asking.current?.abort(); }, [positions]);

  useEffect(() => {
    if (!signedIn) return;
    const stop = new AbortController();
    const pause = (ms: number) => new Promise((done) => setTimeout(done, ms));
    let rev: Rev | null = null;
    let connected = false;
    (async () => {
      while (!stop.signal.aborted) {
        const one = (asking.current = new AbortController());
        try {
          // The first request after a lost connection returns at once, so the screen knows it is back.
          const seen: Rev | null = connected ? rev : null;
          const query: string = seen ? `?orders=${seen.orders}&accounts=${seen.accounts}&positions=${seen.positions}&skip_positions=${wanted.current ? 0 : 1}` : "";
          const { rev: next, orders_partial, ...changed } = await api<Partial<Snapshot> & { rev: Rev; orders_partial?: boolean }>(
            "/snapshot" + query, undefined, "GET", one.signal);
          rev = next;
          connected = true;
          // Low priority, so that typing and clicks are never held up by an update.
          startTransition(() => setData((old) => ({ ...old, ...changed,
            ...(orders_partial && changed.orders && { orders: merge(old.orders, changed.orders) }) })));
          setOnline(true);
          setReady(true);
          await pause(40); // lets a burst of fills arrive as one update
        } catch (e) {
          if (stop.signal.aborted) return;
          if (one.signal.aborted) continue; // dropped on purpose
          if (e instanceof Unauthorized) return onUnauthorized(e.message);
          connected = false;
          setOnline(false);
          await pause(2000);
        }
      }
    })();
    return () => { stop.abort(); asking.current?.abort(); };
  }, [signedIn, onUnauthorized]);

  return { data, online, ready };
}
