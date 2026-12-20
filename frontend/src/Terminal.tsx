/** The panel along the bottom, like an editor's integrated terminal: every order as one row of a small table, newest last. Read only. */
import { memo, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { Order } from "./api";
import { istTime } from "./Orders";

const LINES = 200;
const tone = (status: string) =>
  status === "COMPLETE" ? "tone-good" : status === "REJECTED" || status === "UNKNOWN" ? "tone-bad" : status === "CANCELLED" ? "tone-muted" : "tone-warn";
const stored = (key: string, fallback: number) => Number(localStorage.getItem(key) ?? fallback);

function Terminal({ orders, onOpen }: { orders: Order[]; onOpen: () => void }) {
  const [open, setOpen] = useState(() => stored("terminal.open", window.innerHeight > 640 && window.innerWidth > 900 ? 1 : 0) === 1);
  const [height, setHeight] = useState(() => stored("terminal.height", 160));
  const body = useRef<HTMLDivElement>(null);
  const follow = useRef(true); // stays at the newest line until the reader scrolls up

  useEffect(() => { localStorage.setItem("terminal.open", open ? "1" : "0"); localStorage.setItem("terminal.height", String(height)); }, [open, height]);
  useLayoutEffect(() => { if (follow.current && body.current) body.current.scrollTop = body.current.scrollHeight; });
  // Ctrl+` shows or hides it, as in VS Code.
  useEffect(() => {
    const press = (e: KeyboardEvent) => { if (e.ctrlKey && e.code === "Backquote") { e.preventDefault(); setOpen((o) => !o); } };
    window.addEventListener("keydown", press);
    return () => window.removeEventListener("keydown", press);
  }, []);

  const resize = (e: React.PointerEvent) => {
    e.preventDefault();
    const from = e.clientY, start = height;
    const move = (m: PointerEvent) => setHeight(Math.round(Math.max(90, Math.min(window.innerHeight * 0.6, start + from - m.clientY))));
    const up = () => { window.removeEventListener("pointermove", move); window.removeEventListener("pointerup", up); };
    window.addEventListener("pointermove", move);
    window.addEventListener("pointerup", up);
  };

  const lines = [...orders].sort((a, b) => a.id - b.id).slice(-LINES);

  return (
    <section className="terminal" aria-label="Order terminal">
      {open && <div className="term-grip" onPointerDown={resize} />}
      <div className="term-bar">
        <button type="button" className="term-tab" aria-expanded={open} title="Show or hide (Ctrl+`)" onClick={() => setOpen(!open)}>Terminal</button>
        <span>{orders.length} {orders.length === 1 ? "order" : "orders"}</span>
        <span className="space" />
        <button type="button" onClick={onOpen}>Full order book</button>
        <button type="button" onClick={() => setOpen(!open)}>{open ? "Hide" : "Show"}</button>
      </div>
      {open && (
        <div className="term-body" ref={body} style={{ height: lines.length ? height : "auto" }} role="log" onScroll={(e) => {
          const el = e.currentTarget;
          follow.current = el.scrollHeight - el.scrollTop - el.clientHeight < 20;
        }}>
          <table>
            <thead><tr><th>Time</th><th>Client</th><th>Side</th><th className="num">Qty</th><th>Instrument</th><th className="num">Price</th>
              <th>Status</th><th className="num">Filled</th><th className="num">Avg price</th><th>Message</th></tr></thead>
            <tbody>
              {lines.map((o) => (
                <tr key={o.id}>
                  <td className="tone-muted">{istTime(o.created)}</td>
                  <td>{o.account}</td>
                  <td className={o.side === "BUY" ? "tone-buy" : "tone-sell"}><span className="word">{o.side}</span></td>
                  <td className="num">{o.quantity}</td>
                  <td>{o.display || o.symbol}</td>
                  <td className="num">{o.price ? o.price.toFixed(2) : "MKT"}</td>
                  <td className={tone(o.status)}><span className="word">{o.status}</span></td>
                  <td className="num">{o.filled || ""}</td>
                  <td className="num">{o.filled ? o.avg_price.toFixed(2) : ""}</td>
                  <td className="term-message" title={o.message}>{o.message}</td>
                </tr>
              ))}
              {!lines.length && <tr><td colSpan={10} className="tone-muted">No orders yet.</td></tr>}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

export default memo(Terminal);
