/** A spreadsheet-style grid: column filters, multi-sort, cell selection, copy / paste, in-cell editing, CSV export. */
import { memo, useEffect, useMemo, useRef, useState, type ClipboardEvent, type KeyboardEvent, type ReactNode } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { Box, Button, Checkbox, Divider, IconButton, InputAdornment, Menu, MenuItem, Popover, TextField, Tooltip } from "@mui/material";
import ArrowDownwardIcon from "@mui/icons-material/ArrowDownward";
import ArrowUpwardIcon from "@mui/icons-material/ArrowUpward";
import ArrowDropDownIcon from "@mui/icons-material/ArrowDropDown";
import FilterAltIcon from "@mui/icons-material/FilterAlt";
import FilterAltOffIcon from "@mui/icons-material/FilterAltOff";
import SearchIcon from "@mui/icons-material/Search";
import ViewColumnIcon from "@mui/icons-material/ViewColumn";
import FileDownloadIcon from "@mui/icons-material/FileDownload";
import InboxOutlinedIcon from "@mui/icons-material/InboxOutlined";
import { useAppearance } from "./ThemeMode";

export type Value = string | number | boolean | null;

export type Column<R> = {
  key: string;
  title: string;
  width: number;
  number?: boolean;
  value: (row: R) => Value;
  /** Text shown, copied and filtered on. Defaults to the value. */
  text?: (row: R) => string;
  tone?: (row: R) => "good" | "bad" | "warn" | "buy" | "sell" | "muted" | undefined;
  render?: (row: R) => ReactNode;
  edit?: {
    save: (row: R, value: string) => Promise<void>;
    options?: string[];
    /** Starting text of the editor, when it differs from what is shown. */
    start?: (row: R) => string;
    /** A saved secret that is not on screen: leaving the editor empty keeps it. */
    hidden?: (row: R) => boolean;
  };
};

type Filter = { excluded?: string[]; contains?: string; op?: ">" | "<" | "between" | "="; a?: string; b?: string };
type Sort = { key: string; down: boolean };
type Cell = { id: string; col: string };

type Props<R> = {
  name: string;
  columns: Column<R>[];
  rows: R[];
  rowId: (row: R) => string | number;
  empty: string;
  toolbar?: ReactNode;
  /** A band of totals above the grid, over the rows that pass the filters. */
  summary?: (shown: R[]) => ReactNode;
  onActiveRow?: (row: R | null) => void;
  onError?: (message: string) => void;
};

const GUTTER = 40;

const textOf = <R,>(c: Column<R>, row: R) => {
  if (c.text) return c.text(row);
  const v = c.value(row);
  return v === null ? "" : typeof v === "boolean" ? (v ? "Yes" : "No") : String(v);
};

/** Excel column letters: A..Z, AA.. */
const letter = (n: number): string => (n < 26 ? "" : letter(Math.floor(n / 26) - 1)) + String.fromCharCode(65 + (n % 26));

// One collator for every comparison: making one per call is many times slower.
const collator = new Intl.Collator(undefined, { numeric: true });
const compare = (a: Value, b: Value) => {
  if (a === b) return 0;
  if (a === null || a === "") return 1; // blanks last
  if (b === null || b === "") return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return collator.compare(String(a), String(b));
};

function passes<R>(c: Column<R>, row: R, f: Filter) {
  const text = textOf(c, row);
  if (f.excluded?.includes(text)) return false;
  if (f.contains && !text.toLowerCase().includes(f.contains.toLowerCase())) return false;
  if (f.op && f.a !== undefined && f.a !== "") {
    const v = c.value(row);
    if (typeof v !== "number") return false;
    const a = Number(f.a), b = Number(f.b);
    if (f.op === ">") return v > a;
    if (f.op === "<") return v < a;
    if (f.op === "=") return v === a;
    if (f.b) return v >= Math.min(a, b) && v <= Math.max(a, b);
  }
  return true;
}

const active = (f?: Filter) => !!f && (!!f.excluded?.length || !!f.contains || (!!f.op && !!f.a));

/** Column widths and hidden columns are remembered per sheet. */
function useStored<T>(key: string, initial: T) {
  const [value, setValue] = useState<T>(() => {
    try { return JSON.parse(localStorage.getItem(key) ?? "") as T; } catch { return initial; }
  });
  useEffect(() => localStorage.setItem(key, JSON.stringify(value)), [key, value]);
  return [value, setValue] as const;
}

/** A leading =, +, - or @ would be run as a formula by Excel, so such text is quoted. */
const safe = (text: string, number?: boolean) => (!number && /^[=+\-@]/.test(text) ? "'" + text : text);
const tsv = (text: string) => text.replace(/[\t\r\n]+/g, " ");

function SheetImpl<R>({ name, columns, rows, rowId, empty, toolbar, summary, onActiveRow, onError }: Props<R>) {
  const [sort, setSort] = useState<Sort[]>([]);
  const [filters, setFilters] = useState<Record<string, Filter>>({});
  const [search, setSearch] = useState("");
  const [hidden, setHidden] = useStored<string[]>(`sheet.${name}.hidden`, []);
  const [widths, setWidths] = useStored<Record<string, number>>(`sheet.${name}.widths`, {});
  const [anchor, setAnchor] = useState<Cell | null>(null);
  const [focus, setFocus] = useState<Cell | null>(null);
  const [editing, setEditing] = useState<(Cell & { value: string }) | null>(null);
  const [saving, setSaving] = useState<Record<string, string>>({});
  const [filterAt, setFilterAt] = useState<{ el: HTMLElement; key: string } | null>(null);
  const [columnsAt, setColumnsAt] = useState<HTMLElement | null>(null);
  const scroller = useRef<HTMLDivElement>(null);
  const { row: ROW, size } = useAppearance().prefs;
  const scale = Math.max(1, size); // columns widen with larger text
  const dragging = useRef(false);

  const shown = columns.filter((c) => !hidden.includes(c.key));
  const width = (c: Column<R>) => Math.round((widths[c.key] ?? c.width) * scale);
  const total = GUTTER + shown.reduce((n, c) => n + width(c), 0);

  const view = useMemo(() => {
    const needle = search.trim().toLowerCase();
    const wanted = columns.filter((c) => active(filters[c.key]));
    const out = rows.filter((r) =>
      wanted.every((c) => passes(c, r, filters[c.key])) && (!needle || columns.some((c) => textOf(c, r).toLowerCase().includes(needle))));
    const by = sort.flatMap((s) => { const c = columns.find((x) => x.key === s.key); return c ? [{ c, sign: s.down ? -1 : 1 }] : []; });
    if (by.length) out.sort((a, b) => {
      for (const { c, sign } of by) {
        const d = compare(c.value(a), c.value(b));
        if (d) return d * sign;
      }
      return 0;
    });
    return out;
  }, [rows, columns, filters, search, sort]);

  const virtual = useVirtualizer({ count: view.length, getScrollElement: () => scroller.current, estimateSize: () => ROW, overscan: 14 });
  useEffect(() => virtual.measure(), [ROW]); // the user changed the row height
  const items = virtual.getVirtualItems();
  const before = items[0]?.start ?? 0;
  const after = virtual.getTotalSize() - (items[items.length - 1]?.end ?? 0);

  // Selection is remembered by row id, so live updates and sorting do not move it to another order.
  const index = useMemo(() => new Map(view.map((r, i) => [String(rowId(r)), i])), [view, rowId]);
  const at = (cell: Cell | null) => {
    if (!cell) return null;
    const r = index.get(cell.id), c = shown.findIndex((x) => x.key === cell.col);
    return r === undefined || c < 0 ? null : { r, c };
  };
  const f = at(focus), a = at(anchor) ?? f;
  const box = f && a ? { r1: Math.min(f.r, a.r), r2: Math.max(f.r, a.r), c1: Math.min(f.c, a.c), c2: Math.max(f.c, a.c) } : null;

  const activeRow = f ? view[f.r] : null;
  useEffect(() => onActiveRow?.(activeRow), [activeRow, onActiveRow]);

  const select = (r: number, c: number, extend = false) => {
    if (!view.length || !shown.length) return;
    r = Math.max(0, Math.min(view.length - 1, r));
    c = Math.max(0, Math.min(shown.length - 1, c));
    const cell = { id: String(rowId(view[r])), col: shown[c].key };
    setFocus(cell);
    if (!extend) setAnchor(cell);
    virtual.scrollToIndex(r);
    const el = scroller.current;
    if (el && c > 0) {
      const left = GUTTER + shown.slice(0, c).reduce((n, x) => n + width(x), 0);
      const frozen = GUTTER + width(shown[0]);
      if (left < el.scrollLeft + frozen) el.scrollLeft = left - frozen;
      else if (left + width(shown[c]) > el.scrollLeft + el.clientWidth) el.scrollLeft = left + width(shown[c]) - el.clientWidth;
    }
  };

  useEffect(() => {
    const up = () => { dragging.current = false; };
    window.addEventListener("mouseup", up);
    return () => window.removeEventListener("mouseup", up);
  }, []);

  // ---- editing ----
  const pendingKey = (id: string, col: string) => `${id}\u0000${col}`;
  const save = async (row: R, c: Column<R>, value: string) => {
    const key = pendingKey(String(rowId(row)), c.key);
    setSaving((s) => ({ ...s, [key]: value }));
    try {
      await c.edit!.save(row, value);
      // Keep showing the new value until the server's copy arrives.
      await new Promise((done) => setTimeout(done, 500));
    } catch (e) {
      onError?.(`${c.title}: ${(e as Error).message}`);
    }
    setSaving((s) => { const next = { ...s }; delete next[key]; return next; });
  };

  const startEdit = (r: number, c: number, typed?: string) => {
    const column = shown[c], row = view[r];
    if (!column?.edit || !row) return;
    const hiddenSecret = column.edit.hidden?.(row);
    const value = typed ?? (hiddenSecret ? "" : column.edit.start?.(row) ?? textOf(column, row));
    setEditing({ id: String(rowId(row)), col: column.key, value });
  };

  const commit = (move?: [number, number], value = editing?.value) => {
    if (!editing || value === undefined) return;
    const column = columns.find((c) => c.key === editing.col);
    const row = view[index.get(editing.id) ?? -1];
    setEditing(null);
    if (row && column?.edit) {
      const hiddenSecret = column.edit.hidden?.(row);
      const current = column.edit.start?.(row) ?? textOf(column, row);
      if (hiddenSecret ? value !== "" : value !== current) void save(row, column, value);
    }
    if (move && f) select(f.r + move[0], f.c + move[1]);
    if (move) scroller.current?.focus({ preventScroll: true });
  };

  const keys = (e: KeyboardEvent) => {
    if (editing) return;
    const mod = e.ctrlKey || e.metaKey;
    if (mod && e.key.toLowerCase() === "a") {
      e.preventDefault();
      if (view.length) {
        setAnchor({ id: String(rowId(view[0])), col: shown[0].key });
        setFocus({ id: String(rowId(view[view.length - 1])), col: shown[shown.length - 1].key });
      }
      return;
    }
    const now = f ?? { r: 0, c: 0 };
    const page = Math.floor((scroller.current?.clientHeight ?? 400) / ROW) - 2;
    const moves: Record<string, [number, number]> = {
      ArrowUp: [mod ? 0 : now.r - 1, now.c], ArrowDown: [mod ? view.length - 1 : now.r + 1, now.c],
      ArrowLeft: [now.r, mod ? 0 : now.c - 1], ArrowRight: [now.r, mod ? shown.length - 1 : now.c + 1],
      Home: [mod ? 0 : now.r, 0], End: [mod ? view.length - 1 : now.r, shown.length - 1],
      PageUp: [now.r - page, now.c], PageDown: [now.r + page, now.c],
    };
    if (moves[e.key]) { e.preventDefault(); select(...moves[e.key], e.shiftKey); return; }
    if (!f) return;
    if (e.key === "Enter" || e.key === "F2") { e.preventDefault(); startEdit(f.r, f.c); }
    else if (e.key === "Escape") setAnchor(focus);
    else if (e.key.length === 1 && !mod && !shown[f.c].edit?.options) {
      if (shown[f.c].edit) { e.preventDefault(); startEdit(f.r, f.c, e.key); }
    }
  };

  const copy = (e: ClipboardEvent) => {
    if (editing || !box) return;
    const lines = view.slice(box.r1, box.r2 + 1).map((r) =>
      shown.slice(box.c1, box.c2 + 1).map((c) => safe(tsv(textOf(c, r)), c.number)).join("\t"));
    e.clipboardData.setData("text/plain", lines.join("\n"));
    e.preventDefault();
  };

  /** Pastes a block from Excel into editable cells; a single value fills the whole selection. */
  const paste = (e: ClipboardEvent) => {
    if (editing || !box) return;
    e.preventDefault();
    const block = e.clipboardData.getData("text/plain").replace(/\r/g, "").replace(/\n$/, "").split("\n").map((l) => l.split("\t"));
    const single = block.length === 1 && block[0].length === 1;
    const height = single ? box.r2 - box.r1 + 1 : block.length;
    const wide = single ? box.c2 - box.c1 + 1 : Math.max(...block.map((l) => l.length));
    void (async () => {
      // One cell at a time, so a row's fields are saved in order.
      for (let r = 0; r < height; r++)
        for (let c = 0; c < wide; c++) {
          const row = view[box.r1 + r], column = shown[box.c1 + c];
          const value = single ? block[0][0] : block[r][c];
          // A blank pasted over a saved secret would erase it.
          if (row && column?.edit && value !== undefined && !(value.trim() === "" && column.edit.hidden)) await save(row, column, value.trim());
        }
    })();
  };

  const download = () => {
    const quote = (t: string) => (/[",\n]/.test(t) ? `"${t.replace(/"/g, '""')}"` : t);
    const lines = [shown.map((c) => quote(c.title)), ...view.map((r) => shown.map((c) => quote(safe(textOf(c, r), c.number))))];
    const url = URL.createObjectURL(new Blob(["﻿" + lines.map((l) => l.join(",")).join("\r\n")], { type: "text/csv" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = `${name}.csv`;
    link.click();
    URL.revokeObjectURL(url);
  };

  const resize = (e: React.MouseEvent, c: Column<R>) => {
    e.preventDefault();
    e.stopPropagation();
    const start = e.clientX, initial = width(c);
    const move = (m: MouseEvent) => setWidths((w) => ({ ...w, [c.key]: Math.max(48, initial + m.clientX - start) / scale }));
    const up = () => { window.removeEventListener("mousemove", move); window.removeEventListener("mouseup", up); };
    window.addEventListener("mousemove", move);
    window.addEventListener("mouseup", up);
  };

  const sortBy = (key: string, keep: boolean) => setSort((s) => {
    const old = s.find((x) => x.key === key);
    const rest = keep ? s.filter((x) => x.key !== key) : [];
    return !old ? [...rest, { key, down: false }] : !old.down ? [...rest, { key, down: true }] : rest;
  });

  const filtered = !!search || Object.values(filters).some(active);

  // ---- status bar ----
  let count = 0, numbers = 0, sum = 0;
  if (box && (box.r2 > box.r1 || box.c2 > box.c1))
    for (let r = box.r1; r <= box.r2; r++)
      for (let c = box.c1; c <= box.c2; c++) {
        const v = shown[c].value(view[r]);
        if (v !== null && v !== "") count++;
        if (typeof v === "number") { numbers++; sum += v; }
      }
  const amount = (n: number) => n.toLocaleString("en-IN", { maximumFractionDigits: 2 });

  return (
    <div className="sheet" data-sheet={name}>
      <div className="toolbar">
        {toolbar}
        <Box sx={{ flex: 1 }} />
        <TextField placeholder="Search all columns" value={search} onChange={(e) => setSearch(e.target.value)} className="search"
          slotProps={{ input: { startAdornment: <InputAdornment position="start"><SearchIcon fontSize="small" /></InputAdornment> } }} />
        <Tooltip title="Clear all filters and sorting"><span>
          <IconButton size="small" aria-label="Clear all filters" disabled={!filtered && !sort.length} onClick={() => { setFilters({}); setSearch(""); setSort([]); }}>
            <FilterAltOffIcon fontSize="small" />
          </IconButton></span></Tooltip>
        <Tooltip title="Show or hide columns"><IconButton size="small" aria-label="Columns" onClick={(e) => setColumnsAt(e.currentTarget)}><ViewColumnIcon fontSize="small" /></IconButton></Tooltip>
        <Tooltip title="Download what is shown as CSV"><IconButton size="small" aria-label="Download CSV" onClick={download}><FileDownloadIcon fontSize="small" /></IconButton></Tooltip>
      </div>

      {summary && <div className="summary">{summary(view)}</div>}

      <div className="grid" ref={scroller} tabIndex={0} role="grid" aria-label={name} aria-rowcount={view.length} onKeyDown={keys} onCopy={copy} onPaste={paste}>
        <div style={{ width: total, minWidth: "100%" }}>
          <div className="head">
            <div className="line letters">
              <div className="gutter" />
              {shown.map((c, i) => <div key={c.key} className={"letter" + (i === 0 ? " frozen" : "") + (box && i >= box.c1 && i <= box.c2 ? " on" : "")} style={{ width: width(c) }}>{letter(i)}</div>)}
            </div>
            <div className="line titles">
              <div className="gutter" />
              {shown.map((c, i) => {
                const order = sort.findIndex((s) => s.key === c.key);
                return (
                  <div key={c.key} role="columnheader" className={"title" + (i === 0 ? " frozen" : "")} style={{ width: width(c) }}
                    title={`${c.title}: click to sort, shift-click to sort by several`} onClick={(e) => sortBy(c.key, e.shiftKey)}>
                    <span className="label">{c.title}</span>
                    {order >= 0 && (sort[order].down ? <ArrowDownwardIcon className="arrow" /> : <ArrowUpwardIcon className="arrow" />)}
                    {order >= 0 && sort.length > 1 && <sup>{order + 1}</sup>}
                    <button className={"filter" + (active(filters[c.key]) ? " on" : "")} aria-label={`Filter ${c.title}`}
                      onClick={(e) => { e.stopPropagation(); setFilterAt({ el: e.currentTarget, key: c.key }); }}>
                      {active(filters[c.key]) ? <FilterAltIcon /> : <ArrowDropDownIcon />}
                    </button>
                    <span className="resize" onMouseDown={(e) => resize(e, c)} onClick={(e) => e.stopPropagation()} />
                  </div>
                );
              })}
            </div>
          </div>

          <div style={{ height: before }} />
          {items.map(({ index: r }) => {
            const row = view[r], id = String(rowId(row));
            const rowOn = !!box && r >= box.r1 && r <= box.r2;
            return (
              <div key={id} className="line row" role="row">
                <div className={"gutter" + (rowOn ? " on" : "")} onMouseDown={(e) => {
                  e.preventDefault();
                  scroller.current?.focus({ preventScroll: true });
                  setAnchor({ id, col: shown[shown.length - 1].key });
                  setFocus({ id, col: shown[0].key });
                }}>{r + 1}</div>
                {shown.map((c, i) => {
                  const selected = rowOn && i >= box!.c1 && i <= box!.c2;
                  const current = f?.r === r && f.c === i;
                  const edit = editing?.id === id && editing.col === c.key ? editing : null;
                  const pending = saving[pendingKey(id, c.key)];
                  const tone = c.tone?.(row);
                  return (
                    <div key={c.key} role="gridcell" data-col={c.key} aria-selected={selected}
                      className={["cell", c.number && "num", i === 0 && "frozen", selected && "selected", current && "current", c.edit && "editable", pending !== undefined && "saving", tone && "tone-" + tone].filter(Boolean).join(" ")}
                      style={{ width: width(c) }}
                      onMouseDown={(e) => {
                        if (edit || e.button !== 0) return;
                        if ((e.target as HTMLElement).closest("button, input")) return select(r, i);
                        e.preventDefault();
                        scroller.current?.focus({ preventScroll: true });
                        dragging.current = true;
                        select(r, i, e.shiftKey);
                      }}
                      onMouseEnter={() => { if (dragging.current) setFocus({ id, col: c.key }); }}
                      onDoubleClick={() => startEdit(r, i)}>
                      {edit ? (
                        c.edit!.options ? (
                          <select autoFocus value={edit.value} aria-label={c.title} onBlur={() => setEditing(null)}
                            onChange={(e) => commit([0, 0], e.target.value)} onKeyDown={(e) => { if (e.key === "Escape") { setEditing(null); scroller.current?.focus(); } }}>
                            {c.edit!.options.map((o) => <option key={o}>{o}</option>)}
                          </select>
                        ) : (
                          <input autoFocus value={edit.value} aria-label={c.title} autoComplete="off" spellCheck={false}
                            onChange={(e) => setEditing({ ...edit, value: e.target.value })} onBlur={() => commit()}
                            onKeyDown={(e) => {
                              if (e.key === "Enter") { e.preventDefault(); e.stopPropagation(); commit([e.shiftKey ? -1 : 1, 0]); }
                              else if (e.key === "Tab") { e.preventDefault(); commit([0, e.shiftKey ? -1 : 1]); }
                              else if (e.key === "Escape") { setEditing(null); scroller.current?.focus(); }
                            }} />
                        )
                      ) : c.render && pending === undefined ? c.render(row) : (
                        <span title={textOf(c, row)}>{pending ?? textOf(c, row)}</span>
                      )}
                    </div>
                  );
                })}
              </div>
            );
          })}
          <div style={{ height: after }} />
        </div>
        {!view.length && <div className="empty"><span className="empty-icon" aria-hidden="true"><InboxOutlinedIcon /></span>{rows.length ? "No rows match the filters." : empty}</div>}
      </div>

      <div className="status">
        <span>{view.length === rows.length ? `${rows.length} ${rows.length === 1 ? "row" : "rows"}` : `${view.length} of ${rows.length} rows (filtered)`}</span>
        <Box sx={{ flex: 1 }} />
        {numbers > 0 && <><span>Average: {amount(sum / numbers)}</span><span>Sum: {amount(sum)}</span></>}
        {count > 0 && <span>Count: {count}</span>}
      </div>

      {filterAt && (() => {
        const column = columns.find((c) => c.key === filterAt.key)!;
        const others = columns.filter((c) => c.key !== column.key && active(filters[c.key]));
        const values = [...new Set(rows.filter((r) => others.every((c) => passes(c, r, filters[c.key]))).map((r) => textOf(column, r)))]
          .sort((x, y) => (column.number ? Number(x) - Number(y) : collator.compare(x, y)));
        return (
          <FilterPopover key={column.key} anchor={filterAt.el} title={column.title} number={column.number} values={values}
            filter={filters[column.key] ?? {}} onChange={(next) => setFilters((all) => ({ ...all, [column.key]: next }))}
            onSort={(down) => setSort([{ key: column.key, down }])} onClose={() => setFilterAt(null)} />
        );
      })()}

      <Menu anchorEl={columnsAt} open={!!columnsAt} onClose={() => setColumnsAt(null)}>
        <MenuItem dense onClick={() => { setHidden([]); setWidths({}); }}>Show all and reset widths</MenuItem>
        <Divider />
        {columns.map((c) => (
          <MenuItem key={c.key} dense onClick={() => setHidden((h) => h.includes(c.key) ? h.filter((k) => k !== c.key)
            : h.length < columns.length - 1 ? [...h, c.key] : h)}>
            <Checkbox size="small" checked={!hidden.includes(c.key)} sx={{ p: 0, mr: 1 }} />{c.title}
          </MenuItem>
        ))}
      </Menu>
    </div>
  );
}

type PopoverProps = {
  anchor: HTMLElement; title: string; number?: boolean; values: string[]; filter: Filter;
  onChange: (f: Filter) => void; onSort: (down: boolean) => void; onClose: () => void;
};

/** The Excel drop-down: sort, text or number condition, and a tick list of values. */
function FilterPopover({ anchor, title, number, values, filter, onChange, onSort, onClose }: PopoverProps) {
  const [find, setFind] = useState("");
  const excluded = new Set(filter.excluded);
  const listed = values.filter((v) => v.toLowerCase().includes(find.toLowerCase()));
  const visible = listed.slice(0, 300);
  const set = (values: string[], on: boolean) => {
    values.forEach((v) => (on ? excluded.delete(v) : excluded.add(v)));
    onChange({ ...filter, excluded: [...excluded] });
  };
  const all = listed.every((v) => !excluded.has(v));

  return (
    <Popover open anchorEl={anchor} onClose={onClose} anchorOrigin={{ vertical: "bottom", horizontal: "right" }} transformOrigin={{ vertical: "top", horizontal: "right" }}>
      <div className="filterbox" onKeyDown={(e) => e.key === "Enter" && onClose()}>
        <strong>{title}</strong>
        <div className="pair">
          <Button variant="outlined" color="inherit" startIcon={<ArrowUpwardIcon />} onClick={() => onSort(false)}>{number ? "Small to large" : "A to Z"}</Button>
          <Button variant="outlined" color="inherit" startIcon={<ArrowDownwardIcon />} onClick={() => onSort(true)}>{number ? "Large to small" : "Z to A"}</Button>
        </div>
        {number ? (
          <div className="pair">
            <TextField select value={filter.op ?? ">"} onChange={(e) => onChange({ ...filter, op: e.target.value as Filter["op"] })} slotProps={{ htmlInput: { "aria-label": "condition" } }} sx={{ width: 110 }}>
              <MenuItem value=">">greater</MenuItem><MenuItem value="<">less</MenuItem><MenuItem value="=">equals</MenuItem><MenuItem value="between">between</MenuItem>
            </TextField>
            <TextField type="number" placeholder="Value" value={filter.a ?? ""} onChange={(e) => onChange({ ...filter, op: filter.op ?? ">", a: e.target.value })} />
            {filter.op === "between" && <TextField type="number" placeholder="And" value={filter.b ?? ""} onChange={(e) => onChange({ ...filter, b: e.target.value })} />}
          </div>
        ) : (
          <TextField placeholder="Text contains" value={filter.contains ?? ""} onChange={(e) => onChange({ ...filter, contains: e.target.value })} />
        )}
        <TextField placeholder="Find a value" value={find} onChange={(e) => setFind(e.target.value)} />
        <div className="values">
          <label><Checkbox size="small" checked={all} indeterminate={!all && listed.some((v) => !excluded.has(v))} onChange={() => set(listed, !all)} />(Select all{find ? " found" : ""})</label>
          {visible.map((v) => (
            <label key={v}><Checkbox size="small" checked={!excluded.has(v)} onChange={(e) => set([v], e.target.checked)} /><span>{v || "(blank)"}</span></label>
          ))}
          {listed.length > visible.length && <small>{listed.length - visible.length} more values: use Find.</small>}
        </div>
        <div className="pair end">
          <Button color="inherit" onClick={() => { onChange({}); setFind(""); }}>Clear filter</Button>
          <Button variant="contained" onClick={onClose}>Close</Button>
        </div>
      </div>
    </Popover>
  );
}

export default memo(SheetImpl) as typeof SheetImpl;
