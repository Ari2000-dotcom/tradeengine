/** What the user can change about the look, how it is saved, and the CSS variables it becomes. */

export type Mode = "light" | "dark";

type Surfaces = {
  strip: string; bg: string; toolbar: string; surface: string; subtle: string; line: string; lineStrong: string;
  text: string; soft: string; muted: string; field: string; term: string; hover: string;
};

export const THEMES = {
  charcoal: { label: "Charcoal", mode: "dark", colors: { strip: "#0d0e0f", bg: "#131416", toolbar: "#232428", surface: "#1d1e21", subtle: "#232428", line: "#2a2c30", lineStrong: "#34363c", text: "#dcdce0", soft: "#9a9ca4", muted: "#6f727b", field: "#151619", term: "#17181a", hover: "#27292e" } },
  vscode: { label: "Graphite", mode: "dark", colors: { strip: "#181818", bg: "#1f1f1f", toolbar: "#2d2d2d", surface: "#252526", subtle: "#2b2b2c", line: "#323234", lineStrong: "#3c3c40", text: "#d4d4d4", soft: "#a0a0a0", muted: "#767676", field: "#1c1c1c", term: "#181818", hover: "#2e3032" } },
  midnight: { label: "Midnight", mode: "dark", colors: { strip: "#080c14", bg: "#0c111b", toolbar: "#1a2233", surface: "#131a27", subtle: "#1a2233", line: "#212a3c", lineStrong: "#2c364b", text: "#d7deea", soft: "#95a0b5", muted: "#66718a", field: "#0c111b", term: "#0f1521", hover: "#1c2638" } },
  black: { label: "Black", mode: "dark", colors: { strip: "#000000", bg: "#000000", toolbar: "#17181a", surface: "#0d0e10", subtle: "#151619", line: "#202226", lineStrong: "#2b2e33", text: "#dedee2", soft: "#96989f", muted: "#696b73", field: "#050506", term: "#08090a", hover: "#1a1c20" } },
  light: { label: "Light", mode: "light", colors: { strip: "#dee1e6", bg: "#f1f3f6", toolbar: "#ffffff", surface: "#ffffff", subtle: "#f6f7f9", line: "#ebedf1", lineStrong: "#dfe2e8", text: "#1c2029", soft: "#5f6776", muted: "#8b93a3", field: "#ffffff", term: "#ffffff", hover: "#f2f6fc" } },
  paper: { label: "Warm paper", mode: "light", colors: { strip: "#e4ded3", bg: "#f2eee6", toolbar: "#fbf9f4", surface: "#fbf9f4", subtle: "#f3efe7", line: "#e9e4da", lineStrong: "#ddd6c9", text: "#2a2620", soft: "#6b6457", muted: "#948c7d", field: "#fffdf9", term: "#fbf9f4", hover: "#f1ece1" } },
} satisfies Record<string, { label: string; mode: Mode; colors: Surfaces }>;

export const FONTS = {
  inter: { label: "Inter", family: '"Inter Variable"' },
  plex: { label: "IBM Plex Sans", family: '"IBM Plex Sans Variable"' },
  roboto: { label: "Roboto", family: '"Roboto Variable"' },
  source: { label: "Source Sans 3", family: '"Source Sans 3 Variable"' },
  manrope: { label: "Manrope", family: '"Manrope Variable"' },
  system: { label: "Windows default", family: '"Segoe UI Variable Text", "Segoe UI"' },
};
export const ACCENTS = ["#4f9cf0", "#7c7ff2", "#a874e8", "#e06c9f", "#e0883f", "#2fae8f", "#8a94a6"];
export const TRADE_COLORS = [
  { label: "Blue and red", buy: "#4a9bea", sell: "#ea6a62" },
  { label: "Green and red", buy: "#3fb27f", sell: "#ea6a62" },
  { label: "Teal and orange", buy: "#22aeb5", sell: "#e58a3c" },
  { label: "Blue and orange", buy: "#4a9bea", sell: "#e58a3c" },
];
export const SIZES = [{ label: "Small", value: 0.92 }, { label: "Normal", value: 1 }, { label: "Large", value: 1.1 }, { label: "Larger", value: 1.2 }];
export const ROWS = [{ label: "Compact", value: 24 }, { label: "Normal", value: 28 }, { label: "Roomy", value: 34 }];
export const CORNERS = [{ label: "Square", value: 0 }, { label: "Soft", value: 6 }, { label: "Round", value: 12 }];

/** Colours the user picked by hand; each one replaces the theme's own. */
export type Custom = { bg?: string; surface?: string; text?: string };
export type Prefs = {
  theme: keyof typeof THEMES; font: keyof typeof FONTS; accent: string; buy: string; sell: string;
  size: number; row: number; corner: number; custom: Custom;
};

export const DEFAULTS: Prefs = {
  theme: "charcoal", font: "inter", accent: ACCENTS[0], buy: TRADE_COLORS[0].buy, sell: TRADE_COLORS[0].sell,
  size: 1, row: 28, corner: 6, custom: {},
};

const HEX = /^#[0-9a-f]{6}$/i;

/** A saved choice that no longer makes sense falls back to the default, so the screen is never left unstyled. */
export function load(): Prefs {
  let saved: Partial<Prefs> = {};
  try { saved = JSON.parse(localStorage.getItem("appearance") ?? "{}") ?? {}; } catch { /* unreadable: use the defaults */ }
  const colour = (value: unknown, fallback: string) => (typeof value === "string" && HEX.test(value) ? value : fallback);
  const number = (value: unknown, list: { value: number }[], fallback: number) => (list.some((x) => x.value === value) ? (value as number) : fallback);
  return {
    theme: saved.theme && saved.theme in THEMES ? saved.theme : localStorage.getItem("theme") === "light" ? "light" : DEFAULTS.theme,
    font: saved.font && saved.font in FONTS ? saved.font : DEFAULTS.font,
    accent: colour(saved.accent, DEFAULTS.accent), buy: colour(saved.buy, DEFAULTS.buy), sell: colour(saved.sell, DEFAULTS.sell),
    size: number(saved.size, SIZES, DEFAULTS.size), row: number(saved.row, ROWS, DEFAULTS.row), corner: number(saved.corner, CORNERS, DEFAULTS.corner),
    custom: Object.fromEntries(Object.entries(saved.custom ?? {}).filter(([, v]) => typeof v === "string" && HEX.test(v))),
  };
}

const channels = (hex: string) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16));
/** Black or white, whichever reads better on this colour. */
export const readable = (hex: string) => {
  const [r, g, b] = channels(hex).map((v) => { const c = v / 255; return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4; });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b > 0.36 ? "#111111" : "#ffffff";
};
/** `amount` of the second colour mixed into the first. */
export const mix = (a: string, b: string, amount: number) => {
  const to = channels(b);
  return "#" + channels(a).map((v, i) => Math.round(v + (to[i] - v) * amount).toString(16).padStart(2, "0")).join("");
};

export function resolve(prefs: Prefs) {
  const theme = THEMES[prefs.theme];
  const dark = theme.mode === "dark";
  const c: Surfaces = { ...theme.colors };
  if (prefs.custom.bg) { c.bg = prefs.custom.bg; c.strip = mix(c.bg, "#000000", dark ? 0.3 : 0.08); }
  if (prefs.custom.surface) {
    c.surface = prefs.custom.surface;
    c.subtle = c.toolbar = mix(c.surface, dark ? "#ffffff" : "#000000", 0.035);
    c.term = c.field = mix(c.surface, "#000000", dark ? 0.15 : 0);
  }
  if (prefs.custom.text) { c.text = prefs.custom.text; c.soft = mix(c.text, c.surface, 0.3); c.muted = mix(c.text, c.surface, 0.5); }
  // Text in the buy and sell colours is darkened on light themes, where the bright shade is hard to read.
  const ink = (hex: string) => (dark ? mix(hex, "#ffffff", 0.12) : mix(hex, "#000000", 0.28));
  // Filled buttons are a shade deeper than the text colour, so white lettering stays clear on them.
  const fill = (hex: string) => mix(hex, "#000000", 0.2);
  return {
    mode: theme.mode, c,
    accent: dark ? prefs.accent : mix(prefs.accent, "#000000", 0.22),
    buy: ink(prefs.buy), sell: ink(prefs.sell), buyFill: fill(prefs.buy), sellFill: fill(prefs.sell),
    good: dark ? "#84c99a" : "#137547", bad: dark ? "#ec8a7c" : "#bd3a3a", warn: dark ? "#d2b47a" : "#8f5c00",
    font: FONTS[prefs.font].family + ', "Segoe UI", system-ui, sans-serif',
  };
}

/** Writes the choices onto the page as the variables style.css draws with. */
export function apply(prefs: Prefs) {
  const r = resolve(prefs), { c } = r;
  const vars: Record<string, string> = {
    "--strip": c.strip, "--bg": c.bg, "--toolbar": c.toolbar, "--surface": c.surface, "--subtle": c.subtle, "--line": c.line,
    "--line-strong": c.lineStrong, "--text": c.text, "--soft": c.soft, "--muted": c.muted, "--field": c.field, "--term": c.term, "--hover": c.hover,
    "--accent": r.accent, "--select": mix(c.surface, r.accent, 0.24), "--good": r.good, "--bad": r.bad, "--warn": r.warn,
    "--buy": r.buy, "--sell": r.sell, "--buy-fill": r.buyFill, "--sell-fill": r.sellFill,
    "--buy-text": readable(r.buyFill), "--sell-text": readable(r.sellFill),
    "--ticket-buy": mix(c.surface, prefs.buy, 0.06), "--ticket-sell": mix(c.surface, prefs.sell, 0.06),
    "--pill": r.mode === "dark" ? "#ffffff10" : "#0000000f",
    "--font": r.font, "--fs": String(prefs.size), "--row": prefs.row + "px", "--radius": prefs.corner + "px",
  };
  const root = document.documentElement;
  root.dataset.theme = r.mode;
  for (const [name, value] of Object.entries(vars)) root.style.setProperty(name, value);
  root.style.background = c.bg;
  localStorage.setItem("appearance", JSON.stringify(prefs));
  localStorage.setItem("theme", r.mode); // read by index.html before the first paint
}
