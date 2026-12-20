/** The side panel where the user sets colours, font and sizes. Every choice shows at once and is kept on this computer. */
import { Button, Drawer, IconButton, MenuItem, TextField, ToggleButton, ToggleButtonGroup } from "@mui/material";
import CloseIcon from "@mui/icons-material/Close";
import { ACCENTS, CORNERS, FONTS, resolve, ROWS, SIZES, THEMES, TRADE_COLORS, type Custom, type Prefs } from "./appearance";
import { useAppearance } from "./ThemeMode";

function Choice({ label, value, options, onChange }: { label: string; value: number; options: { label: string; value: number }[]; onChange: (v: number) => void }) {
  return (
    <section>
      <h3>{label}</h3>
      <ToggleButtonGroup size="small" exclusive fullWidth value={value} aria-label={label} onChange={(_, v) => v !== null && onChange(v)}>
        {options.map((o) => <ToggleButton key={o.value} value={o.value}>{o.label}</ToggleButton>)}
      </ToggleButtonGroup>
    </section>
  );
}

function Picker({ label, value, onChange }: { label: string; value: string; onChange: (hex: string) => void }) {
  return (
    <label className="picker">
      <input type="color" value={value} onChange={(e) => onChange(e.target.value)} />
      <span>{label}</span>
    </label>
  );
}

export default function Appearance({ open, onClose }: { open: boolean; onClose: () => void }) {
  const { prefs, change, reset } = useAppearance();
  const { c } = resolve(prefs);
  const custom = (key: keyof Custom, value: string) => change({ custom: { ...prefs.custom, [key]: value } });

  return (
    <Drawer anchor="right" open={open} onClose={onClose} slotProps={{ backdrop: { invisible: true }, paper: { className: "appearance" } }}>
      <header>
        <h2>Appearance</h2>
        <IconButton size="small" aria-label="Close" onClick={onClose}><CloseIcon fontSize="small" /></IconButton>
      </header>

      <div className="appearance-body">
        <section>
          <h3>Theme</h3>
          <div className="themes">
            {Object.entries(THEMES).map(([key, t]) => (
              <button key={key} type="button" aria-pressed={prefs.theme === key} className={prefs.theme === key ? "on" : ""}
                onClick={() => change({ theme: key as Prefs["theme"], custom: {} })}>
                <i style={{ background: t.colors.bg, borderColor: t.colors.lineStrong }}><i style={{ background: t.colors.surface }}><i style={{ background: t.colors.text }} /></i></i>
                {t.label}
              </button>
            ))}
          </div>
        </section>

        <section>
          <h3>Accent colour</h3>
          <div className="swatches">
            {ACCENTS.map((a) => (
              <button key={a} type="button" aria-label={`Accent ${a}`} aria-pressed={prefs.accent === a} className={prefs.accent === a ? "on" : ""}
                style={{ background: a }} onClick={() => change({ accent: a })} />
            ))}
            <input type="color" aria-label="Own accent colour" value={prefs.accent} onChange={(e) => change({ accent: e.target.value })} />
          </div>
        </section>

        <section>
          <h3>Buy and sell colours</h3>
          <div className="trade-colors">
            {TRADE_COLORS.map((t) => {
              const on = prefs.buy === t.buy && prefs.sell === t.sell;
              return (
                <button key={t.label} type="button" aria-pressed={on} className={on ? "on" : ""} onClick={() => change({ buy: t.buy, sell: t.sell })}>
                  <i style={{ background: t.buy }} /><i style={{ background: t.sell }} />{t.label}
                </button>
              );
            })}
          </div>
          <div className="pickers">
            <Picker label="Own buy colour" value={prefs.buy} onChange={(buy) => change({ buy })} />
            <Picker label="Own sell colour" value={prefs.sell} onChange={(sell) => change({ sell })} />
          </div>
        </section>

        <section>
          <h3>Own colours</h3>
          <div className="pickers">
            <Picker label="Background" value={c.bg} onChange={(v) => custom("bg", v)} />
            <Picker label="Boxes" value={c.surface} onChange={(v) => custom("surface", v)} />
            <Picker label="Text" value={c.text} onChange={(v) => custom("text", v)} />
          </div>
        </section>

        <section>
          <h3>Font</h3>
          <TextField select fullWidth value={prefs.font} onChange={(e) => change({ font: e.target.value as Prefs["font"] })} slotProps={{ htmlInput: { "aria-label": "Font" } }}>
            {Object.entries(FONTS).map(([key, f]) => <MenuItem key={key} value={key} style={{ fontFamily: f.family }}>{f.label}</MenuItem>)}
          </TextField>
        </section>

        <Choice label="Text size" value={prefs.size} options={SIZES} onChange={(size) => change({ size })} />
        <Choice label="Table rows" value={prefs.row} options={ROWS} onChange={(row) => change({ row })} />
        <Choice label="Corners" value={prefs.corner} options={CORNERS} onChange={(corner) => change({ corner })} />
      </div>

      <footer>
        <Button variant="outlined" color="inherit" fullWidth onClick={reset}>Reset to default</Button>
      </footer>
    </Drawer>
  );
}
