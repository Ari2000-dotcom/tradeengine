import { createTheme } from "@mui/material/styles";
import { readable, resolve, type Prefs } from "./appearance";

/** The MUI side of the look; style.css draws the rest from the variables set in appearance.ts. */
export function makeTheme(prefs: Prefs) {
  const r = resolve(prefs), { c } = r;
  const size = (n: number) => Math.round(n * prefs.size * 10) / 10;
  const colour = (main: string) => ({ main, contrastText: readable(main) });
  return createTheme({
    palette: {
      mode: r.mode, primary: colour(r.accent), info: colour(r.buyFill), error: colour(r.mode === "dark" ? "#c4504e" : "#bd3a3a"),
      success: colour(r.good), warning: colour(r.warn),
      background: { default: c.bg, paper: c.surface }, text: { primary: c.text, secondary: c.soft }, divider: c.lineStrong,
    },
    shape: { borderRadius: prefs.corner },
    // Menus, popups and buttons change at once: this is a trading screen.
    transitions: { create: () => "none", duration: { shortest: 0, shorter: 0, short: 0, standard: 0, complex: 0, enteringScreen: 0, leavingScreen: 0 } },
    typography: { fontFamily: r.font, fontSize: size(13), button: { textTransform: "none", fontWeight: 500, letterSpacing: 0 } },
    components: {
      MuiButton: { defaultProps: { size: "small", disableElevation: true }, styleOverrides: { root: { minHeight: 32, paddingLeft: 12, paddingRight: 12, fontSize: size(12), whiteSpace: "nowrap" } } },
      MuiButtonBase: { defaultProps: { disableRipple: true } },
      MuiTextField: { defaultProps: { size: "small" } },
      MuiOutlinedInput: { styleOverrides: { root: { fontSize: size(13) }, notchedOutline: { borderColor: c.lineStrong } } },
      MuiPaper: { styleOverrides: { root: { backgroundImage: "none" } } },
      MuiMenuItem: { styleOverrides: { root: { fontSize: size(13) } } },
      MuiTooltip: { defaultProps: { enterDelay: 500 } },
    },
  });
}
