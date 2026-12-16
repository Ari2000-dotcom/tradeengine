import { createTheme } from "@mui/material/styles";

export type Mode = "light" | "dark";

/**
 * Neutral greys; the accent is a muted green in light mode and VS Code blue in dark. No pure white and no pure black in either mode, to keep long sessions
 * easy on the eyes. The grid's colours in style.css match these.
 */
const palettes = {
  light: {
    primary: { main: "#2f6b4f" }, error: { main: "#a93a32" }, success: { main: "#2f6b4f" }, warning: { main: "#8a5a10" }, info: { main: "#2c5d8f" },
    background: { default: "#e6e8ea", paper: "#f7f8f8" }, text: { primary: "#23272b", secondary: "#4c545c" }, divider: "#cfd3d7",
  },
  dark: {
    primary: { main: "#4daafc" }, error: { main: "#f48771" }, success: { main: "#89d185" }, warning: { main: "#d7ba7d" }, info: { main: "#75beff" },
    background: { default: "#3c3c3c", paper: "#252526" }, text: { primary: "#cccccc", secondary: "#aeaeae" }, divider: "#454545",
  },
};

const make = (mode: Mode) => createTheme({
  palette: { mode, ...palettes[mode] },
  shape: { borderRadius: 3 },
  typography: {
    fontFamily: '"Segoe UI", system-ui, -apple-system, Roboto, sans-serif',
    fontSize: 13,
    button: { textTransform: "none", fontWeight: 600 },
  },
  components: {
    MuiButton: { defaultProps: { size: "small", disableElevation: true } },
    MuiButtonBase: { defaultProps: { disableRipple: true } },
    MuiTextField: { defaultProps: { size: "small" } },
    MuiPaper: { styleOverrides: { root: { backgroundImage: "none" } } },
    MuiTooltip: { defaultProps: { enterDelay: 500 } },
  },
});

export const themes = { light: make("light"), dark: make("dark") };
