/** Holds the user's look settings, and the buttons that change them. */
import { createContext, useContext, useLayoutEffect, useMemo, useState, type ReactNode } from "react";
import { IconButton, Tooltip } from "@mui/material";
import CssBaseline from "@mui/material/CssBaseline";
import { ThemeProvider } from "@mui/material/styles";
import DarkModeOutlinedIcon from "@mui/icons-material/DarkModeOutlined";
import LightModeOutlinedIcon from "@mui/icons-material/LightModeOutlined";
import { apply, DEFAULTS, load, THEMES, type Prefs } from "./appearance";
import { makeTheme } from "./theme";

const Context = createContext({ prefs: DEFAULTS, change: (_: Partial<Prefs>) => {}, reset: () => {} });
export const useAppearance = () => useContext(Context);

export function ThemeMode({ children }: { children: ReactNode }) {
  const [prefs, setPrefs] = useState<Prefs>(load);
  const theme = useMemo(() => makeTheme(prefs), [prefs]);

  useLayoutEffect(() => apply(prefs), [prefs]);

  const value = useMemo(() => ({
    prefs,
    change: (next: Partial<Prefs>) => setPrefs((old) => ({ ...old, ...next })),
    reset: () => setPrefs(DEFAULTS),
  }), [prefs]);

  return (
    <Context.Provider value={value}>
      <ThemeProvider theme={theme}>
        <CssBaseline enableColorScheme />
        {children}
      </ThemeProvider>
    </Context.Provider>
  );
}

/** Quick light / dark. The full set of choices is in the Appearance panel. */
export function ThemeSwitch() {
  const { prefs, change } = useAppearance();
  const dark = THEMES[prefs.theme].mode === "dark";
  return (
    <Tooltip title={dark ? "Switch to light" : "Switch to dark"}>
      <IconButton size="small" role="switch" aria-checked={dark} aria-label="Dark mode"
        onClick={() => change({ theme: dark ? "light" : "charcoal", custom: {} })}>
        {dark ? <LightModeOutlinedIcon fontSize="small" /> : <DarkModeOutlinedIcon fontSize="small" />}
      </IconButton>
    </Tooltip>
  );
}
