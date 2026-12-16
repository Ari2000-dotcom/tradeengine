/** Light / dark: the provider, and the sun-and-moon switch. */
import { createContext, useContext, useEffect, useState, type ReactNode } from "react";
import { flushSync } from "react-dom";
import { Tooltip } from "@mui/material";
import CssBaseline from "@mui/material/CssBaseline";
import { ThemeProvider } from "@mui/material/styles";
import DarkModeOutlinedIcon from "@mui/icons-material/DarkModeOutlined";
import LightModeOutlinedIcon from "@mui/icons-material/LightModeOutlined";
import { themes, type Mode } from "./theme";

const Context = createContext({ mode: "light" as Mode, toggle: () => {} });

/** index.html has already set this from the saved choice or the computer's setting, so there is no flash. */
const initial = (): Mode => (document.documentElement.dataset.theme === "dark" ? "dark" : "light");

export function ThemeMode({ children }: { children: ReactNode }) {
  const [mode, setMode] = useState<Mode>(initial);

  useEffect(() => { document.documentElement.dataset.theme = mode; }, [mode]);

  const toggle = () => {
    const next: Mode = mode === "light" ? "dark" : "light";
    localStorage.setItem("theme", next);
    const apply = () => { document.documentElement.dataset.theme = next; flushSync(() => setMode(next)); };
    // Cross-fades the whole screen where the browser can; otherwise switches at once.
    if (document.startViewTransition && !matchMedia("(prefers-reduced-motion: reduce)").matches) document.startViewTransition(apply);
    else apply();
  };

  return (
    <Context.Provider value={{ mode, toggle }}>
      <ThemeProvider theme={themes[mode]}>
        <CssBaseline enableColorScheme />
        {children}
      </ThemeProvider>
    </Context.Provider>
  );
}

export function ThemeSwitch() {
  const { mode, toggle } = useContext(Context);
  const dark = mode === "dark";
  return (
    <Tooltip title={dark ? "Switch to light" : "Switch to dark"}>
      <button type="button" role="switch" aria-checked={dark} aria-label="Dark mode" className="themeswitch" onClick={toggle}>
        <LightModeOutlinedIcon />
        <DarkModeOutlinedIcon />
        <span className="knob">{dark ? <DarkModeOutlinedIcon /> : <LightModeOutlinedIcon />}</span>
      </button>
    </Tooltip>
  );
}
