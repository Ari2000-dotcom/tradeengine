import { createRoot } from "react-dom/client";
import App from "./App";
import { ThemeMode } from "./ThemeMode";
import "@fontsource-variable/inter";
import "@fontsource-variable/ibm-plex-sans";
import "@fontsource-variable/roboto";
import "@fontsource-variable/source-sans-3";
import "@fontsource-variable/manrope";
import "./style.css";

createRoot(document.getElementById("root")!).render(
  <ThemeMode>
    <App />
  </ThemeMode>,
);
