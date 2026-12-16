import { createRoot } from "react-dom/client";
import App from "./App";
import { ThemeMode } from "./ThemeMode";
import "./style.css";

createRoot(document.getElementById("root")!).render(
  <ThemeMode>
    <App />
  </ThemeMode>,
);
