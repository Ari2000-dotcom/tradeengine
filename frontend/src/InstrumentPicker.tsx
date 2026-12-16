import { useEffect, useState } from "react";
import { Autocomplete, TextField } from "@mui/material";
import { api, type Instrument } from "./api";

type Props = { value: Instrument | null; onPick: (i: Instrument | null) => void; label?: string };

export default function InstrumentPicker({ value, onPick, label = "Instrument" }: Props) {
  const [query, setQuery] = useState("");
  const [hits, setHits] = useState<Instrument[]>([]);
  const [problem, setProblem] = useState("");

  useEffect(() => {
    setProblem("");
    if (query.trim().length < 2) return setHits([]);
    let stale = false;
    const t = setTimeout(() => api<Instrument[]>("/instruments?limit=40&q=" + encodeURIComponent(query))
      .then((list) => { if (!stale) setHits(list.filter((i) => i.tradable)); })
      .catch((e) => { if (!stale) setProblem(e.message); }), 180);
    return () => { stale = true; clearTimeout(t); };
  }, [query]);

  return (
    <Autocomplete
      size="small" autoHighlight clearOnBlur={false}
      value={value} options={hits} filterOptions={(x) => x}
      getOptionLabel={(i) => i.display} isOptionEqualToValue={(a, b) => a.id === b.id}
      noOptionsText={query.trim().length < 2 ? "Type at least 2 letters" : "No match"}
      onInputChange={(_, v, reason) => setQuery(reason === "reset" ? "" : v)}
      onChange={(_, i) => onPick(i)}
      renderInput={(params) => (
        <TextField {...params} label={label} placeholder="e.g. SBIN or NIFTY 25000 CE" error={!!problem}
          helperText={problem || (value ? `Tick ${value.tick_size}, ${value.max_lots_per_order ? `max ${value.max_lots_per_order} lots per order` : "freeze limit unknown"}` : undefined)} />
      )}
    />
  );
}
