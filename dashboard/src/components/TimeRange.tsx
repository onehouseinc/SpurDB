// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useState } from "react";
import type { Range } from "../api";
import { formatLocal, fromLocalInput, localZone, PRESETS, presetRange, rangeDays, toLocalInput, WARN_DAYS, type Preset } from "../time";
import s from "./Controls.module.css";

interface Props {
  /** The range in effect, as the server resolved it. */
  value: Range | null;
  onChange: (r: Range) => void;
}

export function TimeRange({ value, onChange }: Props) {
  const [custom, setCustom] = useState(false);
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [err, setErr] = useState<string | null>(null);

  const openCustom = () => {
    setCustom((c) => !c);
    setFrom(value ? toLocalInput(value.from) : "");
    setTo(value ? toLocalInput(value.to) : "");
    setErr(null);
  };

  const apply = () => {
    const f = fromLocalInput(from);
    const t = fromLocalInput(to);
    if (!f || !t) return setErr("enter both times");
    if (f >= t) return setErr("from must be before to");
    setErr(null);
    setCustom(false);
    onChange({ from: f, to: t });
  };

  return (
    <div className={s.bar}>
      <span className={s.group}>
        {(Object.keys(PRESETS) as Preset[]).map((p) => (
          <button key={p} type="button" onClick={() => onChange(presetRange(p))}>
            {p}
          </button>
        ))}
        <button type="button" onClick={openCustom}>
          custom
        </button>
      </span>
      {custom && (
        <>
          <input aria-label="from" type="datetime-local" className={s.input} value={from} onChange={(e) => setFrom(e.target.value)} />
          <input aria-label="to" type="datetime-local" className={s.input} value={to} onChange={(e) => setTo(e.target.value)} />
          <button type="button" className={s.btn} onClick={apply}>
            apply
          </button>
          {err && <span className={s.error}>{err}</span>}
        </>
      )}
      {value && (
        <span className={s.muted} data-testid="resolved-range">
          {formatLocal(value.from)} – {formatLocal(value.to)}
        </span>
      )}
      <span className={s.muted}>times in {localZone()}</span>
      {value && rangeDays(value) > WARN_DAYS && (
        <span role="alert" className={s.warn}>
          Ranges of more than 7 days can be slow; narrow it if queries time out.
        </span>
      )}
    </div>
  );
}
