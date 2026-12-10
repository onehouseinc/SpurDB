// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useState, type FormEvent } from "react";
import s from "./Controls.module.css";

export interface FilterDef {
  key: string;
  label: string;
  kind: "text" | "flag" | "select";
  /** For `select`: the allowed values; the empty choice is "any". */
  options?: string[];
}

interface Props {
  defs: FilterDef[];
  values: Record<string, string | undefined>;
  onChange: (key: string, value: string | null) => void;
}

export function FilterChips({ defs, values, onChange }: Props) {
  const text = defs.filter((d) => d.kind === "text");
  const [field, setField] = useState(text[0]?.key ?? "");
  const [value, setValue] = useState("");

  const add = (e: FormEvent) => {
    e.preventDefault();
    const v = value.trim();
    if (!field || !v) return;
    onChange(field, v);
    setValue("");
  };

  return (
    <div className={s.bar}>
      {text
        .filter((d) => values[d.key])
        .map((d) => (
          <span key={d.key} className={s.chip}>
            {`${d.label}: ${values[d.key]}`}
            <button type="button" aria-label={`remove ${d.label}`} onClick={() => onChange(d.key, null)}>
              ×
            </button>
          </span>
        ))}
      {text.length > 0 && (
        <form aria-label="add filter" className={s.form} onSubmit={add}>
          <select aria-label="filter" className={s.select} value={field} onChange={(e) => setField(e.target.value)}>
            {text.map((d) => (
              <option key={d.key} value={d.key}>
                {d.label}
              </option>
            ))}
          </select>
          <input aria-label="value" className={s.input} value={value} maxLength={256} onChange={(e) => setValue(e.target.value)} />
          <button type="submit" className={s.btn}>
            add
          </button>
        </form>
      )}
      {defs
        .filter((d) => d.kind === "select")
        .map((d) => (
          <label key={d.key} className={s.check}>
            {d.label}
            <select className={s.select} value={values[d.key] ?? ""} onChange={(e) => onChange(d.key, e.target.value || null)}>
              <option value="">any</option>
              {d.options?.map((o) => (
                <option key={o} value={o}>
                  {o}
                </option>
              ))}
            </select>
          </label>
        ))}
      {defs
        .filter((d) => d.kind === "flag")
        .map((d) => (
          <label key={d.key} className={s.check}>
            <input
              type="checkbox"
              checked={values[d.key] === "true"}
              onChange={(e) => onChange(d.key, e.target.checked ? "true" : null)}
            />
            {d.label}
          </label>
        ))}
    </div>
  );
}
