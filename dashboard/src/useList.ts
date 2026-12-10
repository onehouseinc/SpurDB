// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import type { Page, Range } from "./api";

export type Query = Record<string, string | undefined>;
export type Fetch<T> = (q: Query, cursor?: string) => Promise<Page<T>>;

export interface List<T> {
  rows: T[];
  range: Range;
  next: string | null;
}

/** URL-backed list state for every list page; `keys` (a stable array) are the params that refetch. */
export function useList<T>(keys: string[], fetch: Fetch<T>) {
  const [params, setParams] = useSearchParams();
  // Only `keys` count, so `peek` and the like never refetch the list.
  const queryKey = keys.map((k) => `${k}=${encodeURIComponent(params.get(k) ?? "")}`).join("&");
  const query = useMemo<Query>(() => {
    const q = new URLSearchParams(queryKey);
    return Object.fromEntries(keys.map((k) => [k, q.get(k) || undefined]));
  }, [queryKey, keys]);

  const [list, setList] = useState<List<T> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loadingMore, setLoadingMore] = useState(false);
  const generation = useRef(0);

  useEffect(() => {
    const g = ++generation.current;
    setError(null);
    fetch(query).then(
      (p) => g === generation.current && setList({ rows: p.rows, range: p.range, next: p.next_cursor }),
      (e: Error) => g === generation.current && setError(e.message),
    );
  }, [query, fetch]);

  const loadMore = async () => {
    if (!list?.next) return;
    const g = generation.current;
    setLoadingMore(true);
    try {
      // The cursor pins the range; filters still go along, as the server re-applies them.
      const p = await fetch(query, list.next);
      if (g === generation.current) setList((l) => l && { rows: [...l.rows, ...p.rows], range: l.range, next: p.next_cursor });
    } catch (e) {
      if (g === generation.current) setError((e as Error).message);
    } finally {
      setLoadingMore(false);
    }
  };

  const update = useCallback(
    (changes: Record<string, string | null>, replace = false) =>
      setParams(
        (prev) => {
          const next = new URLSearchParams(prev);
          for (const [k, v] of Object.entries(changes)) {
            if (v === null) next.delete(k);
            else next.set(k, v);
          }
          return next;
        },
        { replace },
      ),
    [setParams],
  );

  return { params, query, list, error, loadMore, loadingMore, update };
}
