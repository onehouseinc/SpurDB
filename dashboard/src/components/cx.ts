// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

export const cx = (...c: (string | false | null | undefined)[]) => c.filter(Boolean).join(" ");
