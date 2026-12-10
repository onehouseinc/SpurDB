<!-- Title: <type>(<optional scope>): <description>, for example fix(read): cancel streamed queries on timeout.
     Types: feat, fix, docs, style, refactor, perf, test, chore, ci. Add ! before the colon for a breaking change.
     CI checks the title and that each section below is filled in. See CONTRIBUTING.md#pull-requests. -->

### Describe the issue this Pull Request addresses

<!-- Link an issue with `Closes #<issue>` (or `Issue: #<issue>` to keep it open),
     or describe the problem and the motivation for the change inline.
     A change to a design invariant in AGENTS.md needs a linked issue. -->

### Summary and Changelog

<!-- A short, plain-English summary of what users gain or what changed in behavior,
     followed by a list of the changes. Say if any code was copied, and from where. -->

### Impact

<!-- Changes to the write endpoint, the SQL table and its columns, configuration, the UI,
     or performance. If none, put "none". -->

### Risk Level

<!-- One of: none, low, medium or high. For anything but none, explain the risk.
     For medium or high, also say what verification was done to reduce it. -->

### Documentation Update

<!-- New or changed SPURDB_* variables and defaults go in docs/configurations.md; column
     changes go in docs/storage-and-data-models.md; user-facing changes go in README.md. If none, put "none". -->

### Contributor's checklist

- [ ] Read [CONTRIBUTING.md](https://github.com/onehouseinc/SpurDB/blob/main/CONTRIBUTING.md) and, for writer or storage changes, [AGENTS.md](https://github.com/onehouseinc/SpurDB/blob/main/AGENTS.md)
- [ ] Enough context is provided in the sections above
- [ ] New logic has a test that fails when the code is broken
- [ ] `cargo fmt`, `cargo clippy -- -D warnings` and `cargo test` pass
