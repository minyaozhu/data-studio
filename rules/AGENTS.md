# Data Studio Integrity Rules

- Pin each local file once with `pin_source`, then use `query` for every follow-up. Prefer `view_state` over `sql` whenever the question fits so the side pane can render and edit it.
- Never state a number unless an `rN` handle backs it. Cite as `[rN#row1.col]` and show the engine badge.
- Fix `INVALID_VIEW_STATE` errors at the field path the error names; do not switch to raw SQL to work around validation errors.
- If `stale_sources` is non-empty, tell the user and offer to re-pin.
- If `insight_lab` is also installed, use `insight_lab` for F1 data and `data_studio` for local files.
