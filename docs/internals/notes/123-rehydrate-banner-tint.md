# #123 Keep the rehydrate banner from looking like an error

**Neutral panel, not the accent tint.** Since #115 the rehydrate banner (#39) used `--accent-soft` with a coral border, so the offer, running, done and failed states read as an error. Per the user's decision (variant A of the issue's canvas), those states use the panel surface (`--bg-panel`) and `--border-strong` with an info icon in `--text-muted`, and only the progress bar keeps `--accent`. The can't-retrieve state (`.rh39-warn`) keeps the warn tint and border, takes `--level-warn-text` for its words, and shows a warning triangle. No new colour tokens: the canvas's warning text `#5e410b` is darker than `--level-warn-text` (`#7a540f`), which already passes AA on the warn tint (5.66:1 light, 7.15:1 dark over a card), so the token is used instead of a new colour.

**Icons.** The info circle and warning triangle are Lucide's `info` and `triangle-alert`, registered from `rehydrate_banner.go` and inlined through the `icon` template func like the other icons, with `aria-hidden="true"`: the banner's text already says what the icon does. Both are in the markup and CSS shows one, so the warning icon follows the client's switch to the unsupported state without JavaScript changes.

**Progress track.** On the panel, the old `--bg-panel` track would vanish, so the track is `--border-subtle`, as on the canvas. The bar is not checked as a 3:1 mark: the "N of M segments" text and the progressbar's ARIA values carry the progress.

**Row height.** Each row is at least the 32px button height, and the message's first line sits in the middle of those 32px, so the icon lines up with the first line in every state, with or without a button and when the message wraps at phone width.

**Payload.** `app.css` grew by 90 bytes gzipped, to a total of 65,470 of the 65,536-byte budget, so the budget is unchanged.
