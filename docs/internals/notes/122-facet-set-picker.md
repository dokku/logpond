# #122 Show the full active facet set name

**Design B, the set picker.** The #79 header put the active set's name beside the "Facets" title on one line with a Customize button, so a set name was cut to "Facets All ..." in the 248px sidebar. Per the user's decision (variant B of the issue's canvas), the header is now the uppercase Facets caption over a full-width button showing the active set's full name with a down chevron, on the Tide secondary surface (`--bg-panel`, `--border-strong`, the 6px control radius). Long names wrap onto more lines and are never cut short. The button opens the Customize facets panel and replaces the separate Customize button, so PRD §7.4.4 and the §14.2 sketch now describe that header. No tokens were added.

**The button's accessible name.** The button's visible text is only the set's name, which does not say what pressing it does, so it carries `aria-label="Facet set: <name>, customize"` (for example "Facet set: All facets, customize"), which still contains the visible name. It keeps the old button's `aria-controls`, `aria-expanded`, Escape handling and the focus return when the panel closes.

**The chevron turns while the panel is open.** The canvas shows a down chevron only. It points up while the panel is open, following `aria-expanded`, so the button shows that it closes the panel too.

**Phone width.** At 640px and below the #102 Facets button still sits above the header, so "Facets" still appears twice when the sidebar is open (noted in `102-phone-width.md`); that is left for its own change.
