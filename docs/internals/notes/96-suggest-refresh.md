# #96 Refresh autocomplete suggestions while typing

**Suggest requests fire on `input`, not `keyup`.** PRD §11.2 gives the search bar `hx-trigger="keyup changed delay:50ms"`. Pasting, dropping text, IME composition and Playwright's `fill` change the value without a key event, so the list kept the old suggestions. Both search bars now use `input changed delay:50ms, focus`, which fires for typing and for those cases. The 50ms debounce from §7.5 is unchanged.

**The cursor is read when the request is built.** The search bar sent `cursor_pos` from a hidden input bound with Alpine's `:value="cursorPos()"`. Alpine evaluates that once, since `selectionStart` isn't reactive, so every request sent `cursor_pos=0` and the server always answered for an empty token (the full field list). The hidden input is gone; the search bar sets `cursor_pos` in htmx's `configRequest` event. It is sent as a UTF-8 byte offset, which is what the server slices the query on (§13.6 doesn't say which unit; the server has always used bytes), instead of the browser's UTF-16 index.

**Typing reopens the list.** After Escape or after picking a suggestion, the dropdown stayed hidden until the input lost and regained focus. Typing now reopens it and moves the highlight back to the first item.
