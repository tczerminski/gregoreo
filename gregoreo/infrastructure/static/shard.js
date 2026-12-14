// The shard page's one script of its own (application/fragments.py,
// `shard_page`), a file so the page's CSP allows no eval and no inline script.
//
// After any stream message, the stream's own URL moves to that message's id:
// a stream the SSE extension opens again (it does, once the browser gave one
// up) then starts where the page is, not where it was first rendered. The
// browser's own reconnects send Last-Event-ID, which the server prefers; a
// new EventSource has none, and without this it would resend what the page
// already holds (a timeline row prepended twice).
document.addEventListener("htmx:sseMessage", function (event) {
  var id = event.detail && event.detail.lastEventId;
  if (id) {
    document.body.setAttribute("sse-connect", "/events?after=" + encodeURIComponent(id));
  }
});
