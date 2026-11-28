"use strict";
const cacheName = "airvote-recovery-v1";
const offlinePage = "/airvote-offline/";
const assets = [offlinePage, "/static/workspace/connection.js", "/static/workspace/connection.css", "/static/images/airvote/app-icon.png"];
self.addEventListener("install", event => {
  event.waitUntil((async () => {
    const cache = await caches.open(cacheName);
    await cache.addAll(assets.map(path => new Request(path, {credentials:"omit", cache:"reload", redirect:"error"})));
    await self.skipWaiting();
  })());
});
self.addEventListener("activate", event => {
  event.waitUntil((async () => {
    for (const name of await caches.keys()) {
      if (name.startsWith("airvote-recovery-") && name !== cacheName) await caches.delete(name);
    }
    await self.clients.claim();
  })());
});
self.addEventListener("fetch", event => {
  const request = event.request;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (request.method === "GET" && assets.includes(url.pathname) && !url.search) {
    event.respondWith(caches.open(cacheName).then(async cache => (await cache.match(url.pathname)) || fetch(request)));
    return;
  }
  if (request.mode !== "navigate" || !(url.pathname === "/" ||
      ["/accounts/", "/admin/", "/licensing/"].some(prefix => url.pathname.startsWith(prefix)))) return;
  event.respondWith((async () => {
    try {
      const response = await fetch(request);
      if (![502,503,504].includes(response.status)) return response;
    } catch { /* Display recovery without resubmitting form data. */ }
    return (await (await caches.open(cacheName)).match(offlinePage)) || Response.error();
  })());
});
