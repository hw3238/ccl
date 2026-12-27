/* CCL 서비스 워커 — 오프라인 앱 셸 캐시 + data/news.json 네트워크 우선(실패 시 캐시 폴백).
   CORS 허용 외부 피드(Bitcoin.com · CryptoPotato)는 가로채지 않고 브라우저에 그대로 맡긴다. */
const CCL_SW_VERSION = "ccl-v1";
const CCL_SW_SCOPE = self.registration ? self.registration.scope : "./";

const CORE_ASSETS = [
  "./",
  "index.html",
  "manifest.webmanifest",
  "icon.svg",
  "icons/icon-96.png",
  "icons/icon-180.png",
  "icons/icon-192.png",
  "icons/icon-512.png",
  "fonts/SUIT-Variable.woff2",
  "fonts/PlusJakartaSans-latin.woff2",
  "fonts/JetBrainsMono-latin.woff2"
];

const NEWS_KEY = new URL("data/news.json", CCL_SW_SCOPE).toString();

self.addEventListener("install", event => {
  event.waitUntil(
    caches.open(CCL_SW_VERSION)
      .then(cache => cache.addAll(CORE_ASSETS))
      .then(() => self.skipWaiting())
      .catch(() => self.skipWaiting())
  );
});

self.addEventListener("activate", event => {
  event.waitUntil(
    caches.keys()
      .then(keys => Promise.all(keys.filter(k => k !== CCL_SW_VERSION).map(k => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", event => {
  const req = event.request;
  if (req.method !== "GET") return;
  let url;
  try { url = new URL(req.url); } catch (e) { return; }
  if (url.origin !== self.location.origin) return; // 외부 실시간 피드는 그대로 통과

  // 1) data/news.json — 네트워크 우선, 실패하면 캐시(오프라인) 폴백
  if (url.origin + url.pathname === NEWS_KEY) {
    event.respondWith(
      fetch(req, { cache: "no-store" })
        .then(res => {
          if (res && res.ok) {
            const copy = res.clone();
            caches.open(CCL_SW_VERSION).then(c => c.put(NEWS_KEY, copy)).catch(() => {});
          }
          return res;
        })
        .catch(async () => {
          const cache = await caches.open(CCL_SW_VERSION);
          const cached = await cache.match(NEWS_KEY);
          if (cached) return cached;
          return new Response(JSON.stringify({ offline: true, items: [], sources_status: [], counts: {}, coins: [] }), {
            status: 503,
            headers: { "Content-Type": "application/json; charset=utf-8" }
          });
        })
    );
    return;
  }

  // 2) 페이지 내비게이션 — 네트워크 우선, 오프라인이면 캐시된 index.html
  if (req.mode === "navigate") {
    event.respondWith(
      fetch(req)
        .then(res => {
          if (res && res.ok) {
            const copy = res.clone();
            caches.open(CCL_SW_VERSION).then(c => c.put(new URL("index.html", CCL_SW_SCOPE).toString(), copy)).catch(() => {});
          }
          return res;
        })
        .catch(async () => {
          const cache = await caches.open(CCL_SW_VERSION);
          return (await cache.match(new URL("index.html", CCL_SW_SCOPE).toString())) ||
                 (await cache.match(new URL("./", CCL_SW_SCOPE).toString())) ||
                 new Response("오프라인 상태입니다.", { status: 503, headers: { "Content-Type": "text/plain; charset=utf-8" } });
        })
    );
    return;
  }

  // 3) 그 밖의 동일 출처 정적 자산 — 캐시 우선 + 백그라운드 갱신
  event.respondWith(
    caches.match(req).then(cached => {
      const network = fetch(req)
        .then(res => {
          if (res && res.ok) {
            const copy = res.clone();
            caches.open(CCL_SW_VERSION).then(c => c.put(req, copy)).catch(() => {});
          }
          return res;
        })
        .catch(() => cached);
      return cached || network;
    })
  );
});
