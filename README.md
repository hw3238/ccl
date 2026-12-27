# CCL — CRT Chart Lab 실시간 코인 뉴스 (GitHub Pages 웹 · PWA)

`crt_chart_lab` 이용자를 위한 실시간 코인 뉴스: 공개 RSS·거래소 공지·공개 API를 모아 **한국어 번역 · 호재/악재 키워드 추정 · 원문 발췌 요약 · 중복 병합 · 워치리스트/키워드 알림**을 제공합니다. 가짜/데모 뉴스 0건.

- 라이브: **https://hw3238.github.io/ccl/**
- 저장소: https://github.com/hw3238/ccl (PUBLIC)
- 터미널: https://hw3238.github.io/Crtchartlab/

## 구조

| 경로 | 역할 |
|---|---|
| `index.html` | 정적 웹·PWA 본체 (소프트 라이트 파스텔 기본 + 다크 파스텔 토글, 390px 우선 / 1280px 대응) |
| `data/news.json` | 최신 60건 스냅샷 (11개 소스 · 실측 latency/lag · 번역 · 근거 키워드 · 신뢰도 · 관련 묶음) |
| `scripts/build_news.py` | 스냅샷 빌더 — `ccl-miniapp/app.py`의 수집·번역·분류·발췌 요약·중복 병합 로직을 Flask 없이 독립 실행 |
| `.github/workflows/update-news.yml` | 20분 cron(`*/20 * * * *`) + `workflow_dispatch` 자동 갱신 |
| `manifest.webmanifest` · `sw.js` · `icons/` · `icon.svg` | PWA 설치·오프라인 캐시(`data/news.json` 네트워크 우선 → 캐시 폴백) |
| `fonts/` | 자체 호스팅 폰트 — SUIT Variable · Plus Jakarta Sans · JetBrains Mono (모두 OFL) |

## 데이터 갱신 이중 구조

1. **정적 스냅샷 `data/news.json`** — GitHub Actions가 20분마다 `scripts/build_news.py`로 재생성(또는 로컬 실행: `python3 scripts/build_news.py`).
2. **브라우저 실시간 보강** — 페이지가 열리면 CORS를 허용한 피드(`Bitcoin.com News` RSS — `Access-Control-Allow-Origin: *`, 실측 6/6회 200)를 브라우저가 직접 호출해, 스냅샷에 없는 새 기사를 영문 원문 그대로(제목·발췌 160~220자, 키워드 분류) 최신순으로 보강합니다(스냅샷 균형 유지, 총 60건).
   - CORS 차단·시간 초과·실패는 **조용히 스냅샷으로 폴백**하고, `소스 상태` 패널의 “브라우저 직접 실시간 시도” 표에 `실시간 수신 / CORS 차단 → 스냅샷 / 실패 → 스냅샷`으로 정직하게 표시합니다.
   - CryptoPotato도 CORS(`*`)를 허용하지만 연속 요청 시 429(ACAO 헤더 없음)가 잦아 브라우저 직접 호출에서는 제외했습니다.
   - 나머지 10개 소스(거래소 공지 3 · 글로벌/국내 피드 6 · Coinness 속보)는 서버(GitHub Actions)에서만 수집되므로 스냅샷을 사용합니다.

## 소스 (11개, 모두 무료·키 없음)

- **Tier 0 거래소 공지**: 빗썸 `api.bithumb.com/v1/notices`, 바이낸스 bapi 공지(catalog 49/48/161), OKX v5 announcements(`Accept-Language: en-US`)
- **Tier 1 주요 피드**: CoinMarketCap News content API, CoinSpeaker RSS, Google News EN(`when:1d`), U.Today RSS, Bitcoin.com News RSS, 블록미디어 RSS, Google News KR(`when:1d`)
- **Tier 2 초고속 속보**: Coinness Live Feed KO (`api.coinness.com/feed/v3/breaking-news?languageCode=ko&limit=30`, `속보·미확인` 라벨)

## 번역 · 분류 · 요약

- 번역: Google Translate gtx(비공식, 배치 3병렬 + SQLite 해시 캐시) → 실패 시 MyMemory(제목만, 호출 상한) → 실패 시 원문 표시. LLM API 키 없음.
- 분류: 결정론적 키워드 점수제(강 ±2 / 약 ±1, net ≥ ±2만 호재/악재, `추정` 배지 + 신뢰도 + 근거 키워드).
- 요약: 원문 앞부분을 발췌한 **원문 발췌 요약**(160~220자). 가공·해석 없음.

## 제약

- Upbit 공지 API·Bybit은 이 환경(해외 IP)에서 403 → 미포함.
- 비공식/내부 엔드포인트(CoinMarketCap content API, Coinness feed, Binance bapi, OKX v5, gtx)는 변경·차단 가능성 전제. 상업적 재배포 전 약관 확인 필요.
- 브라우저 실시간 보강 기사는 번역을 거치지 않아 영문 원문만 표시합니다.
