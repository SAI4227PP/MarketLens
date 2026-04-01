# Frontend (Next.js)

## Run
1. Copy `.env.local.example` to `.env.local`
2. Install deps: `npm install`
3. Start dev server: `npm run dev`

## Backend integration
- HTTP API calls use same-origin proxy: `/api/backend/*`
- Proxy target origin env: `NEXT_PUBLIC_API_BACKEND_ORIGIN` (default `https://backend.trackeatfit.me`)
- WS base: `NEXT_PUBLIC_WS_BASE_URL` (optional; when omitted, derived from API base only when API base is absolute)

Streaming troubleshooting:
- If websocket points to localhost unexpectedly, set:
  - `NEXT_PUBLIC_WS_BASE_URL=wss://backend.trackeatfit.me`
- For local backend development, set:
  - `NEXT_PUBLIC_API_BACKEND_ORIGIN=http://localhost:8080`
  - `NEXT_PUBLIC_WS_BASE_URL=ws://localhost:8080`

Fundamentals integration note:
- Resolve `instrument_id` using `GET /v1/search?q=<symbol>` first.
- Use fundamentals endpoints with `instrument_id` (`/v1/company-profile`, `/v1/financials-reported`, `/v1/ratios`, `/v1/earnings`).
- Backend still supports `symbol` fallback, but `instrument_id` is the preferred contract.

## Structure
- `src/app`: Next.js routes + SEO metadata (`robots.ts`, `sitemap.ts`)
- `src/components/layout`: app shell and navigation
- `src/components/pages`: feature page UIs
- `src/components/charts`: chart library components (Recharts)
- `src/components/tradingview`: TradingView widget integration
- `src/lib/api`: backend endpoint client wrappers
- `src/lib/ws`: websocket stream hook
- `src/lib/utils`: value formatters and chart adapters
