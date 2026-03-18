# Frontend (Next.js)

## Run
1. Copy `.env.local.example` to `.env.local`
2. Install deps: `npm install`
3. Start dev server: `npm run dev`

## Backend integration
- API base: `NEXT_PUBLIC_API_BASE_URL` (default `http://localhost:8080`)
- WS base: `NEXT_PUBLIC_WS_BASE_URL` (default `ws://localhost:8080`)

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
