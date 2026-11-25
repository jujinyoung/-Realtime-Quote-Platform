# web

실시간 시세 화면 (Next.js App Router + lightweight-charts). 전체 설명은 [저장소 루트 README](../README.md)를 본다.

```bash
cp .env.example .env.local   # NEXT_PUBLIC_API_KEY에 낮은 한도의 데모 키
npm install
npm run dev                  # http://localhost:3000
```

| 파일 | 역할 |
|---|---|
| `lib/api.ts` | API 클라이언트·타입·표시 형식 |
| `lib/useQuoteStream.ts` | `/v1/stream` 구독, 백오프 재연결, 4401이면 재시도 중단 |
| `components/QuoteBoard.tsx` | 시세판 (상승 빨강·하락 파랑 깜빡임) |
| `components/CandleChart.tsx` | 1분봉 차트 (REST 초기 로드 → WS로 마지막 봉 갱신, KST 표시) |
| `components/HealthBadge.tsx` | `/health` 5초 폴링 |
