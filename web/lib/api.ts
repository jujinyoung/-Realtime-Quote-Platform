// 백엔드 API 클라이언트와 공용 타입.
// 가격·수량·sid는 서버가 문자열로 준다(정밀도 보존). 화면 표시와 차트에만 숫자로 바꾼다.

export const API_BASE = process.env.NEXT_PUBLIC_API_BASE ?? "http://127.0.0.1:8000";
export const WS_BASE = process.env.NEXT_PUBLIC_WS_BASE ?? "ws://127.0.0.1:8000";
export const API_KEY = process.env.NEXT_PUBLIC_API_KEY ?? "";

export const CODES = ["KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE"] as const;
export type Code = (typeof CODES)[number];

// lightweight-charts는 시간을 UTC로 표시한다. KST로 보이게 9시간을 더해서 넘긴다.
export const KST_OFFSET_S = 9 * 3600;

export type Quote = {
  code: Code;
  price: string;
  volume: string;
  ts: number; // 체결 시각 (UTC ms)
  sid: string;
  ask_bid: "ASK" | "BID" | null;
};

export type CandleMsg = {
  code: Code;
  bucket: number; // 분 시작 (UTC ms)
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
  trade_count: number;
};

export type CandleRow = {
  t: number; // 분 시작 (UTC epoch 초)
  time: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
  trade_count: number;
};

export type Health = {
  status: "OK" | "DEGRADED" | "DOWN";
  reasons: string[];
  collector: { connected: boolean; last_msg_age_s: number | null; reconnect_count: number | null } | null;
  last_tick_age_s: Record<string, number | null>;
  stream: { length: number | null; pending: number | null; lag: number | null };
  processor: { late_count: number | null; dup_count: number | null; commit_failing: boolean } | null;
  distribution: { subscribers: number; conflated_count: number; dropped_clients: number };
};

export async function fetchCandles(code: Code, limit = 200, signal?: AbortSignal): Promise<CandleRow[]> {
  const res = await fetch(`${API_BASE}/v1/candles/1m?code=${code}&limit=${limit}`, {
    headers: { "X-API-Key": API_KEY },
    signal,
  });
  if (!res.ok) {
    const retry = res.headers.get("Retry-After");
    throw new Error(res.status === 429 ? `호출 한도 초과 (${retry}초 후 재시도)` : `분봉 조회 실패 (${res.status})`);
  }
  return (await res.json()).data;
}

export async function fetchHealth(signal?: AbortSignal): Promise<Health | null> {
  try {
    const res = await fetch(`${API_BASE}/health`, { signal, cache: "no-store" });
    // DOWN이면 503이지만 본문은 그대로 온다
    return await res.json();
  } catch {
    return null; // API 자체에 닿지 못함
  }
}

const krw = new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 0 });
const small = new Intl.NumberFormat("ko-KR", { maximumFractionDigits: 4 });

export function formatPrice(price: string): string {
  const n = Number(price);
  return n >= 100 ? krw.format(n) : small.format(n);
}

// ko-KR 로케일은 "22시 8분 27초"로 길게 나와서 표에서 줄이 바뀐다. 시세판 관례대로 HH:MM:SS로 쓴다.
const kstTime = new Intl.DateTimeFormat("en-GB", {
  timeZone: "Asia/Seoul",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
});

export function formatKstTime(ms: number): string {
  return kstTime.format(new Date(ms));
}
