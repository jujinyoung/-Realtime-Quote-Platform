"use client";

import { useEffect, useRef, useState } from "react";
import { API_KEY, CODES, type CandleMsg, type Code, type Quote, WS_BASE } from "./api";

export type Direction = "up" | "down" | "flat";
export type QuoteState = { quote: Quote; direction: Direction; tick: number };
export type StreamStatus = "connecting" | "open" | "reconnecting" | "unauthorized";

/**
 * /v1/stream 구독. 끊기면 지수 백오프(1→10초)로 다시 붙는다.
 * 키가 틀려 4401로 닫히면 재시도해도 소용없으므로 멈춘다.
 */
export function useQuoteStream(onCandle: (c: CandleMsg) => void) {
  const [quotes, setQuotes] = useState<Partial<Record<Code, QuoteState>>>({});
  const [status, setStatus] = useState<StreamStatus>("connecting");
  const onCandleRef = useRef(onCandle);

  useEffect(() => {
    onCandleRef.current = onCandle;
  }, [onCandle]);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let attempt = 0;
    let stopped = false;

    const connect = () => {
      ws = new WebSocket(`${WS_BASE}/v1/stream`);
      ws.onopen = () => {
        // 키는 URL이 아니라 첫 메시지로 보낸다(URL은 접근 로그에 남는다)
        ws?.send(JSON.stringify({ api_key: API_KEY, codes: CODES }));
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === "subscribed") {
          attempt = 0;
          setStatus("open");
        } else if (msg.type === "quote") {
          const q = msg as Quote & { type: string };
          setQuotes((prev) => {
            const before = prev[q.code];
            // 같은 체결이 다시 오거나(스냅샷) 더 오래된 체결이면 무시한다
            if (before && before.quote.ts > q.ts) return prev;
            if (before && before.quote.sid === q.sid) return prev;
            const p = Number(q.price);
            const b = before ? Number(before.quote.price) : p;
            const direction: Direction = p > b ? "up" : p < b ? "down" : "flat";
            return { ...prev, [q.code]: { quote: q, direction, tick: (before?.tick ?? 0) + 1 } };
          });
        } else if (msg.type === "candle") {
          onCandleRef.current(msg as CandleMsg);
        }
      };
      ws.onclose = (ev) => {
        if (stopped) return;
        if (ev.code === 4401) {
          setStatus("unauthorized");
          return;
        }
        setStatus("reconnecting");
        const delay = Math.min(10_000, 1000 * 2 ** attempt) * (0.5 + Math.random() / 2);
        attempt += 1;
        timer = setTimeout(connect, delay);
      };
    };

    connect();
    return () => {
      stopped = true;
      clearTimeout(timer);
      ws?.close();
    };
  }, []);

  return { quotes, status };
}
