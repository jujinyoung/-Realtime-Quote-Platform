"use client";

import { useCallback, useState } from "react";
import { type CandleMsg, type Code } from "@/lib/api";
import { useQuoteStream } from "@/lib/useQuoteStream";
import CandleChart from "./CandleChart";
import HealthBadge from "./HealthBadge";
import QuoteBoard from "./QuoteBoard";

const STREAM_LABEL = {
  connecting: "연결 중",
  open: "실시간",
  reconnecting: "재연결 중",
  unauthorized: "API 키 오류",
} as const;

export default function Dashboard() {
  const [selected, setSelected] = useState<Code>("KRW-BTC");
  // 종목별로 마지막 분봉을 따로 둔다. 하나로 두면 같은 렌더 사이에 다른 종목 메시지가 덮어쓴다.
  const [live, setLive] = useState<Partial<Record<Code, CandleMsg>>>({});
  const onCandle = useCallback((c: CandleMsg) => setLive((prev) => ({ ...prev, [c.code]: c })), []);
  const { quotes, status } = useQuoteStream(onCandle);

  return (
    <main className="page">
      <header className="top">
        <div>
          <h1>실시간 시세</h1>
          <p className="sub">
            업비트 체결 → 수집기 → Redis Streams → 1분봉 집계 → REST·WebSocket
          </p>
        </div>
        <div className="top-right">
          <span className={`stream stream-${status}`}>WS {STREAM_LABEL[status]}</span>
          <HealthBadge />
        </div>
      </header>

      <section className="grid">
        <div className="panel">
          <h2>시세판</h2>
          <QuoteBoard quotes={quotes} selected={selected} onSelect={setSelected} />
          <p className="hint">종목을 누르면 오른쪽 차트가 바뀝니다. 상승 빨강, 하락 파랑.</p>
        </div>
        <div className="panel">
          <h2>
            {selected.replace("KRW-", "")} <span className="muted">1분봉 · KST</span>
          </h2>
          <CandleChart code={selected} live={live[selected] ?? null} />
        </div>
      </section>

      <footer className="foot">
        데이터: 업비트 공개 API. 데모 목적으로만 사용하며 재배포하지 않습니다.
      </footer>
    </main>
  );
}
