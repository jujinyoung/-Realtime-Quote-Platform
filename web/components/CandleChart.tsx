"use client";

import {
  CandlestickSeries,
  ColorType,
  createChart,
  type IChartApi,
  type ISeriesApi,
  type UTCTimestamp,
} from "lightweight-charts";
import { useEffect, useRef, useState } from "react";
import { type CandleMsg, type CandleRow, type Code, fetchCandles, formatPrice, KST_OFFSET_S } from "@/lib/api";

const UP = "#e5484d"; // 한국 관례: 상승 빨강
const DOWN = "#3b82f6"; // 하락 파랑

type Props = { code: Code; live: CandleMsg | null };

function toBar(t: number, c: Pick<CandleRow, "open" | "high" | "low" | "close">) {
  return {
    time: (t + KST_OFFSET_S) as UTCTimestamp,
    open: Number(c.open),
    high: Number(c.high),
    low: Number(c.low),
    close: Number(c.close),
  };
}

export default function CandleChart({ code, live }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const series = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const lastTime = useRef<number>(0);
  // 오류를 종목과 함께 둔다: 종목을 바꾸면 이전 종목의 오류는 자연히 안 보인다
  const [error, setError] = useState<{ code: Code; message: string } | null>(null);

  // 차트는 한 번만 만든다
  useEffect(() => {
    if (!box.current) return;
    const c = createChart(box.current, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: "#9aa4b2",
        fontFamily: "var(--font-geist-mono), monospace",
      },
      grid: { vertLines: { color: "#1f2632" }, horzLines: { color: "#1f2632" } },
      rightPriceScale: { borderColor: "#2a3240" },
      timeScale: { borderColor: "#2a3240", timeVisible: true, secondsVisible: false },
      crosshair: { mode: 0 },
      localization: { priceFormatter: (p: number) => formatPrice(String(p)) },
    });
    series.current = c.addSeries(CandlestickSeries, {
      upColor: UP,
      downColor: DOWN,
      borderUpColor: UP,
      borderDownColor: DOWN,
      wickUpColor: UP,
      wickDownColor: DOWN,
      priceFormat: { type: "price", precision: 0, minMove: 1 },
    });
    chart.current = c;
    return () => {
      c.remove();
      chart.current = null;
      series.current = null;
    };
  }, []);

  // 종목이 바뀌면 REST로 최근 분봉을 불러온다
  useEffect(() => {
    const ctrl = new AbortController();
    fetchCandles(code, 200, ctrl.signal)
      .then((rows) => {
        setError(null);
        const s = series.current;
        if (!s) return;
        const small = rows.length > 0 && Number(rows[rows.length - 1].close) < 100;
        s.applyOptions({
          priceFormat: small ? { type: "price", precision: 3, minMove: 0.001 } : { type: "price", precision: 0, minMove: 1 },
        });
        s.setData(rows.map((r) => toBar(r.t, r)));
        lastTime.current = rows.length ? rows[rows.length - 1].t : 0;
        chart.current?.timeScale().scrollToRealTime();
      })
      .catch((e: Error) => {
        if (e.name !== "AbortError") setError({ code, message: e.message });
      });
    return () => ctrl.abort();
  }, [code]);

  // 이후에는 WebSocket으로 받은 분봉으로 마지막 봉을 갱신한다
  useEffect(() => {
    if (!live || live.code !== code || !series.current) return;
    const t = live.bucket / 1000;
    if (t < lastTime.current) return; // 차트는 과거 봉 갱신을 받지 않는다
    series.current.update(toBar(t, live));
    lastTime.current = t;
  }, [live, code]);

  return (
    <div className="chart-wrap">
      <div ref={box} className="chart" />
      {error?.code === code && <div className="chart-error">{error.message}</div>}
    </div>
  );
}
