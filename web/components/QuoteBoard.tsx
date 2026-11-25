"use client";

import { CODES, type Code, formatKstTime, formatPrice } from "@/lib/api";
import type { QuoteState } from "@/lib/useQuoteStream";

type Props = {
  quotes: Partial<Record<Code, QuoteState>>;
  selected: Code;
  onSelect: (code: Code) => void;
};

export default function QuoteBoard({ quotes, selected, onSelect }: Props) {
  return (
    <table className="board">
      <thead>
        <tr>
          <th>종목</th>
          <th className="num">현재가</th>
          <th className="num">체결량</th>
          <th className="num">체결 시각 (KST)</th>
        </tr>
      </thead>
      <tbody>
        {CODES.map((code) => {
          const s = quotes[code];
          return (
            <tr
              key={code}
              className={code === selected ? "selected" : undefined}
              onClick={() => onSelect(code)}
              aria-selected={code === selected}
            >
              <td className="code">
                <span className="symbol">{code.replace("KRW-", "")}</span>
                <span className="market">KRW</span>
              </td>
              {/* tick이 바뀔 때마다 key가 바뀌어 깜빡임 애니메이션이 다시 실행된다 */}
              <td key={s?.tick} className={`num price ${s ? `dir-${s.direction} flash-${s.direction}` : ""}`}>
                {s ? formatPrice(s.quote.price) : "—"}
              </td>
              <td className="num muted">{s ? Number(s.quote.volume).toLocaleString("ko-KR", { maximumFractionDigits: 4 }) : "—"}</td>
              <td className="num muted">{s ? formatKstTime(s.quote.ts) : "—"}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}
