"use client";

import { useEffect, useState } from "react";
import { fetchHealth, type Health } from "@/lib/api";

const POLL_MS = 5000;

export default function HealthBadge() {
  const [health, setHealth] = useState<Health | null>(null);
  const [reachable, setReachable] = useState(true);

  useEffect(() => {
    let alive = true;
    const poll = async () => {
      const h = await fetchHealth();
      if (!alive) return;
      setReachable(h !== null);
      if (h) setHealth(h);
    };
    poll();
    const id = setInterval(poll, POLL_MS);
    return () => {
      alive = false;
      clearInterval(id);
    };
  }, []);

  const status = !reachable ? "DOWN" : health?.status ?? "…";
  const detail = !reachable
    ? "API에 연결할 수 없음"
    : health?.reasons.length
      ? health.reasons.join(", ")
      : health
        ? `마지막 수신 ${health.collector?.last_msg_age_s ?? "—"}초 전 · 미처리 ${health.stream.lag ?? "—"}건`
        : "확인 중";

  return (
    <div className={`badge badge-${status.toLowerCase()}`} title={detail} role="status" aria-live="polite">
      <span className="dot" />
      <span className="label">{status}</span>
      <span className="detail">{detail}</span>
    </div>
  );
}
