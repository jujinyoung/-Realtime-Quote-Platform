import type { NextConfig } from "next";

// 운영 배포는 정적 파일로 내보내 Caddy가 직접 제공한다(메모리 1GB 서버에 Node 서버를 띄우지 않기 위해).
// 화면은 전부 클라이언트 컴포넌트라 서버 기능이 필요 없다. deploy/build-web.sh가 NEXT_OUTPUT=export로 빌드한다.
const staticExport = process.env.NEXT_OUTPUT === "export";

const nextConfig: NextConfig = {
  // 화면 녹화·데모에 Next.js 개발 표시 아이콘이 끼지 않게 끈다
  devIndicators: false,
  ...(staticExport
    ? { output: "export" as const }
    : { cacheComponents: true, partialPrefetching: true }),
};

export default nextConfig;
