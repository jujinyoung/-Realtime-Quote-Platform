import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // 화면 녹화·데모에 Next.js 개발 표시 아이콘이 끼지 않게 끈다
  devIndicators: false,
  cacheComponents: true,
  partialPrefetching: true,
};

export default nextConfig;
