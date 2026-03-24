import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  reactStrictMode: true,
  poweredByHeader: false,
  allowedDevOrigins: ["127.0.0.1", "localhost", "10.11.243.60", "10.110.160.60", "172.29.128.1"],
  async rewrites() {
    const backendBaseRaw =
      process.env.NEXT_PUBLIC_API_BACKEND_ORIGIN?.trim() || "https://backend.trackeatfit.me";
    const backendBase = backendBaseRaw.replace(/\/+$/, "").replace(/\/v1$/, "");
    return [
      {
        source: "/api/backend/:path*",
        destination: `${backendBase}/:path*`
      }
    ];
  }
};

export default nextConfig;
