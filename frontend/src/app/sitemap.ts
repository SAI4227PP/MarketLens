import type { MetadataRoute } from "next";

export default function sitemap(): MetadataRoute.Sitemap {
  const base = "https://marketlens.local";
  const now = new Date();

  return [
    { url: `${base}/`, lastModified: now, changeFrequency: "daily", priority: 1 },
    { url: `${base}/overview`, lastModified: now, changeFrequency: "daily", priority: 0.95 },
    { url: `${base}/market`, lastModified: now, changeFrequency: "daily", priority: 0.9 },
    { url: `${base}/market/terminal`, lastModified: now, changeFrequency: "daily", priority: 0.9 },
    { url: `${base}/market/screener`, lastModified: now, changeFrequency: "daily", priority: 0.85 },
    { url: `${base}/market/macro`, lastModified: now, changeFrequency: "daily", priority: 0.85 },
    { url: `${base}/research`, lastModified: now, changeFrequency: "daily", priority: 0.9 },
    { url: `${base}/research/workbench`, lastModified: now, changeFrequency: "daily", priority: 0.85 },
    { url: `${base}/research/correlation`, lastModified: now, changeFrequency: "daily", priority: 0.85 },
    { url: `${base}/research/risk`, lastModified: now, changeFrequency: "daily", priority: 0.85 },
    { url: `${base}/research/decay`, lastModified: now, changeFrequency: "daily", priority: 0.85 }
  ];
}
