import type { Metadata } from "next";
import "@/app/globals.css";
import { Sidebar } from "@/components/layout/Sidebar";
import { ThemeProvider } from "@/components/theme/ThemeProvider";

export const metadata: Metadata = {
  metadataBase: new URL("https://marketlens.local"),
  title: {
    default: "MarketLens Frontend",
    template: "%s | MarketLens"
  },
  description:
    "MarketLens quantitative analytics frontend with real-time stream views, trading charts, research engines, and portfolio diagnostics.",
  keywords: [
    "quantitative research",
    "market analytics",
    "portfolio risk",
    "algorithmic trading",
    "tradingview"
  ],
  openGraph: {
    title: "MarketLens Frontend",
    description:
      "Realtime and research dashboard for MarketLens backend engines.",
    type: "website"
  },
  robots: {
    index: true,
    follow: true
  }
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body>
        <ThemeProvider>
          <div className="block min-h-screen">
            <Sidebar />
            <main className="p-5">{children}</main>
          </div>
        </ThemeProvider>
      </body>
    </html>
  );
}

