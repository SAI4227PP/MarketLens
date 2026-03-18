"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const items = [
  { href: "/market", label: "Desk" },
  { href: "/market/terminal", label: "Execution" },
  { href: "/market/screener", label: "Screener" },
  { href: "/market/macro", label: "Macro Intel" }
];

function isActive(pathname: string, href: string) {
  if (href === "/market") {
    return pathname === "/market";
  }
  return pathname === href || pathname.startsWith(`${href}/`);
}

export function MarketSubnav() {
  const pathname = usePathname();

  return (
    <section className="market-subnav-wrap">
      <div className="market-subnav-title">Market Workspace</div>
      <div className="market-subnav">
        {items.map((item) => {
          const active = isActive(pathname, item.href);
          return (
            <Link key={item.href} href={item.href} className={`market-tab${active ? " active" : ""}`}>
              {item.label}
            </Link>
          );
        })}
      </div>
      <div className="market-subnav-meta">Mode: Institutional</div>
    </section>
  );
}
