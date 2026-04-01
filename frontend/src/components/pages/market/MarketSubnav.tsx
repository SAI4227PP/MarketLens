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
    <section className="mb-3.5 grid grid-cols-1 items-center gap-2.5 rounded-xl border border-(--border) bg-linear-to-b from-white to-[#f6f9fb] px-3 py-2.5 xl:grid-cols-[170px_1fr_auto]">
      <div className="font-['Space_Grotesk',sans-serif] text-[0.9rem] font-bold text-[#18463a]">Market Workspace</div>
      <div className="flex gap-2 overflow-auto">
        {items.map((item) => {
          const active = isActive(pathname, item.href);
          return (
            <Link
              key={item.href}
              href={item.href}
              className={active
                ? "whitespace-nowrap rounded-lg border border-[#143c33] bg-[#143c33] px-3 py-2 text-[#fff]"
                : "whitespace-nowrap rounded-lg border border-transparent bg-white px-3 py-2 text-[#49645d] hover:border-[#c5d6ce] hover:text-[#143129]"}
            >
              {item.label}
            </Link>
          );
        })}
      </div>
      <div className="text-[0.75rem] text-(--text-muted)">Mode: Institutional</div>
    </section>
  );
}
