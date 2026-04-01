"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const items = [
  { href: "/research", label: "Desk" },
  { href: "/research/workbench", label: "Workbench" },
  { href: "/research/correlation", label: "Correlation" },
  { href: "/research/risk", label: "Risk" },
  { href: "/research/decay", label: "Decay" }
];

function isActive(pathname: string, href: string) {
  if (href === "/research") {
    return pathname === "/research";
  }
  return pathname === href || pathname.startsWith(`${href}/`);
}

export function ResearchSubnav() {
  const pathname = usePathname();

  return (
    <div className="mb-3.5 flex gap-2 overflow-auto rounded-xl border border-(--border) bg-linear-to-b from-white to-[#f6f9fb] p-2.5">
      {items.map((item) => {
        const active = isActive(pathname, item.href);
        return (
          <Link
            key={item.href}
            href={item.href}
            className={active
              ? "whitespace-nowrap rounded-lg border border-[#2a6f97] bg-[#2a6f97] px-3 py-2 text-white"
              : "whitespace-nowrap rounded-lg border border-transparent px-3 py-2 text-(--text-muted) hover:border-(--border) hover:bg-white hover:text-(--text)"}
          >
            {item.label}
          </Link>
        );
      })}
    </div>
  );
}
