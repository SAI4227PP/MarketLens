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
    <div className="research-subnav">
      {items.map((item) => {
        const active = isActive(pathname, item.href);
        return (
          <Link key={item.href} href={item.href} className={`research-tab${active ? " active" : ""}`}>
            {item.label}
          </Link>
        );
      })}
    </div>
  );
}
