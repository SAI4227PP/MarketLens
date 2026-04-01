import { ReactNode } from "react";

interface TopbarProps {
  title: string;
  subtitle: string;
  right?: ReactNode;
}

export function Topbar({ title, subtitle, right }: TopbarProps) {
  return (
    <header className="mb-4 flex items-center justify-between gap-2.5">
      <div>
        <div className="font-['Space_Grotesk',sans-serif] text-[1.35rem] font-bold">{title}</div>
        <div className="text-[0.9rem] text-(--text-muted)">{subtitle}</div>
      </div>
      {right}
    </header>
  );
}
