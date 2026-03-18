import { ReactNode } from "react";

interface TopbarProps {
  title: string;
  subtitle: string;
  right?: ReactNode;
}

export function Topbar({ title, subtitle, right }: TopbarProps) {
  return (
    <header className="topbar">
      <div>
        <div className="page-title">{title}</div>
        <div className="page-subtitle">{subtitle}</div>
      </div>
      {right}
    </header>
  );
}
