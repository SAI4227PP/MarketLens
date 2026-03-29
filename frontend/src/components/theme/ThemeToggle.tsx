"use client";

import { useTheme } from "@/components/theme/ThemeProvider";

interface ThemeToggleProps {
  className?: string;
}

export function ThemeToggle({ className }: ThemeToggleProps) {
  const { theme, toggleTheme } = useTheme();

  return (
    <button className={className} onClick={toggleTheme} type="button" aria-label="Toggle theme">
      {theme === "light" ? "Dark" : "Light"} Theme
    </button>
  );
}
