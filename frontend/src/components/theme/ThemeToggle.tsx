"use client";

import { useTheme } from "@/components/theme/ThemeProvider";

interface ThemeToggleProps {
  className?: string;
}

export function ThemeToggle({ className }: ThemeToggleProps) {
  const { theme, toggleTheme } = useTheme();
  const isLight = theme === "light";
  const nextThemeLabel = isLight ? "Dark" : "Light";

  return (
    <button
      className={className}
      onClick={toggleTheme}
      type="button"
      aria-label={`Switch to ${nextThemeLabel.toLowerCase()} theme`}
      title={`Switch to ${nextThemeLabel} theme`}
    >
      <span aria-hidden="true" className="inline-flex">
        {isLight ? (
          <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
            <circle cx="12" cy="12" r="4.2" />
            <path d="M12 2.8V5.3M12 18.7V21.2M21.2 12H18.7M5.3 12H2.8M18.55 5.45L16.8 7.2M7.2 16.8L5.45 18.55M18.55 18.55L16.8 16.8M7.2 7.2L5.45 5.45" />
          </svg>
        ) : (
          <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
            <path d="M20.2 14.4A8.3 8.3 0 1 1 9.6 3.8A6.7 6.7 0 0 0 20.2 14.4Z" />
          </svg>
        )}
      </span>
      <span>{nextThemeLabel} Theme</span>
    </button>
  );
}
