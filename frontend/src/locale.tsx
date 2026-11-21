import { createContext, useContext, useEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";

type Locale = "zh-CN" | "en";
export type Message = readonly [zh: string, en: string];

const STORAGE_KEY = "lightrag-atlas-language";

function supportedLocale(value: string | null): Locale | undefined {
  return value === "en" || value === "zh-CN" ? value : undefined;
}

function initialLocale(): Locale {
  const requested = supportedLocale(new URLSearchParams(window.location.search).get("lang"));
  if (requested) return requested;
  try {
    return supportedLocale(window.localStorage.getItem(STORAGE_KEY)) ?? "zh-CN";
  } catch {
    return "zh-CN";
  }
}

interface LocaleContextValue {
  locale: Locale;
  setLocale: (locale: Locale) => void;
  t: (zh: string, en: string) => string;
  message: (copy: Message) => string;
  formatNumber: (value?: number) => string;
}

const LocaleContext = createContext<LocaleContextValue | null>(null);

export function LocaleProvider({ children }: { children: ReactNode }) {
  const [locale, setLocale] = useState(initialLocale);
  useEffect(() => {
    document.documentElement.lang = locale;
    document.title = locale === "en" ? "PhageRAG Knowledge Atlas" : "PhageRAG 知识图谱";
  }, [locale]);

  const value = useMemo<LocaleContextValue>(() => {
    const numbers = new Intl.NumberFormat(locale);
    return {
      locale,
      setLocale(nextLocale) {
        setLocale(nextLocale);
        const url = new URL(window.location.href);
        url.searchParams.set("lang", nextLocale);
        window.history.replaceState(window.history.state, "", url);
        try {
          window.localStorage.setItem(STORAGE_KEY, nextLocale);
        } catch {
          // The URL still carries the selected language when storage is unavailable.
        }
      },
      t: (zh, en) => locale === "en" ? en : zh,
      message: (copy) => copy[locale === "en" ? 1 : 0],
      formatNumber: (value) => numbers.format(value ?? 0)
    };
  }, [locale]);

  return <LocaleContext.Provider value={value}>{children}</LocaleContext.Provider>;
}

export function useLocale(): LocaleContextValue {
  const locale = useContext(LocaleContext);
  if (!locale) throw new Error("LocaleProvider is required");
  return locale;
}
