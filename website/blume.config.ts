import { routeByBrowserLanguage, typeTableDetailsIds } from "@tai-kun/blume-integrations";
import { defineConfig } from "blume";
import { orama } from "blume/search";

export default defineConfig({
  title: "callonce",
  description:
    "Single-flight execution deduplication with caching, waiter reference-counted cancellation, generation tracking, panic recovery, and reentrancy detection for Go.",
  integrations: [routeByBrowserLanguage(), typeTableDetailsIds()],
  content: {
    root: "docs",
  },
  i18n: {
    defaultLocale: "ja",
    locales: [
      { code: "ja", label: "日本語" },
      { code: "en", label: "English" },
    ],
  },
  search: orama(),
  theme: {
    accent: "blue",
    mode: "system",
  },
  deployment: {
    site: "https://tai-kun.github.io/callonce",
  },
  footer: {
    links: [
      {
        label: { ja: "GitHub", en: "GitHub" },
        href: "https://github.com/tai-kun/callonce",
      },
    ],
  },
});
