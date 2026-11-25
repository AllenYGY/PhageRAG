export function normalizeLightRagText(raw: string, splitSep = true): string {
  if (!raw) return "";
  const normalized = raw.replace(/\r\n/g, "\n").trim();
  if (!splitSep || !/<\|?sep\|?>|&lt;\|?sep\|?&gt;/i.test(normalized)) {
    return normalized;
  }
  const parts = normalized
    .split(/\s*(?:<\|?sep\|?>|&lt;\|?sep\|?&gt;)\s*/gi)
    .map((part) => part.trim())
    .filter(Boolean);
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const part of parts) {
    const key = part.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    unique.push(part);
  }
  if (unique.length <= 1) {
    return unique[0] ?? "";
  }
  return unique.map((part) => `- ${part}`).join("\n");
}

export function resolveMarkdownImageSrc(rawSrc: string, documentFilePath?: string): string | null {
  const trimmed = rawSrc.trim().replace(/^<|>$/g, "");
  if (!trimmed) return null;
  if (/^https?:\/\//i.test(trimmed) || /^data:image\/(png|jpe?g|webp|gif);base64,/i.test(trimmed)) {
    return trimmed;
  }
  if (/^[a-z][a-z0-9+.-]*:/i.test(trimmed)) {
    return null;
  }
  const params = new URLSearchParams({ path: trimmed });
  if (documentFilePath) {
    params.set("file_path", documentFilePath);
  }
  return `/api/documents/assets?${params.toString()}`;
}

export function sanitizeLinkHref(rawHref: string): string | null {
  const trimmed = rawHref.trim().replace(/^<|>$/g, "");
  if (!trimmed) return null;
  if (/^(https?:|mailto:)/i.test(trimmed)) {
    return trimmed;
  }
  return null;
}
