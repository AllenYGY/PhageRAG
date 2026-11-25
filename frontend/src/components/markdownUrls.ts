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
