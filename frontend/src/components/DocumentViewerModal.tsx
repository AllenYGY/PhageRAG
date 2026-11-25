import { useEffect, useRef, useState } from "react";

import { api } from "../api";
import { useLocale } from "../locale";
import type { DocumentDetail, DocumentLookupTarget } from "../types";
import { MarkdownRenderer } from "./MarkdownRenderer";
import "./document-viewer.css";

interface Props {
  target: DocumentLookupTarget | null;
  onClose: () => void;
}

export function DocumentViewerModal({ target, onClose }: Props) {
  const { t, formatNumber } = useLocale();
  const [doc, setDoc] = useState<DocumentDetail | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [viewMode, setViewMode] = useState<"rendered" | "raw">("rendered");
  const highlightedRef = useRef<HTMLElement | null>(null);

  useEffect(() => {
    if (!target) {
      setDoc(null);
      setError(null);
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    setDoc(null);
    setViewMode("rendered");
    void api
      .lookupDocument(target, controller.signal)
      .then((loaded) => {
        setDoc(loaded);
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        setError(
          err instanceof Error
            ? err.message
            : t("无法加载关联文档内容。", "Could not load the linked document.")
        );
      })
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });
    return () => controller.abort();
  }, [target, t]);

  useEffect(() => {
    if (!target) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [target, onClose]);

  useEffect(() => {
    if (doc && target?.highlightChunkId && highlightedRef.current) {
      highlightedRef.current.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  }, [doc, target?.highlightChunkId, viewMode]);

  if (!target) return null;

  return (
    <div
      className="doc-modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-labelledby="doc-viewer-title"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <div className="doc-modal-panel">
        <header className="doc-modal-header">
          <div className="doc-modal-heading">
            <span className="doc-modal-kicker">
              {t("关联源文档 · Markdown 渲染", "Linked source document · Markdown")}
            </span>
            <h2 id="doc-viewer-title">
              {doc?.title || target.filePath || target.documentId || t("文档查看器", "Document viewer")}
            </h2>
            {doc && (
              <div className="doc-modal-meta">
                <span>{t("文件", "File")}: <code>{doc.file_path}</code></span>
                <span>{t("分片", "Shard")}: <code>{doc.shard_id}</code></span>
                <span>{t("片段数", "Chunks")}: <strong>{formatNumber(doc.chunk_count)}</strong></span>
              </div>
            )}
          </div>
          <div className="doc-modal-actions">
            {doc && (
              <div className="doc-mode-toggle" role="group" aria-label={t("文档视图模式", "Document view mode")}>
                <button
                  type="button"
                  className={viewMode === "rendered" ? "active" : ""}
                  onClick={() => setViewMode("rendered")}
                >
                  {t("Markdown 渲染", "Rendered")}
                </button>
                <button
                  type="button"
                  className={viewMode === "raw" ? "active" : ""}
                  onClick={() => setViewMode("raw")}
                >
                  {t("原文", "Raw")}
                </button>
              </div>
            )}
            <button type="button" className="doc-modal-close" onClick={onClose}>
              {t("关闭", "Close")}
            </button>
          </div>
        </header>

        <div className="doc-modal-content">
          {loading && (
            <p className="doc-modal-status" role="status">
              {t("正在加载关联文档…", "Loading linked document…")}
            </p>
          )}
          {error && (
            <div className="error-banner" role="alert">
              <span>{error}</span>
            </div>
          )}
          {doc && viewMode === "rendered" && (
            <div className="doc-chunks-flow">
              {doc.chunks.map((chunk) => {
                const isHighlighted =
                  Boolean(target.highlightChunkId) && chunk.chunk_id === target.highlightChunkId;
                return (
                  <section
                    key={chunk.chunk_id}
                    ref={isHighlighted ? highlightedRef : null}
                    className={isHighlighted ? "doc-chunk-section highlighted" : "doc-chunk-section"}
                  >
                    {isHighlighted && (
                      <div className="doc-chunk-badge">
                        {t("当前定位证据片段", "Matched evidence chunk")} · <code>{chunk.chunk_id}</code>
                      </div>
                    )}
                    <MarkdownRenderer
                      markdown={chunk.content}
                      documentFilePath={doc.file_path}
                    />
                  </section>
                );
              })}
            </div>
          )}
          {doc && viewMode === "raw" && (
            <pre className="doc-raw-source">{doc.content_markdown}</pre>
          )}
        </div>
      </div>
    </div>
  );
}
