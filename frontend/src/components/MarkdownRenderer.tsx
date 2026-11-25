import { Fragment, ReactNode, useState } from "react";

import {
  normalizeLightRagText,
  resolveMarkdownImageSrc,
  sanitizeLinkHref
} from "./markdownUrls";

interface Props {
  markdown: string;
  documentFilePath?: string;
  compact?: boolean;
  splitSep?: boolean;
}

function MarkdownImage({
  alt,
  rawSrc,
  documentFilePath
}: {
  alt: string;
  rawSrc: string;
  documentFilePath?: string;
}) {
  const [failed, setFailed] = useState(false);
  const resolved = resolveMarkdownImageSrc(rawSrc, documentFilePath);
  if (!resolved || failed) {
    return (
      <span className="md-image-fallback" role="img" aria-label={alt || rawSrc}>
        <strong>{alt || "Image"}</strong>
        <code>{rawSrc}</code>
      </span>
    );
  }
  return (
    <figure className="md-figure">
      <img
        src={resolved}
        alt={alt || "Document figure"}
        loading="lazy"
        onError={() => setFailed(true)}
      />
      {alt && <figcaption>{alt}</figcaption>}
    </figure>
  );
}

const INLINE_PATTERN =
  /!\[([^\]]*)\]\(([^)\s]+(?:\s+"[^"]*")?)\)|\[([^\]]+)\]\(([^)\s]+)\)|`([^`]+)`|\*\*([^*]+)\*\*|__([^_]+)__|\*([^*\n]+)\*|_([^_\n]+)_|~~([^~]+)~~/g;

function renderInline(text: string, documentFilePath?: string, keyPrefix = "in"): ReactNode[] {
  const nodes: ReactNode[] = [];
  let cursor = 0;
  let tokenIndex = 0;
  INLINE_PATTERN.lastIndex = 0;
  let match: RegExpExecArray | null = INLINE_PATTERN.exec(text);
  while (match !== null) {
    if (match.index > cursor) {
      nodes.push(text.slice(cursor, match.index));
    }
    const key = `${keyPrefix}-${tokenIndex++}`;
    if (match[2] !== undefined) {
      const rawSrc = match[2].replace(/\s+"[^"]*"$/, "");
      nodes.push(
        <MarkdownImage
          key={key}
          alt={match[1] || ""}
          rawSrc={rawSrc}
          documentFilePath={documentFilePath}
        />
      );
    } else if (match[3] !== undefined && match[4] !== undefined) {
      const safeHref = sanitizeLinkHref(match[4]);
      nodes.push(
        safeHref ? (
          <a key={key} href={safeHref} target="_blank" rel="noreferrer noopener">
            {match[3]}
          </a>
        ) : (
          <span key={key}>{match[3]}</span>
        )
      );
    } else if (match[5] !== undefined) {
      nodes.push(<code key={key}>{match[5]}</code>);
    } else if (match[6] !== undefined || match[7] !== undefined) {
      nodes.push(<strong key={key}>{match[6] ?? match[7]}</strong>);
    } else if (match[8] !== undefined || match[9] !== undefined) {
      nodes.push(<em key={key}>{match[8] ?? match[9]}</em>);
    } else if (match[10] !== undefined) {
      nodes.push(<del key={key}>{match[10]}</del>);
    }
    cursor = match.index + match[0].length;
    match = INLINE_PATTERN.exec(text);
  }
  if (cursor < text.length) {
    nodes.push(text.slice(cursor));
  }
  return nodes;
}

function splitTableRow(line: string): string[] {
  const trimmed = line.trim().replace(/^\|/, "").replace(/\|$/, "");
  return trimmed.split("|").map((cell) => cell.trim());
}

function isTableSeparator(line: string): boolean {
  const cells = splitTableRow(line);
  return cells.length > 0 && cells.every((cell) => /^:?-{2,}:?$/.test(cell));
}

export function MarkdownRenderer({
  markdown,
  documentFilePath,
  compact = false,
  splitSep = true
}: Props) {
  const prepared = normalizeLightRagText(markdown, splitSep);
  const lines = prepared.replace(/\r\n/g, "\n").split("\n");
  const blocks: ReactNode[] = [];
  let index = 0;

  while (index < lines.length) {
    const line = lines[index];
    const trimmed = line.trim();

    if (!trimmed) {
      index += 1;
      continue;
    }

    // Fenced code block
    if (trimmed.startsWith("```")) {
      const lang = trimmed.slice(3).trim();
      const codeLines: string[] = [];
      index += 1;
      while (index < lines.length && !lines[index].trim().startsWith("```")) {
        codeLines.push(lines[index]);
        index += 1;
      }
      if (index < lines.length) index += 1;
      blocks.push(
        <pre key={`code-${index}`} className="md-code-block" data-lang={lang || undefined}>
          <code>{codeLines.join("\n")}</code>
        </pre>
      );
      continue;
    }

    // Horizontal rule
    if (/^(-{3,}|\*{3,}|_{3,})$/.test(trimmed)) {
      blocks.push(<hr key={`hr-${index}`} />);
      index += 1;
      continue;
    }

    // ATX Heading
    const headingMatch = /^(#{1,6})\s+(.+)$/.exec(trimmed);
    if (headingMatch) {
      const level = headingMatch[1].length;
      const content = renderInline(headingMatch[2].trim(), documentFilePath, `h-${index}`);
      if (level === 1) blocks.push(<h1 key={`h-${index}`}>{content}</h1>);
      else if (level === 2) blocks.push(<h2 key={`h-${index}`}>{content}</h2>);
      else if (level === 3) blocks.push(<h3 key={`h-${index}`}>{content}</h3>);
      else if (level === 4) blocks.push(<h4 key={`h-${index}`}>{content}</h4>);
      else if (level === 5) blocks.push(<h5 key={`h-${index}`}>{content}</h5>);
      else blocks.push(<h6 key={`h-${index}`}>{content}</h6>);
      index += 1;
      continue;
    }

    // GFM Table
    if (
      line.includes("|") &&
      index + 1 < lines.length &&
      isTableSeparator(lines[index + 1])
    ) {
      const headers = splitTableRow(line);
      index += 2;
      const rows: string[][] = [];
      while (index < lines.length && lines[index].includes("|") && lines[index].trim()) {
        rows.push(splitTableRow(lines[index]));
        index += 1;
      }
      blocks.push(
        <div key={`tbl-${index}`} className="md-table-wrap">
          <table className="md-table">
            <thead>
              <tr>
                {headers.map((header, cellIdx) => (
                  <th key={cellIdx}>{renderInline(header, documentFilePath, `th-${index}-${cellIdx}`)}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, rowIdx) => (
                <tr key={rowIdx}>
                  {headers.map((_, cellIdx) => (
                    <td key={cellIdx}>
                      {renderInline(row[cellIdx] ?? "", documentFilePath, `td-${index}-${rowIdx}-${cellIdx}`)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
      continue;
    }

    // Blockquote
    if (trimmed.startsWith(">")) {
      const quoteLines: string[] = [];
      while (index < lines.length && lines[index].trim().startsWith(">")) {
        quoteLines.push(lines[index].trim().replace(/^>\s?/, ""));
        index += 1;
      }
      blocks.push(
        <blockquote key={`bq-${index}`}>
          {quoteLines.map((qLine, qIdx) => (
            <p key={qIdx}>{renderInline(qLine, documentFilePath, `bq-${index}-${qIdx}`)}</p>
          ))}
        </blockquote>
      );
      continue;
    }

    // Unordered list
    if (/^[-*+]\s+/.test(trimmed)) {
      const items: string[] = [];
      while (index < lines.length && /^[-*+]\s+/.test(lines[index].trim())) {
        items.push(lines[index].trim().replace(/^[-*+]\s+/, ""));
        index += 1;
      }
      blocks.push(
        <ul key={`ul-${index}`}>
          {items.map((item, itemIdx) => (
            <li key={itemIdx}>{renderInline(item, documentFilePath, `ul-${index}-${itemIdx}`)}</li>
          ))}
        </ul>
      );
      continue;
    }

    // Ordered list
    if (/^\d+\.\s+/.test(trimmed)) {
      const items: string[] = [];
      while (index < lines.length && /^\d+\.\s+/.test(lines[index].trim())) {
        items.push(lines[index].trim().replace(/^\d+\.\s+/, ""));
        index += 1;
      }
      blocks.push(
        <ol key={`ol-${index}`}>
          {items.map((item, itemIdx) => (
            <li key={itemIdx}>{renderInline(item, documentFilePath, `ol-${index}-${itemIdx}`)}</li>
          ))}
        </ol>
      );
      continue;
    }

    // Paragraph (coalesce contiguous plain lines)
    const paraLines: string[] = [trimmed];
    index += 1;
    while (index < lines.length) {
      const next = lines[index].trim();
      if (
        !next ||
        next.startsWith("#") ||
        next.startsWith("```") ||
        next.startsWith(">") ||
        /^[-*+]\s+/.test(next) ||
        /^\d+\.\s+/.test(next) ||
        /^(-{3,}|\*{3,}|_{3,})$/.test(next) ||
        (lines[index].includes("|") &&
          index + 1 < lines.length &&
          isTableSeparator(lines[index + 1]))
      ) {
        break;
      }
      paraLines.push(next);
      index += 1;
    }
    blocks.push(
      <p key={`p-${index}`}>
        {paraLines.map((pLine, pIdx) => (
          <Fragment key={pIdx}>
            {pIdx > 0 && " "}
            {renderInline(pLine, documentFilePath, `p-${index}-${pIdx}`)}
          </Fragment>
        ))}
      </p>
    );
  }

  return <div className={compact ? "md-body md-body-compact" : "md-body"}>{blocks}</div>;
}
