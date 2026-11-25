import assert from "node:assert/strict";
import test from "node:test";

import {
  normalizeLightRagText,
  resolveMarkdownImageSrc,
  sanitizeLinkHref,
} from "../src/components/markdownUrls.ts";

test("normalizeLightRagText splits <SEP> markers into deduplicated Markdown bullets", () => {
  assert.equal(
    normalizeLightRagText("Targets **E. coli**.<SEP>Targets **E. coli**.<SEP>Used in phage therapy."),
    "- Targets **E. coli**.\n- Used in phage therapy.",
  );
  assert.equal(
    normalizeLightRagText("Single **bold** description"),
    "Single **bold** description",
  );
});

test("resolveMarkdownImageSrc routes relative image paths through document assets API", () => {
  assert.equal(
    resolveMarkdownImageSrc("images/fig1.png", "paper_a.md"),
    "/api/documents/assets?path=images%2Ffig1.png&file_path=paper_a.md",
  );
  assert.equal(
    resolveMarkdownImageSrc("https://example.org/fig.png", "paper_a.md"),
    "https://example.org/fig.png",
  );
  assert.equal(resolveMarkdownImageSrc("javascript:alert(1)", "paper_a.md"), null);
});

test("sanitizeLinkHref permits http/https/mailto and blocks unsafe schemes", () => {
  assert.equal(sanitizeLinkHref("https://pubmed.ncbi.nlm.nih.gov/12345/"), "https://pubmed.ncbi.nlm.nih.gov/12345/");
  assert.equal(sanitizeLinkHref("javascript:void(0)"), null);
});
