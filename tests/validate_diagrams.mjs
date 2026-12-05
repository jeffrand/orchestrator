#!/usr/bin/env node
/**
 * Real Mermaid v12 Syntax & IC-5 Hygiene Validator
 * Uses jsdom + mermaid@12.4.1 (mermaid.parse with suppressErrors: false).
 * Zero regex-faked diagram parsing.
 */

import fs from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const DEFAULT_ALLOWED_TYPES = [
  'flowchart',
  'sequenceDiagram',
  'stateDiagram-v2',
  'gitGraph',
  'architecture-beta',
  'C4Context',
];

const HEADER_TO_DETECTED_TYPES = {
  flowchart: ['flowchart', 'flowchart-v2', 'flowchart-elk'],
  sequenceDiagram: ['sequence'],
  'stateDiagram-v2': ['stateDiagram'],
  gitGraph: ['gitGraph'],
  'architecture-beta': ['architecture'],
  C4Context: ['c4'],
};

function printHelp() {
  console.log(`Usage: node validate_diagrams.mjs [OPTIONS] [FILES_OR_DIRS...]

Validates all Mermaid blocks in Markdown (.md) or .mmd files using real Mermaid v12.

Options:
  --root <dir>          Recursively scan .md files under <dir> (skips tests/, node_modules/, .git/, .worktrees/)
  --files <p1,p2,...>   Comma-separated list of explicit .md or .mmd files/directories
  --allow-types <csv>   Allowed IC-5 header types (default: ${DEFAULT_ALLOWED_TYPES.join(',')})
  --strict-ic5          Enforce IC-5 header and syntax hygiene (reject graph/v1 stateDiagram and ---o/---x collisions)
  --require-nonempty    Exit 2 if zero Mermaid blocks are found
  --json                Output structured JSON report
  --timeout-ms <ms>     Watchdog timeout in milliseconds (default: 120000, or E2E_DIAGRAM_TIMEOUT_MS)
  -h, --help            Show help and exit
`);
}

function parseArgs(argv) {
  const envTimeout = Number.parseInt(process.env.E2E_DIAGRAM_TIMEOUT_MS || '', 10);
  const defaultTimeoutMs = Number.isFinite(envTimeout) && envTimeout > 0 ? envTimeout : 120000;
  const opts = {
    root: null,
    files: [],
    allowTypes: [...DEFAULT_ALLOWED_TYPES],
    strictIc5: false,
    requireNonempty: false,
    json: false,
    timeoutMs: defaultTimeoutMs,
    help: false,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '-h' || arg === '--help') {
      opts.help = true;
      return opts;
    }
    if (arg === '--root') {
      if (i + 1 >= argv.length) {
        throw new Error('--root requires a directory path');
      }
      opts.root = argv[++i];
    } else if (arg === '--files') {
      if (i + 1 >= argv.length) {
        throw new Error('--files requires a comma-separated list');
      }
      const parts = argv[++i].split(',').map((s) => s.trim()).filter(Boolean);
      opts.files.push(...parts);
    } else if (arg === '--allow-types') {
      if (i + 1 >= argv.length) {
        throw new Error('--allow-types requires a comma-separated list');
      }
      opts.allowTypes = argv[++i].split(',').map((s) => s.trim()).filter(Boolean);
    } else if (arg === '--strict-ic5') {
      opts.strictIc5 = true;
    } else if (arg === '--require-nonempty') {
      opts.requireNonempty = true;
    } else if (arg === '--json') {
      opts.json = true;
    } else if (arg === '--timeout-ms') {
      if (i + 1 >= argv.length) {
        throw new Error('--timeout-ms requires an integer');
      }
      const parsed = Number.parseInt(argv[++i], 10);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        throw new Error(`Invalid --timeout-ms value: ${argv[i]}`);
      }
      opts.timeoutMs = parsed;
    } else if (arg.startsWith('-')) {
      throw new Error(`Unknown option: ${arg}`);
    } else {
      opts.files.push(arg);
    }
  }

  if (!opts.root && opts.files.length === 0) {
    opts.root = path.resolve(__dirname, '..');
  }
  return opts;
}

function collectMarkdownFiles(rootDir) {
  const absRoot = path.resolve(rootDir);
  if (!fs.existsSync(absRoot)) {
    throw new Error(`Root path does not exist: ${absRoot}`);
  }
  const stat = fs.statSync(absRoot);
  if (stat.isFile()) {
    return [absRoot];
  }

  const results = [];
  const skipAlways = new Set(['node_modules', '.git', '.worktrees', '.artifacts']);
  const visitedDirs = new Set();

  function walk(currentDir, isTopLevel) {
    let realDir;
    try {
      realDir = fs.realpathSync(currentDir);
    } catch {
      return;
    }
    if (visitedDirs.has(realDir)) {
      return;
    }
    visitedDirs.add(realDir);

    const entries = fs.readdirSync(currentDir, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (skipAlways.has(entry.name)) {
        continue;
      }
      const fullPath = path.join(currentDir, entry.name);
      let entryStat;
      try {
        entryStat = fs.statSync(fullPath);
      } catch {
        // Broken symlink: skip safely
        continue;
      }
      // When scanning a deliverable root, skip top-level tests/ so fixture corpora are not swept.
      if (isTopLevel && entry.name === 'tests' && entryStat.isDirectory()) {
        continue;
      }
      if (entryStat.isDirectory()) {
        walk(fullPath, false);
      } else if (entryStat.isFile() && /\.md$/i.test(entry.name)) {
        results.push(fullPath);
      }
    }
  }

  walk(absRoot, true);
  return results;
}

function resolveTargetFiles(opts) {
  const fileSet = new Set();

  if (opts.root) {
    for (const f of collectMarkdownFiles(opts.root)) {
      fileSet.add(f);
    }
  }

  for (const item of opts.files) {
    const absItem = path.resolve(item);
    if (!fs.existsSync(absItem)) {
      throw new Error(`Input file or directory does not exist: ${absItem}`);
    }
    const st = fs.statSync(absItem);
    if (st.isDirectory()) {
      for (const f of collectMarkdownFiles(absItem)) {
        fileSet.add(f);
      }
    } else if (st.isFile()) {
      fileSet.add(absItem);
    }
  }

  return Array.from(fileSet).sort();
}

function extractMermaidBlocks(filePath) {
  const raw = fs.readFileSync(filePath, 'utf8').replace(/\r\n/g, '\n').replace(/\r/g, '\n');

  if (/\.mmd$/i.test(filePath)) {
    const lines = raw.split('\n');
    return [
      {
        file: filePath,
        blockIndex: 0,
        startLine: 1,
        endLine: lines.length,
        code: raw,
        unclosed: false,
      },
    ];
  }

  const lines = raw.split('\n');
  const blocks = [];
  let inOtherFence = false;
  let otherFenceChar = '';
  let otherFenceLen = 0;
  let otherFenceStartLine = 0;
  let otherFenceLang = '';

  let inMermaid = false;
  let mermaidFenceChar = '';
  let mermaidFenceLen = 0;
  let mermaidStartLine = 0;
  let mermaidLines = [];
  let blockIndex = 0;

  for (let idx = 0; idx < lines.length; idx += 1) {
    const lineNum = idx + 1;
    const line = lines[idx];

    if (inMermaid) {
      const closeRe = new RegExp(`^ {0,3}${mermaidFenceChar}{${mermaidFenceLen},}[ \\t]*$`);
      if (closeRe.test(line)) {
        blocks.push({
          file: filePath,
          blockIndex,
          startLine: mermaidStartLine,
          endLine: lineNum,
          code: mermaidLines.join('\n'),
          unclosed: false,
          unclosedOther: false,
        });
        blockIndex += 1;
        inMermaid = false;
        mermaidLines = [];
      } else {
        mermaidLines.push(line);
      }
      continue;
    }

    if (inOtherFence) {
      const closeRe = new RegExp(`^ {0,3}${otherFenceChar}{${otherFenceLen},}[ \\t]*$`);
      if (closeRe.test(line)) {
        inOtherFence = false;
      }
      continue;
    }

    const openMatch = line.match(/^ {0,3}(`{3,}|~{3,})(.*)$/);
    if (openMatch) {
      const fence = openMatch[1];
      const rawInfo = openMatch[2];
      // CommonMark §4.5: backtick code fence info strings cannot contain backticks.
      if (fence[0] === '`' && rawInfo.includes('`')) {
        continue;
      }
      const info = rawInfo.trim();
      const infoLang = info.split(/\s+/)[0].toLowerCase();
      if (infoLang === 'mermaid') {
        inMermaid = true;
        mermaidFenceChar = fence[0];
        mermaidFenceLen = fence.length;
        mermaidStartLine = lineNum;
        mermaidLines = [];
      } else {
        inOtherFence = true;
        otherFenceChar = fence[0];
        otherFenceLen = fence.length;
        otherFenceStartLine = lineNum;
        otherFenceLang = infoLang;
      }
    }
  }

  if (inMermaid) {
    blocks.push({
      file: filePath,
      blockIndex,
      startLine: mermaidStartLine,
      endLine: lines.length,
      code: mermaidLines.join('\n'),
      unclosed: true,
      unclosedOther: false,
    });
    blockIndex += 1;
  }

  if (inOtherFence) {
    blocks.push({
      file: filePath,
      blockIndex,
      startLine: otherFenceStartLine,
      endLine: lines.length,
      code: '',
      unclosed: false,
      unclosedOther: true,
      fenceLang: otherFenceLang,
    });
  }

  return blocks;
}

function stripDirectivesAndFrontmatter(code) {
  let s = code;
  const fmMatch = s.match(/^\s*---\n[\s\S]*?\n---(?:\n|$)/);
  if (fmMatch) {
    s = s.slice(fmMatch[0].length);
  }
  // Strip single-line and multi-line %%{...}%% directive blocks
  s = s.replace(/%%\{[\s\S]*?\}%%/g, '');
  return s;
}

function detectHeaderType(code) {
  const stripped = stripDirectivesAndFrontmatter(code);
  const lines = stripped.split('\n');

  for (let i = 0; i < lines.length; i += 1) {
    const noComment = lines[i].replace(/%%.*$/, '').trim();
    if (!noComment) {
      continue;
    }
    const firstToken = noComment.split(/[\s({]/)[0];
    return firstToken;
  }
  return '';
}

function extractFlowchartNodeLabels(line) {
  const found = [];
  const idShapeRe = /(?:^|[\s&|;]|-->|---|-\.-|-\.->|\.->|==>|~~~)([A-Za-z0-9_][A-Za-z0-9_-]*)\s*(\(\[|\[\[|\[\(|\(\(|\{\{|\[\/|\[\\|\[|\(|\{)/g;
  const closePairs = [
    ['([', '])', '(', ')'],
    ['[[', ']]', '[', ']'],
    ['[(', ')]', '(', ')'],
    ['((', '))', '(', ')'],
    ['{{', '}}', '{', '}'],
    ['[/', '/]', '[', ']'],
    ['[\\', '\\]', '[', ']'],
    ['[', ']', '[', ']'],
    ['(', ')', '(', ')'],
    ['{', '}', '{', '}'],
  ];

  let m;
  while ((m = idShapeRe.exec(line)) !== null) {
    const id = m[1];
    const openTok = m[2];
    if (id === 'subgraph') {
      continue;
    }
    const pair = closePairs.find((p) => p[0] === openTok);
    if (!pair) continue;
    const [, closeTok, openCh, closeCh] = pair;
    const contentStart = m.index + m[0].length;
    let closePos = -1;

    if (openTok.length === 2) {
      closePos = line.indexOf(closeTok, contentStart);
    } else {
      let depth = 1;
      for (let i = contentStart; i < line.length; i += 1) {
        if (line[i] === openCh) depth += 1;
        else if (line[i] === closeCh) {
          depth -= 1;
          if (depth === 0) {
            closePos = i;
            break;
          }
        }
      }
    }

    if (closePos !== -1) {
      const inner = line.slice(contentStart, closePos).trim();
      found.push({ id, inner });
      idShapeRe.lastIndex = closePos + closeTok.length;
    }
  }
  return found;
}

function checkIc5Hygiene(headerType, code) {
  const issues = [];
  if (headerType === 'graph') {
    issues.push("IC-5 violation: legacy 'graph' header used; use 'flowchart' instead.");
  }
  if (headerType === 'stateDiagram') {
    issues.push("IC-5 violation: legacy 'stateDiagram' v1 header used; use 'stateDiagram-v2' instead.");
  }
  const noComments = stripDirectivesAndFrontmatter(code)
    .replace(/%%\{[\s\S]*?\}%%/g, '')
    .replace(/%%[^\n]*/g, '');
  for (const rawLine of noComments.split('\n')) {
    const trimmed = rawLine.trim();
    if (!trimmed || /^(?:style|classDef|linkStyle)\b/.test(trimmed)) continue;
    for (const qm of trimmed.matchAll(/"([^"\n]*)"/g)) {
      const strippedEntities = qm[1].replace(/&#(?:\d+|[xX][0-9A-Fa-f]+);|#[A-Za-z0-9]+;/g, '');
      if (strippedEntities.includes('#')) {
        issues.push(
          `IC-5 hygiene violation: unescaped '#' inside quoted label "${qm[1]}"; escape literal '#' as '#35;'.`,
        );
      }
    }
  }
  const sanitized = noComments.replace(/"[^"\n]*"/g, '"Q"');
  const collisionMatch = sanitized.match(/(?:[A-Za-z0-9_]+---[ox][A-Za-z0-9_]*|---[ox][A-Za-z0-9_]+)/);
  if (collisionMatch) {
    issues.push(
      `IC-5 hygiene violation: unspaced '---o'/'---x' link collision near '${collisionMatch[0]}'; add spaces around link operator.`,
    );
  }

  if (headerType === 'gitGraph') {
    for (const rawLine of sanitized.split('\n')) {
      const trimmed = rawLine.trim();
      if (!trimmed) continue;
      const bm = trimmed.match(/^(?:branch|checkout|switch|merge)\s+([^\s:]+)/);
      if (bm && !bm[1].startsWith('"') && bm[1].includes('/')) {
        issues.push(
          `IC-5 hygiene violation: unquoted gitGraph branch name '${bm[1]}' contains '/'; wrap branch name in double quotes.`,
        );
      }
    }
  }

  if (headerType === 'flowchart' || headerType === 'graph') {
    for (const rawLine of sanitized.split('\n')) {
      const trimmed = rawLine.trim();
      if (!trimmed || trimmed === 'end') continue;
      if (/^subgraph\s+end(?:\s|$|\[|\(|\{)/.test(trimmed)) {
        issues.push(
          "IC-5 hygiene violation: lowercase 'end' used as flowchart subgraph identifier; rename (e.g., EndGroup).",
        );
      }
      if (
        /(?:-->|---|-\.-|-\.->|\.->|==>|~~~|&|\|)\s*end(?:\s|$|\[|\(|\{|:::|;)/.test(trimmed) ||
        /^end\s*(?:\[|\(|\{|-->|---|-\.-|-\.->|\.->|==>|~~~|&|:::)/.test(trimmed)
      ) {
        issues.push(
          "IC-5 hygiene violation: lowercase 'end' used as flowchart node ID; use 'EndNode' or quoted label.",
        );
      }
      if (/^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b/.test(trimmed)) {
        continue;
      }
      for (const { id, inner } of extractFlowchartNodeLabels(trimmed)) {
        if (inner !== '"Q"' && !/^[A-Za-z0-9_-]+$/.test(inner)) {
          issues.push(
            `IC-5 hygiene violation: unquoted flowchart node label '${inner}' on '${id}'; wrap labels with spaces/colons/punctuation in double quotes.`,
          );
        }
      }
    }
  }

  if (headerType === 'stateDiagram-v2' || headerType === 'stateDiagram') {
    for (const rawLine of sanitized.split('\n')) {
      const trimmed = rawLine.trim();
      if (!trimmed || trimmed === 'end' || /^end\s+note\b/.test(trimmed)) continue;
      if (
        /(?:-->)\s*end(?:\s|$|:)/.test(trimmed) ||
        /^end\s*(?:-->|:)/.test(trimmed) ||
        /^state\s+end(?:\s|$|\{)/.test(trimmed) ||
        /\bas\s+end(?:\s|$|\{)/.test(trimmed)
      ) {
        issues.push(
          "IC-5 hygiene violation: lowercase 'end' used as stateDiagram state ID; use 'EndState' or '[*]' instead.",
        );
      }
    }
  }

  return issues;
}

async function initMermaid() {
  // jsdom@31 pulls in undici@8 which binds zlib.createZstdDecompress at load time (absent in Node <23.8 / <22.15).
  const req = createRequire(import.meta.url);
  const zlib = req('node:zlib');
  if (typeof zlib.createZstdDecompress !== 'function') {
    zlib.createZstdDecompress = () => {
      throw new Error('zstd decompression unavailable on this Node.js version');
    };
  }

  const { JSDOM } = await import('jsdom');
  const dom = new JSDOM('<!DOCTYPE html><html><body></body></html>', {
    url: 'http://localhost',
  });
  globalThis.window = dom.window;
  globalThis.document = dom.window.document;

  if (dom.window.SVGElement && !dom.window.SVGElement.prototype.getBBox) {
    dom.window.SVGElement.prototype.getBBox = () => ({
      x: 0,
      y: 0,
      width: 100,
      height: 20,
    });
  }
  if (typeof globalThis.SVGElement === 'undefined' && dom.window.SVGElement) {
    globalThis.SVGElement = dom.window.SVGElement;
  }

  const { default: mermaid } = await import('mermaid');
  mermaid.initialize({
    startOnLoad: false,
    suppressErrorRendering: true,
    securityLevel: 'strict',
  });
  return mermaid;
}

function isAllowedType(headerType, detectedType, allowTypes) {
  if (!allowTypes || allowTypes.length === 0) {
    return true;
  }
  for (const allowed of allowTypes) {
    const expectedDetected = HEADER_TO_DETECTED_TYPES[allowed];
    if (headerType === allowed) {
      return true;
    }
    if (expectedDetected && expectedDetected.includes(detectedType)) {
      // Enforce strict IC-5 header names where subvariants share a detectedType
      if (allowed === 'stateDiagram-v2' && headerType !== 'stateDiagram-v2') {
        continue;
      }
      if (allowed === 'C4Context' && headerType !== 'C4Context') {
        continue;
      }
      if (allowed === 'flowchart' && headerType === 'graph') {
        continue;
      }
      return true;
    }
  }
  return false;
}

async function main() {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (err) {
    console.error(`ERROR: ${err.message}`);
    process.exit(2);
  }

  if (opts.help) {
    printHelp();
    process.exit(0);
  }

  const watchdog = setTimeout(() => {
    console.error(`ERROR: validate_diagrams.mjs timed out after ${opts.timeoutMs}ms`);
    process.exit(2);
  }, opts.timeoutMs);
  watchdog.unref();

  let targetFiles;
  try {
    targetFiles = resolveTargetFiles(opts);
  } catch (err) {
    console.error(`ERROR: ${err.message}`);
    process.exit(2);
  }

  const allBlocks = [];
  for (const file of targetFiles) {
    const blocks = extractMermaidBlocks(file);
    allBlocks.push(...blocks);
  }

  if (opts.requireNonempty && allBlocks.length === 0) {
    const msg = 'No Mermaid blocks found (--require-nonempty specified).';
    if (opts.json) {
      console.log(
        JSON.stringify(
          {
            root: opts.root ? path.resolve(opts.root) : null,
            total_files_scanned: targetFiles.length,
            total_blocks: 0,
            passed_count: 0,
            failed_count: 0,
            passed: false,
            error: msg,
            type_counts: {},
            blocks: [],
          },
          null,
          2,
        ),
      );
    } else {
      console.error(`ERROR: ${msg}`);
    }
    process.exit(2);
  }

  const mermaid = await initMermaid();

  const results = [];
  const typeCounts = {};
  let passedCount = 0;
  let failedCount = 0;

  for (const block of allBlocks) {
    const headerType = block.unclosedOther ? (block.fenceLang || 'code-fence') : detectHeaderType(block.code);
    let detectedType = null;
    let ok = true;
    let errorMsg = null;

    if (block.unclosedOther) {
      ok = false;
      errorMsg = `UNCLOSED_CODE_FENCE: unclosed '${block.fenceLang || 'plain'}' code fence starting at line ${block.startLine}`;
    } else if (block.unclosed) {
      ok = false;
      errorMsg = `UNCLOSED_MERMAID_FENCE starting at line ${block.startLine}`;
    } else if (!block.code.trim()) {
      ok = false;
      errorMsg = `EMPTY_MERMAID_BLOCK at line ${block.startLine}`;
    } else {
      try {
        const parseRes = await mermaid.parse(block.code, { suppressErrors: false });
        if (!parseRes) {
          ok = false;
          errorMsg = 'Mermaid parse error: mermaid.parse() returned falsy result';
        } else {
          detectedType = parseRes.diagramType || headerType || 'unknown';
          if (opts.strictIc5) {
            const hygieneErrors = checkIc5Hygiene(headerType, block.code);
            if (hygieneErrors.length > 0) {
              ok = false;
              errorMsg = hygieneErrors.join(' ');
            }
          }
          if (ok && !isAllowedType(headerType, detectedType, opts.allowTypes)) {
            ok = false;
            errorMsg = `Disallowed diagram type: header='${headerType}', detected='${detectedType}' (allowed: ${opts.allowTypes.join(', ')})`;
          }
        }
      } catch (err) {
        ok = false;
        const rawErr = err && err.message ? String(err.message) : String(err);
        errorMsg = `Mermaid syntax/parse error: ${rawErr}`;
      }
    }

    if (ok) {
      passedCount += 1;
      const countKey = headerType || detectedType || 'unknown';
      typeCounts[countKey] = (typeCounts[countKey] || 0) + 1;
    } else {
      failedCount += 1;
    }

    results.push({
      file: block.file,
      blockIndex: block.blockIndex,
      startLine: block.startLine,
      endLine: block.endLine,
      headerType,
      detectedType,
      ok,
      error: errorMsg,
    });
  }

  const overallPassed = failedCount === 0 && (!opts.requireNonempty || allBlocks.length > 0);
  const report = {
    root: opts.root ? path.resolve(opts.root) : null,
    total_files_scanned: targetFiles.length,
    total_blocks: allBlocks.length,
    passed_count: passedCount,
    failed_count: failedCount,
    passed: overallPassed,
    type_counts: typeCounts,
    blocks: results,
  };

  if (opts.json) {
    console.log(JSON.stringify(report, null, 2));
  } else {
    console.log(
      `Mermaid v12 validation: scanned=${targetFiles.length} file(s), blocks=${allBlocks.length}, passed=${passedCount}, failed=${failedCount}`,
    );
    for (const r of results) {
      if (r.ok) {
        console.log(
          `  [PASS] ${r.file}:${r.startLine}-${r.endLine} (${r.headerType || r.detectedType} -> ${r.detectedType})`,
        );
      } else {
        console.error(
          `  [FAIL] ${r.file}:${r.startLine}-${r.endLine} (${r.headerType || 'unknown'}): ${r.error}`,
        );
      }
    }
  }

  process.exit(overallPassed ? 0 : 1);
}

main().catch((err) => {
  console.error(`FATAL: ${err && err.stack ? err.stack : err}`);
  process.exit(2);
});
