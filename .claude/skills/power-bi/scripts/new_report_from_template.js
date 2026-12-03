#!/usr/bin/env node
// Creates a new PBIP project from the template "Maler/Power BI/MAL Enkeltslide.pbip":
// copies it to the destination folder, renames it, gives it new logical IDs, and strips the
// template's example content (the Befolkning_historisk_og_framskrevet table, its auto date
// table and relationship, its measures in 01_Måltabell, and the visuals bound to it).
//
// Usage:
//   node new_report_from_template.js --name "<Report name>" --dest "<folder>" [--template "<folder>"]
//
// Prints a JSON summary. Refuses to overwrite an existing project with the same name.

const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const TEMPLATE_NAME = "MAL Enkeltslide";
const EXAMPLE_TABLE = "Befolkning_historisk_og_framskrevet";
const EXAMPLE_MEASURES = ["Historisk", "Framskrevet", "Befolkningsendring", "Befolkningsendring %"];
const SKIP_DIRS = new Set([".pbi"]); // local cache (cache.abf) and user settings

function parseArgs() {
  const args = {};
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i += 2) {
    if (!argv[i].startsWith("--") || argv[i + 1] === undefined) {
      throw new Error(`Bad argument list near "${argv[i]}"`);
    }
    args[argv[i].slice(2)] = argv[i + 1];
  }
  if (!args.name || !args.dest) {
    throw new Error('Usage: node new_report_from_template.js --name "<Report name>" --dest "<folder>" [--template "<folder>"]');
  }
  args.template = args.template || path.resolve(__dirname, "..", "..", "..", "..", "Maler", "Power BI");
  return args;
}

function copyDir(src, dst) {
  fs.mkdirSync(dst, { recursive: true });
  for (const entry of fs.readdirSync(src, { withFileTypes: true })) {
    if (entry.isDirectory() && SKIP_DIRS.has(entry.name)) continue;
    const s = path.join(src, entry.name);
    const d = path.join(dst, entry.name);
    if (entry.isDirectory()) copyDir(s, d);
    else fs.copyFileSync(s, d);
  }
}

const readJson = (p) => JSON.parse(fs.readFileSync(p, "utf8").replace(/^﻿/, ""));
const writeJson = (p, obj) => fs.writeFileSync(p, JSON.stringify(obj, null, 2) + "\n");

function setPlatform(p, displayName) {
  const platform = readJson(p);
  platform.metadata.displayName = displayName;
  platform.config.logicalId = crypto.randomUUID();
  writeJson(p, platform);
}

// Removes top-level (one-tab-indented) measure blocks with the given names from a TMDL table file.
function removeMeasures(tmdl, names) {
  const lines = tmdl.split(/\r?\n/);
  const out = [];
  const removed = [];
  let skipping = false;
  for (const line of lines) {
    const m = line.match(/^\tmeasure\s+('([^']|'')+'|[^\s=]+)\s*=/);
    if (m) {
      const name = m[1].replace(/^'|'$/g, "").replace(/''/g, "'");
      skipping = names.includes(name);
      if (skipping) {
        removed.push(name);
        // drop "///" description lines directly above the removed measure
        while (out.length && /^\t\/\/\//.test(out[out.length - 1])) out.pop();
        continue;
      }
    } else if (skipping && /^\t\S/.test(line)) {
      skipping = false; // next top-level object in the table
    }
    if (!skipping) out.push(line);
  }
  return { text: out.join("\n").replace(/\n{3,}/g, "\n\n"), removed };
}

function main() {
  const { name, dest, template } = parseArgs();
  if (/[<>:"/\\|?*]/.test(name)) throw new Error(`Report name contains characters not allowed in file names: ${name}`);

  const srcPbip = path.join(template, `${TEMPLATE_NAME}.pbip`);
  if (!fs.existsSync(srcPbip)) throw new Error(`Template not found: ${srcPbip}`);

  const pbip = path.join(dest, `${name}.pbip`);
  const reportDir = path.join(dest, `${name}.Report`);
  const modelDir = path.join(dest, `${name}.SemanticModel`);
  for (const p of [pbip, reportDir, modelDir]) {
    if (fs.existsSync(p)) throw new Error(`Already exists, refusing to overwrite: ${p}`);
  }

  // 1. Copy and rename
  fs.mkdirSync(dest, { recursive: true });
  fs.copyFileSync(srcPbip, pbip);
  copyDir(path.join(template, `${TEMPLATE_NAME}.Report`), reportDir);
  copyDir(path.join(template, `${TEMPLATE_NAME}.SemanticModel`), modelDir);

  const pbipJson = readJson(pbip);
  pbipJson.artifacts = [{ report: { path: `${name}.Report` } }];
  writeJson(pbip, pbipJson);

  const pbirPath = path.join(reportDir, "definition.pbir");
  const pbir = readJson(pbirPath);
  pbir.datasetReference = { byPath: { path: `../${name}.SemanticModel` } };
  writeJson(pbirPath, pbir);

  setPlatform(path.join(reportDir, ".platform"), name);
  setPlatform(path.join(modelDir, ".platform"), name);

  // 2. Strip the example table, its auto date table and relationship
  const def = path.join(modelDir, "definition");
  const tablesDir = path.join(def, "tables");
  const removedTables = [];
  const relPath = path.join(def, "relationships.tmdl");
  if (fs.existsSync(relPath)) {
    const blocks = fs.readFileSync(relPath, "utf8").split(/\r?\n(?=relationship )/);
    const keep = [];
    for (const block of blocks) {
      if (block.includes(`${EXAMPLE_TABLE}.`)) {
        const to = block.match(/toColumn:\s*'?([^.'\r\n]+)'?\./);
        if (to && to[1].startsWith("LocalDateTable_")) removedTables.push(to[1]);
      } else if (block.trim()) {
        keep.push(block);
      }
    }
    if (keep.length) fs.writeFileSync(relPath, keep.join("\n").trimEnd() + "\n");
    else fs.rmSync(relPath);
  }
  removedTables.push(EXAMPLE_TABLE);
  for (const t of removedTables) fs.rmSync(path.join(tablesDir, `${t}.tmdl`), { force: true });

  const modelPath = path.join(def, "model.tmdl");
  let model = fs.readFileSync(modelPath, "utf8");
  for (const t of removedTables) {
    model = model.replace(new RegExp(`^ref table '?${t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}'?\\r?\\n`, "m"), "");
    model = model.replace(new RegExp(`,?"${t}"`), "").replace(/\[,/, "[");
  }
  fs.writeFileSync(modelPath, model);

  // 3. Strip the example measures from 01_Måltabell
  const maalPath = path.join(tablesDir, "01_Måltabell.tmdl");
  const { text, removed: removedMeasures } = removeMeasures(fs.readFileSync(maalPath, "utf8"), EXAMPLE_MEASURES);
  fs.writeFileSync(maalPath, text);

  // 4. Remove visuals bound to the example table or the removed measures
  const pagesDir = path.join(reportDir, "definition", "pages");
  const pageId = readJson(path.join(pagesDir, "pages.json")).pageOrder[0];
  const visualsDir = path.join(pagesDir, pageId, "visuals");
  const removedVisuals = [];
  const keptVisuals = [];
  for (const id of fs.readdirSync(visualsDir)) {
    const vPath = path.join(visualsDir, id, "visual.json");
    const v = readJson(vPath);
    const query = JSON.stringify(v.visual?.query || {});
    const type = v.visual?.visualType;
    if (query.includes(`"${EXAMPLE_TABLE}"`) || EXAMPLE_MEASURES.some((m) => query.includes(`"Property":"${m}"`))) {
      fs.rmSync(path.join(visualsDir, id), { recursive: true });
      removedVisuals.push({ id, type });
    } else {
      keptVisuals.push({ id, type, position: v.position });
    }
  }

  // 5. Point bookmarks at the page (the template's bookmark refers to a page id that no longer exists)
  const bookmarksDir = path.join(reportDir, "definition", "bookmarks");
  const fixedBookmarks = [];
  if (fs.existsSync(bookmarksDir)) {
    for (const f of fs.readdirSync(bookmarksDir).filter((f) => f.endsWith(".bookmark.json"))) {
      const bPath = path.join(bookmarksDir, f);
      const b = readJson(bPath);
      const state = b.explorationState;
      if (state && state.activeSection && state.activeSection !== pageId) {
        const old = state.activeSection;
        state.activeSection = pageId;
        if (state.sections && state.sections[old]) {
          state.sections[pageId] = state.sections[old];
          delete state.sections[old];
        }
        writeJson(bPath, b);
        fixedBookmarks.push(b.displayName || f);
      }
    }
  }

  console.log(JSON.stringify({
    pbip, reportDir, modelDir, pageId,
    removedTables, removedMeasures, removedVisuals, keptVisuals, fixedBookmarks,
  }, null, 2));
}

try {
  main();
} catch (e) {
  console.error(`Error: ${e.message}`);
  process.exit(1);
}
