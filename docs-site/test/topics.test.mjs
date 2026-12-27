// Test Starlight sidebar topics and Pagefind topic metadata (DOCS-01, R-NOFAKE).
import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { describe, it } from 'node:test';

const distDir = path.resolve('dist');
const configContent = readFileSync(path.resolve('astro.config.mjs'), 'utf8');

const EXPECTED_TOPICS = [
  { id: 'get-started', label: 'Get started', link: '/getting-started/' },
  { id: 'cloud', label: 'IndraMQTT Cloud', link: '/cloud/' },
  { id: 'self-hosted', label: 'Self-hosted broker', link: '/concepts/' },
  { id: 'reference', label: 'Reference', link: '/reference/' },
];

function extractTopicBlocks(src) {
  const blocks = {};
  const headerRegex = /id:\s*'([^']+)',\s*label:\s*'([^']+)',\s*link:\s*'([^']+)',/g;
  const matches = [];
  let m;
  while ((m = headerRegex.exec(src)) !== null) {
    matches.push({ id: m[1], label: m[2], link: m[3], start: m.index });
  }
  for (let i = 0; i < matches.length; i++) {
    const start = matches[i].start;
    const end = i + 1 < matches.length ? matches[i + 1].start : src.indexOf('exclude:');
    blocks[matches[i].id] = {
      ...matches[i],
      body: src.slice(start, end > start ? end : src.length),
    };
  }
  return blocks;
}

describe('sidebar topics and Pagefind metadata (DOCS-01)', () => {
  it('defines the four expected topics with exclude: ["/"]', () => {
    assert.match(configContent, /exclude:\s*\[\s*'\/'\s*\]/);
    const blocks = extractTopicBlocks(configContent);
    assert.deepEqual(Object.keys(blocks), EXPECTED_TOPICS.map((t) => t.id));

    for (const expected of EXPECTED_TOPICS) {
      const actual = blocks[expected.id];
      assert.equal(actual.label, expected.label, `Topic ${expected.id} label mismatch`);
      assert.equal(actual.link, expected.link, `Topic ${expected.id} link mismatch`);
    }
  });

  it('assigns every sidebar slug to at most one topic', () => {
    const blocks = extractTopicBlocks(configContent);
    const seen = new Map();
    const slugRegex = /slug:\s*'([^']+)'/g;

    for (const [topicId, block] of Object.entries(blocks)) {
      let m;
      while ((m = slugRegex.exec(block.body)) !== null) {
        const slug = m[1];
        assert.ok(
          !seen.has(slug),
          `Sidebar slug "${slug}" appears in both "${seen.get(slug)}" and "${topicId}"`
        );
        seen.set(slug, topicId);
      }
    }

    assert.equal(seen.get('benchmarks'), 'self-hosted');
    assert.equal(seen.get('migration'), 'self-hosted');
    assert.equal(seen.get('mcp'), 'self-hosted');
    assert.equal(seen.get('rules/actions'), 'self-hosted');
    assert.equal(seen.get('rules/actions-a'), 'reference');
    assert.equal(seen.get('rules/actions-b'), 'reference');
    assert.equal(seen.get('rules/actions-c'), 'reference');
  });

  it('resolves every topic link to a built HTML page', () => {
    assert.ok(existsSync(distDir), 'dist directory must exist. Run npm run build first.');
    for (const { id, link } of EXPECTED_TOPICS) {
      const norm = link.replace(/^\/|\/$/g, '');
      const htmlPath = path.join(distDir, norm, 'index.html');
      assert.ok(existsSync(htmlPath), `Topic ${id} link ${link} missing built page ${htmlPath}`);
    }
  });

  it('emits data-pagefind-meta topic on non-home pages and omits it on home', () => {
    assert.ok(existsSync(distDir), 'dist directory must exist. Run npm run build first.');

    const homeHtml = readFileSync(path.join(distDir, 'index.html'), 'utf8');
    assert.ok(
      !homeHtml.includes('data-pagefind-meta="topic:'),
      'Home page dist/index.html must not emit data-pagefind-meta="topic:..."'
    );

    const expectedMeta = [
      ['getting-started/install/index.html', 'Get started'],
      ['cloud/index.html', 'IndraMQTT Cloud'],
      ['concepts/index.html', 'Self-hosted broker'],
      ['connectors/index.html', 'Self-hosted broker'],
      ['reference/index.html', 'Reference'],
      ['rules/actions-a/index.html', 'Reference'],
    ];

    for (const [relPath, topicLabel] of expectedMeta) {
      const filePath = path.join(distDir, relPath);
      assert.ok(existsSync(filePath), `Built page missing: ${filePath}`);
      const html = readFileSync(filePath, 'utf8');
      assert.ok(
        html.includes(`data-pagefind-meta="topic:${topicLabel}"`),
        `Page ${relPath} must emit data-pagefind-meta="topic:${topicLabel}"`
      );
    }
  });
});
