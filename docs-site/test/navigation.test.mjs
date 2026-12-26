// Test sidebar navigation, topic isolation, and redirects (DS-04, DOCS-01, R-NOFAKE).
import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { describe, it } from 'node:test';

const distDir = path.resolve('dist');

function parseSidebar(html) {
  const navMatch =
    html.match(/<nav[^>]*aria-label="Main"[^>]*>([\s\S]*?)<\/nav>/) ||
    html.match(/<div[^>]*id="starlight__sidebar"[^>]*>([\s\S]*?)<\/div>\s*<\/div>/);
  assert.ok(navMatch, 'sidebar navigation must exist in HTML');
  const navHtml = navMatch[1];

  const openGroups = [];
  const closedGroups = [];
  const groupRegex = /<details\b([^>]*)>(?:(?!<details\b)[\s\S])*?<summary\b[^>]*>([\s\S]*?)<\/summary>/gi;
  let m;
  while ((m = groupRegex.exec(navHtml)) !== null) {
    const isOpen = /\bopen\b/i.test(m[1]);
    const labelText = m[2].replace(/<[^>]+>/g, '').trim();
    if (isOpen) {
      openGroups.push(labelText);
    } else {
      closedGroups.push(labelText);
    }
  }

  // Count visible links (links inside no closed <details>) and collect all sidebar hrefs
  const visibleLinks = [];
  const allLinks = [];
  const tokenRegex = /<(\/?)(details|a)\b([^>]*)>/gi;
  const detailsStack = []; // stack of booleans: true if open, false if closed
  let tm;
  while ((tm = tokenRegex.exec(navHtml)) !== null) {
    const isClosing = tm[1] === '/';
    const tag = tm[2].toLowerCase();
    const attrs = tm[3];
    if (tag === 'details') {
      if (isClosing) {
        detailsStack.pop();
      } else {
        const isOpen = /\bopen\b/i.test(attrs);
        detailsStack.push(isOpen);
      }
    } else if (tag === 'a' && !isClosing) {
      const hrefMatch = attrs.match(/href="([^"]*)"/i);
      const href = hrefMatch ? hrefMatch[1] : '';
      allLinks.push(href);
      if (detailsStack.every((open) => open)) {
        visibleLinks.push(href);
      }
    }
  }

  return { openGroups, closedGroups, visibleLinks, allLinks };
}

function normalizeHref(href) {
  return href.replace(/\/$/, '') || '/';
}

function parseRedirectsFromConfig() {
  const configContent = readFileSync(path.resolve('astro.config.mjs'), 'utf8');
  const redirectsMatch = configContent.match(/redirects:\s*\{([\s\S]*?)\},/);
  assert.ok(redirectsMatch, 'redirects block must exist in astro.config.mjs');
  const lines = redirectsMatch[1].split('\n');
  const redirects = {};
  for (const line of lines) {
    const m = line.match(/['"]([^'"]+)['"]\s*:\s*['"]([^'"]+)['"]/);
    if (m) {
      redirects[m[1]] = m[2];
    }
  }
  return redirects;
}

describe('navigation and redirects tests (DS-04, DOCS-01)', () => {
  it('fails when dist is absent (R-NOFAKE)', () => {
    assert.ok(
      existsSync(distDir),
      'dist directory must exist. Run npm run build first.'
    );
  });

  const allSectionGroups = [
    'Guides',
    'Security',
    'Rules (SQL)',
    'Connectors',
    'Operate',
    'API reference',
    'Connector actions',
  ];

  const testPages = [
    {
      path: '/getting-started/install/',
      expectedOpenGroups: [],
      expectedSidebarHref: '/getting-started/install/',
      forbiddenSidebarHrefs: ['/connectors/kafka/', '/reference/configuration/'],
    },
    {
      path: '/cloud/',
      expectedOpenGroups: [],
      expectedSidebarHref: '/cloud/',
      forbiddenSidebarHrefs: ['/connectors/kafka/', '/reference/configuration/'],
    },
    {
      path: '/connectors/kafka/',
      expectedOpenGroups: ['Connectors', 'Message brokers'],
      expectedSidebarHref: '/connectors/kafka/',
      forbiddenSidebarHrefs: ['/getting-started/install/', '/reference/configuration/'],
    },
    {
      path: '/reference/configuration/',
      expectedOpenGroups: [],
      expectedSidebarHref: '/reference/configuration/',
      forbiddenSidebarHrefs: ['/getting-started/install/', '/connectors/kafka/'],
    },
  ];

  for (const {
    path: pagePath,
    expectedOpenGroups,
    expectedSidebarHref,
    forbiddenSidebarHrefs,
  } of testPages) {
    it(`verifies topic sidebar on ${pagePath} shows <= 30 links and isolates topics`, () => {
      assert.ok(existsSync(distDir), 'dist directory must exist');
      const normPath = pagePath.replace(/^\/|\/$/g, '');
      const filePath = path.join(distDir, normPath, 'index.html');
      assert.ok(existsSync(filePath), `HTML file for ${pagePath} must exist at ${filePath}`);

      const html = readFileSync(filePath, 'utf8');
      const { openGroups, visibleLinks, allLinks } = parseSidebar(html);

      assert.ok(
        visibleLinks.length <= 30,
        `Page ${pagePath} shows ${visibleLinks.length} sidebar links on load, expected at most 30`
      );

      for (const expectedGroup of expectedOpenGroups) {
        assert.ok(
          openGroups.includes(expectedGroup),
          `Group "${expectedGroup}" must be open on ${pagePath}. Open groups: ${JSON.stringify(openGroups)}`
        );
      }

      for (const group of allSectionGroups) {
        if (!expectedOpenGroups.includes(group)) {
          assert.ok(
            !openGroups.includes(group),
            `Group "${group}" must NOT be open on ${pagePath}. Open groups: ${JSON.stringify(openGroups)}`
          );
        }
      }

      const normalizedExpected = normalizeHref(expectedSidebarHref);
      assert.ok(
        allLinks.some((href) => normalizeHref(href) === normalizedExpected),
        `Sidebar on ${pagePath} must include link to ${expectedSidebarHref}`
      );
      for (const forbidden of forbiddenSidebarHrefs) {
        const normalizedForbidden = normalizeHref(forbidden);
        assert.ok(
          !allLinks.some((href) => normalizeHref(href) === normalizedForbidden),
          `Sidebar on ${pagePath} must NOT include link ${forbidden} from another topic`
        );
      }
    });
  }

  it('verifies every redirect source in config resolves to a built page', () => {
    assert.ok(existsSync(distDir), 'dist directory must exist');

    const redirects = parseRedirectsFromConfig();
    const entries = Object.entries(redirects);
    assert.ok(entries.length >= 25, `Expected at least 25 redirects, found ${entries.length}`);

    for (const [source, target] of entries) {
      // Source html must exist in dist
      const normSource = source.replace(/^\/|\/$/g, '');
      const sourceFile = path.join(distDir, normSource, 'index.html');
      assert.ok(
        existsSync(sourceFile),
        `Redirect source HTML must exist at ${sourceFile} for ${source}`
      );

      // Source HTML must contain a redirect to target
      const sourceHtml = readFileSync(sourceFile, 'utf8');
      assert.ok(
        sourceHtml.includes(target) || sourceHtml.includes(target.replace(/\/$/, '')),
        `Redirect file ${sourceFile} must point to target ${target}`
      );

      // Target html must exist in dist
      const normTarget = target.replace(/^\/|\/$/g, '');
      const targetFile = path.join(distDir, normTarget, 'index.html');
      assert.ok(
        existsSync(targetFile),
        `Redirect target HTML must exist at ${targetFile} for ${target}`
      );
    }
  });
});
