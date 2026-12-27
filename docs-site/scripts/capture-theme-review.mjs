import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { existsSync, mkdirSync, readFileSync, statSync } from 'node:fs';
import { extname, join, normalize, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const SCRIPT_DIR = fileURLToPath(new URL('.', import.meta.url));
const DIST_DIR = resolve(SCRIPT_DIR, '..', 'dist');
const SERVER_TIMEOUT_MS = 10_000;
const NAV_TIMEOUT_MS = 15_000;
const THEME_WAIT_MS = 5_000;

const ROUTES = [
  { route: '/', prefix: 'home' },
  { route: '/cloud/getting-started/deploy-mode-a-broker/', prefix: 'cloud-guide' },
  { route: '/reference/cli/', prefix: 'reference-cli' },
];

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.gif': 'image/gif',
  '.ico': 'image/x-icon',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
  '.ttf': 'font/ttf',
  '.xml': 'application/xml; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.map': 'application/json; charset=utf-8',
  '.pf_fragment': 'application/octet-stream',
  '.pf_index': 'application/octet-stream',
  '.pf_meta': 'application/octet-stream',
  '.pagefind': 'application/octet-stream',
};

function parseOutDir(argv) {
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--out-dir') {
      const value = argv[i + 1];
      if (!value || value.startsWith('--')) {
        return null;
      }
      return resolve(value);
    }
    if (arg.startsWith('--out-dir=')) {
      const value = arg.slice('--out-dir='.length);
      return value ? resolve(value) : null;
    }
  }
  return null;
}

async function loadPlaywright() {
  try {
    return await import('playwright');
  } catch (err) {
    const require = createRequire(import.meta.url);
    try {
      const resolved = require.resolve('playwright');
      return await import(pathToFileURL(resolved).href);
    } catch {
      console.error(
        'Error: Could not resolve "playwright". Provide it in the caller environment via NODE_PATH (for example: NODE_PATH=/path/to/node_modules node docs-site/scripts/capture-theme-review.mjs --out-dir <path>).',
      );
      if (err?.message) {
        console.error(err.message);
      }
      process.exit(1);
    }
  }
}

function resolveDistFile(urlPath) {
  let decoded;
  try {
    decoded = decodeURIComponent(urlPath.split('?')[0]);
  } catch {
    return null;
  }

  const relativePath = normalize(decoded).replace(/^(\.\.(\/|\\|$))+/, '');
  let candidate = join(DIST_DIR, relativePath);
  if (!candidate.startsWith(DIST_DIR)) {
    return null;
  }

  if (existsSync(candidate) && statSync(candidate).isDirectory()) {
    candidate = join(candidate, 'index.html');
  } else if (!extname(candidate) && existsSync(join(candidate, 'index.html'))) {
    candidate = join(candidate, 'index.html');
  } else if (!existsSync(candidate) && existsSync(`${candidate}.html`)) {
    candidate = `${candidate}.html`;
  }

  if (!existsSync(candidate) || !statSync(candidate).isFile()) {
    return null;
  }
  return candidate;
}

function startStaticServer() {
  return new Promise((resolvePromise, rejectPromise) => {
    const server = createServer((req, res) => {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Method Not Allowed');
        return;
      }

      const filePath = resolveDistFile(req.url || '/');
      if (!filePath) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not Found');
        return;
      }

      const ext = extname(filePath).toLowerCase();
      const contentType = MIME_TYPES[ext] || 'application/octet-stream';
      const body = readFileSync(filePath);
      res.writeHead(200, {
        'Content-Type': contentType,
        'Content-Length': body.length,
      });
      if (req.method === 'HEAD') {
        res.end();
      } else {
        res.end(body);
      }
    });

    const timer = setTimeout(() => {
      server.close();
      rejectPromise(new Error(`Static server failed to start within ${SERVER_TIMEOUT_MS}ms`));
    }, SERVER_TIMEOUT_MS);

    server.on('error', (err) => {
      clearTimeout(timer);
      rejectPromise(err);
    });

    server.listen(0, '127.0.0.1', () => {
      clearTimeout(timer);
      const addr = server.address();
      if (!addr || typeof addr === 'string') {
        server.close();
        rejectPromise(new Error('Static server did not bind to a TCP port'));
        return;
      }
      resolvePromise({ server, baseUrl: `http://127.0.0.1:${addr.port}` });
    });
  });
}

function closeStaticServer(server) {
  if (!server) {
    return Promise.resolve();
  }
  return new Promise((resolvePromise) => {
    const timer = setTimeout(() => {
      resolvePromise();
    }, SERVER_TIMEOUT_MS);
    server.close(() => {
      clearTimeout(timer);
      resolvePromise();
    });
  });
}

function fail(route, mode, viewport, reason) {
  throw new Error(`[${route}] [${mode}] [${viewport}] ${reason}`);
}

async function checkNoOverflow(page, route, mode, viewport) {
  const dims = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
  }));
  if (dims.scrollWidth > dims.innerWidth) {
    fail(route, mode, viewport, `horizontal overflow: scrollWidth=${dims.scrollWidth} > innerWidth=${dims.innerWidth}`);
  }
}

function attachErrorListeners(page) {
  const errors = [];
  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      errors.push(`console.error: ${msg.text()}`);
    }
  });
  page.on('pageerror', (err) => {
    errors.push(`pageerror: ${err.message}`);
  });
  return errors;
}

function assertNoErrors(errors, route, mode, viewport) {
  if (errors.length > 0) {
    fail(route, mode, viewport, errors.join('; '));
  }
}

function assertNonEmptyFile(filePath, route, mode, viewport) {
  if (!existsSync(filePath) || statSync(filePath).size === 0) {
    fail(route, mode, viewport, `screenshot file is missing or empty: ${filePath}`);
  }
}

async function main() {
  const outDir = parseOutDir(process.argv.slice(2));
  if (!outDir) {
    console.error('Error: --out-dir <path> is required.');
    process.exit(1);
  }

  const playwright = await loadPlaywright();

  if (!existsSync(DIST_DIR) || !statSync(DIST_DIR).isDirectory()) {
    console.error(`Error: Build output directory not found: ${DIST_DIR}`);
    process.exit(1);
  }

  mkdirSync(outDir, { recursive: true });

  let server;
  let browser;
  const writtenFiles = [];

  try {
    const started = await startStaticServer();
    server = started.server;
    const baseUrl = started.baseUrl;

    browser = await playwright.chromium.launch({ headless: true });

    for (const { route, prefix } of ROUTES) {
      const url = `${baseUrl}${route}`;

      // Desktop light and dark captures (1440x900)
      const desktopViewport = '1440x900';
      const desktopContext = await browser.newContext({
        viewport: { width: 1440, height: 900 },
      });
      try {
        const page = await desktopContext.newPage();
        const errors = attachErrorListeners(page);

        const response = await page.goto(url, { waitUntil: 'load', timeout: NAV_TIMEOUT_MS });
        if (!response || response.status() !== 200) {
          fail(route, 'light', desktopViewport, `expected HTTP 200, got ${response ? response.status() : 'no response'}`);
        }

        const lightTheme = await page.evaluate(() => document.documentElement.getAttribute('data-theme'));
        if (lightTheme !== 'light') {
          fail(route, 'light', desktopViewport, `expected data-theme="light", got ${JSON.stringify(lightTheme)}`);
        }

        assertNoErrors(errors, route, 'light', desktopViewport);
        await checkNoOverflow(page, route, 'light', desktopViewport);

        const lightPath = join(outDir, `${prefix}-light.png`);
        await page.screenshot({ path: lightPath, fullPage: true });
        assertNonEmptyFile(lightPath, route, 'light', desktopViewport);
        writtenFiles.push(lightPath);

        // Switch to dark mode using Starlight's theme selector
        const selector = page.locator('starlight-theme-select select').first();
        await selector.selectOption('dark');
        await page.waitForFunction(
          () => document.documentElement.getAttribute('data-theme') === 'dark',
          null,
          { timeout: THEME_WAIT_MS },
        );

        const storedDark = await page.evaluate(() => localStorage.getItem('starlight-theme'));
        if (storedDark !== 'dark') {
          fail(route, 'dark', desktopViewport, `expected localStorage["starlight-theme"]="dark", got ${JSON.stringify(storedDark)}`);
        }

        assertNoErrors(errors, route, 'dark', desktopViewport);
        await checkNoOverflow(page, route, 'dark', desktopViewport);

        const darkPath = join(outDir, `${prefix}-dark.png`);
        await page.screenshot({ path: darkPath, fullPage: true });
        assertNonEmptyFile(darkPath, route, 'dark', desktopViewport);
        writtenFiles.push(darkPath);
      } finally {
        await desktopContext.close();
      }

      // Mobile overflow and error check (390x844), light mode, no PNG output
      const mobileViewport = '390x844';
      const mobileContext = await browser.newContext({
        viewport: { width: 390, height: 844 },
      });
      try {
        const page = await mobileContext.newPage();
        const errors = attachErrorListeners(page);

        const response = await page.goto(url, { waitUntil: 'load', timeout: NAV_TIMEOUT_MS });
        if (!response || response.status() !== 200) {
          fail(route, 'light', mobileViewport, `expected HTTP 200, got ${response ? response.status() : 'no response'}`);
        }

        const mobileTheme = await page.evaluate(() => document.documentElement.getAttribute('data-theme'));
        if (mobileTheme !== 'light') {
          fail(route, 'light', mobileViewport, `expected data-theme="light", got ${JSON.stringify(mobileTheme)}`);
        }

        assertNoErrors(errors, route, 'light', mobileViewport);
        await checkNoOverflow(page, route, 'light', mobileViewport);
      } finally {
        await mobileContext.close();
      }
    }

    if (writtenFiles.length !== 6) {
      throw new Error(`Expected 6 screenshots to be written, got ${writtenFiles.length}`);
    }
    console.log(`Captured ${writtenFiles.length} screenshots in ${outDir}`);
  } finally {
    if (browser) {
      await browser.close().catch(() => {});
    }
    await closeStaticServer(server);
  }
}

main().catch((err) => {
  console.error(err?.message || String(err));
  process.exit(1);
});
