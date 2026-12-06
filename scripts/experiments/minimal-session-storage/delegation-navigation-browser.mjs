import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createServer } from "vite";
import { withChromePage } from "../../lib/chrome-cdp.mjs";

export async function openNavigationBrowser(origin, token, inspect) {
  const cache = await mkdtemp(join(tmpdir(), "pma-nav-"));
  const vite = await createServer({
    configFile: false,
    root: resolve("packages/web-ui"),
    cacheDir: cache,
    logLevel: "silent",
    esbuild: { jsx: "automatic" },
    server: {
      host: "127.0.0.1",
      port: 0,
      proxy: { "/v1": { target: origin, headers: { authorization: "Bearer " + token } } },
    },
    plugins: [
      {
        name: "navigation-config",
        configureServer(server) {
          server.middlewares.use((req, res, next) => {
            if (req.url !== "/ui-config.json") return next();
            const base = "http://127.0.0.1:" + server.httpServer.address().port;
            res.setHeader("content-type", "application/json");
            res.end(
              JSON.stringify({
                productUrl: base,
                adminUrl: base,
                managementUrls: {
                  providerGateway: "",
                  grafana: "",
                  prometheus: "",
                  jaeger: "",
                  alertmanager: "",
                },
              }),
            );
          });
        },
      },
    ],
  });
  try {
    await vite.listen();
    await withChromePage({ profilePrefix: "pma-nav-" }, (page) =>
      inspect(page, "http://127.0.0.1:" + vite.httpServer.address().port),
    );
  } finally {
    await vite.close();
    await rm(cache, { recursive: true, force: true });
  }
}
export async function verifyPositionBrowser(origin, token, root) {
  await openNavigationBrowser(origin, token, async (page, base) => {
    const forkCalls = [];
    page.onNetworkEvent((event, payload) => {
      if (
        event === "Network.requestWillBeSent" &&
        payload.request.method === "POST" &&
        new URL(payload.request.url).pathname.endsWith("/forks")
      )
        forkCalls.push(JSON.parse(payload.request.postData));
    });
    await page.navigate(base + "/?session=" + root);
    const mark = "document.querySelector('.message-nav-mark')";
    try {
      await page.waitFor(mark);
      await page.evaluate(mark + ".click()");
      const buttons =
        "[...document.querySelectorAll('.product-answer-actions button')].filter(b=>b.textContent.includes('↳')&&!b.disabled)";
      await page.waitFor(buttons + ".length>0");
      await page.evaluate(buttons + ".at(-1).click()");
      await page.waitFor("document.querySelector('.product-fork-modal button[type=submit]')");
      await page.evaluate("document.querySelector('.product-fork-modal').requestSubmit()");
      await page.waitFor("!document.querySelector('.product-fork-modal')");
      if (
        forkCalls.length !== 1 ||
        !forkCalls[0].position ||
        "entryId" in forkCalls[0] ||
        "turnId" in forkCalls[0]
      )
        throw Error("Browser did not Fork from its message position");
      console.log(
        JSON.stringify({ event: "session.history.browser", navigation: true, positionFork: true }),
      );
    } catch (err) {
      throw Error(
        "Browser history check: " + (await page.evaluate("document.body.innerText.slice(-1200)")),
        { cause: err },
      );
    }
  });
}
export async function verifyDelegationNavigationBrowser(origin, token, root) {
  await openNavigationBrowser(origin, token, async (page, base) => {
    const failures = [];
    page.onNetworkEvent((method, m) => {
      if (method === "Network.responseReceived" && m.response.status >= 400)
        failures.push([m.response.status, new URL(m.response.url).pathname]);
    });
    const group = ".product-tree-child-links";
    const select = (text) =>
      "[...document.querySelectorAll(" +
      JSON.stringify(group + " .product-tree-entry") +
      ")].find(b=>b.getClientRects().length && b.lastElementChild.textContent===" +
      JSON.stringify(text) +
      ")";
    async function step(text) {
      if (await page.evaluate("Boolean(" + select(text) + ")")) {
        await page.evaluate(select(text) + ".click()");
        return;
      }
      const count = await page.evaluate("document.querySelectorAll('.message-nav-mark').length");
      for (let i = 0; i < count; i++) {
        const point = await page.evaluate(
          "(()=>{const r=document.querySelectorAll('.message-nav-mark')[" +
            i +
            "].getBoundingClientRect();return {x:r.x+r.width/2,y:r.y+r.height/2}})()",
        );
        await page.send("Input.dispatchMouseEvent", { type: "mouseMoved", ...point });
        await page.waitFor(
          "document.querySelectorAll('.message-nav-mark')[" +
            i +
            "].parentElement.querySelector('.message-nav-preview').getClientRects().length",
        );
        if (await page.evaluate("Boolean(" + select(text) + ")")) {
          await page.evaluate(select(text) + ".click()");
          return;
        }
      }
      throw Error("Missing child " + text);
    }
    async function inputs(expected) {
      await page.waitFor(
        "JSON.stringify([...document.querySelectorAll('.message-nav-mark')].map(e=>e.getAttribute('aria-label')))===" +
          JSON.stringify(JSON.stringify(expected)),
      );
    }
    async function back() {
      await page.evaluate(
        "document.querySelector('.message-nav-mark, .message-nav-action').focus()",
      );
      await page.waitFor("document.querySelector('[data-nav-parent]').getClientRects().length");
      await page.evaluate("document.querySelector('[data-nav-parent]').click()");
    }
    try {
      await page.navigate(base + "/?session=" + root);
      const rootButton =
        "[...document.querySelectorAll('.product-conversation-row button')].find(b=>b.querySelector('strong')?.textContent==='Root')";
      await page.waitFor(rootButton);
      await page.evaluate(rootButton + ".click()");
      await inputs(["A", "B", "P"]);
      await step("M");
      await inputs(["A", "B", "P", "M"]);
      await step("N");
      await inputs(["A", "B", "P", "M", "N"]);
      await back();
      await inputs(["A", "B", "P", "M"]);
      await back();
      await inputs(["A", "B", "P"]);
      await page.evaluate("document.querySelector('.message-nav-mark[aria-label=B]').focus()");
      await page.waitFor("document.querySelector('.product-tree-child-links .product-tree-page')");
      await page.evaluate(
        "document.querySelector('.product-tree-child-links .product-tree-page').click()",
      );
      await step("Y");
      await inputs(["Y"]);
      await back();
      await inputs(["A", "B", "P"]);
    } catch (err) {
      throw new Error(
        "Navigation browser failed " +
          JSON.stringify(failures) +
          ": " +
          (await page.evaluate("document.body.innerText.slice(0,1100)")),
        { cause: err },
      );
    }
  });
}
