import { expect, test } from "@playwright/test";

const peer = process.env.PULSE_E2E_PEER_URL;

test("two gateway browsers receive Redis hints and fetch authorized history", async ({
  browser,
  baseURL,
}) => {
  test.skip(!peer, "Requires a second disposable cluster gateway");
  const peerURL = new URL(peer!);
  if (
    peerURL.protocol !== "http:" ||
    !["127.0.0.1", "localhost"].includes(peerURL.hostname) ||
    peerURL.origin === new URL(baseURL!).origin
  ) {
    throw new Error("Peer must be a distinct local disposable gateway");
  }
  const suffix = Date.now().toString(36);
  const alice = "cluster_a_" + suffix;
  const bob = "cluster_b_" + suffix;
  const aContext = await browser.newContext({ baseURL });
  const bContext = await browser.newContext({ baseURL: peerURL.origin });
  try {
    const a = await aContext.newPage();
    const b = await bContext.newPage();
    let received = 0;
    let disclosed = false;
    await b.routeWebSocket("**/api/ws", (ws) => {
      const server = ws.connectToServer();
      server.onMessage((raw) => {
        const event = JSON.parse(String(raw)) as {
          type: string;
          message?: unknown;
        };
        if (event.type === "message_available") {
          received++;
          if (event.message !== undefined) disclosed = true;
          // Repeat the availability hint; history must remain idempotent.
          ws.send(raw);
        }
        ws.send(raw);
      });
    });
    for (const [page, username] of [
      [a, alice],
      [b, bob],
    ] as const) {
      const response = await page.request.post("/api/register", {
        data: { username, password: "e2e-test-password" },
      });
      expect(response.ok()).toBeTruthy();
      await page.goto("/");
      await expect(page.getByText("实时连接", { exact: true })).toBeVisible();
    }
    await a.getByRole("button", { name: "刷新联系人" }).click();
    const bobContact = a
      .getByRole("complementary", { name: "联系人" })
      .getByRole("button", { name: new RegExp(bob) });
    // Distributed presence is intentionally not implemented in this stage.
    await expect(bobContact).toContainText("本节点未连接");
    await bobContact.click();
    await expect(
      a.getByRole("heading", { name: bob, exact: true }),
    ).toBeVisible();
    const bobRoom = b
      .getByRole("complementary", { name: "会话列表" })
      .getByRole("button", { name: new RegExp(alice) });
    await expect(bobRoom).toBeVisible();
    await bobRoom.click();
    const content = "cross gateway " + suffix;
    await a.getByLabel("消息内容").fill(content);
    await a.getByRole("button", { name: "发送" }).click();
    await expect.poll(() => received).toBeGreaterThan(0);
    expect(disclosed).toBe(false);
    await expect(b.getByText(content, { exact: true })).toBeVisible();
    await expect(b.getByText(content, { exact: true })).toHaveCount(1);
    const reply = "remote reply " + suffix;
    await b.getByLabel("消息内容").fill(reply);
    await b.getByRole("button", { name: "发送" }).click();
    await expect(a.getByText(reply, { exact: true })).toBeVisible();
    await expect(a.locator("article.message")).toHaveCount(2);
    await expect(b.locator("article.message")).toHaveCount(2);
  } finally {
    await Promise.all([aContext.close(), bContext.close()]);
  }
});
