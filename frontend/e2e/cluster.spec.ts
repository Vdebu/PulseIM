import { expect, test } from "@playwright/test";
import { readlink } from "node:fs/promises";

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
    let dropHints = false;
    let dropped = 0;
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
          if (dropHints) {
            dropped++;
            return;
          }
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
    await expect(bobContact.getByText("在线", { exact: true })).toBeVisible();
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
    // Simulate an index omission without dropping the WebSocket itself.
    // The regular summary poll must discover the new sequence and fetch
    // history even while no message-available hint reaches the browser.
    dropHints = true;
    const omitted = "omitted hint " + suffix;
    await a.getByLabel("消息内容").fill(omitted);
    await a.getByRole("button", { name: "发送" }).click();
    await expect.poll(() => dropped).toBeGreaterThan(0);
    await expect(b.getByText(omitted, { exact: true })).toBeVisible();
    await expect(b.getByText(omitted, { exact: true })).toHaveCount(1);
    await expect(b.getByText("实时连接", { exact: true })).toBeVisible();
    await expect(b.locator("article.message")).toHaveCount(3);
    console.log(
      "ROUTE_RECOVERY_OK connected browser recovered omitted message hint",
    );
  } finally {
    await Promise.all([aContext.close(), bContext.close()]);
  }
});

test("abrupt gateway process death expires only its presence lease", async ({
  browser,
  baseURL,
}) => {
  const rawPID = process.env.PULSE_E2E_PEER_PID;
  test.skip(!peer || !rawPID, "Requires a disposable CI gateway process");
  if (process.env.GITHUB_ACTIONS !== "true" || !/^[1-9][0-9]*$/.test(rawPID!)) {
    throw new Error("Only the dedicated CI gateway may be stopped");
  }
  const pid = Number(rawPID);
  const peerURL = new URL(peer!);
  if (
    peerURL.protocol !== "http:" ||
    peerURL.hostname !== "127.0.0.1" ||
    peerURL.origin === new URL(baseURL!).origin ||
    !(await readlink(`/proc/${pid}/exe`)).endsWith("/pulseim")
  ) {
    throw new Error("Unexpected peer process");
  }
  const aContext = await browser.newContext({ baseURL });
  const bContext = await browser.newContext({ baseURL: peerURL.origin });
  try {
    const suffix = Date.now().toString(36);
    const a = await aContext.newPage();
    const b = await bContext.newPage();
    const alice = "crash_a_" + suffix;
    const bob = "crash_b_" + suffix;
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
    const lookup = async () => {
      const res = await a.request.get("/api/users");
      expect(res.ok()).toBeTruthy();
      const contacts = (await res.json()) as {
        username: string;
        online: boolean;
        online_known: boolean;
      }[];
      const state = (username: string) => {
        const entry = contacts.find((user) => user.username === username);
        return [entry?.online_known, entry?.online];
      };
      return [state(alice), state(bob)];
    };
    await expect.poll(lookup).toEqual([
      [true, true],
      [true, true],
    ]);
    const started = Date.now();
    process.kill(pid, "SIGKILL");
    // No graceful cleanup ran. The surviving process still sees the old
    // lease until Redis time passes its deadline.
    await expect.poll(lookup, { timeout: 18_000 }).toEqual([
      [true, true],
      [true, false],
    ]);
    console.log(`PRESENCE_CRASH elapsed_ms=${Date.now() - started}`);
  } finally {
    await Promise.all([aContext.close(), bContext.close()]);
  }
});
