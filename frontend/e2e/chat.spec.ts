import { expect, test, type Page } from "@playwright/test";

async function authenticate(page: Page, name: string, register: boolean) {
  await page.goto("/");
  if (register) await page.getByRole("button", { name: "创建账户" }).click();
  await page.getByLabel("用户名").fill(name);
  await page.getByLabel("密码").fill("e2e-test-password");
  await page
    .getByRole("button", { name: register ? "创建账户" : "登录", exact: true })
    .click();
  await expect(page.getByText("实时连接", { exact: true })).toBeVisible();
}

test("two accounts exchange private messages; online survives one device closing", async ({
  browser,
  baseURL,
}) => {
  const suffix = Date.now().toString(36);
  const alice = "e2e_a_" + suffix;
  const bob = "e2e_b_" + suffix;
  const contexts = await Promise.all([
    browser.newContext({ baseURL }),
    browser.newContext({ baseURL }),
    browser.newContext({ baseURL }),
  ]);
  try {
    const [a, b, a2] = await Promise.all(
      contexts.map((context) => context.newPage()),
    );
    if (!a || !b || !a2) throw new Error("Browser contexts missing");
    await authenticate(a, alice, true);
    await authenticate(b, bob, true);
    const bobContact = a
      .getByRole("complementary", { name: "联系人" })
      .getByRole("button", { name: new RegExp(bob) });
    const aliceContact = b
      .getByRole("complementary", { name: "联系人" })
      .getByRole("button", { name: new RegExp(alice) });
    await expect(bobContact).toContainText("在线");
    // Reproduce the original race: hold the direct-room response while the
    // previous room is still visible. The composer must be disabled.
    let releaseDirect!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseDirect = resolve;
    });
    await a.route(
      "**/api/direct",
      async (route) => {
        await gate;
        await route.continue();
      },
      { times: 1 },
    );
    await bobContact.click();
    await expect(a.getByLabel("消息内容")).toBeDisabled();
    await expect(a.getByRole("button", { name: "发送" })).toBeDisabled();
    releaseDirect();
    await expect(
      a.getByRole("heading", { name: bob, exact: true }),
    ).toBeVisible();
    const content = "hello " + suffix;
    await a.getByLabel("消息内容").fill(content);
    await a.getByRole("button", { name: "发送" }).click();
    await expect(a.getByText(content, { exact: true })).toBeVisible();
    const bobRoom = b
      .getByRole("complementary", { name: "会话列表" })
      .getByRole("button", { name: new RegExp(alice) });
    const receipt = a
      .locator("article.message")
      .filter({ has: a.getByText(content, { exact: true }) })
      .locator(".receipt");
    await expect(bobRoom.getByLabel("1 条未读")).toBeVisible();
    await expect(receipt).toHaveText("未读");
    // Bob opens the direct room first, receives a second message in real time.
    await aliceContact.click();
    await expect(
      b.getByRole("heading", { name: alice, exact: true }),
    ).toBeVisible();
    await expect(b.getByText(content, { exact: true })).toBeVisible();
    await expect(receipt).toHaveText("已读");
    await expect(bobRoom.getByLabel("1 条未读")).toHaveCount(0);
    const realtime = "realtime " + suffix;
    await a.getByLabel("消息内容").fill(realtime);
    await a.getByRole("button", { name: "发送" }).click();
    await expect(a.getByText(realtime, { exact: true })).toBeVisible();
    await expect(b.getByText(realtime, { exact: true })).toBeVisible();
    await b.reload();
    await expect(b.getByText("实时连接", { exact: true })).toBeVisible();
    await aliceContact.click();
    await expect(
      b.getByRole("heading", { name: alice, exact: true }),
    ).toBeVisible();
    await expect(b.getByText(realtime, { exact: true })).toBeVisible();
    await authenticate(a2, alice, false);
    await a.getByRole("button", { name: "登录设备" }).click();
    const manager = a.getByRole("dialog", { name: "登录设备" });
    await expect(manager.getByText("2 个有效会话")).toBeVisible();
    await expect(manager.getByText("当前会话", { exact: true })).toBeVisible();
    await manager.getByRole("button", { name: "撤销登录" }).click();
    await manager.getByRole("button", { name: "确认撤销" }).click();
    await expect(manager.getByText("1 个有效会话")).toBeVisible();
    await expect(
      a2.getByRole("button", { name: "登录", exact: true }),
    ).toBeVisible();
    await manager.getByRole("button", { name: "关闭", exact: true }).click();
    await expect(a.getByText("实时连接", { exact: true })).toBeVisible();
    await b.getByRole("button", { name: "刷新联系人" }).click();
    await expect(aliceContact).toContainText("在线");
    await a.getByRole("button", { name: "退出登录" }).click();
    await expect(
      a.getByRole("button", { name: "登录", exact: true }),
    ).toBeVisible();
    await expect(aliceContact).toContainText("离线");
  } finally {
    await Promise.all(contexts.map((context) => context.close()));
  }
});

test("lost, reordered and duplicate WebSocket messages recover across pages and devices", async ({
  browser,
  baseURL,
}) => {
  const suffix = Date.now().toString(36);
  const contexts = await Promise.all(
    [0, 1, 2].map(() => browser.newContext({ baseURL })),
  );
  try {
    const [a, b, b2] = await Promise.all(contexts.map((c) => c.newPage()));
    if (!a || !b || !b2) throw new Error("Browser contexts missing");
    const alice = "gap_a_" + suffix;
    const bob = "gap_b_" + suffix;
    // Inject loss, inverted order and duplicates without changing durable history.
    let intercepted = 0;
    let reversed = false;
    const buffered = new Map<number, string>();
    await b.routeWebSocket("**/api/ws", (ws) => {
      const server = ws.connectToServer();
      server.onMessage((raw) => {
        const event = JSON.parse(String(raw)) as {
          type: string;
          message?: { room_seq: number };
        };
        if (event.type !== "message") {
          ws.send(raw);
          return;
        }
        intercepted++;
        const seq = event.message?.room_seq;
        if (seq === 2 || seq === 3) {
          buffered.set(seq, String(raw));
          const second = buffered.get(2);
          const third = buffered.get(3);
          if (!reversed && second && third) {
            reversed = true;
            ws.send(third);
            ws.send(second);
            ws.send(third);
          }
        }
      });
    });
    await authenticate(a, alice, true);
    await authenticate(b, bob, true);
    await authenticate(b2, bob, false);
    const bUser = await b.request.get("/api/me");
    const { id: bobID } = (await bUser.json()) as { id: number };
    const created = await a.request.post("/api/direct", {
      data: { user_id: bobID },
    });
    expect(created.ok()).toBeTruthy();
    const { id: roomID } = (await created.json()) as { id: number };
    const send = async (i: number) => {
      const response = await a.request.post(`/api/rooms/${roomID}/messages`, {
        data: { client_id: `gap_test_${i}`, content: `Gap ${i} ${suffix}` },
      });
      expect(response.status()).toBe(201);
    };
    const room = (page: Page) =>
      page
        .getByRole("complementary", { name: "会话列表" })
        .getByRole("button", { name: new RegExp(alice) });
    await send(0);
    await room(b).click();
    await expect(b.getByText(`Gap 0 ${suffix}`, { exact: true })).toBeVisible();
    await expect
      .poll(async () => {
        const response = await b.request.get("/api/rooms");
        const rooms = (await response.json()) as {
          id: number;
          read_seq: number;
        }[];
        return rooms.find((r) => r.id === roomID)?.read_seq;
      })
      .toBe(1);
    await expect(room(b2).getByLabel("1 条未读")).toHaveCount(0);
    // Keep the first forward request pending until all 65 writes are durable.
    // This makes the >50 gap deterministic instead of relying on timing.
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    await b.route(
      `**/api/rooms/${roomID}/messages?limit=50&after_seq=*`,
      async (route) => {
        await gate;
        await route.continue();
      },
    );
    try {
      for (let i = 1; i <= 65; i++) await send(i);
      await expect(room(b2).getByLabel("65 条未读")).toBeVisible();
      await expect.poll(() => intercepted).toBeGreaterThanOrEqual(65);
      await expect.poll(() => reversed).toBe(true);
    } finally {
      release();
    }
    await expect(b.getByText(`Gap 1 ${suffix}`, { exact: true })).toBeVisible();
    await expect(
      b.getByText(`Gap 65 ${suffix}`, { exact: true }),
    ).toBeVisible();
    await expect(b.locator("article.message")).toHaveCount(66);
    await expect(b.locator("article.message")).toContainText(
      Array.from({ length: 66 }, (_, i) => `Gap ${i} ${suffix}`),
    );
    await expect(room(b2).locator(".unread")).toHaveCount(0);
    await b2.reload();
    await expect(room(b2)).toBeVisible();
    await expect(room(b2).locator(".unread")).toHaveCount(0);
  } finally {
    await Promise.all(contexts.map((c) => c.close()));
  }
});

test("an uncertain send preserves client id and retries the committed message", async ({
  browser,
  baseURL,
}) => {
  const context = await browser.newContext({ baseURL });
  try {
    const page = await context.newPage();
    const suffix = Date.now().toString(36);
    await authenticate(page, "retry_" + suffix, true);
    await expect(page.getByRole("heading", { name: "general" })).toBeVisible();
    const content = "ambiguous send " + suffix;
    const ids: string[] = [];
    const statuses: number[] = [];
    await page.route("**/api/rooms/*/messages", async (route) => {
      if (route.request().method() !== "POST") {
        await route.continue();
        return;
      }
      const body = route.request().postDataJSON() as { client_id: string };
      ids.push(body.client_id);
      const response = await route.fetch();
      statuses.push(response.status());
      if (ids.length === 1) {
        // The backend really committed; only the HTTP reply is replaced.
        await route.fulfill({
          status: 504,
          json: { error: "synthetic post-commit timeout" },
        });
      } else {
        await route.fulfill({ response });
      }
    });
    const composer = page.getByLabel("消息内容");
    const sendButton = page.getByRole("button", { name: "发送" });
    await composer.fill(content);
    await sendButton.click();
    await expect(page.getByRole("alert")).toHaveText(
      "暂时无法确认发送结果，请保持内容不变并重试。",
    );
    await expect(composer).toHaveValue(content);
    await expect(page.getByText(content, { exact: true })).toHaveCount(1);
    await sendButton.click();
    await expect(composer).toHaveValue("");
    await expect(page.getByText(content, { exact: true })).toHaveCount(1);
    expect(ids).toHaveLength(2);
    expect(ids[0]).toBe(ids[1]);
    expect(statuses).toEqual([201, 200]);
  } finally {
    await context.close();
  }
});
