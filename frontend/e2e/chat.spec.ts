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
    // Bob opens the direct room first, receives a second message in real time.
    await aliceContact.click();
    await expect(
      b.getByRole("heading", { name: alice, exact: true }),
    ).toBeVisible();
    await expect(b.getByText(content, { exact: true })).toBeVisible();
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
