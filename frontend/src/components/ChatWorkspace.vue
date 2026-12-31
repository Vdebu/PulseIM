<script setup lang="ts">
import {
  computed,
  nextTick,
  onMounted,
  onBeforeUnmount,
  ref,
  watch,
} from "vue";
import { errorMessage } from "../api";
import SessionManager from "./SessionManager.vue";
import type { Room, User } from "../types";
import type { ChatState } from "../useChat";

const props = defineProps<{ chat: ChatState; me: User }>();
const {
  rooms,
  contacts,
  presenceFresh,
  active,
  orderedMessages,
  activeSummary,
  historyReady,
  markVisibleRead,
  connected,
  draft,
  error,
  hasMore,
  loadingOlder,
  sending,
  navigating,
  selectRoom,
  openDirect,
  createChannel,
  loadOlder,
  send,
  logout,
  refreshContacts,
  report,
} = props.chat;
const search = ref("");
const sidebarOpen = ref(false);
const contactsOpen = ref(false);
const sessionsOpen = ref(false);
const history = ref<HTMLElement | null>(null);
const channelDialog = ref<HTMLDialogElement | null>(null);
const channelName = ref("");
const channelError = ref("");
const creating = ref(false);
const contactsList = computed(() =>
  contacts.value.filter((user) => user.id !== props.me.id),
);
const groups = computed(() =>
  (["channel", "direct"] as const).map((kind) => {
    const all = rooms.value.filter((room) => room.kind === kind);
    return {
      kind,
      all,
      label: kind === "channel" ? "频道" : "私聊",
      filtered: all.filter((room) =>
        room.name.toLowerCase().includes(search.value.toLowerCase()),
      ),
    };
  }),
);
const dates = new Intl.DateTimeFormat("zh-CN", {
  year: "numeric",
  month: "long",
  day: "numeric",
});
const times = new Intl.DateTimeFormat("zh-CN", {
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});
const datedMessages = computed(() => {
  let previous = "";
  return orderedMessages.value.map((message) => {
    const date = new Date(message.created_at);
    const day = dates.format(date);
    const divider = day !== previous ? day : "";
    previous = day;
    return { message, divider, time: times.format(date) };
  });
});
const canSend = computed(
  () =>
    !!active.value &&
    !!draft.value.trim() &&
    !sending.value &&
    !navigating.value,
);

function initials(name: string) {
  return name.slice(0, 2).toUpperCase();
}
function bottom() {
  const h = history.value;
  if (h) h.scrollTop = h.scrollHeight;
}
function nearBottom() {
  const h = history.value;
  return !h || h.scrollHeight - h.scrollTop - h.clientHeight < 90;
}
function readAtBottom() {
  if (
    history.value &&
    !loadingOlder.value &&
    document.visibilityState === "visible" &&
    nearBottom()
  )
    void markVisibleRead();
}
onMounted(() => {
  document.addEventListener("visibilitychange", readAtBottom);
  readAtBottom();
});
onBeforeUnmount(() =>
  document.removeEventListener("visibilitychange", readAtBottom),
);
watch([historyReady, activeSummary], readAtBottom, { flush: "post" });
watch(
  () => active.value?.id,
  async () => {
    await nextTick();
    bottom();
    readAtBottom();
  },
);
watch(
  orderedMessages,
  async (now, old) => {
    const last = now.at(-1);
    const follow =
      nearBottom() ||
      (last?.id !== old.at(-1)?.id && last?.sender_id === props.me.id);
    if (!loadingOlder.value && follow) {
      await nextTick();
      bottom();
      readAtBottom();
    }
  },
  { flush: "pre" },
);
async function older() {
  const h = history.value;
  const height = h?.scrollHeight ?? 0;
  const roomID = active.value?.id;
  await loadOlder();
  await nextTick();
  if (h && roomID === active.value?.id) h.scrollTop += h.scrollHeight - height;
}
async function choose(room: Room) {
  if (navigating.value) return;
  sidebarOpen.value = false;
  await selectRoom(room);
}
async function direct(user: User) {
  try {
    await openDirect(user);
    contactsOpen.value = false;
  } catch (cause) {
    report(cause);
  }
}
function composerKey(event: KeyboardEvent) {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    if (canSend.value) void send();
  }
}
function showChannel() {
  channelName.value = "";
  channelError.value = "";
  channelDialog.value?.showModal();
}
async function submitChannel() {
  creating.value = true;
  channelError.value = "";
  try {
    await createChannel(channelName.value);
    channelDialog.value?.close();
    sidebarOpen.value = false;
  } catch (cause) {
    channelError.value = errorMessage(cause);
  } finally {
    creating.value = false;
  }
}
</script>

<template>
  <main class="workspace">
    <aside class="sidebar" :class="{ open: sidebarOpen }" aria-label="会话列表">
      <div class="sidebar-brand">
        <div class="brand">
          <span class="brand-mark">P</span><span>PulseIM</span>
        </div>
        <button
          class="icon-button"
          title="创建频道"
          aria-label="创建频道"
          :disabled="navigating"
          @click="showChannel"
        >
          ＋
        </button>
      </div>
      <div class="search-wrap">
        <span aria-hidden="true">⌕</span
        ><input v-model="search" placeholder="搜索会话" aria-label="搜索会话" />
      </div>
      <div class="room-nav">
        <template v-for="group in groups" :key="group.kind">
          <div
            class="section-title"
            :class="{ 'direct-title': group.kind === 'direct' }"
          >
            {{ group.label }} <span>{{ group.all.length }}</span>
          </div>
          <nav>
            <button
              v-for="room in group.filtered"
              :key="room.id"
              class="room-button"
              :class="{ active: active?.id === room.id }"
              :disabled="navigating"
              @click="choose(room)"
            >
              <span class="room-symbol">{{
                room.kind === "channel" ? "#" : "◌"
              }}</span><span class="room-label">{{ room.name }}</span>
              <span
                v-if="room.unread_count"
                class="unread"
                :aria-label="`${room.unread_count} 条未读`"
                >{{ room.unread_count > 99 ? "99+" : room.unread_count }}</span
              >
            </button>
            <p v-if="!group.filtered.length" class="muted-note">
              {{
                search
                  ? "没有匹配会话"
                  : group.kind === "direct"
                    ? "选择联系人开始私聊"
                    : "暂无频道"
              }}
            </p>
          </nav>
        </template>
      </div>
      <div class="profile">
        <div class="avatar">{{ initials(me.username) }}</div>
        <div class="profile-copy">
          <strong>{{ me.username }}</strong><small
            ><span class="status-dot" :class="{ offline: !connected }"></span
            >{{ connected ? "实时连接" : "重新连接中" }}</small
          >
        </div>
        <button
          class="icon-button"
          title="登录设备"
          aria-label="登录设备"
          @click="sessionsOpen = true"
        >
          ⚙
        </button>
        <button
          class="icon-button"
          title="退出登录"
          aria-label="退出登录"
          @click="logout"
        >
          ↪
        </button>
      </div>
    </aside>
    <section
      class="conversation"
      aria-label="当前会话"
      @click.self="
        sidebarOpen = false;
        contactsOpen = false;
      "
    >
      <header class="chat-header">
        <button
          class="icon-button mobile-only"
          aria-label="打开会话列表"
          @click="
            sidebarOpen = !sidebarOpen;
            contactsOpen = false;
          "
        >
          ☰
        </button>
        <div class="room-icon">{{ active?.kind === "direct" ? "◌" : "#" }}</div>
        <div>
          <h2>{{ active?.name ?? "选择会话" }}</h2>
          <p>
            {{
              active?.kind === "channel"
                ? "公开频道 · 所有用户可参与"
                : active
                  ? "私人会话 · 仅参与者可见"
                  : "在侧栏中选择一个频道"
            }}
          </p>
        </div>
        <button
          class="icon-button mobile-only"
          aria-label="打开联系人"
          @click="
            contactsOpen = !contactsOpen;
            sidebarOpen = false;
          "
        >
          ♙
        </button>
      </header>
      <div ref="history" class="history" @scroll.passive="readAtBottom">
        <div id="history-inner">
          <button
            v-if="hasMore && orderedMessages.length"
            class="history-more"
            :disabled="loadingOlder"
            @click="older"
          >
            {{ loadingOlder ? "加载中…" : "加载更早消息" }}
          </button>
          <div v-if="!orderedMessages.length" class="empty">
            <div class="empty-glyph">
              {{ active?.kind === "channel" ? "#" : "◌" }}
            </div>
            <h3>
              {{
                active && !historyReady
                  ? "正在同步消息…"
                  : active
                    ? "对话从这里开始"
                    : "开始一段对话"
              }}
            </h3>
            <p v-if="historyReady">发送一条消息，开启交流。</p>
          </div>
          <template v-for="entry in datedMessages" :key="entry.message.id">
            <div v-if="entry.divider" class="date-marker">
              {{ entry.divider }}
            </div>
            <article
              class="message"
              :class="{ own: entry.message.sender_id === me.id }"
            >
              <span class="avatar" :data-tone="entry.message.sender_id % 4">{{
                initials(entry.message.sender)
              }}</span>
              <div class="message-body">
                <div class="msg-meta">
                  <strong>{{
                    entry.message.sender_id === me.id
                      ? "你"
                      : entry.message.sender
                  }}</strong><time :datetime="entry.message.created_at">{{
                    entry.time
                  }}</time>
                </div>
                <div class="bubble">{{ entry.message.content }}</div>
                <small
                  v-if="
                    active?.kind === 'direct' &&
                    entry.message.sender_id === me.id &&
                    activeSummary?.peer_read_seq !== undefined
                  "
                  class="receipt"
                  >{{
                    activeSummary.peer_read_seq >= entry.message.room_seq
                      ? "已读"
                      : "未读"
                  }}</small
                >
              </div>
            </article>
          </template>
        </div>
      </div>
      <div class="composer-area">
        <p role="alert" class="error">{{ error }}</p>
        <form class="composer" @submit.prevent="send">
          <textarea
            v-model="draft"
            rows="2"
            maxlength="2000"
            :placeholder="
              navigating
                ? '正在切换会话…'
                : active
                  ? '发送消息至 ' + active.name
                  : '输入消息…'
            "
            aria-label="消息内容"
            :disabled="!active || navigating"
            @keydown="composerKey"
          ></textarea>
          <div class="composer-actions">
            <span>Enter 发送 · Shift + Enter 换行</span
            ><button
              class="primary send-button"
              type="submit"
              :disabled="!canSend"
            >
              {{ sending ? "发送中…" : "发送" }}
              <span aria-hidden="true">↗</span>
            </button>
          </div>
        </form>
      </div>
    </section>
    <aside
      class="contacts-panel"
      :class="{ open: contactsOpen }"
      aria-label="联系人"
    >
      <header>
        <div>
          <h2>联系人</h2>
          <p>开始私聊</p>
        </div>
        <button
          class="icon-button"
          title="刷新联系人"
          aria-label="刷新联系人"
          @click="refreshContacts().catch(report)"
        >
          ↻
        </button>
      </header>
      <div class="contacts-list">
        <button
          v-for="contact in contactsList"
          :key="contact.id"
          class="contact"
          :disabled="navigating"
          @click="direct(contact)"
        >
          <span class="avatar" :data-tone="contact.id % 4">{{
            initials(contact.username)
          }}</span>
          <div class="contact-info">
            <span>{{ contact.username }}</span><small
              class="contact-status"
              :data-state="
                presenceFresh && contact.online_known !== false
                  ? contact.online
                    ? 'online'
                    : 'offline'
                  : 'unknown'
              "
              >{{
                !presenceFresh || contact.online_known === false
                  ? "状态未知"
                  : contact.online_scope === "gateway"
                    ? contact.online
                      ? "本节点在线"
                      : "本节点未连接"
                    : contact.online
                      ? "在线"
                      : "离线"
              }}</small
            >
          </div>
        </button>
        <p v-if="!contactsList.length" class="muted-note">
          暂无其他账户。可使用另一个浏览器窗口注册第二个账户。
        </p>
      </div>
      <div class="contacts-footer">
        <span class="status-dot"></span> 私聊仅对参与者可见
      </div>
    </aside>
    <dialog ref="channelDialog">
      <form @submit.prevent="submitChannel">
        <h2>创建频道</h2>
        <p>新频道将对所有已登录用户开放。</p>
        <label for="channel-name">频道名称</label
        ><input
          id="channel-name"
          v-model="channelName"
          maxlength="40"
          required
          placeholder="例如：backend-dev"
        />
        <p role="alert" class="error">{{ channelError }}</p>
        <div class="dialog-actions">
          <button
            type="button"
            class="secondary"
            @click="channelDialog?.close()"
          >
            取消</button
          ><button type="submit" class="primary" :disabled="creating">
            创建
          </button>
        </div>
      </form>
    </dialog>
    <SessionManager v-if="sessionsOpen" @close="sessionsOpen = false" />
  </main>
</template>
