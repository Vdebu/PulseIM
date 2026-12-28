<script setup lang="ts">
import { onMounted, ref } from "vue";
import { useSessions } from "../useSessions";
import type { LoginSession } from "../types";

const emit = defineEmits<{ close: [] }>();
const dialog = ref<HTMLDialogElement | null>(null);
const confirming = ref<number | null>(null);
const { sessions, loading, revoking, error, refresh, revoke } = useSessions();
const date = new Intl.DateTimeFormat("zh-CN", {
  dateStyle: "medium",
  timeStyle: "short",
});
onMounted(() => {
  dialog.value?.showModal();
  void refresh();
});
async function confirm(session: LoginSession) {
  confirming.value = null;
  await revoke(session);
}
</script>

<template>
  <dialog
    ref="dialog"
    class="sessions-dialog"
    aria-labelledby="sessions-title"
    @close="emit('close')"
  >
    <div class="sessions-heading">
      <div>
        <h2 id="sessions-title">登录设备</h2>
        <p>查看当前账号的有效登录会话，撤销不再使用的登录。</p>
      </div>
      <button
        type="button"
        class="icon-button"
        aria-label="关闭登录设备"
        @click="dialog?.close()"
      >
        ×
      </button>
    </div>
    <div class="sessions-toolbar">
      <span>{{ loading ? "正在加载…" : sessions.length + " 个有效会话" }}</span>
      <button
        class="secondary"
        type="button"
        :disabled="loading || revoking !== null"
        @click="refresh"
      >
        刷新
      </button>
    </div>
    <p role="alert" class="error">{{ error }}</p>
    <ul class="sessions-list" aria-label="有效登录会话">
      <li v-for="session in sessions" :key="session.id" class="session-item">
        <div class="session-description">
          <strong>{{
            session.current ? "当前会话" : "其他会话 #" + session.id
          }}</strong>
          <p class="session-agent">{{ session.user_agent || "未知客户端" }}</p>
          <span>登录：{{ date.format(new Date(session.created_at)) }}</span>
          <span>到期：{{ date.format(new Date(session.expires_at)) }}</span>
        </div>
        <div v-if="session.current" class="session-current">正在使用</div>
        <div v-else class="session-actions">
          <template v-if="confirming === session.id">
            <button
              type="button"
              class="session-revoke"
              @click="confirm(session)"
            >
              确认撤销
            </button>
            <button type="button" class="secondary" @click="confirming = null">
              取消
            </button>
          </template>
          <button
            v-else
            type="button"
            class="session-revoke"
            :disabled="loading || revoking !== null"
            @click="confirming = session.id"
          >
            撤销登录
          </button>
        </div>
      </li>
    </ul>
    <p v-if="!loading && !sessions.length && !error">暂无有效会话。</p>
    <div class="dialog-actions">
      <button class="secondary" type="button" @click="dialog?.close()">
        关闭
      </button>
    </div>
  </dialog>
</template>

<style scoped>
.sessions-dialog {
  width: min(600px, 92vw);
}
.sessions-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}
.sessions-heading h2 {
  margin: 0;
}
.sessions-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin: 16px 0 10px;
  color: var(--muted);
  font-size: 13px;
}
.sessions-list {
  list-style: none;
  margin: 0;
  padding: 0;
  max-height: min(55vh, 420px);
  overflow: auto;
}
.session-item {
  border-top: 1px solid var(--line);
  padding: 14px 2px;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}
.session-description {
  display: grid;
  gap: 4px;
  min-width: 0;
  flex: 1;
}
.session-description strong {
  font-size: 14px;
  color: #25443c;
}
.session-description span {
  font-size: 11px;
  color: var(--muted);
}
.session-description p.session-agent {
  margin: 0;
  font-size: 12px;
  overflow-wrap: anywhere;
}
.session-current {
  font-size: 12px;
  font-weight: 600;
  color: var(--accent);
  white-space: nowrap;
}
.session-actions {
  flex-shrink: 0;
  display: flex;
  flex-direction: column;
  align-items: stretch;
  gap: 6px;
}
.session-actions button {
  font-size: 12px;
  padding: 7px 10px;
}
.session-revoke {
  border: 1px solid #e6b7b7;
  background: #fff4f4;
  color: #a12424;
  border-radius: 8px;
}
</style>
