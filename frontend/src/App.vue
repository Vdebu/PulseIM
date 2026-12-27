<script setup lang="ts">
import { onMounted, ref } from "vue";
import AuthView from "./components/AuthView.vue";
import ChatWorkspace from "./components/ChatWorkspace.vue";
import { useChat } from "./useChat";

const chat = useChat();
const { me } = chat;
const checking = ref(true);
onMounted(async () => {
  try {
    await chat.restore();
  } finally {
    checking.value = false;
  }
});
</script>

<template>
  <main v-if="checking" class="startup" role="status">正在连接 PulseIM…</main>
  <ChatWorkspace v-else-if="me" :chat="chat" :me="me" />
  <AuthView v-else :authenticate="chat.authenticate" />
</template>
