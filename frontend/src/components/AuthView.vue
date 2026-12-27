<script setup lang="ts">
import { ref } from "vue";
import { errorMessage } from "../api";
import type { Credentials } from "../types";

const props = defineProps<{
  authenticate: (register: boolean, credentials: Credentials) => Promise<void>;
}>();
const register = ref(false);
const username = ref("");
const password = ref("");
const busy = ref(false);
const error = ref("");
async function submit() {
  busy.value = true;
  error.value = "";
  try {
    await props.authenticate(register.value, {
      username: username.value,
      password: password.value,
    });
    password.value = "";
  } catch (cause) {
    error.value = errorMessage(cause);
  } finally {
    busy.value = false;
  }
}
function toggle() {
  register.value = !register.value;
  error.value = "";
}
</script>

<template>
  <main class="auth">
    <div class="auth-visual">
      <div class="brand">
        <span class="brand-mark">P</span><span>PulseIM</span>
      </div>
      <div class="auth-head">
        <span class="eyebrow">实时通讯</span>
        <h1>连接此刻，<br />畅所欲言。</h1>
        <p>在线交流、私人对话与团队频道。</p>
      </div>
      <div class="visual-rings" aria-hidden="true">
        <span></span><span></span><span></span><span></span>
        <div class="visual-core">P</div>
      </div>
    </div>
    <div class="auth-content">
      <form class="auth-form" @submit.prevent="submit">
        <h2>{{ register ? "创建你的账户" : "欢迎回来" }}</h2>
        <p>
          {{
            register ? "注册后即可加入频道、开启私聊" : "登录你的 PulseIM 账户"
          }}
        </p>
        <label for="username">用户名</label>
        <input
          id="username"
          v-model="username"
          placeholder="your_username"
          minlength="3"
          maxlength="24"
          autocomplete="username"
          required
        />
        <label for="password">密码</label>
        <input
          id="password"
          v-model="password"
          type="password"
          :autocomplete="register ? 'new-password' : 'current-password'"
          minlength="8"
          maxlength="72"
          placeholder="至少 8 个字符"
          required
        />
        <button class="primary" type="submit" :disabled="busy">
          {{ busy ? "处理中…" : register ? "创建账户" : "登录" }}
        </button>
        <p role="alert" class="error">{{ error }}</p>
        <div class="auth-switch">
          <span>{{ register ? "已有账户？" : "还没有账户？" }}</span><button
            class="text-button"
            type="button"
            :disabled="busy"
            @click="toggle"
          >
            {{ register ? "返回登录" : "创建账户" }}
          </button>
        </div>
      </form>
    </div>
  </main>
</template>
