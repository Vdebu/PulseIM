import { onBeforeUnmount, ref } from "vue";
import { ApiError, chatApi, errorMessage } from "./api";
import type { LoginSession } from "./types";

// Session list management is scoped to the dialog; a late response from a
// closed dialog must not replace a newer dialog's data.
export function useSessions() {
  const sessions = ref<LoginSession[]>([]);
  const loading = ref(false);
  const revoking = ref<number | null>(null);
  const error = ref("");
  let controller: AbortController | null = null;
  let disposed = false;
  onBeforeUnmount(() => {
    disposed = true;
    controller?.abort();
  });

  async function refresh() {
    controller?.abort();
    const request = new AbortController();
    controller = request;
    loading.value = true;
    error.value = "";
    const timeout = setTimeout(() => request.abort(), 5000);
    try {
      const result = await chatApi.sessions(request.signal);
      if (!disposed && controller === request) sessions.value = result;
    } catch (cause) {
      if (!disposed && controller === request)
        error.value = errorMessage(cause);
    } finally {
      clearTimeout(timeout);
      if (controller === request) {
        controller = null;
        loading.value = false;
      }
    }
  }

  async function revoke(session: LoginSession) {
    if (session.current || revoking.value !== null || loading.value) return;
    revoking.value = session.id;
    error.value = "";
    try {
      await chatApi.revokeSession(session.id);
      if (!disposed) await refresh();
    } catch (cause) {
      // Another device may have logged out after we fetched the list.
      if (!disposed && cause instanceof ApiError && cause.status === 404)
        await refresh();
      else if (!disposed) error.value = errorMessage(cause);
    } finally {
      if (!disposed) revoking.value = null;
    }
  }

  return { sessions, loading, revoking, error, refresh, revoke };
}
