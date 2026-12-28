import { computed, onBeforeUnmount, ref } from "vue";
import { ApiError, chatApi, errorMessage } from "./api";
import type {
  ChatEvent,
  Contact,
  Credentials,
  Message,
  Room,
  User,
} from "./types";

type Retry = { room: number; content: string; key: string };

export function useChat() {
  const me = ref<User | null>(null);
  const rooms = ref<Room[]>([]);
  const contacts = ref<Contact[]>([]);
  const presenceFresh = ref(false);
  const active = ref<Room | null>(null);
  const messages = ref(new Map<number, Message>());
  const unread = ref(new Map<number, number>());
  const orderedMessages = computed(() =>
    [...messages.value.values()].sort((a, b) => a.id - b.id),
  );
  const connected = ref(false);
  const draft = ref("");
  const error = ref("");
  const hasMore = ref(false);
  const loadingOlder = ref(false);
  const sending = ref(false);
  const navigating = ref(false);
  let sessionEpoch = 0;
  let roomEpoch = 0;
  let roomRequest = 0;
  let contactRequest = 0;
  let retry: Retry | null = null;
  let socket: WebSocket | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  let contactTimer: ReturnType<typeof setInterval> | undefined;
  let contactController: AbortController | null = null;

  function report(cause: unknown) {
    error.value = errorMessage(cause);
  }
  function merge(list: Message[]) {
    for (const item of list) messages.value.set(item.id, item);
  }

  function stopLocal() {
    sessionEpoch++;
    roomEpoch++;
    contactRequest++;
    clearInterval(contactTimer);
    clearTimeout(reconnectTimer);
    contactController?.abort();
    contactController = null;
    const old = socket;
    socket = null;
    old?.close();
    me.value = null;
    connected.value = false;
    rooms.value = [];
    contacts.value = [];
    presenceFresh.value = false;
    active.value = null;
    messages.value.clear();
    unread.value.clear();
    draft.value = "";
    error.value = "";
    retry = null;
    sending.value = false;
    navigating.value = false;
    loadingOlder.value = false;
    hasMore.value = false;
  }
  onBeforeUnmount(stopLocal);

  async function refreshContacts() {
    if (!me.value) return;
    const request = ++contactRequest;
    contactController?.abort();
    const controller = new AbortController();
    contactController = controller;
    const timeout = setTimeout(() => controller.abort(), 4000);
    try {
      const result = await chatApi.contacts(controller.signal);
      if (request !== contactRequest) return;
      contacts.value = result;
      presenceFresh.value = true;
    } catch (cause) {
      if (request !== contactRequest) return;
      presenceFresh.value = false;
      if (cause instanceof ApiError && cause.status === 401) stopLocal();
      else throw cause;
    } finally {
      clearTimeout(timeout);
      if (contactController === controller) contactController = null;
    }
  }

  async function refreshHistory(initial = false) {
    const room = active.value;
    if (!room) return;
    const epoch = roomEpoch;
    const result = await chatApi.history(room.id);
    if (epoch !== roomEpoch) return;
    merge(result);
    if (initial || messages.value.size <= 50)
      hasMore.value = result.length === 50;
  }

  async function selectRoom(room: Room) {
    const epoch = ++roomEpoch;
    active.value = room;
    messages.value.clear();
    unread.value.delete(room.id);
    hasMore.value = false;
    loadingOlder.value = false;
    draft.value = "";
    retry = null;
    error.value = "";
    try {
      await refreshHistory(true);
    } catch (cause) {
      if (epoch === roomEpoch) report(cause);
    }
  }

  async function refreshRooms() {
    const session = sessionEpoch;
    const request = ++roomRequest;
    const result = await chatApi.rooms();
    if (session !== sessionEpoch || request !== roomRequest) return;
    rooms.value = result;
    const first = result[0];
    if (!active.value && first && !navigating.value) await selectRoom(first);
  }

  function connect() {
    if (!me.value) return;
    const epoch = sessionEpoch;
    clearTimeout(reconnectTimer);
    const scheme = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(scheme + "//" + location.host + "/api/ws");
    socket = ws;
    connected.value = false;
    const current = () => socket === ws && epoch === sessionEpoch;
    ws.onopen = () => {
      if (!current()) return;
      connected.value = true;
      void refreshRooms().catch(report);
      void refreshContacts().catch(() => {});
      void refreshHistory().catch(report);
    };
    ws.onmessage = (event) => {
      if (!current()) return;
      let value: ChatEvent;
      try {
        value = JSON.parse(String(event.data)) as ChatEvent;
      } catch {
        return;
      }
      if (value.type === "rooms_changed") {
        void refreshRooms().catch(report);
      } else if (value.type === "message" && value.message) {
        const item = value.message;
        if (active.value?.id === item.room_id) merge([item]);
        else {
          unread.value.set(
            item.room_id,
            (unread.value.get(item.room_id) ?? 0) + 1,
          );
          if (!rooms.value.some((room) => room.id === item.room_id))
            void refreshRooms().catch(report);
        }
      }
    };
    ws.onclose = () => {
      if (!current()) return;
      connected.value = false;
      reconnectTimer = setTimeout(async () => {
        if (!current()) return;
        try {
          await chatApi.me();
        } catch (cause) {
          if (current() && cause instanceof ApiError && cause.status === 401)
            stopLocal();
        }
        if (current()) connect();
      }, 1800);
    };
  }

  function start(user: User) {
    stopLocal();
    me.value = user;
    connect();
    const current = sessionEpoch;
    void refreshRooms().catch((cause) => {
      if (current === sessionEpoch) report(cause);
    });
    void refreshContacts().catch(() => {});
    contactTimer = setInterval(() => {
      void refreshContacts().catch(() => {});
    }, 5000);
  }
  async function authenticate(register: boolean, credentials: Credentials) {
    start(await chatApi.authenticate(register, credentials));
  }
  async function restore() {
    try {
      start(await chatApi.me());
    } catch (cause) {
      if (!(cause instanceof ApiError && cause.status === 401)) report(cause);
    }
  }
  async function logout() {
    try {
      await chatApi.logout();
      stopLocal();
    } catch (cause) {
      if (cause instanceof ApiError && cause.status === 401) stopLocal();
      else report(cause);
    }
  }
  async function openDirect(user: User) {
    if (navigating.value) return;
    const epoch = sessionEpoch;
    navigating.value = true;
    try {
      const room = await chatApi.direct(user.id);
      if (epoch !== sessionEpoch) return;
      await selectRoom(room);
      if (epoch === sessionEpoch) await refreshRooms();
    } finally {
      if (epoch === sessionEpoch) navigating.value = false;
    }
  }
  async function createChannel(name: string) {
    if (navigating.value) return;
    const epoch = sessionEpoch;
    navigating.value = true;
    try {
      const room = await chatApi.createRoom(name);
      if (epoch !== sessionEpoch) return;
      await selectRoom(room);
      if (epoch === sessionEpoch) await refreshRooms();
    } finally {
      if (epoch === sessionEpoch) navigating.value = false;
    }
  }
  async function loadOlder() {
    const room = active.value;
    const oldest = orderedMessages.value[0];
    if (!room || !oldest || loadingOlder.value) return;
    const epoch = roomEpoch;
    loadingOlder.value = true;
    try {
      const result = await chatApi.history(room.id, oldest.id);
      if (epoch === roomEpoch) {
        merge(result);
        hasMore.value = result.length === 50;
      }
    } catch (cause) {
      if (epoch === roomEpoch) report(cause);
    } finally {
      if (epoch === roomEpoch) loadingOlder.value = false;
    }
  }
  async function send() {
    const room = active.value;
    const content = draft.value.trim();
    if (!room || !content || sending.value || navigating.value) return;
    const roomStamp = roomEpoch;
    const sessionStamp = sessionEpoch;
    const key =
      retry?.room === room.id && retry.content === content
        ? retry.key
        : crypto.randomUUID();
    retry = { room: room.id, content, key };
    sending.value = true;
    error.value = "";
    try {
      const result = await chatApi.send(room.id, content, key);
      if (roomStamp === roomEpoch) {
        merge([result]);
        if (draft.value.trim() === content) draft.value = "";
        retry = null;
      }
    } catch (cause) {
      if (roomStamp === roomEpoch) report(cause);
    } finally {
      if (sessionStamp === sessionEpoch) sending.value = false;
    }
  }

  return {
    me,
    rooms,
    contacts,
    presenceFresh,
    active,
    orderedMessages,
    unread,
    connected,
    draft,
    error,
    hasMore,
    loadingOlder,
    sending,
    navigating,
    authenticate,
    restore,
    logout,
    selectRoom,
    openDirect,
    createChannel,
    loadOlder,
    send,
    refreshContacts,
    report,
  };
}

export type ChatState = ReturnType<typeof useChat>;
