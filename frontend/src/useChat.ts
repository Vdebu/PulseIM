import { computed, onBeforeUnmount, ref } from "vue";
import { ApiError, chatApi, errorMessage } from "./api";
import type {
  ChatEvent,
  Contact,
  Credentials,
  Message,
  Room,
  RoomSummary,
  User,
} from "./types";

type Retry = { room: number; content: string; key: string };
type RoomSync = {
  room: number;
  ready: boolean;
  seq: number;
  running: boolean;
  dirty: boolean;
};

export function useChat() {
  const me = ref<User | null>(null);
  const rooms = ref<RoomSummary[]>([]);
  const contacts = ref<Contact[]>([]);
  const presenceFresh = ref(false);
  const active = ref<Room | null>(null);
  const messages = ref(new Map<number, Message>());
  const orderedMessages = computed(() =>
    [...messages.value.values()].sort((a, b) => a.room_seq - b.room_seq),
  );
  const activeSummary = computed(() =>
    rooms.value.find((r) => r.id === active.value?.id),
  );
  const historyReady = ref(false);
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
  let roomSync: RoomSync | null = null;
  let historyTimer: ReturnType<typeof setTimeout> | undefined;
  let summaryTimer: ReturnType<typeof setTimeout> | undefined;
  const readInFlight = new Map<number, number>();
  const readAcknowledged = new Map<number, number>();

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
    clearTimeout(historyTimer);
    clearTimeout(summaryTimer);
    historyTimer = undefined;
    summaryTimer = undefined;
    roomSync = null;
    historyReady.value = false;
    readInFlight.clear();
    readAcknowledged.clear();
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

  // The socket is an invalidation signal; only committed history establishes
  // a contiguous forward cursor. Each selection has its own isolated job.
  async function syncHistory(job: RoomSync) {
    if (job !== roomSync || job.running) return;
    job.running = true;
    job.dirty = false;
    try {
      if (!job.ready) {
        const page = await chatApi.history(job.room);
        if (job !== roomSync) return;
        merge(page);
        job.seq = page.at(-1)?.room_seq ?? 0;
        hasMore.value = (page[0]?.room_seq ?? 1) > 1;
        job.ready = true;
        historyReady.value = true;
      }
      // Bound each job so an active room cannot monopolize the UI.
      for (let i = 0; i < 10; i++) {
        const page = await chatApi.historyAfter(job.room, job.seq);
        if (job !== roomSync) return;
        if (page.some((item, index) => item.room_seq !== job.seq + index + 1))
          throw new Error("消息序号不连续，请重试同步");
        if (page.length) {
          job.seq = page.at(-1)!.room_seq;
          merge(page);
        }
        if (page.length < 50) return;
      }
      job.dirty = true;
    } catch (cause) {
      if (job === roomSync) report(cause);
    } finally {
      job.running = false;
      if (job === roomSync && job.dirty) scheduleHistory();
    }
  }
  function scheduleHistory() {
    const job = roomSync;
    if (!job) return;
    if (job.running) {
      job.dirty = true;
      return;
    }
    if (historyTimer !== undefined) return;
    historyTimer = setTimeout(() => {
      historyTimer = undefined;
      void syncHistory(job);
    }, 80);
  }
  function scheduleRooms() {
    if (summaryTimer !== undefined || !me.value) return;
    const epoch = sessionEpoch;
    summaryTimer = setTimeout(() => {
      summaryTimer = undefined;
      void refreshRooms().catch((cause) => {
        if (epoch === sessionEpoch) report(cause);
      });
    }, 100);
  }
  // Called by the view only after rendering, while visible at the bottom.
  async function markVisibleRead() {
    const job = roomSync;
    if (!job?.ready || !job.seq || !me.value) return;
    const id = job.room;
    const seq = job.seq;
    const stored = Math.max(
      activeSummary.value?.read_seq ?? 0,
      readAcknowledged.get(id) ?? 0,
    );
    if (seq <= stored || readInFlight.has(id)) return;
    const epoch = sessionEpoch;
    readInFlight.set(id, seq);
    try {
      const state = await chatApi.markRead(id, seq);
      if (epoch !== sessionEpoch) return;
      readAcknowledged.set(id, state.read_seq);
      scheduleRooms();
    } catch (cause) {
      if (epoch === sessionEpoch) report(cause);
    } finally {
      if (epoch === sessionEpoch) readInFlight.delete(id);
    }
  }

  async function selectRoom(room: Room) {
    ++roomEpoch;
    clearTimeout(historyTimer);
    historyTimer = undefined;
    const job = {
      room: room.id,
      ready: false,
      seq: 0,
      running: false,
      dirty: false,
    };
    roomSync = job;
    historyReady.value = false;
    active.value = room;
    messages.value.clear();
    hasMore.value = false;
    loadingOlder.value = false;
    draft.value = "";
    retry = null;
    error.value = "";
    await syncHistory(job);
  }

  async function refreshRooms() {
    const session = sessionEpoch;
    const request = ++roomRequest;
    const result = await chatApi.rooms();
    if (session !== sessionEpoch || request !== roomRequest) return;
    rooms.value = result;
    if (
      roomSync &&
      (!roomSync.ready || (activeSummary.value?.latest_seq ?? 0) > roomSync.seq)
    )
      scheduleHistory();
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
      scheduleRooms();
      void refreshContacts().catch(() => {});
      scheduleHistory();
    };
    ws.onmessage = (event) => {
      if (!current()) return;
      let value: ChatEvent;
      try {
        value = JSON.parse(String(event.data)) as ChatEvent;
      } catch {
        return;
      }
      if (value.type === "rooms_changed" || value.type === "read_changed") {
        scheduleRooms();
      } else if (value.type === "message" && value.message) {
        const item = value.message;
        if (active.value?.id === item.room_id) scheduleHistory();
        scheduleRooms();
      } else if (value.type === "message_available") {
        if (active.value?.id === value.room_id) scheduleHistory();
        scheduleRooms();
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
      scheduleRooms();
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
      const result = await chatApi.history(room.id, oldest.room_seq);
      if (epoch === roomEpoch) {
        merge(result);
        hasMore.value = (result[0]?.room_seq ?? 1) > 1;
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
      await chatApi.send(room.id, content, key);
      if (roomStamp === roomEpoch) {
        scheduleHistory();
        if (draft.value.trim() === content) draft.value = "";
        retry = null;
      }
      if (sessionStamp === sessionEpoch) scheduleRooms();
    } catch (cause) {
      if (roomStamp === roomEpoch) {
        if (
          cause instanceof ApiError &&
          (cause.status === 503 || cause.status === 504)
        ) {
          // The server may already have committed. Preserve the draft and
          // client_id; a retry in this room with the same content is safe.
          error.value = "暂时无法确认发送结果，请保持内容不变并重试。";
          scheduleHistory();
          scheduleRooms();
        } else {
          report(cause);
        }
      }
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
