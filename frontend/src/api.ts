import type {
  Contact,
  Credentials,
  LoginSession,
  Message,
  ReadState,
  Room,
  RoomSummary,
  User,
} from "./types";

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

async function request<T>(
  path: string,
  method = "GET",
  body?: unknown,
  signal?: AbortSignal,
): Promise<T> {
  const response = await fetch("/api" + path, {
    method,
    credentials: "same-origin",
    headers:
      body === undefined ? undefined : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  });
  const data: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const message =
      typeof data === "object" &&
      data !== null &&
      "error" in data &&
      typeof data.error === "string"
        ? data.error
        : "请求失败";
    throw new ApiError(response.status, message);
  }
  if (data === null) throw new Error("服务器响应异常");
  return data as T;
}

export const chatApi = {
  me: () => request<User>("/me"),
  authenticate: (register: boolean, credentials: Credentials) =>
    request<User>(register ? "/register" : "/login", "POST", credentials),
  logout: () => request<{ ok: boolean }>("/logout", "POST"),
  sessions: (signal?: AbortSignal) =>
    request<LoginSession[]>("/sessions", "GET", undefined, signal),
  revokeSession: (id: number) =>
    request<{ ok: boolean }>(`/sessions/${id}`, "DELETE"),
  contacts: (signal?: AbortSignal) =>
    request<Contact[]>("/users", "GET", undefined, signal),
  rooms: () => request<RoomSummary[]>("/rooms"),
  createRoom: (name: string) => request<Room>("/rooms", "POST", { name }),
  direct: (user_id: number) => request<Room>("/direct", "POST", { user_id }),
  history: (id: number, before?: number) =>
    request<Message[]>(
      `/rooms/${id}/messages?limit=50${before === undefined ? "" : `&before_seq=${before}`}`,
    ),
  historyAfter: (id: number, after: number) =>
    request<Message[]>(`/rooms/${id}/messages?limit=50&after_seq=${after}`),
  markRead: (id: number, read_seq: number) =>
    request<ReadState>(`/rooms/${id}/read`, "PUT", { read_seq }),
  send: (id: number, content: string, client_id: string) =>
    request<Message>(`/rooms/${id}/messages`, "POST", { content, client_id }),
};

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : "发生未知错误";
}
