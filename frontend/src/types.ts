export interface User {
  id: number;
  username: string;
}

export interface Contact extends User {
  online: boolean;
  online_known?: boolean;
  online_scope?: "cluster" | "gateway";
}

export interface LoginSession {
  id: number;
  user_agent: string;
  created_at: string;
  expires_at: string;
  current: boolean;
}

export interface Room {
  id: number;
  kind: "channel" | "direct";
  name: string;
}
export interface RoomSummary extends Room {
  latest_seq: number;
  read_seq: number;
  unread_count: number;
  peer_read_seq?: number;
}
export interface ReadState {
  room_id: number;
  read_seq: number;
}

export interface Message {
  id: number;
  room_id: number;
  room_seq: number;
  sender_id: number;
  sender: string;
  client_id: string;
  content: string;
  created_at: string;
}

export type ChatEvent =
  | { type: "message"; message: Message }
  | { type: "message_available"; room_id: number }
  | { type: "rooms_changed" }
  | { type: "read_changed"; room_id: number };

export interface Credentials {
  username: string;
  password: string;
}
