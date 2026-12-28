export interface User {
  id: number;
  username: string;
}

export interface Contact extends User {
  online: boolean;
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

export interface Message {
  id: number;
  room_id: number;
  sender_id: number;
  sender: string;
  client_id: string;
  content: string;
  created_at: string;
}

export type ChatEvent =
  { type: "message"; message: Message } | { type: "rooms_changed" };

export interface Credentials {
  username: string;
  password: string;
}
