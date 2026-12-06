/**
 * Weixin iLink Bot 3.0 protocol types aligned with Tencent/openclaw-weixin.
 */

export interface BaseInfo {
  channel_version: string;
  bot_agent?: string;
}

export const UploadMediaType = {
  IMAGE: 1,
  VIDEO: 2,
  FILE: 3,
  VOICE: 4,
} as const;
export type UploadMediaTypeValue = (typeof UploadMediaType)[keyof typeof UploadMediaType];

export const MessageType = {
  NONE: 0,
  USER: 1,
  BOT: 2,
} as const;

export const MessageItemType = {
  NONE: 0,
  TEXT: 1,
  IMAGE: 2,
  VOICE: 3,
  FILE: 4,
  VIDEO: 5,
  TOOL_CALL_START: 11,
  TOOL_CALL_RESULT: 12,
} as const;
export type MessageItemTypeValue = (typeof MessageItemType)[keyof typeof MessageItemType];

export const MessageState = {
  NEW: 0,
  GENERATING: 1,
  FINISH: 2,
} as const;

export const STALE_TOKEN_ERRCODE = -14;

export interface TextItem {
  text?: string;
}

export interface CDNMedia {
  encrypt_query_param?: string;
  aes_key?: string;
  encrypt_type?: number;
  full_url?: string;
}

export interface ImageItem {
  media?: CDNMedia;
  thumb_media?: CDNMedia;
  /** Raw AES-128 key as 32-char hex string; takes precedence over media.aes_key on inbound. */
  aeskey?: string;
  url?: string;
  mid_size?: number;
  thumb_size?: number;
  thumb_height?: number;
  thumb_width?: number;
  hd_size?: number;
}

export interface VoiceItem {
  media?: CDNMedia;
  encode_type?: number;
  bits_per_sample?: number;
  sample_rate?: number;
  playtime?: number;
  text?: string;
}

export interface FileItem {
  media?: CDNMedia;
  file_name?: string;
  md5?: string;
  len?: string;
}

export interface VideoItem {
  media?: CDNMedia;
  video_size?: number;
  play_length?: number;
  video_md5?: string;
  thumb_media?: CDNMedia;
  thumb_size?: number;
  thumb_height?: number;
  thumb_width?: number;
}

export interface PartialText {
  start: string;
  end: string;
  startindex: number;
  endindex: number;
  quotemd5: string;
}

export interface RefMessage {
  message_item?: MessageItem;
  title?: string;
  /** uint64 on the wire; parsed losslessly as string. */
  svr_id?: string;
  partial_text?: PartialText;
}

export interface MessageItem {
  type?: number;
  create_time_ms?: number;
  update_time_ms?: number;
  is_completed?: boolean;
  /** uint64 on the wire; parsed losslessly as string. */
  msg_id?: string;
  ref_msg?: RefMessage;
  text_item?: TextItem;
  image_item?: ImageItem;
  voice_item?: VoiceItem;
  file_item?: FileItem;
  video_item?: VideoItem;
}

export interface WeixinMessage {
  seq?: number;
  /** uint64 on the wire; parsed losslessly as string. */
  message_id?: string;
  from_user_id?: string;
  to_user_id?: string;
  client_id?: string;
  create_time_ms?: number;
  update_time_ms?: number;
  delete_time_ms?: number;
  session_id?: string;
  group_id?: string;
  message_type?: number;
  message_state?: number;
  item_list?: MessageItem[];
  context_token?: string;
  run_id?: string;
}

export interface GetUpdatesReq {
  get_updates_buf: string;
}

export interface GetUpdatesResp {
  ret?: number;
  errcode?: number;
  errmsg?: string;
  msgs?: WeixinMessage[];
  get_updates_buf?: string;
  longpolling_timeout_ms?: number;
}

export interface GetUploadUrlReq {
  filekey: string;
  media_type: UploadMediaTypeValue;
  to_user_id: string;
  rawsize: number;
  rawfilemd5: string;
  filesize: number;
  no_need_thumb: boolean;
  aeskey: string;
}

export interface GetUploadUrlResp {
  ret?: number;
  errcode?: number;
  errmsg?: string;
  upload_param?: string;
  thumb_upload_param?: string;
  upload_full_url?: string;
}

export interface SendMessageReq {
  msg: WeixinMessage;
}

export interface SendMessageResp {
  /** uint64 on the wire; parsed losslessly as string. */
  message_id?: string;
  ret?: number;
  errcode?: number;
  errmsg?: string;
}

export interface NotifyLifecycleResp {
  ret?: number;
  errmsg?: string;
}

export interface QrCodeResp {
  qrcode: string;
  qrcode_img_content: string;
  ret?: number;
  errmsg?: string;
}

export type QrCodeStatus =
  | "wait"
  | "scaned"
  | "confirmed"
  | "expired"
  | "need_verifycode"
  | "confirmed_but_need_verifycode"
  | "verify_code_blocked"
  | "scaned_but_redirect"
  | "binded_redirect"
  | string;

export interface QrCodeStatusResp {
  status: QrCodeStatus;
  bot_token?: string;
  ilink_bot_id?: string;
  baseurl?: string;
  ilink_user_id?: string;
  redirect_host?: string;
  ret?: number;
  errmsg?: string;
}

export interface Credentials {
  bot_token: string;
  ilink_bot_id: string;
  baseurl: string;
  ilink_user_id: string;
  saved_at_ms: number;
  /** Up to 10 most recent bot tokens for local_token_list on re-login. */
  local_token_history?: string[];
}

export interface AccountCredentials extends Credentials {
  /** User-friendly unique account alias (e.g. "main", "work"). */
  alias: string;
  /** Whether this account is the default account when --account is omitted. */
  is_default: boolean;
}

export interface AccountsStoreFile {
  version: 2;
  accounts: AccountCredentials[];
}
