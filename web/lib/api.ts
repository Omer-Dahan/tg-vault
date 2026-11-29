export type JobStatus =
  | "running"
  | "interrupted"
  | "paused"
  | "stopping"
  | "stopped"
  | "done"
  | "partial"
  | "error"
  | "waiting"
  | "quota"
  | "blocked"
  | "session_expired";

export interface JobRecord {
  id: string;
  source_chat: number;
  target_channel: number;
  min_id: number;
  max_id: number;
  sender_id: number | null;
  status: JobStatus;
  done_ranges: number;
  total_ranges: number;
  error: string | null;
  quarantined?: { message_id: number; kind: string | null; size: number }[];
  notice?: string | null;
  resume_at?: string | null;
  wait_reason?: string | null;
  quota_overshoot?: { kind: "download" | "upload"; file_bytes: number; remaining: number; over_by: number; open: boolean } | null;
}

export interface ActivityFile {
  message_id: number;
  size: number;
  bytes_done: number;
  chunks_done: number;
  chunks_total: number;
}

export interface Activity {
  kind: "job";
  step: string;
  step_label: string;
  file: ActivityFile | null;
  files_done: number;
  bytes_archived: number;
  overall_percent: number;
  text: string;
}

export interface StateResponse {
  approve: boolean;
  job: JobRecord | null;
  activity?: Activity;
  initialized: boolean;
  unlocked: boolean;
}

export interface AccountInfo {
  id: string;
  daily_cap: number;
  sent_today: number;
}

export interface AccountsResponse {
  accounts: AccountInfo[];
}

export type DialogType = "user" | "bot" | "group" | "channel";

export interface DialogInfo {
  id: number;
  title: string;
  is_mine?: boolean;
  is_bot?: boolean;
  type?: DialogType;
  is_admin?: boolean;
}

export interface DialogsResponse {
  dialogs: DialogInfo[];
}

export interface RangePreviewRequest {
  source_chat: number;
  min_id: number;
  max_id: number;
  sender_id?: number;
}

export interface RangePreviewBucket {
  count: number;
  bytes: number;
}

export interface RangePreviewResponse {
  out_true: RangePreviewBucket;
  out_false: RangePreviewBucket;
}

export interface JobStartRequest {
  source_chat: number;
  target_channel: number;
  min_id: number;
  max_id: number;
  sender_id?: number;
}

export interface ApiConfig {
  baseUrl: string;
  token: string;
}

const TOKEN_STORAGE_KEY = "tgvault_token";

export function readApiConfig(): ApiConfig {
  if (typeof window === "undefined") {
    return { baseUrl: "", token: "" };
  }
  const fromUrl = new URL(window.location.href).searchParams.get("token");
  if (fromUrl) {
    window.sessionStorage.setItem(TOKEN_STORAGE_KEY, fromUrl);
  }
  const token = fromUrl ?? window.sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? "";
  return { baseUrl: "", token };
}

async function request<T>(
  config: ApiConfig,
  path: string,
  init?: RequestInit,
): Promise<T> {
  const res = await fetch(`${config.baseUrl}${path}`, {
    ...init,
    headers: {
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      Authorization: `Bearer ${config.token}`,
      ...init?.headers,
    },
  });
  if (!res.ok) {
    const error = await res.json().catch(() => null);
    throw new Error(typeof error?.detail === "string" ? error.detail : "השרת לא הצליח להשלים את הפעולה.");
  }
  return res.json() as Promise<T>;
}

export function getState(config: ApiConfig): Promise<StateResponse> {
  return request<StateResponse>(config, "/api/state");
}

export function getAccounts(config: ApiConfig): Promise<AccountsResponse> {
  return request<AccountsResponse>(config, "/api/accounts");
}

export function getDialogs(config: ApiConfig): Promise<DialogsResponse> {
  return request<DialogsResponse>(config, "/api/dialogs");
}

export type DestinationKind = "channel" | "saved" | "user";

export interface ManifestDestination {
  id: number;
  title: string;
  kind: DestinationKind;
  shared: boolean;
}

export function getManifestDestinations(
  config: ApiConfig,
): Promise<{ destinations: ManifestDestination[] }> {
  return request<{ destinations: ManifestDestination[] }>(config, "/api/manifest-destinations");
}

export function refreshDialogs(config: ApiConfig): Promise<DialogsResponse> {
  return request<DialogsResponse>(config, "/api/dialogs/refresh", {
    method: "POST",
  });
}

export function previewRange(
  config: ApiConfig,
  body: RangePreviewRequest,
  signal?: AbortSignal,
): Promise<RangePreviewResponse> {
  return request<RangePreviewResponse>(config, "/api/range/preview", {
    method: "POST",
    signal,
    body: JSON.stringify(body),
  });
}

export function startJob(
  config: ApiConfig,
  body: JobStartRequest,
): Promise<StateResponse> {
  return request<StateResponse>(config, "/api/job/start", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function pauseJob(config: ApiConfig): Promise<StateResponse> {
  return request<StateResponse>(config, "/api/job/pause", { method: "POST" });
}

export function resumeJob(config: ApiConfig): Promise<StateResponse> {
  return request<StateResponse>(config, "/api/job/resume", {
    method: "POST",
  });
}

export function stopJob(config: ApiConfig): Promise<StateResponse> {
  return request<StateResponse>(config, "/api/job/stop", { method: "POST" });
}

export type LoginStatus = "code_sent" | "password_needed" | "done";

export interface LoginResponse {
  login_id: string;
  status: LoginStatus;
  name?: string;
}

export function loginStart(
  config: ApiConfig,
  body: { name: string; phone: string },
): Promise<LoginResponse> {
  return request<LoginResponse>(config, "/api/login/start", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function loginCode(
  config: ApiConfig,
  body: { login_id: string; code: string },
): Promise<LoginResponse> {
  return request<LoginResponse>(config, "/api/login/code", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function loginPassword(
  config: ApiConfig,
  body: { login_id: string; password: string },
): Promise<LoginResponse> {
  return request<LoginResponse>(config, "/api/login/password", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export interface VaultResponse {
  initialized: boolean;
  target_channel: number | null;
  index_channel: number | null;
}

export function getVault(config: ApiConfig): Promise<VaultResponse> {
  return request<VaultResponse>(config, "/api/vault");
}

export interface InitStatusResponse {
  initialized: boolean;
  has_session: boolean;
}

export interface InitRequest {
  passphrase: string;
  target_channel: number;
  index_channel: number;
}

export function getInitStatus(config: ApiConfig): Promise<InitStatusResponse> {
  return request<InitStatusResponse>(config, "/api/init/status");
}

export function initVault(
  config: ApiConfig,
  body: InitRequest,
): Promise<{ ok: boolean }> {
  return request<{ ok: boolean }>(config, "/api/init", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function unlockVault(
  config: ApiConfig,
  body: { passphrase: string },
): Promise<{ ok: boolean }> {
  return request<{ ok: boolean }>(config, "/api/unlock", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export interface UsageInfo {
  bytes: number;
  messages: number;
}

export type MediaType = "photo" | "video" | "audio" | "voice" | "document";

export interface SettingsResponse {
  delay_min_s: number;
  delay_max_s: number;
  bytes_per_day: number;
  download_bytes_per_day: number;
  messages_per_day: number;
  window_enabled: boolean;
  window_start: string;
  window_end: string;
  flood_wait_max_s: number;
  media_types: MediaType[];
  usage_today: UsageInfo;
  job: { status: JobStatus | null };
}

export type SettingsRequest = Omit<SettingsResponse, "usage_today" | "job">;

export interface UsageResponse {
  usage_today: UsageInfo;
  limits: { bytes_per_day: number; messages_per_day: number };
  job: { status: JobStatus | null };
}

export function getSettings(config: ApiConfig): Promise<SettingsResponse> {
  return request<SettingsResponse>(config, "/api/settings");
}

export function putSettings(
  config: ApiConfig,
  body: SettingsRequest,
): Promise<SettingsResponse> {
  return request<SettingsResponse>(config, "/api/settings", {
    method: "PUT",
    body: JSON.stringify(body),
  });
}

export function getUsage(config: ApiConfig): Promise<UsageResponse> {
  return request<UsageResponse>(config, "/api/usage");
}

export function eventsUrl(config: ApiConfig): string {
  const token = encodeURIComponent(config.token);
  return `${config.baseUrl}/api/events?token=${token}`;
}

export interface ArchivedFile {
  id: string;
  name: string;
  size: number;
  type: string;
  kind: "photo" | "video" | "audio" | "voice" | "document";
  archived_at: number;
  /** When the message was sent in the source chat; null for rows archived before it was recorded. */
  original_date: number | null;
  duration: number | null;
  width: number | null;
  height: number | null;
  source_chat: number | null;
  source_msg_id: number | null;
  thumbnail: string | null;
}

export interface FilesResponse {
  total: number;
  offset: number;
  limit: number;
  next_offset: number | null;
  files: ArchivedFile[];
}

export function getFiles(config: ApiConfig, offset = 0, limit = 60): Promise<FilesResponse> {
  return request<FilesResponse>(config, `/api/files?offset=${offset}&limit=${limit}`);
}

export interface PlayAddress {
  url: string;
  expires_in: number;
}

/** A short-lived address for the player; the product has no download path. */
export function getPlayAddress(config: ApiConfig, fileId: string): Promise<PlayAddress> {
  return request<PlayAddress>(config, `/api/files/${encodeURIComponent(fileId)}/play`, { method: "POST" });
}

/** A single-use address that hands the browser the real bytes of the file being viewed. */
export function getDownloadAddress(config: ApiConfig, fileId: string): Promise<PlayAddress> {
  return request<PlayAddress>(config, `/api/files/${encodeURIComponent(fileId)}/download`, { method: "POST" });
}

export interface LogResponse {
  available: boolean;
  lines: string[];
}

export function getLog(config: ApiConfig, lines = 200): Promise<LogResponse> {
  return request<LogResponse>(config, `/api/log?lines=${lines}`);
}
