//! Sets a Discord Rich Presence activity based on your current Trakt watching
//! status, with TMDB posters, streaming provider headers, clickable links,
//! OAuth token refresh, and history fallback.

use std::{
   cell::{
      Cell,
      RefCell,
   },
   collections::HashMap,
};

use exports::sunbird::plugin::{
   gateway_send_handler::Verdict,
   ui_handler,
};
use sunbird::plugin::{
   discord,
   discord_write::{
      Write,
      WriteMethod,
      send as discord_send,
   },
   gateway_send::{
      SendHook,
      intercept as intercept_send,
      send as send_gateway,
   },
   host::{
      defer,
      now,
      sleep,
   },
   http::{
      Method as HttpMethod,
      Request as HttpRequest,
      fetch,
      open_url,
   },
   json::Value as JsonValue,
   log::{
      Level,
      write as log_write,
   },
   settings::{
      Choice,
      Kind,
      Select,
      Spec,
      SwitchSpec,
      Value as SettingValue,
      define as define_settings,
      get as get_setting,
   },
   storage,
   types::Place,
   ui::{
      Align,
      Button,
      ButtonStyle,
      Component,
      Dialog,
      DialogSize,
      Input,
      InputStyle,
      Mounted,
      Node,
      Space,
      Stack,
      Text,
      TextStyle,
      open_dialog,
      toast,
   },
};
use sunbird_sdk::SendOp;

const TRAKT_APP_ID: &str = "981509069309354054";
const OAUTH_REDIRECT_URI: &str = "urn:ietf:wg:oauth:2.0:oob";
const THREE_MONTHS_SECONDS: u64 = 60 * 60 * 24 * 30 * 3;
const ACTIVITY_TYPE_WATCHING: u32 = 3;
const TOKENS_STORAGE_KEY: &str = "oauth_tokens";
const DEFAULT_BASE_PRESENCE: &str = r#"{"since":null,"activities":[],"status":"online","afk":false}"#;

#[derive(Clone, Copy, PartialEq, Eq, sunbird_sdk::Tag)]
enum Hook {
   PresenceSend,
   Poll,
   DialogRoot,
   CodeInput,
   DialogCancel,
   DialogSubmit,
}

#[derive(Default, Clone, sunbird_sdk::FromJson, sunbird_sdk::ToJson)]
struct StoredTokens {
   #[json(default)]
   access_token:             String,
   #[json(default)]
   refresh_token:            String,
   #[json(default)]
   refresh_token_expires_at: String,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktIds {
   slug: Option<String>,
   tmdb: Option<u64>,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktMovie {
   title: String,
   ids:   TraktIds,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktShow {
   title: String,
   ids:   TraktIds,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktEpisode {
   season: u64,
   number: u64,
   title:  String,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktWatchingResponse {
   expires_at: String,
   started_at: String,
   movie:      Option<TraktMovie>,
   show:       Option<TraktShow>,
   episode:    Option<TraktEpisode>,
}

#[derive(Clone, sunbird_sdk::FromJson)]
struct TraktHistoryItem {
   watched_at: String,
   #[json(rename = "type")]
   kind:       String,
   movie:      Option<TraktMovie>,
   show:       Option<TraktShow>,
   episode:    Option<TraktEpisode>,
}

#[derive(sunbird_sdk::FromJson)]
struct TraktAccessTokenResponse {
   access_token:  String,
   refresh_token: String,
}

#[derive(sunbird_sdk::ToJson)]
struct ExchangeCodeBody {
   code:          String,
   client_id:     String,
   client_secret: String,
   redirect_uri:  String,
   grant_type:    String,
}

#[derive(sunbird_sdk::ToJson)]
struct RefreshTokenBody {
   refresh_token: String,
   client_id:     String,
   client_secret: String,
   redirect_uri:  String,
   grant_type:    String,
}

#[derive(sunbird_sdk::ToJson)]
struct ExternalAssetsBody {
   urls: Vec<String>,
}

#[derive(sunbird_sdk::FromJson)]
struct ExternalAssetEntry {
   external_asset_path: Option<String>,
}

#[derive(sunbird_sdk::FromJson)]
struct AppAssetEntry {
   id:   String,
   name: String,
}

#[derive(sunbird_sdk::ToJson)]
struct ActivityTimestamps {
   #[json(skip_if_none)]
   start: Option<u64>,
   #[json(skip_if_none)]
   end:   Option<u64>,
}

#[derive(sunbird_sdk::ToJson)]
struct ActivityAssets {
   #[json(skip_if_none)]
   large_image: Option<String>,
   #[json(skip_if_none)]
   large_text:  Option<String>,
}

#[derive(sunbird_sdk::ToJson)]
struct RichActivity {
   application_id: String,
   name:           String,
   #[json(rename = "type")]
   kind:           u32,
   details:        String,
   #[json(skip_if_none)]
   details_url:    Option<String>,
   #[json(skip_if_none)]
   state:          Option<String>,
   #[json(skip_if_none)]
   state_url:      Option<String>,
   #[json(skip_if_none)]
   timestamps:     Option<ActivityTimestamps>,
   #[json(skip_if_none)]
   assets:         Option<ActivityAssets>,
}

struct Config {
   trakt_client_id:             String,
   trakt_client_secret:         String,
   trakt_username:              String,
   enable_oauth:                bool,
   trakt_access_token:          String,
   trakt_refresh_token:         String,
   trakt_refresh_token_expires: String,
   tmdb_token:                  String,
   watch_provider_country:      String,
   show_provider_as_name:       bool,
   use_history_fallback:        bool,
   history_max_age_minutes:     u64,
   polling_interval_seconds:    u64,
}

struct OAuthDialogState {
   _mounted: Mounted,
   code:     String,
}

thread_local! {
   static SEND_HOOK: RefCell<Option<SendHook>> = const { RefCell::new(None) };
   static CURRENT_ACTIVITY: RefCell<Option<String>> = const { RefCell::new(None) };
   static LAST_BASE_PRESENCE: RefCell<Option<String>> = const { RefCell::new(None) };
   static POLL_GEN: Cell<u64> = const { Cell::new(0) };
   static IMAGE_CACHE: RefCell<HashMap<String, String>> = RefCell::new(HashMap::new());
   static TMDB_DETAILS_CACHE: RefCell<HashMap<String, String>> = RefCell::new(HashMap::new());
   static ASSET_CACHE: RefCell<HashMap<String, String>> = RefCell::new(HashMap::new());
   static OAUTH_DIALOG: RefCell<Option<OAuthDialogState>> = const { RefCell::new(None) };
}

fn setting_text(key: &str, default: &str) -> String {
   match get_setting(key) {
      SettingValue::Text(value) => value,
      _ => default.to_owned(),
   }
}

fn setting_bool(key: &str, default: bool) -> bool {
   match get_setting(key) {
      SettingValue::Switch(value) => value,
      _ => default,
   }
}

fn load_stored_tokens() -> StoredTokens {
   storage::get(TOKENS_STORAGE_KEY)
      .and_then(|json| StoredTokens::parse(&json))
      .unwrap_or_default()
}

fn save_stored_tokens(tokens: &StoredTokens) {
   if let Err(err) = storage::set(TOKENS_STORAGE_KEY, &tokens.to_json()) {
      log_write(
         Level::Warn,
         &format!("TraktRichPresence: failed to persist OAuth tokens: {err:?}"),
      );
   }
}

fn load_config() -> Config {
   let stored = load_stored_tokens();
   let setting_access = setting_text("traktAccessToken", "");
   let setting_refresh = setting_text("traktRefreshToken", "");
   let setting_expires = setting_text("traktRefreshTokenExpiresAt", "");

   let access_token = if stored.access_token.is_empty() {
      setting_access
   } else {
      stored.access_token
   };
   let refresh_token = if stored.refresh_token.is_empty() {
      setting_refresh
   } else {
      stored.refresh_token
   };
   let refresh_expires = if stored.refresh_token_expires_at.is_empty() {
      setting_expires
   } else {
      stored.refresh_token_expires_at
   };

   let history_max_age = setting_text("historyMaxAgeMinutes", "30")
      .parse::<u64>()
      .unwrap_or(30)
      .max(1);
   let polling_interval = setting_text("pollingInterval", "15")
      .parse::<u64>()
      .unwrap_or(15)
      .max(5);

   Config {
      trakt_client_id:             setting_text("traktClientId", "").trim().to_owned(),
      trakt_client_secret:         setting_text("traktClientSecret", "").trim().to_owned(),
      trakt_username:              setting_text("traktUsername", "").trim().to_owned(),
      enable_oauth:                setting_bool("enableOAuth", false),
      trakt_access_token:          access_token.trim().to_owned(),
      trakt_refresh_token:         refresh_token.trim().to_owned(),
      trakt_refresh_token_expires: refresh_expires.trim().to_owned(),
      tmdb_token:                  setting_text("tmdbToken", "").trim().to_owned(),
      watch_provider_country:      setting_text("watchProviderCountry", "US").trim().to_owned(),
      show_provider_as_name:       setting_bool("showProviderAsName", true),
      use_history_fallback:        setting_bool("useHistoryFallback", false),
      history_max_age_minutes:     history_max_age,
      polling_interval_seconds:    polling_interval,
   }
}

fn register_settings_page() {
   let choice = |val: &str, label: &str| {
      Choice {
         value: val.to_owned(),
         label: label.to_owned(),
      }
   };
   define_settings(&[
      Spec {
         key:         "traktClientId".to_owned(),
         title:       "Trakt client ID".to_owned(),
         description: Some("Client ID from your Trakt API application".to_owned()),
         kind:        Kind::Text(String::new()),
      },
      Spec {
         key:         "traktClientSecret".to_owned(),
         title:       "Trakt client secret".to_owned(),
         description: Some("Trakt client secret (stored locally, do not share)".to_owned()),
         kind:        Kind::Secret(String::new()),
      },
      Spec {
         key:         "traktUsername".to_owned(),
         title:       "Trakt username".to_owned(),
         description: Some("Your Trakt username (not email)".to_owned()),
         kind:        Kind::Text(String::new()),
      },
      Spec {
         key:         "enableOAuth".to_owned(),
         title:       "Use OAuth".to_owned(),
         description: Some("Use OAuth to access your Trakt account (recommended)".to_owned()),
         kind:        Kind::Switch(SwitchSpec {
            default: false,
            holds:   None,
         }),
      },
      Spec {
         key:         "openAuthPage".to_owned(),
         title:       "Open Trakt auth page".to_owned(),
         description: Some(
            "1. Fill in Client ID, Client Secret and Username above, then approve access in your \
             browser"
               .to_owned(),
         ),
         kind:        Kind::Button(None),
      },
      Spec {
         key:         "exchangeAuthCode".to_owned(),
         title:       "Exchange Trakt OAuth code".to_owned(),
         description: Some("Paste the authorization code shown by Trakt".to_owned()),
         kind:        Kind::Button(None),
      },
      Spec {
         key:         "showTokenStatus".to_owned(),
         title:       "Show token status".to_owned(),
         description: Some("Logs OAuth token presence and expiry to console".to_owned()),
         kind:        Kind::Button(None),
      },
      Spec {
         key:         "traktAccessToken".to_owned(),
         title:       "Trakt OAuth access token".to_owned(),
         description: Some(
            "Optional manual override (set automatically when using OAuth)".to_owned(),
         ),
         kind:        Kind::Secret(String::new()),
      },
      Spec {
         key:         "traktRefreshToken".to_owned(),
         title:       "Trakt OAuth refresh token".to_owned(),
         description: Some(
            "Optional manual override (set automatically when using OAuth)".to_owned(),
         ),
         kind:        Kind::Secret(String::new()),
      },
      Spec {
         key:         "traktRefreshTokenExpiresAt".to_owned(),
         title:       "Refresh token expiry (UNIX)".to_owned(),
         description: Some("UNIX timestamp when refresh token expires (set automatically)".to_owned()),
         kind:        Kind::Text(String::new()),
      },
      Spec {
         key:         "tmdbToken".to_owned(),
         title:       "TMDB API key".to_owned(),
         description: Some("TMDB API key for posters, watch providers and homepages".to_owned()),
         kind:        Kind::Secret(String::new()),
      },
      Spec {
         key:         "watchProviderCountry".to_owned(),
         title:       "Watch provider country".to_owned(),
         description: Some(
            "Country code (ISO 3166-1) used to look up the streaming provider, e.g. US, BR"
               .to_owned(),
         ),
         kind:        Kind::Text("US".to_owned()),
      },
      Spec {
         key:         "showProviderAsName".to_owned(),
         title:       "Show provider as presence header".to_owned(),
         description: Some(
            "Show the streaming provider (e.g. 'Apple TV') as the presence header instead of the \
             show/movie title"
               .to_owned(),
         ),
         kind:        Kind::Switch(SwitchSpec {
            default: true,
            holds:   None,
         }),
      },
      Spec {
         key:         "useHistoryFallback".to_owned(),
         title:       "Use history fallback".to_owned(),
         description: Some(
            "If /watching is empty, use recent /sync/history scrobble as presence".to_owned(),
         ),
         kind:        Kind::Switch(SwitchSpec {
            default: false,
            holds:   None,
         }),
      },
      Spec {
         key:         "historyMaxAgeMinutes".to_owned(),
         title:       "History max age (minutes)".to_owned(),
         description: Some(
            "Maximum age (in minutes) of last scrobble to count as 'currently watching'".to_owned(),
         ),
         kind:        Kind::Select(Select {
            options: vec![
               choice("5", "5 minutes"),
               choice("10", "10 minutes"),
               choice("15", "15 minutes"),
               choice("30", "30 minutes"),
               choice("60", "60 minutes"),
               choice("120", "120 minutes"),
            ],
            default: "30".to_owned(),
         }),
      },
      Spec {
         key:         "pollingInterval".to_owned(),
         title:       "Polling interval (seconds)".to_owned(),
         description: Some("Polling interval in seconds".to_owned()),
         kind:        Kind::Select(Select {
            options: vec![
               choice("15", "15 seconds"),
               choice("20", "20 seconds"),
               choice("30", "30 seconds"),
               choice("45", "45 seconds"),
               choice("60", "60 seconds"),
            ],
            default: "15".to_owned(),
         }),
      },
   ]);
}

fn percent_encode(input: &str) -> String {
   const HEX: &[u8; 16] = b"0123456789ABCDEF";
   let mut out = String::with_capacity(input.len());
   for byte in input.bytes() {
      if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
         out.push(char::from(byte));
      } else {
         out.push('%');
         out.push(char::from(HEX[usize::from(byte >> 4)]));
         out.push(char::from(HEX[usize::from(byte & 0x0F)]));
      }
   }
   out
}

fn now_seconds() -> u64 {
   now() / 1000
}

/// Parses an ISO-8601 / RFC-3339 timestamp (e.g. `2026-12-15T06:54:29.000Z`)
/// into milliseconds since the Unix epoch.
fn parse_iso8601_ms(input: &str) -> Option<u64> {
   let bytes = input.as_bytes();
   if bytes.len() < 19 {
      return None;
   }
   let digit2 = |at: usize| -> Option<i64> {
      let a = bytes.get(at)?.checked_sub(b'0')?;
      let b = bytes.get(at + 1)?.checked_sub(b'0')?;
      if a > 9 || b > 9 {
         return None;
      }
      Some(i64::from(a) * 10 + i64::from(b))
   };
   let year = digit2(0)? * 100 + digit2(2)?;
   if *bytes.get(4)? != b'-' || *bytes.get(7)? != b'-' {
      return None;
   }
   let month = digit2(5)?;
   let day = digit2(8)?;
   if !matches!(*bytes.get(10)?, b'T' | b't' | b' ') {
      return None;
   }
   let hour = digit2(11)?;
   if *bytes.get(13)? != b':' || *bytes.get(16)? != b':' {
      return None;
   }
   let minute = digit2(14)?;
   let second = digit2(17)?;
   if !(1..=12).contains(&month)
      || !(1..=31).contains(&day)
      || !(0..=23).contains(&hour)
      || !(0..=59).contains(&minute)
      || !(0..=60).contains(&second)
   {
      return None;
   }

   let mut pos = 19;
   let mut millis: i64 = 0;
   if bytes.get(pos) == Some(&b'.') {
      pos += 1;
      let mut scale = 100_i64;
      while let Some(&b) = bytes.get(pos) {
         if !b.is_ascii_digit() {
            break;
         }
         if scale > 0 {
            millis += i64::from(b - b'0') * scale;
            scale /= 10;
         }
         pos += 1;
      }
   }

   let mut offset_secs: i64 = 0;
   if let Some(&tz) = bytes.get(pos) {
      match tz {
         b'Z' | b'z' => {},
         b'+' | b'-' => {
            let sign = if tz == b'+' { 1_i64 } else { -1_i64 };
            let tz_h = digit2(pos + 1)?;
            let tz_m_pos = if bytes.get(pos + 3) == Some(&b':') {
               pos + 4
            } else {
               pos + 3
            };
            let tz_m = digit2(tz_m_pos).unwrap_or(0);
            offset_secs = sign * (tz_h * 3600 + tz_m * 60);
         },
         _ => {},
      }
   }

   // Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
   let y = year - i64::from(month <= 2);
   let era = if y >= 0 { y } else { y - 399 } / 400;
   let yoe = y - era * 400;
   let m_adj = if month > 2 { month - 3 } else { month + 9 };
   let doy = (153 * m_adj + 2) / 5 + day - 1;
   let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
   let days = era * 146_097 + doe - 719_468;

   let total_secs = days * 86_400 + hour * 3600 + minute * 60 + second - offset_secs;
   let total_ms = total_secs.checked_mul(1000)?.checked_add(millis)?;
   u64::try_from(total_ms).ok()
}

async fn fetch_text(
   method: HttpMethod,
   url: &str,
   headers: Vec<(String, String)>,
   body: Option<Vec<u8>>,
) -> Option<String> {
   let response = match fetch(HttpRequest {
      method,
      url: url.to_owned(),
      headers,
      body,
   })
   .await
   {
      Ok(res) => res,
      Err(err) => {
         log_write(
            Level::Error,
            &format!("TraktRichPresence: network error for {url}: {err:?}"),
         );
         return None;
      },
   };

   // 204 No Content is expected for "not watching"; return None silently.
   if response.status == 204 && url.contains("/watching") {
      return None;
   }

   if !(200..300).contains(&response.status) {
      log_write(
         Level::Warn,
         &format!("TraktRichPresence: HTTP {} for {url}", response.status),
      );
      return None;
   }

   match String::from_utf8(response.body) {
      Ok(text) => Some(text),
      Err(err) => {
         log_write(
            Level::Error,
            &format!("TraktRichPresence: non-UTF8 body for {url}: {err}"),
         );
         None
      },
   }
}

async fn get_watching(cfg: &Config) -> Option<TraktWatchingResponse> {
   if cfg.trakt_client_id.is_empty() || cfg.trakt_username.is_empty() {
      return None;
   }

   let url = format!(
      "https://api.trakt.tv/users/{}/watching",
      percent_encode(&cfg.trakt_username)
   );
   let mut headers = vec![
      ("Content-Type".to_owned(), "application/json".to_owned()),
      ("trakt-api-version".to_owned(), "2".to_owned()),
      ("trakt-api-key".to_owned(), cfg.trakt_client_id.clone()),
   ];
   if !cfg.trakt_access_token.is_empty() {
      headers.push((
         "Authorization".to_owned(),
         format!("Bearer {}", cfg.trakt_access_token),
      ));
   }

   let text = fetch_text(HttpMethod::Get, &url, headers, None).await?;
   TraktWatchingResponse::parse(&text)
}

async fn get_last_history_item(cfg: &Config) -> Option<TraktHistoryItem> {
   if cfg.trakt_client_id.is_empty() || cfg.trakt_access_token.is_empty() {
      return None;
   }

   let headers = vec![
      ("Content-Type".to_owned(), "application/json".to_owned()),
      ("trakt-api-version".to_owned(), "2".to_owned()),
      ("trakt-api-key".to_owned(), cfg.trakt_client_id.clone()),
      (
         "Authorization".to_owned(),
         format!("Bearer {}", cfg.trakt_access_token),
      ),
   ];

   let text = fetch_text(
      HttpMethod::Get,
      "https://api.trakt.tv/sync/history?limit=1",
      headers,
      None,
   )
   .await?;
   let items = Vec::<TraktHistoryItem>::parse(&text)?;
   items.into_iter().next()
}

fn authorize_app() {
   let cfg = load_config();
   if cfg.trakt_client_id.is_empty() || cfg.trakt_client_secret.is_empty() {
      log_write(
         Level::Warn,
         "TraktRichPresence: traktClientId or traktClientSecret missing, cannot start OAuth flow",
      );
      toast("Fill in Trakt Client ID and Client Secret first");
      return;
   }

   let url = format!(
      "https://trakt.tv/oauth/authorize?response_type=code&client_id={}&redirect_uri={}",
      percent_encode(&cfg.trakt_client_id),
      percent_encode(OAUTH_REDIRECT_URI),
   );

   if let Err(err) = open_url(&url) {
      log_write(
         Level::Error,
         &format!("TraktRichPresence: failed to open Trakt auth page: {}", err.name()),
      );
      toast("Could not open browser for Trakt OAuth");
      return;
   }

   log_write(
      Level::Info,
      "TraktRichPresence: opened Trakt OAuth page. Click 'Exchange Trakt OAuth code' after approving.",
   );
   toast("Opened Trakt auth page. Copy the code and click Exchange Trakt OAuth code.");
}

async fn exchange_code_for_access_token(code: &str) -> bool {
   let cfg = load_config();
   if cfg.trakt_client_id.is_empty() || cfg.trakt_client_secret.is_empty() {
      log_write(
         Level::Warn,
         "TraktRichPresence: traktClientId or traktClientSecret missing, cannot exchange code",
      );
      toast("Fill in Trakt Client ID and Client Secret first");
      return false;
   }

   log_write(
      Level::Info,
      "TraktRichPresence: exchanging Trakt authorization code for access token",
   );

   let body = ExchangeCodeBody {
      code:          code.to_owned(),
      client_id:     cfg.trakt_client_id,
      client_secret: cfg.trakt_client_secret,
      redirect_uri:  OAUTH_REDIRECT_URI.to_owned(),
      grant_type:    "authorization_code".to_owned(),
   }
   .to_json();

   let headers = vec![("Content-Type".to_owned(), "application/json".to_owned())];
   let Some(text) = fetch_text(
      HttpMethod::Post,
      "https://api.trakt.tv/oauth/token",
      headers,
      Some(body.into_bytes()),
   )
   .await
   else {
      log_write(
         Level::Error,
         "TraktRichPresence: failed to exchange Trakt authorization code for tokens",
      );
      toast("Failed to exchange Trakt OAuth code");
      return false;
   };

   let Some(res) = TraktAccessTokenResponse::parse(&text) else {
      log_write(
         Level::Error,
         "TraktRichPresence: invalid token response from Trakt",
      );
      toast("Invalid response from Trakt OAuth");
      return false;
   };

   let refresh_expires_at = now_seconds() + THREE_MONTHS_SECONDS;
   save_stored_tokens(&StoredTokens {
      access_token:             res.access_token,
      refresh_token:            res.refresh_token,
      refresh_token_expires_at: refresh_expires_at.to_string(),
   });

   log_write(
      Level::Info,
      "TraktRichPresence: stored Trakt OAuth access & refresh tokens.",
   );
   toast("Trakt OAuth connected");
   true
}

async fn exchange_refresh_token_for_access_token(cfg: &Config) {
   if cfg.trakt_refresh_token.is_empty() {
      log_write(
         Level::Warn,
         "TraktRichPresence: no Trakt refresh token available, cannot refresh",
      );
      return;
   }
   if cfg.trakt_client_id.is_empty() || cfg.trakt_client_secret.is_empty() {
      log_write(
         Level::Warn,
         "TraktRichPresence: traktClientId or traktClientSecret missing, cannot refresh token",
      );
      return;
   }

   log_write(
      Level::Info,
      "TraktRichPresence: attempting to refresh Trakt OAuth access token",
   );

   let body = RefreshTokenBody {
      refresh_token: cfg.trakt_refresh_token.clone(),
      client_id:     cfg.trakt_client_id.clone(),
      client_secret: cfg.trakt_client_secret.clone(),
      redirect_uri:  OAUTH_REDIRECT_URI.to_owned(),
      grant_type:    "refresh_token".to_owned(),
   }
   .to_json();

   let headers = vec![("Content-Type".to_owned(), "application/json".to_owned())];
   let Some(text) = fetch_text(
      HttpMethod::Post,
      "https://api.trakt.tv/oauth/token",
      headers,
      Some(body.into_bytes()),
   )
   .await
   else {
      log_write(
         Level::Error,
         "TraktRichPresence: failed to refresh Trakt access token. You may need to re-authorize.",
      );
      return;
   };

   let Some(res) = TraktAccessTokenResponse::parse(&text) else {
      log_write(
         Level::Error,
         "TraktRichPresence: failed to parse refreshed Trakt token response",
      );
      return;
   };

   let refresh_expires_at = now_seconds() + THREE_MONTHS_SECONDS;
   save_stored_tokens(&StoredTokens {
      access_token:             res.access_token,
      refresh_token:            res.refresh_token,
      refresh_token_expires_at: refresh_expires_at.to_string(),
   });

   log_write(
      Level::Info,
      "TraktRichPresence: successfully refreshed Trakt OAuth access token.",
   );
}

async fn check_oauth() {
   let cfg = load_config();
   if !cfg.enable_oauth {
      return;
   }

   if cfg.trakt_access_token.is_empty() || cfg.trakt_refresh_token.is_empty() {
      log_write(
         Level::Info,
         "TraktRichPresence: no OAuth tokens found, please authorize Trakt in plugin settings.",
      );
      return;
   }

   let Ok(refresh_expires_at) = cfg.trakt_refresh_token_expires.parse::<u64>() else {
      log_write(
         Level::Warn,
         "TraktRichPresence: no refresh token expiry stored, skipping automatic refresh.",
      );
      return;
   };

   if now_seconds() >= refresh_expires_at {
      log_write(
         Level::Info,
         "TraktRichPresence: Trakt refresh token expired, please re-authorize.",
      );
      return;
   }

   log_write(
      Level::Info,
      "TraktRichPresence: refreshing Trakt access token using refresh token",
   );
   exchange_refresh_token_for_access_token(&cfg).await;
}

fn open_oauth_code_dialog() {
   let root = match Node::create(
      Hook::DialogRoot.into(),
      &Component::Column(Stack {
         gap:   Space::Sm,
         align: Align::Stretch,
         wrap:  false,
      }),
   ) {
      Ok(node) => node,
      Err(err) => {
         log_write(
            Level::Warn,
            &format!("TraktRichPresence: dialog root failed: {}", err.name()),
         );
         return;
      },
   };

   for line in [
      "1. Fill in your Trakt Client ID, Client Secret and Username in settings.",
      "2. Click \"Open Trakt auth page\" and approve access.",
      "3. Paste the shown code below and click \"Exchange code\".",
   ] {
      if let Ok(text) = Node::create(
         Hook::DialogRoot.into(),
         &Component::Text(Text {
            value: line.to_owned(),
            style: TextStyle::Muted,
            color: None,
         }),
      ) {
         root.insert(&text, None);
      }
   }

   if let Ok(input) = Node::create(
      Hook::CodeInput.into(),
      &Component::Input(Input {
         initial:     String::new(),
         placeholder: "Paste Trakt authorization code".to_owned(),
         style:       InputStyle::Plain,
         multiline:   false,
      }),
   ) {
      root.insert(&input, None);
   }

   let footer = match Node::create(
      Hook::DialogRoot.into(),
      &Component::Row(Stack {
         gap:   Space::Sm,
         align: Align::Center,
         wrap:  false,
      }),
   ) {
      Ok(node) => node,
      Err(_) => return,
   };

   for (tag, label, style) in [
      (Hook::DialogCancel, "Cancel", ButtonStyle::Secondary),
      (Hook::DialogSubmit, "Exchange code", ButtonStyle::Primary),
   ] {
      if let Ok(button) = Node::create(
         tag.into(),
         &Component::Button(Button {
            label:    label.to_owned(),
            icon:     None,
            style,
            active:   false,
            disabled: false,
         }),
      ) {
         footer.insert(&button, None);
      }
   }

   match open_dialog(
      &Dialog {
         title:    "Trakt OAuth".to_owned(),
         subtitle: Some("Exchange your Trakt authorization code for OAuth tokens".to_owned()),
         size:     DialogSize::Small,
      },
      &root,
      Some(&footer),
   ) {
      Ok(mounted) => {
         OAUTH_DIALOG.set(Some(OAuthDialogState {
            _mounted: mounted,
            code:     String::new(),
         }));
      },
      Err(err) => {
         log_write(
            Level::Warn,
            &format!("TraktRichPresence: could not open OAuth dialog: {}", err.name()),
         );
      },
   }
}

async fn get_tmdb_details(cfg: &Config, media_type: &str, tmdb_id: u64) -> Option<JsonValue> {
   if cfg.tmdb_token.is_empty() {
      return None;
   }

   let cache_key = format!("{media_type}:{tmdb_id}");
   if let Some(cached) = TMDB_DETAILS_CACHE.with_borrow(|cache| cache.get(&cache_key).cloned()) {
      return JsonValue::parse(&cached);
   }

   let path = if media_type == "movie" { "movie" } else { "tv" };
   let url = format!(
      "https://api.themoviedb.org/3/{path}/{tmdb_id}?api_key={}&append_to_response=images,watch/providers",
      percent_encode(&cfg.tmdb_token),
   );

   let text = fetch_text(HttpMethod::Get, &url, Vec::new(), None).await?;
   let parsed = JsonValue::parse(&text)?;
   TMDB_DETAILS_CACHE.with_borrow_mut(|cache| {
      cache.insert(cache_key, text);
   });
   Some(parsed)
}

async fn get_poster_url(
   cfg: &Config,
   media_type: &str,
   tmdb_id: Option<u64>,
   season: Option<u64>,
   episode: Option<u64>,
) -> Option<String> {
   let tmdb_id = tmdb_id?;
   if cfg.tmdb_token.is_empty() {
      return None;
   }

   let season_key = season.map_or_else(|| "-".to_owned(), |s| s.to_string());
   let episode_key = episode.map_or_else(|| "-".to_owned(), |e| e.to_string());
   let cache_key = format!("{media_type}:{tmdb_id}:{season_key}:{episode_key}");
   if let Some(cached) = IMAGE_CACHE.with_borrow(|cache| cache.get(&cache_key).cloned()) {
      return Some(cached);
   }

   let details_type = if media_type == "movie" { "movie" } else { "show" };
   let data = get_tmdb_details(cfg, details_type, tmdb_id).await;

   // Prioritize TMDB's curated primary poster_path before raw images.posters.
   let mut file_path = data
      .as_ref()
      .and_then(|d| d.get("poster_path"))
      .and_then(|v| v.text())
      .filter(|s| !s.is_empty());

   if file_path.is_none() {
      let first_from_array = |arr: &JsonValue| -> Option<String> {
         arr.items()
            .into_iter()
            .next()
            .and_then(|item| item.get("file_path"))
            .and_then(|v| v.text())
            .filter(|s| !s.is_empty())
      };

      file_path = data
         .as_ref()
         .and_then(|d| d.get("images"))
         .and_then(|img| img.get("posters"))
         .and_then(|posters| first_from_array(&posters));

      if file_path.is_none()
         && media_type != "movie"
         && let Some(season_num) = season
      {
         let season_url = format!(
            "https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season_num}/images?api_key={}",
            percent_encode(&cfg.tmdb_token),
         );
         if let Some(season_text) =
            fetch_text(HttpMethod::Get, &season_url, Vec::new(), None).await
            && let Some(season_data) = JsonValue::parse(&season_text)
         {
            file_path = season_data
               .get("posters")
               .and_then(|posters| first_from_array(&posters))
               .or_else(|| {
                  season_data
                     .get("stills")
                     .and_then(|stills| first_from_array(&stills))
               });
         }
      }
   }

   let file_path = file_path?;
   let image_url = format!("https://image.tmdb.org/t/p/original{file_path}");
   IMAGE_CACHE.with_borrow_mut(|cache| {
      cache.insert(cache_key, image_url.clone());
   });
   Some(image_url)
}

async fn get_watch_provider(
   cfg: &Config,
   media_type: &str,
   tmdb_id: Option<u64>,
) -> Option<String> {
   let tmdb_id = tmdb_id?;
   if cfg.tmdb_token.is_empty() || !cfg.show_provider_as_name {
      return None;
   }

   let data = get_tmdb_details(cfg, media_type, tmdb_id).await?;

   // For TV shows, TMDB's networks[0].name gives the original broadcaster/service.
   if media_type == "show"
      && let Some(network) = data
         .get("networks")
         .and_then(|n| n.items().into_iter().next())
         .and_then(|first| first.get("name"))
         .and_then(|v| v.text())
         .filter(|s| !s.is_empty())
   {
      return Some(network);
   }

   let country = if cfg.watch_provider_country.is_empty() {
      "US".to_owned()
   } else {
      cfg.watch_provider_country.to_ascii_uppercase()
   };

   let country_data = data
      .get("watch/providers")?
      .get("results")?
      .get(&country)?;

   for bucket in ["flatrate", "ads", "free", "rent", "buy"] {
      if let Some(name) = country_data
         .get(bucket)
         .and_then(|arr| arr.items().into_iter().next())
         .and_then(|first| first.get("provider_name"))
         .and_then(|v| v.text())
         .filter(|s| !s.is_empty())
      {
         return Some(name);
      }
   }

   None
}

async fn get_tmdb_homepage(
   cfg: &Config,
   media_type: &str,
   tmdb_id: Option<u64>,
) -> Option<String> {
   let tmdb_id = tmdb_id?;
   if cfg.tmdb_token.is_empty() {
      return None;
   }
   let data = get_tmdb_details(cfg, media_type, tmdb_id).await?;
   data.get("homepage")
      .and_then(|v| v.text())
      .filter(|s| !s.is_empty())
}

fn build_trakt_title_url(now_playing: &TraktWatchingResponse) -> Option<String> {
   if let Some(slug) = now_playing
      .movie
      .as_ref()
      .and_then(|m| m.ids.slug.as_deref())
      .filter(|s| !s.is_empty())
   {
      return Some(format!("https://trakt.tv/movies/{slug}"));
   }
   if let Some(slug) = now_playing
      .show
      .as_ref()
      .and_then(|s| s.ids.slug.as_deref())
      .filter(|s| !s.is_empty())
   {
      return Some(format!("https://trakt.tv/shows/{slug}"));
   }
   None
}

fn build_trakt_episode_url(now_playing: &TraktWatchingResponse) -> Option<String> {
   let slug = now_playing
      .show
      .as_ref()?
      .ids
      .slug
      .as_deref()
      .filter(|s| !s.is_empty())?;
   let ep = now_playing.episode.as_ref()?;
   Some(format!(
      "https://trakt.tv/shows/{slug}/seasons/{}/episodes/{}",
      ep.season, ep.number
   ))
}

async fn get_application_asset(key: &str) -> Option<String> {
   if let Some(cached) = ASSET_CACHE.with_borrow(|cache| cache.get(key).cloned()) {
      return Some(cached);
   }

   let resolved = if key.starts_with("http://") || key.starts_with("https://") {
      let body = ExternalAssetsBody {
         urls: vec![key.to_owned()],
      }
      .to_json();
      let res = discord_send(Write {
         method: WriteMethod::Post,
         path:   format!("/applications/{TRAKT_APP_ID}/external-assets"),
         body:   Some(body),
      })
      .await
      .ok()?;
      if !(200..300).contains(&res.status) {
         return None;
      }
      let entries = Vec::<ExternalAssetEntry>::parse(&res.body)?;
      let path = entries.into_iter().next()?.external_asset_path?;
      if path.is_empty() {
         return None;
      }
      if path.starts_with("mp:") {
         path
      } else {
         format!("mp:{path}")
      }
   } else {
      let res = discord::get(format!("/oauth2/applications/{TRAKT_APP_ID}/assets"))
         .await
         .ok()?;
      if !(200..300).contains(&res.status) {
         return None;
      }
      let assets = Vec::<AppAssetEntry>::parse(&res.body)?;
      assets
         .into_iter()
         .find(|asset| asset.name == key)
         .map(|asset| asset.id)?
   };

   ASSET_CACHE.with_borrow_mut(|cache| {
      cache.insert(key.to_owned(), resolved.clone());
   });
   Some(resolved)
}

async fn create_activity(
   now_playing: &TraktWatchingResponse,
   tmdb_image_url: Option<&str>,
   provider_name: Option<String>,
   tmdb_homepage: Option<String>,
) -> RichActivity {
   let is_show = now_playing.show.is_some() && now_playing.episode.is_some();

   let details = if let Some(movie) = &now_playing.movie {
      movie.title.clone()
   } else if is_show {
      now_playing
         .show
         .as_ref()
         .map_or_else(|| "Watching on Trakt".to_owned(), |s| s.title.clone())
   } else {
      "Watching on Trakt".to_owned()
   };

   let state = if is_show {
      now_playing.episode.as_ref().map(|ep| ep.title.clone())
   } else {
      None
   };

   let start = parse_iso8601_ms(&now_playing.started_at);
   let end = parse_iso8601_ms(&now_playing.expires_at);
   let timestamps = if start.is_some() || end.is_some() {
      Some(ActivityTimestamps { start, end })
   } else {
      None
   };

   let large_text = if let Some(ep) = now_playing.episode.as_ref().filter(|_| is_show) {
      format!("Season {}, Episode {}", ep.season, ep.number)
   } else {
      details.clone()
   };

   let mut large_image = None;
   if let Some(url) = tmdb_image_url {
      large_image = get_application_asset(url).await;
   }
   if large_image.is_none() {
      large_image = get_application_asset("trakt-large").await;
   }
   let assets = large_image.map(|img| {
      ActivityAssets {
         large_image: Some(img),
         large_text:  Some(large_text),
      }
   });

   let fallback_name = if let Some(show) = now_playing.show.as_ref().filter(|_| is_show) {
      show.title.clone()
   } else if let Some(movie) = &now_playing.movie {
      movie.title.clone()
   } else {
      "Trakt".to_owned()
   };

   let details_url = tmdb_homepage.or_else(|| build_trakt_title_url(now_playing));
   let state_url = if is_show {
      build_trakt_episode_url(now_playing)
   } else {
      None
   };

   RichActivity {
      application_id: TRAKT_APP_ID.to_owned(),
      name: provider_name.unwrap_or(fallback_name),
      kind: ACTIVITY_TYPE_WATCHING,
      details,
      details_url,
      state,
      state_url,
      timestamps,
      assets,
   }
}

fn merge_presence(base_d: &str, activity: Option<&str>) -> Option<(String, String)> {
   let root = JsonValue::parse(base_d)?;
   let mut kept = Vec::new();
   if let Some(activities) = root.get("activities") {
      for item in activities.items() {
         let is_trakt = item
            .get("application_id")
            .and_then(|v| v.text())
            .is_some_and(|id| id == TRAKT_APP_ID);
         if !is_trakt {
            kept.push(item.to_text());
         }
      }
   }

   if !root.set("activities", &format!("[{}]", kept.join(","))) {
      return None;
   }
   let clean_base = root.to_text();

   if let Some(activity_json) = activity {
      kept.push(activity_json.to_owned());
      if !root.set("activities", &format!("[{}]", kept.join(","))) {
         return None;
      }
   }

   Some((clean_base, root.to_text()))
}

fn push_presence_now() {
   let base = LAST_BASE_PRESENCE
      .with_borrow(Clone::clone)
      .unwrap_or_else(|| DEFAULT_BASE_PRESENCE.to_owned());
   let current = CURRENT_ACTIVITY.with_borrow(Clone::clone);
   let Some((_, merged)) = merge_presence(&base, current.as_deref()) else {
      return;
   };
   if let Err(err) = send_gateway(SendOp::PresenceUpdate.op(), &merged) {
      log_write(
         Level::Warn,
         &format!("TraktRichPresence: failed to send presence update: {}", err.name()),
      );
   }
}

fn clear_activity() {
   let had_activity = CURRENT_ACTIVITY.with_borrow_mut(|slot| slot.take().is_some());
   if had_activity {
      push_presence_now();
   }
}

fn format_iso8601_utc(ms: u64) -> String {
   let secs = ms / 1000;
   let days = i64::try_from(secs / 86_400).unwrap_or(0);
   let rem = secs % 86_400;
   let hour = rem / 3600;
   let minute = (rem % 3600) / 60;
   let second = rem % 60;

   // Howard Hinnant's days-to-civil algorithm.
   let z = days + 719_468;
   let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
   let doe = z - era * 146_097;
   let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
   let y = yoe + era * 400;
   let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
   let mp = (5 * doy + 2) / 153;
   let day = doy - (153 * mp + 2) / 5 + 1;
   let month = if mp < 10 { mp + 3 } else { mp - 9 };
   let year = y + i64::from(month <= 2);

   format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000Z")
}

async fn update_presence() {
   let cfg = load_config();
   if cfg.trakt_client_id.is_empty() || cfg.trakt_username.is_empty() {
      log_write(
         Level::Debug,
         "TraktRichPresence: missing Trakt config, skipping update",
      );
      return;
   }

   let mut watching = get_watching(&cfg).await;

   let has_media = watching
      .as_ref()
      .is_some_and(|w| w.movie.is_some() || w.show.is_some());

   if !has_media {
      let from_history = if cfg.use_history_fallback {
         get_last_history_item(&cfg).await
      } else {
         None
      };

      let Some(item) = from_history else {
         clear_activity();
         return;
      };

      let Some(watched_at_ms) = parse_iso8601_ms(&item.watched_at) else {
         clear_activity();
         return;
      };

      let max_age_ms = cfg.history_max_age_minutes * 60 * 1000;
      if now().saturating_sub(watched_at_ms) > max_age_ms {
         clear_activity();
         return;
      }

      let expires_iso = format_iso8601_utc(watched_at_ms.saturating_add(max_age_ms));
      let started_iso = format_iso8601_utc(watched_at_ms);

      if item.kind == "movie" && item.movie.is_some() {
         watching = Some(TraktWatchingResponse {
            expires_at: expires_iso,
            started_at: started_iso,
            movie:      item.movie,
            show:       None,
            episode:    None,
         });
      } else if item.kind == "episode" && item.show.is_some() && item.episode.is_some() {
         watching = Some(TraktWatchingResponse {
            expires_at: expires_iso,
            started_at: started_iso,
            movie:      None,
            show:       item.show,
            episode:    item.episode,
         });
      } else {
         clear_activity();
         return;
      }
   }

   let Some(watching) = watching else {
      clear_activity();
      return;
   };

   let (media_type, tmdb_id, season, episode_number) = if let Some(movie) = &watching.movie {
      ("movie", movie.ids.tmdb, None, None)
   } else if let (Some(show), Some(ep)) = (&watching.show, &watching.episode) {
      ("show", show.ids.tmdb, Some(ep.season), Some(ep.number))
   } else {
      ("show", None, None, None)
   };

   let poster_url = get_poster_url(&cfg, media_type, tmdb_id, season, episode_number).await;
   let provider_name = get_watch_provider(&cfg, media_type, tmdb_id).await;
   let homepage_url = get_tmdb_homepage(&cfg, media_type, tmdb_id).await;

   let activity = create_activity(
      &watching,
      poster_url.as_deref(),
      provider_name,
      homepage_url,
   )
   .await;

   let json = activity.to_json();
   let changed = CURRENT_ACTIVITY.with_borrow(|slot| slot.as_deref() != Some(json.as_str()));
   if changed {
      log_write(
         Level::Debug,
         &format!("TraktRichPresence: updated activity ({})", activity.name),
      );
      CURRENT_ACTIVITY.set(Some(json));
      push_presence_now();
   }
}

fn restart_poll_loop() {
   let generation = POLL_GEN.get().wrapping_add(1);
   POLL_GEN.set(generation);
   defer(Hook::Poll.into(), generation);
}

struct TraktRichPresence;

#[sunbird_sdk::plugin(
   platform: "desktop",
   tags: Hook,
   grants: [http, discord_write, gateway_send],
   description: "Sets a Discord rich presence based on your current Trakt watching status.",
   version: "0.2.0",
   author: "Oggetto (ported to Sunbird)",
)]
impl Plugin for TraktRichPresence {
   async fn init() -> Result<(), String> {
      register_settings_page();
      let hook = intercept_send(Hook::PresenceSend.into(), SendOp::PresenceUpdate.op())?;
      SEND_HOOK.set(Some(hook));
      restart_poll_loop();
      Ok(())
   }

   async fn deferred(tag: Hook, id: u64) {
      if tag != Hook::Poll {
         return;
      }

      if id == 1 {
         check_oauth().await;
      }

      while POLL_GEN.get() == id {
         update_presence().await;
         let interval_ms = u32::try_from(load_config().polling_interval_seconds * 1000)
            .unwrap_or(15_000)
            .clamp(5_000, 3_600_000);
         sleep(interval_ms).await;
      }
   }

   fn gateway_send(tag: Hook, _op: u32, d: String) -> Verdict {
      if tag != Hook::PresenceSend {
         return Verdict::Keep;
      }

      let current = CURRENT_ACTIVITY.with_borrow(Clone::clone);
      let Some((clean_base, merged)) = merge_presence(&d, current.as_deref()) else {
         return Verdict::Keep;
      };
      LAST_BASE_PRESENCE.set(Some(clean_base));
      Verdict::Replace(merged)
   }

   async fn setting_changed(key: String, _value: SettingValue) {
      if matches!(
         key.as_str(),
         "traktAccessToken" | "traktRefreshToken" | "traktRefreshTokenExpiresAt"
      ) {
         // Manual edit in settings overrides cached OAuth storage.
         storage::delete(TOKENS_STORAGE_KEY);
      }
      if matches!(
         key.as_str(),
         "traktClientId"
            | "traktUsername"
            | "tmdbToken"
            | "watchProviderCountry"
            | "showProviderAsName"
            | "useHistoryFallback"
            | "historyMaxAgeMinutes"
            | "pollingInterval"
            | "enableOAuth"
            | "traktAccessToken"
      ) {
         restart_poll_loop();
      }
   }

   async fn setting_pressed(key: String) {
      match key.as_str() {
         "openAuthPage" => authorize_app(),
         "exchangeAuthCode" => open_oauth_code_dialog(),
         "showTokenStatus" => {
            let cfg = load_config();
            let status = format!(
               "Access token: {}, Refresh token: {}, Expiry: {}",
               if cfg.trakt_access_token.is_empty() {
                  "missing"
               } else {
                  "present"
               },
               if cfg.trakt_refresh_token.is_empty() {
                  "missing"
               } else {
                  "present"
               },
               if cfg.trakt_refresh_token_expires.is_empty() {
                  "unknown"
               } else {
                  &cfg.trakt_refresh_token_expires
               },
            );
            log_write(Level::Info, &format!("TraktRichPresence: {status}"));
            toast(&status);
         },
         _ => {},
      }
   }

   async fn ui_event(tag: Hook, event: ui_handler::Event, _place: Place) {
      match (tag, event) {
         (Hook::CodeInput, ui_handler::Event::Input(value)) => {
            OAUTH_DIALOG.with_borrow_mut(|dialog| {
               if let Some(dialog) = dialog {
                  dialog.code = value;
               }
            });
         },
         (Hook::CodeInput, ui_handler::Event::Submit(value)) => {
            let trimmed = value.trim().to_owned();
            if !trimmed.is_empty() && exchange_code_for_access_token(&trimmed).await {
               OAUTH_DIALOG.set(None);
               restart_poll_loop();
            }
         },
         (Hook::DialogSubmit, ui_handler::Event::Press) => {
            let code = OAUTH_DIALOG.with_borrow(|dialog| {
               dialog
                  .as_ref()
                  .map(|d| d.code.trim().to_owned())
                  .unwrap_or_default()
            });
            if !code.is_empty() && exchange_code_for_access_token(&code).await {
               OAUTH_DIALOG.set(None);
               restart_poll_loop();
            }
         },
         (Hook::DialogCancel, ui_handler::Event::Press)
         | (Hook::DialogRoot, ui_handler::Event::Dismissed) => {
            OAUTH_DIALOG.set(None);
         },
         _ => {},
      }
   }
}
