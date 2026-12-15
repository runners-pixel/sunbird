// hooks libdiscord_gateway's SocketSink::start_send vtable slot for
// phoenix.gateway.onSend, and its streams' poll_next to hand the gateway the
// events plugins enqueue

use std::{
   collections::VecDeque,
   ffi::c_void,
   io::{
      Read,
      Write,
   },
   panic::{
      self,
      AssertUnwindSafe,
   },
   ptr,
   slice,
   str,
   sync::{
      Mutex,
      OnceLock,
      PoisonError,
      mpsc,
   },
   task::Waker,
   thread,
   time::{
      Duration,
      Instant,
   },
};

use phoenix_hook::image::Image;
use phoenix_runtime::gateway::{
   SendAction,
   observe_send,
};
use phoenix_sigs::{
   Found,
   locate::gateway::{
      self,
      GatewayRecv,
      WS_MESSAGE_TEXT_TAG,
   },
};
use serde::{
   Deserialize,
   Serialize,
};
use serde_json::value::RawValue;

use crate::{
   discord::{
      HostAllocFn,
      HostDeallocFn,
      RawVec,
      host_allocator,
   },
   located::LazyIndex,
};

const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

#[repr(C)]
struct RawWsMessage {
   tag:     u64,
   payload: RawVec,
}

// sret in arg 0, self in arg 1, indirect WsMessage* in arg 2 on both Win64 and SysV
type StartSendFn = unsafe extern "C" fn(*mut c_void, *mut c_void, *mut RawWsMessage) -> *mut c_void;

struct Installed {
   start_send:   StartSendFn,
   ok_tag:       u64,
   host_alloc:   Option<HostAllocFn>,
   host_dealloc: Option<HostDeallocFn>,
}

static INSTALLED: OnceLock<Installed> = OnceLock::new();

// out (Poll<Option<WsMessage>>, sret), self, &mut Context
type PollNextFn = unsafe extern "C" fn(*mut RawWsMessage, *mut c_void, *mut c_void) -> *mut c_void;

const POLL_NEXT_DETOURS: [PollNextFn; 2] = [poll_next_detour::<0>, poll_next_detour::<1>];
static POLL_NEXT: [OnceLock<PollNextFn>; 2] = [OnceLock::new(), OnceLock::new()];

// heartbeat acks wake each gateway stream about every 41 s, so one quiet for
// longer is closed
const STREAM_IDLE: Duration = Duration::from_secs(120);

/// A frame for each stream open when it was queued. Desktop opens a gateway
/// per signed-in account, and nothing here tells which account a frame is
/// for, so every one gets it, and the others ignore a nonce they never sent.
struct Frame {
   /// A frame queued while no socket is open must not land on the next one's
   /// handshake, nor outlive its queue entry in `phoenix_runtime::gateway`.
   expires: Instant,
   text:    String,
   streams: Vec<usize>,
}

struct Stream {
   at:            usize,
   polled:        Instant,
   waker:         Waker,
   /// Set when the last poll returned an injected frame so the next poll yields
   /// to the real socket instead of starving it.
   injected_last: bool,
}

static FRAMES: Mutex<VecDeque<Frame>> = Mutex::new(VecDeque::new());
static STREAMS: Mutex<Vec<Stream>> = Mutex::new(Vec::new());

const IPC_OP_HANDSHAKE: u32 = 0;
const IPC_OP_FRAME: u32 = 1;
const IPC_MAX_BODY: usize = 1024 * 1024;

#[derive(Deserialize)]
struct OutgoingFrame {
   op: u32,
   d:  Option<OutgoingPresence>,
}

#[derive(Deserialize)]
struct OutgoingPresence {
   #[serde(default)]
   activities: Vec<OutgoingActivity>,
}

#[derive(Clone, Deserialize)]
struct OutgoingActivity {
   application_id: Option<String>,
   #[serde(rename = "type")]
   kind:           Option<u32>,
   details:        Option<String>,
   details_url:    Option<String>,
   state:          Option<String>,
   state_url:      Option<String>,
   timestamps:     Option<OutgoingTimestamps>,
   assets:         Option<OutgoingAssets>,
}

#[derive(Clone, Deserialize, Serialize)]
struct OutgoingTimestamps {
   #[serde(skip_serializing_if = "Option::is_none")]
   start: Option<u64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   end:   Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
struct OutgoingAssets {
   #[serde(skip_serializing_if = "Option::is_none")]
   large_image: Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   large_text:  Option<String>,
}

#[derive(Serialize)]
struct RpcActivity {
   #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
   kind:        Option<u32>,
   #[serde(skip_serializing_if = "Option::is_none")]
   details:     Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   details_url: Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   state:       Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   state_url:   Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   timestamps:  Option<OutgoingTimestamps>,
   #[serde(skip_serializing_if = "Option::is_none")]
   assets:      Option<OutgoingAssets>,
}

enum IpcCommand {
   Set {
      app_id:   String,
      activity: OutgoingActivity,
   },
   Clear,
}

static IPC_TX: OnceLock<mpsc::Sender<IpcCommand>> = OnceLock::new();

#[derive(Serialize)]
struct Dispatch<'a, T> {
   op: u8,
   s:  Option<u64>,
   t:  &'a str,
   d:  &'a T,
}

pub fn install(image: &Image<'static>, ix: &LazyIndex<'_>) {
   let found = match crate::located::get("gateway::send", || gateway::send(ix)) {
      Ok(found) => found,
      Err(err) => {
         log::warn!("gateway send: {err}, phoenix.gateway.onSend inactive");
         return;
      },
   };
   // located first, since the start_send swap hides the SocketSink
   let recv = crate::located::get("gateway::recv", || gateway::recv(ix));

   let (start_send_addr, detour_addr) = if crate::X86_CODE {
      (found.start_send_fn, start_send_detour as *const () as usize)
   } else {
      let (Some(orig), Some(detour)) = (
         phoenix_hook::image::sret_caller(found.start_send_fn),
         phoenix_hook::image::sret_callee(start_send_detour as *const () as usize),
      ) else {
         log::warn!("gateway send: no memory for arm64 sret thunks");
         return;
      };
      (orig, detour)
   };

   let (host_alloc, host_dealloc) = host_allocator();
   // SAFETY: start_send_addr is the verified SocketSink::start_send entry (or
   // its arm64 sret_caller thunk).
   let start_send = unsafe { std::mem::transmute::<usize, StartSendFn>(start_send_addr) };
   let _ = INSTALLED.set(Installed {
      start_send,
      ok_tag: found.ok_tag,
      host_alloc,
      host_dealloc,
   });

   let writes = found
      .start_send_slots
      .iter()
      .map(|&slot| (slot, detour_addr))
      .collect::<Vec<_>>();
   // SAFETY: each slot is a verified .rdata vtable slot holding start_send_fn.
   match unsafe { image.swap_words(&writes) } {
      Ok(_) => log::info!(
         "gateway send: hooked {} SocketSink::start_send slots",
         found.start_send_slots.len(),
      ),
      Err(err) => log::error!("gateway send: failed to swap vtable slots: {err}"),
   }

   install_recv(image, recv, host_alloc.is_some());
}

fn install_recv(image: &Image<'static>, located: Found<GatewayRecv>, can_alloc: bool) {
   if !can_alloc {
      log::warn!("gateway receive: no host allocator, frames can't be injected");
      return;
   }
   let streams = match located {
      Ok(found) => found.streams,
      Err(err) => {
         log::warn!("gateway receive: {err}, frames can't be injected");
         return;
      },
   };
   if streams.len() > POLL_NEXT_DETOURS.len() {
      log::warn!(
         "gateway receive: {} streams, expected at most 2",
         streams.len()
      );
      return;
   }

   let mut writes = Vec::new();
   for ((stream, detour), original) in streams.iter().zip(POLL_NEXT_DETOURS).zip(&POLL_NEXT) {
      let (poll_next, detour) = if crate::X86_CODE {
         (Some(stream.poll_next), Some(detour as *const () as usize))
      } else {
         (
            phoenix_hook::image::sret_caller(stream.poll_next),
            phoenix_hook::image::sret_callee(detour as *const () as usize),
         )
      };
      let (Some(poll_next), Some(detour)) = (poll_next, detour) else {
         log::warn!("gateway receive: no memory for arm64 sret thunks");
         return;
      };
      // SAFETY: poll_next is a verified dyn Stream poll_next entry (or its
      // arm64 sret_caller thunk).
      let _ = original.set(unsafe { std::mem::transmute::<usize, PollNextFn>(poll_next) });
      writes.extend(stream.slots.iter().map(|&slot| (slot, detour)));
   }
   // SAFETY: each slot is a verified vtable slot holding its stream's
   // poll_next.
   match unsafe { image.swap_words(&writes) } {
      Ok(_) => {
         log::info!(
            "gateway receive: hooked {} stream poll_next slots",
            writes.len()
         );
      },
      Err(err) => log::error!("gateway receive: failed to swap vtable slots: {err}"),
   }
}

/// Hands each open gateway a dispatch frame for `event` with `data` as its
/// `d`, until `expires`. It carries no sequence number, so heartbeats and
/// resumes keep Discord's.
pub fn inject_raw(event: &str, data: &str, expires: Instant) {
   if POLL_NEXT[0].get().is_none() {
      return;
   }
   let Ok(raw) = RawValue::from_string(data.to_owned()) else {
      return;
   };
   if let Ok(frame) = encode_dispatch(event, &raw) {
      queue_frame(frame, expires);
   }
}

/// Triggers an immediate outgoing presence update (`op: 3`) by nudging
/// Discord Phoenix's local RPC IPC pipe (`discord-ipc-0..9`). Discord builds
/// a real `op: 3` frame immediately, which `start_send_detour` then hands to
/// plugin `gateway_send` hooks to populate with the full activity.
pub fn send_raw(frame_json: &str) {
   let Ok(parsed) = serde_json::from_str::<OutgoingFrame>(frame_json) else {
      return;
   };
   if parsed.op != 3 {
      return;
   }
   let matched = parsed.d.and_then(|d| {
      d.activities.into_iter().rev().find_map(|act| {
         let app_id = act.application_id.as_deref()?;
         (!app_id.is_empty()).then(|| (app_id.to_owned(), act))
      })
   });
   let cmd = match matched {
      Some((app_id, activity)) => IpcCommand::Set { app_id, activity },
      None => IpcCommand::Clear,
   };
   let tx = IPC_TX.get_or_init(|| {
      let (tx, rx) = mpsc::channel();
      let _ = thread::Builder::new()
         .name("sunbird-rpc-nudge".to_owned())
         .spawn(move || ipc_worker(&rx));
      tx
   });
   let _ = tx.send(cmd);
}

#[cfg(windows)]
type IpcStream = std::fs::File;

#[cfg(unix)]
type IpcStream = std::os::unix::net::UnixStream;

#[derive(Deserialize)]
struct IpcReadyFrame {
   data: Option<IpcReadyData>,
}

#[derive(Deserialize)]
struct IpcReadyData {
   user: Option<IpcReadyUser>,
}

#[derive(Deserialize)]
struct IpcReadyUser {
   id: Option<String>,
}

fn current_front_user() -> Option<String> {
   let state = phoenix_runtime::state()?;
   phoenix_runtime::store::front_account(&state.files_dir())
}

fn open_ipc_at(index: u32) -> Option<IpcStream> {
   #[cfg(windows)]
   {
      let path = format!(r"\\.\pipe\discord-ipc-{index}");
      std::fs::OpenOptions::new()
         .read(true)
         .write(true)
         .open(&path)
         .ok()
   }
   #[cfg(unix)]
   {
      let bases = [
         std::env::var("XDG_RUNTIME_DIR").ok(),
         std::env::var("TMPDIR").ok(),
         std::env::var("TMP").ok(),
         std::env::var("TEMP").ok(),
         Some("/tmp".to_owned()),
      ];
      for base in bases.into_iter().flatten() {
         let path = format!("{base}/discord-ipc-{index}");
         if let Ok(stream) = std::os::unix::net::UnixStream::connect(&path) {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
            return Some(stream);
         }
      }
      None
   }
}

fn ipc_write(stream: &mut IpcStream, opcode: u32, payload: &str) -> std::io::Result<()> {
   let bytes = payload.as_bytes();
   let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
   let mut header = [0u8; 8];
   header[..4].copy_from_slice(&opcode.to_le_bytes());
   header[4..8].copy_from_slice(&len.to_le_bytes());
   stream.write_all(&header)?;
   stream.write_all(bytes)?;
   stream.flush()
}

fn ipc_read_body(stream: &mut IpcStream) -> std::io::Result<String> {
   let mut header = [0u8; 8];
   stream.read_exact(&mut header)?;
   let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
   if len > IPC_MAX_BODY {
      return Err(std::io::Error::new(
         std::io::ErrorKind::InvalidData,
         "ipc frame too large",
      ));
   }
   let mut buf = vec![0u8; len];
   stream.read_exact(&mut buf)?;
   Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn ipc_connect(app_id: &str, want_user: Option<&str>) -> Option<(Option<String>, IpcStream)> {
   let handshake = format!(r#"{{"v":1,"client_id":"{app_id}"}}"#);
   for attempt in 0..10 {
      let mut fallback: Option<(Option<String>, IpcStream)> = None;
      for i in 0..10 {
         let Some(mut stream) = open_ipc_at(i) else {
            continue;
         };
         if ipc_write(&mut stream, IPC_OP_HANDSHAKE, &handshake).is_err() {
            continue;
         }
         let Ok(body) = ipc_read_body(&mut stream) else {
            continue;
         };
         let user_id = serde_json::from_str::<IpcReadyFrame>(&body)
            .ok()
            .and_then(|frame| frame.data)
            .and_then(|data| data.user)
            .and_then(|user| user.id);

         if want_user.is_none() || user_id.as_deref() == want_user {
            log::info!(
               "gateway send: connected to discord-ipc-{i} for app {app_id}"
            );
            return Some((user_id, stream));
         }
         if fallback.is_none() {
            fallback = Some((user_id, stream));
         }
      }
      if let Some(conn) = fallback {
         log::info!("gateway send: connected to fallback Discord RPC IPC for app {app_id}");
         return Some(conn);
      }
      if attempt < 9 {
         thread::sleep(Duration::from_secs(1));
      }
   }
   log::warn!("gateway send: could not connect to Discord RPC IPC");
   None
}

fn pad_rpc_text(text: Option<String>) -> Option<String> {
   let value = text?;
   if value.is_empty() {
      return None;
   }
   if value.chars().count() < 2 {
      Some(format!("{value} "))
   } else {
      Some(value)
   }
}

fn rpc_image_key(raw: String) -> String {
   if let Some(rest) = raw.strip_prefix("mp:external/") {
      if let Some(idx) = rest.find("/https/") {
         return format!("https://{}", &rest[idx + "/https/".len()..]);
      }
      if let Some(idx) = rest.find("/http/") {
         return format!("http://{}", &rest[idx + "/http/".len()..]);
      }
   }
   if raw.bytes().all(|b| b.is_ascii_digit()) {
      return "trakt-large".to_owned();
   }
   raw
}

fn to_rpc_activity(activity: &OutgoingActivity, include_urls: bool) -> RpcActivity {
   let assets = activity.assets.as_ref().map(|a| {
      OutgoingAssets {
         large_image: a.large_image.clone().map(rpc_image_key),
         large_text:  pad_rpc_text(a.large_text.clone()),
      }
   });
   RpcActivity {
      kind: activity.kind,
      details: pad_rpc_text(activity.details.clone()),
      details_url: if include_urls {
         activity.details_url.clone()
      } else {
         None
      },
      state: pad_rpc_text(activity.state.clone()),
      state_url: if include_urls {
         activity.state_url.clone()
      } else {
         None
      },
      timestamps: activity.timestamps.clone(),
      assets,
   }
}

fn send_ipc_set_activity(
   stream: &mut IpcStream,
   pid: u32,
   seq: u64,
   activity: &RpcActivity,
) -> std::io::Result<String> {
   let act_json = serde_json::to_string(activity).unwrap_or_else(|_| "{}".to_owned());
   let payload = format!(
      r#"{{"cmd":"SET_ACTIVITY","args":{{"pid":{pid},"activity":{act_json}}},"nonce":"{seq}"}}"#
   );
   ipc_write(stream, IPC_OP_FRAME, &payload)?;
   ipc_read_body(stream)
}

fn ipc_worker(rx: &mpsc::Receiver<IpcCommand>) {
   let pid = std::process::id();
   let mut conn: Option<(String, Option<String>, IpcStream)> = None;
   let mut seq: u64 = 0;

   while let Ok(mut cmd) = rx.recv() {
      // Drain burst updates so only the latest state is sent.
      while let Ok(newer) = rx.try_recv() {
         cmd = newer;
      }

      match cmd {
         IpcCommand::Set { app_id, activity } => {
            let want_user = current_front_user();
            if conn.as_ref().is_some_and(|(id, user, _)| {
               id != &app_id || (want_user.is_some() && user.as_deref() != want_user.as_deref())
            }) {
               conn = None;
            }
            if conn.is_none() {
               conn = ipc_connect(&app_id, want_user.as_deref())
                  .map(|(user, stream)| (app_id.clone(), user, stream));
            }
            seq = seq.wrapping_add(1);
            let rpc_act = to_rpc_activity(&activity, true);
            let mut reply = if let Some((_, _, stream)) = conn.as_mut() {
               send_ipc_set_activity(stream, pid, seq, &rpc_act).ok()
            } else {
               None
            };
            if reply.is_none() {
               conn = ipc_connect(&app_id, want_user.as_deref())
                  .map(|(user, stream)| (app_id.clone(), user, stream));
               if let Some((_, _, stream)) = conn.as_mut() {
                  match send_ipc_set_activity(stream, pid, seq, &rpc_act) {
                     Ok(body) => reply = Some(body),
                     Err(_) => conn = None,
                  }
               }
            }
            if let Some(body) = reply
               && body.contains("\"ERROR\"")
            {
               log::warn!("gateway send: Discord RPC SET_ACTIVITY rejected: {body}");
               // Retry without details_url/state_url in case the RPC schema rejects them.
               if let Some((_, _, stream)) = conn.as_mut() {
                  seq = seq.wrapping_add(1);
                  let fallback_act = to_rpc_activity(&activity, false);
                  if let Ok(retry_body) = send_ipc_set_activity(stream, pid, seq, &fallback_act)
                     && retry_body.contains("\"ERROR\"")
                  {
                     log::warn!("gateway send: Discord RPC retry also rejected: {retry_body}");
                  }
               }
            }
         },
         IpcCommand::Clear => {
            if let Some((_, _, mut stream)) = conn.take() {
               seq = seq.wrapping_add(1);
               let payload = format!(
                  r#"{{"cmd":"SET_ACTIVITY","args":{{"pid":{pid},"activity":null}},"nonce":"{seq}"}}"#
               );
               let _ = ipc_write(&mut stream, IPC_OP_FRAME, &payload);
               let _ = ipc_read_body(&mut stream);
            }
         },
      }
   }
}

fn encode_dispatch(event: &str, data: &impl Serialize) -> serde_json::Result<String> {
   serde_json::to_string(&Dispatch {
      op: 0,
      s:  None,
      t:  event,
      d:  data,
   })
}

fn queue_frame(frame: String, expires: Instant) {
   let open = {
      let mut streams = STREAMS.lock().unwrap_or_else(PoisonError::into_inner);
      streams.retain(|stream| stream.polled.elapsed() < STREAM_IDLE);
      streams
         .iter()
         .map(|stream| (stream.at, stream.waker.clone()))
         .collect::<Vec<_>>()
   };
   if open.is_empty() {
      return;
   }
   {
      let mut frames = FRAMES.lock().unwrap_or_else(PoisonError::into_inner);
      prune_frames(&mut frames, Instant::now());
      frames.push_back(Frame {
         expires,
         text: frame,
         streams: open.iter().map(|(at, _)| *at).collect(),
      });
   }
   for (_, waker) in open {
      waker.wake();
   }
}

fn record_poll(streams: &mut Vec<Stream>, at: usize, waker: &Waker, now: Instant) -> bool {
   if let Some(stream) = streams.iter_mut().find(|stream| stream.at == at) {
      stream.polled = now;
      if !stream.waker.will_wake(waker) {
         stream.waker.clone_from(waker);
      }
      std::mem::replace(&mut stream.injected_last, false)
   } else {
      streams.retain(|stream| now.saturating_duration_since(stream.polled) < STREAM_IDLE);
      streams.push(Stream {
         at,
         polled: now,
         waker: waker.clone(),
         injected_last: false,
      });
      false
   }
}

fn prune_frames(frames: &mut VecDeque<Frame>, now: Instant) {
   frames.retain(|frame| now < frame.expires && !frame.streams.is_empty());
}

fn has_pending_frame(frames: &mut VecDeque<Frame>, at: usize, now: Instant) -> bool {
   prune_frames(frames, now);
   frames.iter().any(|frame| frame.streams.contains(&at))
}

fn take_frame(frames: &mut VecDeque<Frame>, at: usize, now: Instant) -> Option<String> {
   prune_frames(frames, now);
   frames.iter_mut().find_map(|frame| {
      let index = frame.streams.iter().position(|&stream| stream == at)?;
      frame.streams.swap_remove(index);
      Some(frame.text.clone())
   })
}

unsafe extern "C" fn poll_next_detour<const STREAM: usize>(
   out: *mut RawWsMessage,
   this: *mut c_void,
   cx: *mut c_void,
) -> *mut c_void {
   let original = POLL_NEXT[STREAM]
      .get()
      .expect("poll_next_detour only runs after POLL_NEXT is set");

   let injected = panic::catch_unwind(AssertUnwindSafe(|| {
      // SAFETY: cx is the poll's &mut Context, whose first word is its &Waker.
      let waker = unsafe { &**cx.cast::<*const Waker>() };
      let at = this.addr();
      let yield_to_real = {
         let mut streams = STREAMS.lock().unwrap_or_else(PoisonError::into_inner);
         record_poll(&mut streams, at, waker, Instant::now())
      };
      if yield_to_real {
         let pending = {
            let mut frames = FRAMES.lock().unwrap_or_else(PoisonError::into_inner);
            has_pending_frame(&mut frames, at, Instant::now())
         };
         if pending {
            waker.wake_by_ref();
         }
         return false;
      }
      let frame = {
         let mut frames = FRAMES.lock().unwrap_or_else(PoisonError::into_inner);
         take_frame(&mut frames, at, Instant::now())
      };
      let Some(frame) = frame else {
         return false;
      };
      // SAFETY: out is the caller's Poll<Option<WsMessage>> slot, and
      // Ready(Some(Text)) shares WsMessage's layout.
      let written = unsafe { write_host_text(out, frame.as_bytes()) };
      if written {
         let mut streams = STREAMS.lock().unwrap_or_else(PoisonError::into_inner);
         if let Some(stream) = streams.iter_mut().find(|stream| stream.at == at) {
            stream.injected_last = true;
         }
      }
      written
   }))
   .unwrap_or_else(|_| {
      log::error!("gateway receive: poll_next_detour panicked");
      false
   });

   if injected {
      return out.cast();
   }
   // SAFETY: forwards to the stream's original poll_next.
   unsafe { original(out, this, cx) }
}

unsafe fn write_host_text(out: *mut RawWsMessage, text: &[u8]) -> bool {
   let Some(alloc) = INSTALLED.get().and_then(|installed| installed.host_alloc) else {
      return false;
   };
   // SAFETY: host __rust_alloc(len, 1), freed by the gateway when it drops
   // the String.
   let ptr = unsafe { alloc(text.len(), 1) };
   if ptr.is_null() {
      return false;
   }
   // SAFETY: freshly allocated buffer of text.len() bytes.
   unsafe { ptr::copy_nonoverlapping(text.as_ptr(), ptr, text.len()) };
   // SAFETY: out is writable for a WsMessage.
   unsafe {
      out.write(RawWsMessage {
         tag:     WS_MESSAGE_TEXT_TAG,
         payload: RawVec {
            cap: text.len(),
            ptr,
            len: text.len(),
         },
      });
   }
   true
}

unsafe extern "C" fn start_send_detour(
   sret: *mut c_void,
   this: *mut c_void,
   item: *mut RawWsMessage,
) -> *mut c_void {
   let installed = INSTALLED
      .get()
      .expect("start_send_detour only runs after INSTALLED is set");

   let mut dropped = false;
   if !item.is_null()
      && panic::catch_unwind(AssertUnwindSafe(|| {
         // SAFETY: item is an owned WsMessage passed indirectly to start_send.
         let msg = unsafe { &mut *item };
         if msg.tag != WS_MESSAGE_TEXT_TAG
            || msg.payload.ptr.is_null()
            || msg.payload.len == 0
            || msg.payload.len > msg.payload.cap
            || msg.payload.len > MAX_FRAME_LEN
         {
            return;
         }
         // SAFETY: msg.payload is a valid host String for msg.payload.len bytes.
         let bytes = unsafe { slice::from_raw_parts(msg.payload.ptr, msg.payload.len) };
         let Ok(text) = str::from_utf8(bytes) else {
            return;
         };
         if !text.trim_start().starts_with('{') {
            return;
         }
         match observe_send(text) {
            SendAction::Pass => {},
            SendAction::Drop => {
               // SAFETY: msg.payload is owned by start_send and will not be forwarded.
               unsafe { free_host_vec(&mut msg.payload, installed) };
               dropped = true;
            },
            SendAction::Replace(new_json) => {
               // SAFETY: msg.payload is an owned host String.
               unsafe { replace_host_string(&mut msg.payload, new_json.as_bytes(), installed) };
            },
         }
      }))
      .is_err()
   {
      log::error!("gateway send: start_send_detour panicked");
   }

   if dropped {
      if !sret.is_null() {
         // SAFETY: sret points to caller's Result<(), WsError>; writing ok_tag constructs Ok(()).
         unsafe { sret.cast::<u64>().write(installed.ok_tag) };
      }
      return sret;
   }

   // SAFETY: forwards to original SocketSink::start_send with the original or rewritten message.
   unsafe { (installed.start_send)(sret, this, item) }
}

unsafe fn free_host_vec(vec: &mut RawVec, installed: &Installed) {
   if vec.cap > 0
      && !vec.ptr.is_null()
      && let Some(dealloc) = installed.host_dealloc
   {
      // SAFETY: buffer came from host's global allocator with align 1.
      unsafe { dealloc(vec.ptr, vec.cap, 1) };
   }
   vec.cap = 0;
   vec.ptr = ptr::null_mut();
   vec.len = 0;
}

unsafe fn replace_host_string(vec: &mut RawVec, new_bytes: &[u8], installed: &Installed) {
   if new_bytes.len() <= vec.cap && !vec.ptr.is_null() {
      // SAFETY: existing host allocation has enough capacity.
      unsafe { ptr::copy_nonoverlapping(new_bytes.as_ptr(), vec.ptr, new_bytes.len()) };
      vec.len = new_bytes.len();
      return;
   }
   let (Some(alloc), Some(dealloc)) = (installed.host_alloc, installed.host_dealloc) else {
      log::warn!("gateway.onSend: cannot grow outgoing payload without host allocator");
      return;
   };
   let new_len = new_bytes.len();
   // SAFETY: host __rust_alloc(new_len, 1).
   let new_ptr = unsafe { alloc(new_len, 1) };
   if new_ptr.is_null() {
      return;
   }
   // SAFETY: freshly allocated buffer of new_len bytes.
   unsafe { ptr::copy_nonoverlapping(new_bytes.as_ptr(), new_ptr, new_len) };
   if vec.cap > 0 && !vec.ptr.is_null() {
      // SAFETY: frees old host buffer with matching align 1.
      unsafe { dealloc(vec.ptr, vec.cap, 1) };
   }
   vec.cap = new_len;
   vec.ptr = new_ptr;
   vec.len = new_len;
}

