//! Test-only observation adapter around unmodified original strategy/controller sources.
#![allow(dead_code, unused_imports)]
extern crate self as pipecat_core;

#[derive(Debug, Clone)]
pub struct ProcessorError(String);
impl ProcessorError {
    pub fn new(message: impl Into<String>) -> Self { Self(message.into()) }
}
pub struct UserIdleController;
pub struct Text { pub text: String, pub finalized: bool }
pub struct Detailed { pub text: Text, pub finalized: bool }
pub struct VadStop { pub timestamp: f64, pub stop_secs: f64 }
pub struct SttMetadata { pub ttfs_p99_latency: f64 }
pub enum FrameData {
    Other, VadUserStartedSpeaking(()), VadUserStartedSpeakingDetailed(()),
    VadUserStoppedSpeaking(VadStop), VadUserStoppedSpeakingDetailed(VadStop),
    Transcription(Text), TranscriptionDetailed(Detailed),
    InterimTranscription(Text), InterimTranscriptionDetailed(Detailed),
    UserStartedSpeaking, UserStoppedSpeaking,
    ProposedUserStartedSpeaking, ProposedUserStoppedSpeaking,
    BotStartedSpeaking, BotStoppedSpeaking, UserSpeaking, BotSpeaking,
    SttMetadata(SttMetadata), UserTurnInferenceCompleted,
}

unsafe fn bytes<'a>(pointer: *const u8, length: usize) -> &'a [u8] {
    if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pointer, length) } }
}
fn word(raw: &[u8], at: &mut usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    let value = u64::from_le_bytes(raw.get(*at..end)?.try_into().ok()?);
    *at = end;
    Some(value)
}

mod starts {
    include!(env!("PIPECAT_CC_START_SOURCE"));

    pub fn configuration(raw: &[u8]) -> Option<UserTurnStartStrategies> {
        let mut at = 0;
        let count = crate::word(raw, &mut at)?;
        if count > 64 { return None; }
        let mut strategies = Vec::new();
        for _ in 0..count {
            let kind = crate::word(raw, &mut at)?;
            let flags = crate::word(raw, &mut at)?;
            let minimum = usize::try_from(crate::word(raw, &mut at)?).ok()?;
            let timeout = crate::word(raw, &mut at)?;
            let phrase_count = crate::word(raw, &mut at)?;
            if flags > 7 || kind != 5 && phrase_count != 0 { return None; }
            let strategy = match kind {
                1 => UserTurnStartStrategy::vad(),
                2 => UserTurnStartStrategy::transcription(flags & 2 != 0),
                3 => UserTurnStartStrategy::external(),
                4 => UserTurnStartStrategy::min_words(minimum, flags & 2 != 0),
                5 => {
                    if !(1..=64).contains(&phrase_count) { return None; }
                    let mut phrases = Vec::new();
                    for _ in 0..phrase_count {
                        let length = usize::try_from(crate::word(raw, &mut at)?).ok()?;
                        let stop = at.checked_add(length)?;
                        phrases.push(std::str::from_utf8(raw.get(at..stop)?).ok()?.to_owned());
                        at = stop;
                    }
                    UserTurnStartStrategy::wake_phrase(phrases, Duration::from_nanos(timeout), flags & 4 != 0).ok()?
                }
                _ => return None,
            };
            strategies.push(strategy.with_interruptions(flags & 1 != 0));
        }
        if at != raw.len() { return None; }
        UserTurnStartStrategies::new(strategies).ok()
    }

    pub fn phrase_index(controller: &UserTurnStartStrategies, index: usize, phrase: &str) -> usize {
        let StartKind::WakePhrase { phrases, .. } = &controller.strategies[index].kind else { unreachable!() };
        phrases.iter().position(|value| value == phrase).unwrap()
    }

    pub unsafe fn snapshot(controller: &UserTurnStartStrategies, words: *mut u64, text: *mut u8) -> u32 {
        let deadline = controller.deadline();
        let header = [controller.now.as_nanos() as u64, controller.strategies.len() as u64,
            u64::from(controller.resolves_proposed_turn_start_frames()),
            u64::from(deadline.is_some()), deadline.map_or(0, |d| d.as_nanos() as u64)];
        unsafe { std::ptr::copy_nonoverlapping(header.as_ptr(), words, 5); }
        let mut offset = 0;
        for (index, strategy) in controller.strategies.iter().enumerate() {
            let row = match &strategy.kind {
                StartKind::Vad => [1, 0, 0, 0, 0],
                StartKind::Transcription { .. } => [2, 0, 0, 0, 0],
                StartKind::External => [3, 0, 0, 0, 0],
                StartKind::MinWords { bot_speaking, .. } => [4, u64::from(*bot_speaking), 0, 0, 0],
                StartKind::WakePhrase { deadline, accumulated, .. } => {
                    unsafe { std::ptr::copy_nonoverlapping(accumulated.as_ptr(), text.add(offset), accumulated.len()); }
                    offset += accumulated.len();
                    [5, 0, u64::from(deadline.is_some()), deadline.map_or(0, |d| d.as_nanos() as u64), accumulated.len() as u64]
                }
            };
            unsafe { std::ptr::copy_nonoverlapping(row.as_ptr(), words.add(5 + 5 * index), 5); }
        }
        offset as u32
    }
}
pub use starts::{UserStartStrategyEvent, UserTurnStartStrategies, UserTurnStartedParams};
mod stop {
    include!(env!("PIPECAT_CC_STOP_SOURCE"));

    pub fn configuration(raw: &[u8]) -> Option<UserTurnStopStrategies> {
        let mut at = 0;
        let count = crate::word(raw, &mut at)?;
        let stt = crate::word(raw, &mut at)?;
        let vad = crate::word(raw, &mut at)?;
        if count > 64 || crate::word(raw, &mut at)? != 0 { return None; }
        let mut policies = Vec::new();
        for _ in 0..count {
            let kind = crate::word(raw, &mut at)?;
            let timeout = crate::word(raw, &mut at)?;
            let wait = crate::word(raw, &mut at)?;
            let deferred = crate::word(raw, &mut at)?;
            if wait > 1 || deferred > 1 { return None; }
            let policy = match kind {
                0 => UserTurnStopStrategy::speech_timeout(Duration::from_nanos(timeout), wait != 0),
                1 => UserTurnStopStrategy::turn_analyzer(wait != 0),
                2 => UserTurnStopStrategy::external(Duration::from_nanos(timeout), wait != 0),
                3 => UserTurnStopStrategy::external_completion(),
                _ => return None,
            };
            policies.push(if deferred != 0 { policy.deferred() } else { policy });
        }
        if at != raw.len() { return None; }
        let mut list = UserTurnStopStrategies::new(policies).ok()?;
        list.configure(Duration::from_nanos(stt), Duration::from_nanos(vad));
        Some(list)
    }

    pub unsafe fn snapshot(list: &UserTurnStopStrategies, output: *mut u64) {
        let ns = |value: Option<Duration>| value.map_or(0, |d| d.as_nanos() as u64);
        let flags = u64::from(list.resolves_proposed_turn_stop_frames())
            | (u64::from(list.uses_turn_analyzer()) << 1)
            | (u64::from(list.accepts_external_completion()) << 2);
        let deadline = list.deadline();
        let header = [list.entries.len() as u64, u64::from(list.active), u64::from(list.speaking),
            list.now.as_nanos() as u64, list.stt_timeout.as_nanos() as u64,
            list.vad_stop_duration.as_nanos() as u64, flags, u64::from(deadline.is_some()), ns(deadline)];
        unsafe { std::ptr::copy_nonoverlapping(header.as_ptr(), output, header.len()); }
        for (index, (policy, state)) in list.entries.iter().enumerate() {
            let (kind, timeout, wait) = match policy.kind {
                StopKind::SpeechTimeout { timeout, wait_for_transcript } =>
                    (0, timeout.as_nanos() as u64, u64::from(wait_for_transcript)),
                StopKind::TurnAnalyzer { wait_for_transcript } =>
                    (1, 0, u64::from(wait_for_transcript)),
                StopKind::External { timeout, wait_for_transcript } =>
                    (2, timeout.as_nanos() as u64, u64::from(wait_for_transcript)),
                StopKind::ExternalCompletion => (3, 0, 0),
            };
            let row = [kind, timeout, wait, u64::from(policy.deferred),
                u64::from(state.has_text), u64::from(state.finalized), u64::from(state.interim),
                u64::from(state.vad_stopped), u64::from(state.model_complete),
                u64::from(state.speech_deadline.is_some()), ns(state.speech_deadline),
                u64::from(state.stt_deadline.is_some()), ns(state.stt_deadline),
                u64::from(state.external_deadline.is_some()), ns(state.external_deadline),
                u64::from(state.external_emit), u64::from(state.external_speaking), u64::from(state.fired), 0, 0];
            unsafe { std::ptr::copy_nonoverlapping(row.as_ptr(), output.add(9 + 20 * index), 20); }
        }
    }
}
pub use stop::UserTurnStopStrategies;
pub use controller::TurnStopReason;

mod controller {
    include!(env!("PIPECAT_CC_CONTROLLER_SOURCE"));

    pub struct Handle { controller: UserTurnController }

    #[no_mangle]
    pub extern "C" fn cc_oracle_seed_requests(next: u64) { NEXT_INFERENCE_REQUEST.store(next, Ordering::Relaxed); }
    #[no_mangle]
    pub extern "C" fn cc_oracle_next_request() -> u64 { NEXT_INFERENCE_REQUEST.load(Ordering::Relaxed) }

    #[no_mangle]
    pub unsafe extern "C" fn cc_oracle_init(config: *const u8, config_length: usize,
            starts: *const u8, starts_length: usize, stops: *const u8, stops_length: usize) -> *mut Handle {
        let Some(strategies) = crate::starts::configuration(unsafe { crate::bytes(starts, starts_length) })
            else { return std::ptr::null_mut(); };
        let mut settings = UserTurnConfig::default();
        if config_length != 0 {
            let raw = unsafe { crate::bytes(config, config_length) };
            if raw.len() != 40 { return std::ptr::null_mut(); }
            let mut at = 0;
            let speech = crate::word(raw, &mut at).unwrap();
            let stt = crate::word(raw, &mut at).unwrap();
            let vad = crate::word(raw, &mut at).unwrap();
            let watchdog = crate::word(raw, &mut at).unwrap();
            let flags = crate::word(raw, &mut at).unwrap();
            if flags > 31 { return std::ptr::null_mut(); }
            settings.speech_timeout = Duration::from_nanos(speech);
            settings.stt_timeout = Duration::from_nanos(stt);
            settings.vad_stop_duration = Duration::from_nanos(vad);
            settings.stop_timeout = Duration::from_nanos(watchdog);
            settings.wait_for_transcript = flags & 1 != 0;
            settings.start_on_transcription = flags & 2 != 0;
            settings.resolve_proposals = flags & 4 != 0;
            settings.enable_interruptions = flags & 8 != 0;
            settings.require_model_completion = flags & 16 != 0;
        }
        settings.start_strategies = Some(strategies);
        settings.stop_strategies = crate::stop::configuration(unsafe { crate::bytes(stops, stops_length) });
        if settings.stop_strategies.is_none() { return std::ptr::null_mut(); }
        Box::into_raw(Box::new(Handle { controller: UserTurnController::new(settings) }))
    }

    #[no_mangle]
    pub unsafe extern "C" fn cc_oracle_drop(handle: *mut Handle) {
        if !handle.is_null() { drop(unsafe { Box::from_raw(handle) }); }
    }

    fn frame(encoded: u32, text: &str, argument: u64) -> Option<FrameData> {
        let detailed = encoded & 256 != 0;
        Some(match encoded & 255 {
            0 => FrameData::Other,
            1 if detailed => FrameData::VadUserStartedSpeakingDetailed(()),
            1 => FrameData::VadUserStartedSpeaking(()),
            2 => FrameData::VadUserStoppedSpeaking(crate::VadStop { timestamp: 0.0, stop_secs: 0.0 }),
            3 => FrameData::UserStartedSpeaking,
            4 => FrameData::UserStoppedSpeaking,
            5 => FrameData::ProposedUserStartedSpeaking,
            6 => FrameData::ProposedUserStoppedSpeaking,
            kind @ (7 | 8 | 9) => {
                let finalized = kind == 8;
                let value = crate::Text { text: text.to_owned(), finalized };
                match (kind, detailed) {
                    (9, false) => FrameData::InterimTranscription(value),
                    (9, true) => FrameData::InterimTranscriptionDetailed(crate::Detailed { text: value, finalized }),
                    (_, false) => FrameData::Transcription(value),
                    (_, true) => FrameData::TranscriptionDetailed(crate::Detailed { text: value, finalized }),
                }
            }
            10 => FrameData::SttMetadata(crate::SttMetadata { ttfs_p99_latency: argument as f64 / 1e9 }),
            11 => FrameData::VadUserStoppedSpeakingDetailed(crate::VadStop {
                timestamp: 0.0, stop_secs: argument as f64 / 1e9 }),
            12 => FrameData::BotStartedSpeaking,
            13 => FrameData::BotStoppedSpeaking,
            14 => FrameData::UserSpeaking,
            15 => FrameData::BotSpeaking,
            16 => FrameData::UserTurnInferenceCompleted,
            _ => return None,
        })
    }
    fn stop_reason(code: u32) -> Option<TurnStopReason> {
        Some(match code {
            1 => TurnStopReason::SpeechTimeout, 2 => TurnStopReason::ModelCompletion,
            3 => TurnStopReason::External, 4 => TurnStopReason::ExternalCompletion,
            5 => TurnStopReason::Watchdog, 6 => TurnStopReason::SessionEnd, 7 => TurnStopReason::Muted,
            _ => return None,
        })
    }
    fn reason_code(reason: TurnStopReason) -> u64 {
        match reason {
            TurnStopReason::SpeechTimeout => 1, TurnStopReason::ModelCompletion => 2,
            TurnStopReason::External => 3, TurnStopReason::ExternalCompletion => 4,
            TurnStopReason::Watchdog => 5, TurnStopReason::SessionEnd => 6, TurnStopReason::Muted => 7,
        }
    }
    unsafe fn events(controller: &UserTurnController, values: Vec<UserTurnEvent>, output: *mut u64) {
        unsafe { output.write(values.len() as u64); }
        for (index, event) in values.into_iter().enumerate() {
            let row = match event {
                UserTurnEvent::ResetAggregation => [1, 0, 0, 0],
                UserTurnEvent::StartStrategy(UserStartStrategyEvent::WakePhraseDetected { strategy_index, phrase }) =>
                    [2, strategy_index as u64, crate::starts::phrase_index(controller.start_strategies.as_ref().unwrap(), strategy_index, &phrase) as u64, 0],
                UserTurnEvent::StartStrategy(UserStartStrategyEvent::WakePhraseTimeout { strategy_index }) =>
                    [3, strategy_index as u64, 0, 0],
                UserTurnEvent::Started { emit_speaking, interrupt } => [4, u64::from(emit_speaking), u64::from(interrupt), 0],
                UserTurnEvent::Stopped { emit_speaking, reason } => [5, u64::from(emit_speaking), reason_code(reason), 0],
                UserTurnEvent::InferenceRequested { request_id, strategy_index, reason } =>
                    [6, request_id, strategy_index as u64, reason_code(reason)],
            };
            unsafe { std::ptr::copy_nonoverlapping(row.as_ptr(), output.add(1 + index * 4), 4); }
        }
    }

    #[no_mangle]
    pub unsafe extern "C" fn cc_oracle_step(handle: *mut Handle, operation: u32, kind: u32,
            text: *const u8, length: usize, now: u64, argument: u64, emit: bool, reason: u32,
            output: *mut u64) -> u32 {
        let controller = &mut unsafe { &mut *handle }.controller;
        let clock = Duration::from_nanos(now);
        let values = match operation {
            0 => {
                let Ok(text) = std::str::from_utf8(unsafe { crate::bytes(text, length) }) else { return 0x80000004; };
                let Some(data) = frame(kind, text, argument) else { return 0x80000002; };
                controller.process(&data, clock)
            }
            1 => controller.advance(clock),
            2 => controller.mark_model_complete(clock),
            3 => {
                let Some(reason) = stop_reason(reason) else { return 0x80000002; };
                controller.finish(emit, reason)
            }
            4 => { controller.reset(); Vec::new() },
            5 => { controller.cleanup(); Vec::new() },
            6 => { controller.apply_realtime_mode(); Vec::new() },
            7 => {
                let active = controller.is_active();
                if controller.configure_model_gate().is_err() { return if active { 0x80000005 } else { 0x80000006 }; }
                Vec::new()
            }
            8 => Vec::new(),
            9 => controller.complete_inference(argument, clock),
            _ => return 0x80000002,
        };
        unsafe { events(controller, values, output); }
        0
    }

    #[no_mangle]
    pub unsafe extern "C" fn cc_oracle_snapshot(handle: *mut Handle, state: *mut u64,
            starts: *mut u64, stops: *mut u64, text: *mut u8) -> u32 {
        let c = &unsafe { &*handle }.controller;
        let f = &c.config;
        let flags = u64::from(c.active) | (u64::from(c.model_complete) << 1) | (u64::from(c.vad_observed) << 2)
            | (u64::from(c.speaking) << 3) | (u64::from(c.has_text) << 4) | (u64::from(c.finalized) << 5)
            | (u64::from(c.interim_pending) << 6) | (u64::from(c.vad_stopped_at.is_some()) << 7)
            | (u64::from(c.speech_deadline.is_some()) << 8) | (u64::from(c.stt_deadline.is_some()) << 9)
            | (u64::from(c.stt_safety_deadline.is_some()) << 10) | (u64::from(c.watchdog_deadline.is_some()) << 11)
            | (u64::from(c.external_stop.is_some()) << 12) | (u64::from(c.external_stop == Some(true)) << 13);
        let config = u64::from(f.wait_for_transcript) | (u64::from(f.start_on_transcription) << 1)
            | (u64::from(f.resolve_proposals) << 2) | (u64::from(f.enable_interruptions) << 3)
            | (u64::from(f.require_model_completion) << 4);
        let deadline = c.deadline();
        let ns = |value: Option<Duration>| value.map_or(0, |time| time.as_nanos() as u64);
        let words = [f.speech_timeout.as_nanos() as u64, f.stt_timeout.as_nanos() as u64,
            f.vad_stop_duration.as_nanos() as u64, f.stop_timeout.as_nanos() as u64, config,
            c.now.as_nanos() as u64, flags, ns(c.vad_stopped_at), ns(c.speech_deadline), ns(c.stt_deadline),
            ns(c.stt_safety_deadline), ns(c.watchdog_deadline),
            u64::from(c.resolves_proposed_turn_start_frames()), u64::from(c.resolves_proposed_turn_stop_frames()),
            u64::from(deadline.is_some()), ns(deadline),
            u64::from(c.pending_inference_request().is_some()), c.pending_inference_request().unwrap_or(0)];
        unsafe { std::ptr::copy_nonoverlapping(words.as_ptr(), state, words.len()); }
        unsafe { crate::stop::snapshot(c.stop_strategies.as_ref().unwrap(), stops); }
        unsafe { crate::starts::snapshot(c.start_strategies.as_ref().unwrap(), starts, text) }
    }
}
