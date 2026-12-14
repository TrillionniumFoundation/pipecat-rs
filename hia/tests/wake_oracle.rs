//! Test-only adapter around the actual original strategy implementation.
#![allow(dead_code, unused_imports)]
extern crate self as pipecat_core;

#[derive(Debug, Clone)]
pub struct ProcessorError(String);
impl ProcessorError {
    pub fn new(message: impl Into<String>) -> Self { Self(message.into()) }
}
pub struct UserIdleController;
pub struct Text { pub text: String }
pub struct Detailed { pub text: Text }
pub enum FrameData {
    Other,
    VadUserStartedSpeaking(()), VadUserStartedSpeakingDetailed(()),
    Transcription(Text), TranscriptionDetailed(Detailed),
    InterimTranscription(Text), InterimTranscriptionDetailed(Detailed),
    UserStartedSpeaking, ProposedUserStartedSpeaking,
    BotStartedSpeaking, BotStoppedSpeaking, UserSpeaking, BotSpeaking,
}

// Qualification of the source compiler's size admission, kept outside the
// original strategy module. No production HIA module links this test oracle.
#[no_mangle]
pub unsafe extern "C" fn wake_oracle_regex_cost(pattern: *const u8, length: usize) -> u64 {
    use regex_automata::nfa::thompson::{NFA, WhichCaptures};
    let bytes = if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pattern, length) } };
    let Ok(pattern) = std::str::from_utf8(bytes) else { return u64::MAX; };
    let mut costs = [0u64; 2];
    for (direction, cost) in costs.iter_mut().enumerate() {
        let fits = |limit| {
            let mut config = NFA::config().shrink(false).nfa_size_limit(Some(limit));
            if direction == 1 { config = config.reverse(true).which_captures(WhichCaptures::None); }
            NFA::compiler().configure(config).build(pattern).is_ok()
        };
        let (mut low, mut high) = (0, 1 << 20);
        if !fits(high) { return u64::MAX; }
        while low < high {
            let middle = (low + high) / 2;
            if fits(middle) { high = middle; } else { low = middle + 1; }
        }
        *cost = low as u64;
    }
    (costs[0] << 32) | costs[1]
}

mod original {
    include!(env!("PIPECAT_WAKE_SOURCE"));

    pub struct Handle {
        controller: UserTurnStartStrategies,
        phrases: Vec<String>,
    }

    unsafe fn bytes<'a>(pointer: *const u8, length: usize) -> &'a [u8] {
        if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pointer, length) } }
    }
    fn phrases(raw: &[u8]) -> Option<Vec<String>> {
        let mut at = 0;
        let mut word = || {
            let value = u64::from_le_bytes(raw.get(at..at + 8)?.try_into().ok()?);
            at += 8;
            Some(value)
        };
        let count = usize::try_from(word()?).ok()?;
        if !(1..=64).contains(&count) { return None; }
        let mut result = Vec::new();
        for _ in 0..count {
            let length = usize::try_from(u64::from_le_bytes(raw.get(at..at + 8)?.try_into().ok()?)).ok()?;
            at += 8;
            result.push(std::str::from_utf8(raw.get(at..at.checked_add(length)?)?).ok()?.to_owned());
            at += length;
        }
        (at == raw.len()).then_some(result)
    }

    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_init(input: *const u8, length: usize, timeout: u64,
                                              single: bool, interruptions: bool) -> *mut Handle {
        let Some(phrases) = phrases(unsafe { bytes(input, length) }) else { return std::ptr::null_mut(); };
        let Ok(strategy) = UserTurnStartStrategy::wake_phrase(phrases.clone(), Duration::from_nanos(timeout), single)
            else { return std::ptr::null_mut(); };
        let controller = UserTurnStartStrategies::new(vec![strategy.with_interruptions(interruptions)]).unwrap();
        Box::into_raw(Box::new(Handle { controller, phrases }))
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_drop(handle: *mut Handle) {
        if !handle.is_null() { drop(unsafe { Box::from_raw(handle) }); }
    }
    fn frame(kind: u32, text: &str) -> Option<FrameData> {
        Some(match kind {
            0 => FrameData::Other,
            1 => FrameData::VadUserStartedSpeaking(()),
            2 => FrameData::Transcription(crate::Text { text: text.to_owned() }),
            3 => FrameData::InterimTranscription(crate::Text { text: text.to_owned() }),
            4 => FrameData::UserStartedSpeaking,
            5 => FrameData::ProposedUserStartedSpeaking,
            6 => FrameData::BotStartedSpeaking,
            7 => FrameData::BotStoppedSpeaking,
            8 => FrameData::UserSpeaking,
            9 => FrameData::BotSpeaking,
            _ => return None,
        })
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_process(handle: *mut Handle, kind: u32, text: *const u8,
                                                 length: usize, now: u64) -> u32 {
        let handle = unsafe { &mut *handle };
        let Ok(text) = std::str::from_utf8(unsafe { bytes(text, length) }) else { return 0x80000004; };
        let Some(frame) = frame(kind, text) else { return 0x80000002; };
        let output = handle.controller.process(&frame, Duration::from_nanos(now));
        let mut result = if output.reset_aggregation { 8 } else { 0 };
        if let Some(params) = output.start {
            result |= 1 | if params.enable_user_speaking_frames { 2 } else { 0 }
                | if params.enable_interruptions { 4 } else { 0 };
        } else if handle.controller.deadline().is_none() {
            result |= 16;
        }
        for event in output.events {
            match event {
                UserStartStrategyEvent::WakePhraseTimeout { .. } => result |= 64,
                UserStartStrategyEvent::WakePhraseDetected { phrase, .. } => {
                    let index = handle.phrases.iter().position(|p| p == &phrase).unwrap();
                    result |= 32 | (((index + 1) as u32) << 8);
                }
            }
        }
        result
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_advance(handle: *mut Handle, now: u64) -> u32 {
        let handle = unsafe { &mut *handle };
        if handle.controller.advance(Duration::from_nanos(now)).is_empty() { 0 } else { 64 }
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_started(handle: *mut Handle, now: u64) {
        unsafe { &mut *handle }.controller.handle_user_turn_started(Duration::from_nanos(now));
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_stopped(handle: *mut Handle) {
        unsafe { &mut *handle }.controller.handle_user_turn_stopped();
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_reset(handle: *mut Handle) {
        unsafe { &mut *handle }.controller.reset();
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_state(handle: *mut Handle, words: *mut u64, text: *mut u8) -> u32 {
        let handle = unsafe { &mut *handle };
        let StartKind::WakePhrase { deadline, accumulated, .. } = &handle.controller.strategies[0].kind
            else { unreachable!() };
        let values = [handle.controller.now.as_nanos() as u64, u64::from(deadline.is_some()),
                      deadline.map_or(0, |d| d.as_nanos() as u64), accumulated.chars().count() as u64];
        unsafe {
            std::ptr::copy_nonoverlapping(values.as_ptr(), words, 4);
            std::ptr::copy_nonoverlapping(accumulated.as_ptr(), text, accumulated.len());
        }
        accumulated.len() as u32
    }
    #[no_mangle]
    pub unsafe extern "C" fn wake_oracle_unicode(start: u32, count: u32, output: *mut u64) {
        for offset in 0..count {
            let cp = start + offset;
            let (word, folded) = if let Some(c) = char::from_u32(cp) {
                let mut class = regex_syntax::hir::ClassUnicode::new([
                    regex_syntax::hir::ClassUnicodeRange::new(fold_turkic_i(c), fold_turkic_i(c))
                ]);
                class.case_fold_simple();
                (word_char(c), class.iter().next().unwrap().start() as u64)
            } else { (false, cp as u64) };
            unsafe {
                output.add((offset * 2) as usize).write(u64::from(word));
                output.add((offset * 2 + 1) as usize).write(folded);
            }
        }
    }
}
