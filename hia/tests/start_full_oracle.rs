//! Test adapter around the exact original ordered strategy implementation.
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

mod original {
    include!(env!("PIPECAT_START_FULL_SOURCE"));

    pub struct Handle { controller: UserTurnStartStrategies }
    unsafe fn bytes<'a>(pointer: *const u8, length: usize) -> &'a [u8] {
        if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pointer, length) } }
    }
    fn word(raw: &[u8], at: &mut usize) -> Option<u64> {
        let end = at.checked_add(8)?;
        let value = u64::from_le_bytes(raw.get(*at..end)?.try_into().ok()?);
        *at = end;
        Some(value)
    }
    fn configuration(raw: &[u8]) -> Option<UserTurnStartStrategies> {
        let mut at = 0;
        let count = word(raw, &mut at)?;
        if count > 64 { return None; }
        let mut strategies = Vec::new();
        for _ in 0..count {
            let kind = word(raw, &mut at)?;
            let flags = word(raw, &mut at)?;
            let minimum = usize::try_from(word(raw, &mut at)?).ok()?;
            let timeout = word(raw, &mut at)?;
            let phrase_count = word(raw, &mut at)?;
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
                        let length = usize::try_from(word(raw, &mut at)?).ok()?;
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
    #[no_mangle]
    pub unsafe extern "C" fn start_full_oracle_init(input: *const u8, length: usize) -> *mut Handle {
        let Some(controller) = configuration(unsafe { bytes(input, length) }) else { return std::ptr::null_mut(); };
        Box::into_raw(Box::new(Handle { controller }))
    }
    #[no_mangle]
    pub extern "C" fn start_full_oracle_default() -> *mut Handle {
        Box::into_raw(Box::new(Handle { controller: UserTurnStartStrategies::default() }))
    }
    #[no_mangle]
    pub unsafe extern "C" fn start_full_oracle_drop(handle: *mut Handle) {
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
    unsafe fn events(controller: &UserTurnStartStrategies, values: Vec<UserStartStrategyEvent>, output: *mut u64) {
        unsafe { output.write(values.len() as u64); }
        for (position, event) in values.into_iter().enumerate() {
            let row = match event {
                UserStartStrategyEvent::WakePhraseTimeout { strategy_index } => [1, strategy_index as u64, 0],
                UserStartStrategyEvent::WakePhraseDetected { strategy_index, phrase } => {
                    let StartKind::WakePhrase { phrases, .. } = &controller.strategies[strategy_index].kind
                        else { unreachable!() };
                    [2, strategy_index as u64, phrases.iter().position(|p| p == &phrase).unwrap() as u64]
                }
            };
            unsafe { std::ptr::copy_nonoverlapping(row.as_ptr(), output.add(1 + 3 * position), 3); }
        }
    }
    #[no_mangle]
    pub unsafe extern "C" fn start_full_oracle_step(handle: *mut Handle, operation: u32,
            text: *const u8, length: usize, now: u64, output_events: *mut u64) -> u32 {
        let handle = unsafe { &mut *handle };
        let clock = Duration::from_nanos(now);
        unsafe { output_events.write(0); }
        if operation < 10 {
            let Ok(text) = std::str::from_utf8(unsafe { bytes(text, length) }) else { return 0x80000004; };
            let Some(frame) = frame(operation, text) else { return 0x80000002; };
            let before = handle.controller.clone();
            let output = handle.controller.process(&frame, clock);
            let mut result = if output.reset_aggregation { 8 } else { 0 };
            if let Some(params) = output.start {
                result |= 1 | if params.enable_user_speaking_frames { 2 } else { 0 }
                    | if params.enable_interruptions { 4 } else { 0 };
                // The public Rust result omits the triggering index. Observe the
                // first original prefix that starts, without reimplementing a
                // policy or editing any original strategy source.
                for stop in 1..=before.strategies.len() {
                    let mut prefix = before.clone();
                    prefix.strategies.truncate(stop);
                    if prefix.process(&frame, clock).start.is_some() {
                        result |= (stop as u32) << 8;
                        break;
                    }
                }
            }
            unsafe { events(&handle.controller, output.events, output_events); }
            return result;
        }
        match operation {
            10 => {
                let output = handle.controller.advance(clock);
                unsafe { events(&handle.controller, output, output_events); }
            }
            11 => handle.controller.handle_user_turn_started(clock),
            12 => handle.controller.handle_user_turn_stopped(),
            13 => handle.controller.reset(),
            14 => handle.controller.remove_transcription_start(),
            15 => handle.controller.cleanup(),
            16 => {},
            _ => return 0x80000002,
        }
        0
    }
    #[no_mangle]
    pub unsafe extern "C" fn start_full_oracle_snapshot(handle: *mut Handle, words: *mut u64, text: *mut u8) -> u32 {
        let controller = &unsafe { &*handle }.controller;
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
